"""BF1 : télécharge GHCN-Daily (fichiers annuels + métadonnées) et le charge dans HDFS.

    python3 src/ingestion.py                     toutes les années de config/projet.json
    python3 src/ingestion.py --annees 2023-2024  seulement ces années
    python3 src/ingestion.py --verifier          contrôle HDFS sans rien télécharger

Relancer la commande est sans danger : un fichier déjà chargé est ignoré, un
téléchargement interrompu reprend où il s'était arrêté.
"""
import argparse
import gzip
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from commun import HDFS, charger_config, lire_annees

BLOC = 1 << 20


def telecharger(url, destination, essais=10, attente=2.0):
    """Télécharge avec reprise. Renvoie la version (ETag ou date) du fichier distant.

    La NOAA régénère ses fichiers régulièrement : If-Range garantit qu'on ne
    recolle jamais le début d'une version avec la fin d'une autre.
    `essais` compte les échecs consécutifs : tout octet reçu remet le compteur à zéro,
    pour qu'une connexion instable finisse quand même le fichier."""
    partiel = Path(f"{destination}.part")
    marque = Path(f"{destination}.version")
    essai = 0
    while True:
        essai += 1
        recu = 0
        try:
            requete = urllib.request.Request(url, headers={"User-Agent": "climat-bigdata"})
            debut = partiel.stat().st_size if partiel.exists() and marque.exists() else 0
            if debut:
                requete.add_header("Range", f"bytes={debut}-")
                requete.add_header("If-Range", marque.read_text())
            with urllib.request.urlopen(requete, timeout=60) as reponse:
                if reponse.status != 206:
                    debut = 0
                version = reponse.headers.get("ETag") or reponse.headers.get("Last-Modified") or ""
                if version and not version.startswith("W/"):
                    marque.write_text(version)
                else:
                    marque.unlink(missing_ok=True)
                attendu = reponse.headers.get("Content-Length")
                with open(partiel, "ab" if debut else "wb") as f:
                    while bloc := reponse.read(BLOC):
                        f.write(bloc)
                        recu += len(bloc)
                if attendu is not None and recu != int(attendu):
                    raise OSError(f"transfert coupé : {recu} octets sur {attendu}")
            partiel.replace(destination)
            marque.unlink(missing_ok=True)
            return version
        except urllib.error.HTTPError as e:
            if e.code == 416:  # morceau local invalide : on repart de zéro
                partiel.unlink(missing_ok=True)
            elif e.code < 500 and e.code != 429:
                raise
            erreur = e
        except OSError as e:
            erreur = e
        if recu:
            essai = 1
        if essai >= essais:
            raise erreur
        print(f"   essai {essai}/{essais} échoué ({erreur}), nouvelle tentative", flush=True)
        time.sleep(min(60, attente * 2 ** (essai - 1)))


def controler(fichier):
    """Empreinte et nombre de lignes. Lève une erreur si le gzip est corrompu."""
    empreinte = hashlib.sha256()
    with open(fichier, "rb") as f:
        while bloc := f.read(BLOC):
            empreinte.update(bloc)
    lignes = 0
    ouvrir = gzip.open if str(fichier).endswith(".gz") else open
    with ouvrir(fichier, "rb") as f:
        while bloc := f.read(BLOC):
            lignes += bloc.count(b"\n")
    if lignes == 0:
        raise OSError(f"{fichier} est vide")
    return empreinte.hexdigest(), lignes


def lister(config, annees):
    """(nom, url, chemin HDFS) de chaque fichier attendu."""
    source, brut = config["source_ghcn"], f"{config['racine_hdfs']}/brut/ghcn_daily"
    fichiers = [(n, f"{source}/{n}", f"{brut}/metadonnees/{n}") for n in config["metadonnees"]]
    for a in annees:
        n = f"{a}.csv.gz"
        fichiers.append((n, f"{source}/by_year/{n}", f"{brut}/annees/{n}"))
    return fichiers


def chemin_manifeste(config, nom):
    return f"{config['racine_hdfs']}/brut/manifestes/{nom}.json"


def etat(hdfs, config, nom, chemin):
    """Manifeste si le fichier est présent et complet dans HDFS, sinon None."""
    contenu = hdfs.lire(chemin_manifeste(config, nom))
    if contenu is None:
        return None
    manifeste = json.loads(contenu)
    return manifeste if hdfs.taille(chemin) == manifeste["octets"] else None


def charger(hdfs, config, nom, url, chemin, dossier):
    local = dossier / nom
    debut = time.time()
    version = telecharger(url, local)
    try:
        sha256, lignes = controler(local)
        hdfs.deposer(local, chemin)
        manifeste = {
            "fichier": nom, "source": url, "version_source": version,
            "octets": local.stat().st_size, "lignes": lignes, "sha256": sha256,
            "charge_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        hdfs.ecrire(chemin_manifeste(config, nom), json.dumps(manifeste, indent=1).encode())
    finally:
        local.unlink(missing_ok=True)
    print(f"[chargé]  {nom} : {lignes:,} lignes, {manifeste['octets'] / 1e6:.0f} Mo, "
          f"{time.time() - debut:.0f} s", flush=True)


def main():
    p = argparse.ArgumentParser(description="Ingestion GHCN-Daily vers HDFS")
    p.add_argument("--annees", help="ex. 1990-2025 ou 2023,2024")
    p.add_argument("--verifier", action="store_true", help="contrôle seulement")
    p.add_argument("--actualiser", action="store_true", help="recharge même si déjà présent")
    p.add_argument("--paralleles", type=int, default=3, help="fichiers traités en même temps")
    p.add_argument("--dossier", default="/telechargements", type=Path)
    args = p.parse_args()

    config = charger_config()
    hdfs = HDFS(config["webhdfs"])
    fichiers = lister(config, lire_annees(args.annees or config["annees"]))
    args.dossier.mkdir(parents=True, exist_ok=True)

    def traiter(fichier):
        nom, url, chemin = fichier
        try:
            deja = None if args.actualiser and not args.verifier else etat(hdfs, config, nom, chemin)
            if deja:
                print(f"[présent] {nom} : {deja['lignes']:,} lignes", flush=True)
            elif args.verifier:
                raise FileNotFoundError("absent ou incomplet dans HDFS")
            else:
                charger(hdfs, config, nom, url, chemin, args.dossier)
            return True
        except Exception as e:  # un fichier en échec ne bloque pas les suivants
            print(f"[ÉCHEC]   {nom} : {e}", flush=True)
            return False

    with ThreadPoolExecutor(args.paralleles) as executeur:
        reussites = list(executeur.map(traiter, fichiers))
    presents = sum(reussites)
    manquants = [f[0] for f, ok in zip(fichiers, reussites) if not ok]
    print(f"\n{presents}/{len(fichiers)} fichiers présents dans HDFS")
    if manquants:
        print("Manquants :", ", ".join(manquants))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
