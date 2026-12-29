"""Configuration et accès HDFS (API WebHDFS) partagés par les scripts du lot plateforme."""
import http.client
import json
import os
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit

RACINE = Path(__file__).resolve().parent.parent


def charger_config():
    return json.loads((RACINE / "config" / "projet.json").read_text(encoding="utf-8"))


def lire_annees(texte):
    """'1990,2024-2025' -> [1990, 2024, 2025]"""
    annees = set()
    for morceau in str(texte).split(","):
        debut, _, fin = morceau.strip().partition("-")
        debut, fin = int(debut), int(fin or debut)
        if fin < debut:
            raise ValueError(f"Intervalle d'années inversé : {morceau}")
        annees.update(range(debut, fin + 1))
    return sorted(annees)


class ErreurHDFS(RuntimeError):
    pass


class HDFS:
    def __init__(self, url, utilisateur="root"):
        self.url = url.rstrip("/")
        self.utilisateur = utilisateur

    @staticmethod
    def _requete(methode, url, corps=None, entetes=None):
        u = urlsplit(url)
        connexion = http.client.HTTPConnection(u.hostname, u.port, timeout=300)
        try:
            connexion.request(methode, f"{u.path}?{u.query}", body=corps, headers=entetes or {})
            reponse = connexion.getresponse()
            return reponse.status, reponse.getheader("Location"), reponse.read()
        finally:
            connexion.close()

    def _op(self, methode, chemin, op, **parametres):
        q = urlencode({"op": op, "user.name": self.utilisateur, **parametres})
        return self._requete(methode, f"{self.url}/webhdfs/v1{quote(chemin)}?{q}")

    @staticmethod
    def _verifier(statut, corps, action, attendus=(200, 201)):
        if statut not in attendus:
            raise ErreurHDFS(f"{action} : HTTP {statut} {corps[:300]!r}")

    def taille(self, chemin):
        """Taille en octets, ou None si le fichier n'existe pas."""
        statut, _, corps = self._op("GET", chemin, "GETFILESTATUS")
        if statut == 404:
            return None
        self._verifier(statut, corps, f"lecture de l'état de {chemin}")
        return json.loads(corps)["FileStatus"]["length"]

    def lire(self, chemin):
        statut, adresse, corps = self._op("GET", chemin, "OPEN")
        if statut == 404:
            return None
        if statut == 307:
            statut, _, corps = self._requete("GET", adresse)
        self._verifier(statut, corps, f"lecture de {chemin}")
        return corps

    def _creer(self, chemin, corps, longueur):
        statut, adresse, reponse = self._op("PUT", chemin, "CREATE", overwrite="true")
        self._verifier(statut, reponse, f"création de {chemin}", (307,))
        statut, _, reponse = self._requete("PUT", adresse, corps, {"Content-Length": str(longueur)})
        self._verifier(statut, reponse, f"écriture de {chemin}", (201,))

    def ecrire(self, chemin, octets):
        self._creer(chemin, octets, len(octets))

    def deposer(self, fichier_local, chemin):
        """Écrit sous un nom provisoire, contrôle la taille, puis renomme.

        Un traitement interrompu ne laisse donc jamais de fichier partiel
        sous le nom définitif."""
        provisoire = f"{chemin}.en_cours"
        longueur = os.path.getsize(fichier_local)
        with open(fichier_local, "rb") as f:
            self._creer(provisoire, f, longueur)
        if self.taille(provisoire) != longueur:
            raise ErreurHDFS(f"{chemin} : taille différente après copie")
        self._op("DELETE", chemin, "DELETE")
        statut, _, corps = self._op("PUT", provisoire, "RENAME", destination=chemin)
        self._verifier(statut, corps, f"renommage vers {chemin}")
        if not json.loads(corps)["boolean"]:
            raise ErreurHDFS(f"Renommage refusé vers {chemin}")
