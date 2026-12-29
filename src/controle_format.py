"""Intégration : vérifie que les tables livrées par chaque lot suivent le format commun.

    python3 src/controle_format.py                 toutes les tables, dans /climat/tables
    python3 src/controle_format.py releves seuils  seulement celles-ci
    python3 src/controle_format.py --strict        une table absente compte comme une erreur

Chaque lot dépose sa table en Parquet dans hdfs:///climat/tables/<nom>.
"""
import argparse
import json
import sys

from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from commun import RACINE, charger_config
from session import ouvrir


def controler(df, regle):
    erreurs = []
    attendues, trouvees = regle["colonnes"], dict(df.dtypes)
    for colonne, type_ in attendues.items():
        if colonne not in trouvees:
            erreurs.append(f"colonne absente : {colonne}")
        elif trouvees[colonne] != type_:
            erreurs.append(f"{colonne} : type {trouvees[colonne]}, attendu {type_}")
    if en_trop := sorted(set(trouvees) - set(attendues)):
        erreurs.append(f"colonnes en trop : {', '.join(en_trop)}")
    cle = regle["cle"]
    if all(c in trouvees for c in cle):
        nul = F.lit(False)
        for c in cle:
            nul = nul | F.col(c).isNull()
        total, nuls = df.agg(F.count("*"), F.sum(nul.cast("long"))).first()
        if total == 0:
            erreurs.append("table vide")
        if nuls:
            erreurs.append(f"{nuls} ligne(s) avec une clé vide")
        doublons = df.groupBy(*cle).count().where("count > 1").count()
        if doublons:
            erreurs.append(f"{doublons} clé(s) en double sur ({', '.join(cle)})")
    return erreurs


def main():
    regles = json.loads((RACINE / "config" / "format_tables.json").read_text(encoding="utf-8"))
    p = argparse.ArgumentParser(description="Contrôle du format commun des tables")
    p.add_argument("tables", nargs="*", metavar="table", help=", ".join(regles))
    p.add_argument("--strict", action="store_true")
    p.add_argument("--dossier", help="dossier HDFS des tables")
    args = p.parse_args()
    if inconnues := set(args.tables) - set(regles):
        p.error(f"tables inconnues : {', '.join(sorted(inconnues))}")
    dossier = args.dossier or f"{charger_config()['racine_hdfs']}/tables"

    spark = ouvrir("controle-format")
    echec = False
    try:
        stations = None
        for nom in args.tables or regles:
            try:
                df = spark.read.parquet(f"{dossier}/{nom}")
            except AnalysisException as e:
                if "PATH_NOT_FOUND" not in str(e):
                    raise
                print(f"[ABSENTE] {nom}")
                echec |= args.strict
                continue
            erreurs = controler(df, regles[nom])
            if nom == "stations":
                stations = df
            elif stations is not None and "station_id" in df.columns and "station_id" in stations.columns:
                orphelines = df.select("station_id").distinct().join(stations, "station_id", "left_anti").count()
                if orphelines:
                    erreurs.append(f"{orphelines} station(s) inconnue(s) de la table stations")
            print(f"[{'ERREUR' if erreurs else 'OK'}] {nom}")
            for e in erreurs:
                print(f"    - {e}")
            echec |= bool(erreurs)
    finally:
        spark.stop()
    return int(echec)


if __name__ == "__main__":
    sys.exit(main())
