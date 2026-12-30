"""Comparatif des organisations de stockage (cahier des charges, partie 5).

    python3 src/partitionnement.py preparer --annees 2023-2024
    python3 src/partitionnement.py mesurer  --annees 2023-2024 [--essais 5]

Pour chaque organisation et chaque requête type : temps médian, volume lu et
nombre de fichiers ouverts. Les résultats des requêtes sont
aussi comparés entre organisations : un gain obtenu sur une réponse fausse
serait refusé.
"""
import argparse
import csv
import json
import statistics
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import functions as F

from commun import RACINE, charger_config, lire_annees
from session import ouvrir

# nom -> (libellé, jeu de données)
ORGANISATIONS = {
    "csv": ("CSV sans partition (référence)", "complet"),
    "parquet_annee": ("Parquet par année", "complet"),
    "parquet_annee_groupes": ("Parquet par année + regroupé par station", "complet"),
    "ech_annee": ("Échantillon : Parquet par année (témoin)", "échantillon"),
    "ech_station": ("Échantillon : Parquet par station", "échantillon"),
}
SCHEMA_BRUT = ("station_id string, date_brute string, variable string, valeur int, "
               "mflag string, qflag string, sflag string, heure string")


def lire_csv(spark, config, annees):
    base = f"{config['racine_hdfs']}/brut/ghcn_daily/annees"
    return (
        spark.read.schema(SCHEMA_BRUT).csv([f"{base}/{a}.csv.gz" for a in annees])
        .withColumn("date", F.to_date("date_brute", "yyyyMMdd"))
        .withColumn("annee", F.substring("date_brute", 1, 4).cast("int"))
        .drop("date_brute")
    )


def vider(spark, chemin):
    """Supprime un dossier du banc d'essai (jamais ailleurs)."""
    assert "/banc/" in chemin
    p = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(chemin)
    p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(p, True)


def table(nom):
    return f"banc_{nom}"


def preparer(spark, config, annees):
    p = config["partitionnement"]

    def chemin(nom):
        return f"{config['hdfs']}{config['racine_hdfs']}/banc/{nom}"

    def ecrire(nom, df, partition):
        debut = time.time()
        spark.sql(f"DROP TABLE IF EXISTS {table(nom)}")
        (df.write.mode("overwrite").format("parquet").option("path", chemin(nom))
         .partitionBy(partition).saveAsTable(table(nom)))
        print(f"[écrit] {nom} : {time.time() - debut:.0f} s", flush=True)

    # Un fichier source = une année = un dossier : écrire chaque dossier directement
    # évite le tri de toutes les lignes que partitionBy imposerait.
    nom = "parquet_annee"
    spark.sql(f"DROP TABLE IF EXISTS {table(nom)}")
    hadoop = spark.sparkContext._jvm.org.apache.hadoop.fs
    fs = hadoop.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    racine = hadoop.Path(chemin(nom))
    if fs.exists(racine):  # ne garder que les années demandées
        for etat in fs.listStatus(racine):
            if etat.getPath().getName() not in {f"annee={a}" for a in annees}:
                vider(spark, etat.getPath().toString())

    def convertir(annee):
        # Spark n'écrit _SUCCESS qu'à la fin : une année complète n'est pas refaite.
        if fs.exists(hadoop.Path(f"{chemin(nom)}/annee={annee}/_SUCCESS")):
            print(f"[présent] {nom} {annee}", flush=True)
            return
        debut = time.time()
        (lire_csv(spark, config, [annee]).drop("annee")
         .write.mode("overwrite").parquet(f"{chemin(nom)}/annee={annee}"))
        print(f"[écrit] {nom} {annee} : {time.time() - debut:.0f} s", flush=True)

    with ThreadPoolExecutor(spark.sparkContext.defaultParallelism) as executeur:
        list(executeur.map(convertir, annees))
    colonnes = ", ".join(f"{c} {t}" for c, t in lire_csv(spark, config, annees[:1]).dtypes)
    spark.sql(f"CREATE TABLE {table(nom)} ({colonnes}) USING parquet "
              f"PARTITIONED BY (annee) LOCATION '{chemin(nom)}'")
    spark.sql(f"MSCK REPAIR TABLE {table(nom)}")
    complet = spark.table(table(nom))

    # Même fonction de hachage que bucketBy : un seul fichier par groupe et par année.
    # Année par année, pour que les tris tiennent dans la mémoire d'un poste de 8 Go.
    nom, n = "parquet_annee_groupes", p["nb_groupes"]
    spark.sql(f"DROP TABLE IF EXISTS {table(nom)}")
    vider(spark, chemin(nom))
    for annee in annees:
        debut = time.time()
        (complet.where(F.col("annee") == annee).repartition(n, "station_id")
         .write.mode("append").format("parquet").option("path", chemin(nom))
         .partitionBy("annee").bucketBy(n, "station_id").sortBy("station_id")
         .saveAsTable(table(nom)))
        print(f"[écrit] {nom} {annee} : {time.time() - debut:.0f} s", flush=True)

    stations = complet.select("station_id").distinct().cache()
    marocaines = [r[0] for r in stations.where("station_id LIKE 'MO%'").collect()]
    autres = [r[0] for r in stations.where("station_id NOT LIKE 'MO%'")
              .orderBy(F.xxhash64("station_id"), "station_id")
              .limit(max(0, p["echantillon_stations"] - len(marocaines))).collect()]
    stations.unpersist()
    echantillon = complet.where(F.col("station_id").isin(marocaines + autres))
    ecrire("ech_annee", echantillon.repartition("annee"), "annee")
    ecrire("ech_station", echantillon.repartition("station_id"), "station_id")


def requetes(config, annees):
    """Trois requêtes types. Chaque fonction reçoit une table et renvoie un DataFrame."""
    p = config["partitionnement"]
    fin = max(annees)
    tmax = "variable = 'TMAX' AND (qflag IS NULL OR qflag = '')"
    moyenne = F.round(F.avg("valeur") / 10, 3).alias("tmax_moy")
    n = F.count("*").alias("n")

    def station(df):
        return (df.where(tmax).where(F.col("station_id") == p["station"])
                .where(F.col("annee") > fin - p["annees_station"])
                .groupBy("annee").agg(moyenne, n))

    def mois(df):
        return (df.where(tmax).where((F.col("annee") == fin) & (F.month("date") == p["mois"]))
                .groupBy("station_id").agg(moyenne, n)
                .agg(F.count("*").alias("stations"), F.sum("n").alias("n"),
                     F.round(F.sum("tmax_moy"), 1).alias("somme")))

    def region(df):
        return (df.where(tmax).where(F.col("station_id").isin(p["region_stations"]))
                .where((F.col("annee") == fin) & F.month("date").isin(p["saison_mois"]))
                .groupBy("station_id").agg(moyenne, n))

    return {
        f"Une station sur {min(p['annees_station'], len(annees))} an(s)": station,
        f"Toutes les stations sur un mois ({p['mois']:02d}/{fin})": mois,
        f"Une région sur une saison (été {fin})": region,
    }


class Metriques:
    """Volume lu par un groupe de jobs, via l'API REST de Spark."""

    def __init__(self, spark):
        self.sc = spark.sparkContext
        port = self.sc.uiWebUrl.rsplit(":", 1)[1]
        self.base = f"http://localhost:{port}/api/v1/applications/{self.sc.applicationId}"

    def _get(self, chemin):
        with urllib.request.urlopen(self.base + chemin, timeout=30) as r:
            return json.load(r)

    def lire(self, groupe):
        self.sc._jsc.sc().listenerBus().waitUntilEmpty()
        jobs = [j for j in self._get("/jobs") if j.get("jobGroup") == groupe]
        etapes = {e for j in jobs for e in j["stageIds"]}
        octets = sum(s["inputBytes"] for s in self._get("/stages") if s["stageId"] in etapes)
        return octets


def compter_fichiers(df):
    """Fichiers réellement ouverts, d'après le plan de lecture.

    La métrique "number of files read" de Spark ne tient pas compte des groupes
    (buckets) écartés : on compte donc les fichiers affectés aux tâches."""
    def lectures(noeud):
        enfants = noeud.children()
        if enfants.size() == 0:
            yield noeud
        for i in range(enfants.size()):
            yield from lectures(enfants.apply(i))

    fichiers = set()
    for lecture in lectures(df._jdf.queryExecution().sparkPlan()):
        partitions = lecture.inputRDDs().head().filePartitions()
        for i in range(partitions.size()):
            fichiers.update(f.filePath().toString() for f in partitions.apply(i).files())
    return len(fichiers)


def mesurer(spark, config, annees, essais):
    hadoop = spark.sparkContext._jvm.org.apache.hadoop.fs
    fs = hadoop.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    metriques = Metriques(spark)
    tables = {n: lire_csv(spark, config, annees) if n == "csv" else spark.table(table(n))
              for n in ORGANISATIONS}
    for nom, df in tables.items():
        if nom != "csv":
            trouvees = {r[0] for r in df.select("annee").distinct().collect()}
            if trouvees != set(annees):
                sys.exit(f"{nom} contient {sorted(trouvees)} : relancer 'preparer' avec les mêmes années")

    mesures, reponses, echecs = {}, {}, 0
    for essai in range(essais + 1):  # l'essai 0 chauffe la JVM, il n'est pas compté
        for q, requete in requetes(config, annees).items():
            for nom, df in tables.items():
                if essai == 0 and nom == "csv":
                    continue
                groupe = f"{nom}|{q}|{essai}"
                spark.sparkContext.setJobGroup(groupe, groupe)
                debut = time.perf_counter()
                resultat = requete(df)
                lignes = sorted(map(tuple, resultat.collect()))
                duree = time.perf_counter() - debut
                if essai:
                    mesures.setdefault((q, nom), []).append(
                        (duree, metriques.lire(groupe), compter_fichiers(resultat)))
                    reponses[(q, nom)] = lignes
        print(f"[essai {essai}/{essais}] terminé", flush=True)

    lignes = []
    for q in requetes(config, annees):
        for nom, (libelle, jeu) in ORGANISATIONS.items():
            temoin = "csv" if jeu == "complet" else "ech_annee"
            if not reponses[(q, nom)]:
                accord = "VIDE"
            else:
                accord = "oui" if reponses[(q, nom)] == reponses[(q, temoin)] else "NON"
            echecs += accord != "oui"
            m, t = mesures[(q, nom)], mesures[(q, temoin)]
            temps, temps_t = (statistics.median(x[0] for x in v) for v in (m, t))
            lignes.append({
                "requete": q, "organisation": libelle, "essais": len(m),
                "temps_median_s": round(temps, 2),
                "temps_min_s": round(min(x[0] for x in m), 2),
                "temps_max_s": round(max(x[0] for x in m), 2),
                "volume_lu_mo": round(m[0][1] / 1e6, 2),
                "fichiers_lus": m[0][2],
                "gain_temps": round(temps_t / temps, 1),
                "reponse_identique": accord,
            })

    stockage = []
    for nom, (libelle, _) in ORGANISATIONS.items():
        if nom == "csv":
            etats = [fs.getFileStatus(hadoop.Path(
                f"{config['racine_hdfs']}/brut/ghcn_daily/annees/{a}.csv.gz")) for a in annees]
            taille, nb = sum(e.getLen() for e in etats), len(etats)
        else:
            taille = nb = 0
            fichiers = fs.listFiles(hadoop.Path(f"{config['racine_hdfs']}/banc/{nom}"), True)
            while fichiers.hasNext():
                etat = fichiers.next()
                if not etat.getPath().getName().startswith("_"):  # sans les marqueurs _SUCCESS
                    taille, nb = taille + etat.getLen(), nb + 1
        stockage.append((libelle, round(taille / 1e6), nb))
    ecrire_resultats(config, annees, lignes, stockage, essais)
    return echecs


def ecrire_resultats(config, annees, lignes, stockage, essais):
    dossier = RACINE / "resultats"
    dossier.mkdir(exist_ok=True)
    nom = f"partitionnement_{min(annees)}-{max(annees)}"
    with open(dossier / f"{nom}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, lignes[0])
        w.writeheader()
        w.writerows(lignes)
    md = [f"# Comparatif de partitionnement, {len(annees)} année(s) : {min(annees)}-{max(annees)}", "",
          f"Médiane de {essais} essai(s). Gain : temps de la référence divisé par le temps mesuré "
          "(référence : CSV pour le jeu complet, Parquet par année pour l'échantillon).", "",
          "Le CSV de référence est le fichier NOAA d'origine, compressé en gzip : "
          "son volume lu est donc un volume compressé.", "",
          f"Région testée : {config['partitionnement']['region_nom']}.", "",
          "## Stockage", "", "| Organisation | Mo | Fichiers |", "|---|---:|---:|"]
    md += [f"| {a} | {b} | {c} |" for a, b, c in stockage]
    for q in dict.fromkeys(l["requete"] for l in lignes):
        md += ["", f"## {q}", "",
               "| Organisation | Temps médian (s) | min-max (s) | Lu (Mo) | Fichiers lus | Gain | Même réponse |",
               "|---|---:|---:|---:|---:|---:|---|"]
        md += [f"| {l['organisation']} | {l['temps_median_s']} | {l['temps_min_s']}-{l['temps_max_s']} "
               f"| {l['volume_lu_mo']} | {l['fichiers_lus']} | x{l['gain_temps']} | {l['reponse_identique']} |"
               for l in lignes if l["requete"] == q]
    texte = "\n".join(md) + "\n"
    (dossier / f"{nom}.md").write_text(texte, encoding="utf-8")
    print("\n" + texte)


def main():
    p = argparse.ArgumentParser(description="Banc d'essai du partitionnement")
    p.add_argument("action", choices=["preparer", "mesurer", "tout"])
    p.add_argument("--annees")
    p.add_argument("--essais", type=int)
    args = p.parse_args()
    config = charger_config()
    annees = lire_annees(args.annees or config["annees"])
    # Le bucketing de Spark n'existe que pour les tables cataloguées.
    spark = ouvrir("banc-partitionnement", catalogue="local")
    try:
        if args.action in ("preparer", "tout"):
            preparer(spark, config, annees)
        if args.action in ("mesurer", "tout"):
            essais = args.essais or config["partitionnement"]["essais"]
            if mesurer(spark, config, annees, essais):
                print("ATTENTION : des réponses sont vides ou diffèrent (voir la dernière colonne)")
                return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
