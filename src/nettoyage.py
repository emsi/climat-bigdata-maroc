"""Nettoyage GHCN-Daily : produit les tables releves et stations + rapport qualite."""
from pyspark.sql import SparkSession, functions as F

VARIABLES = {"TMAX": "tmax", "TMIN": "tmin", "PRCP": "prcp",
             "AWND": "vent_moyen", "WSFG": "rafale"}

spark = SparkSession.builder.appName("nettoyage").getOrCreate()

schema = ("station_id string, date string, element string, valeur int, "
          "mflag string, qflag string, sflag string, obs_time string")
brut = (spark.read.csv("data/raw/*.csv", schema=schema)
        .filter(F.col("station_id").startswith("MO"))
        .filter(F.col("element").isin(*VARIABLES)))
lues = brut.count()

present = brut.filter(F.col("valeur").isNotNull() & (F.col("valeur") != -9999))
n_present = present.count()
valide = present.filter(F.col("qflag").isNull())
n_valide = valide.count()
unique = valide.dropDuplicates(["station_id", "date", "element"])
n_unique = unique.count()

# une ligne par station et par date, unites converties (dixiemes -> unites)
large = (unique.groupBy("station_id", "date")
         .pivot("element", list(VARIABLES))
         .agg(F.first("valeur")))
large = large.select(
    "station_id",
    F.to_date("date", "yyyyMMdd").alias("date"),
    *[(F.col(code) / 10).alias(nom) for code, nom in VARIABLES.items()])

# TMIN > TMAX : on ne sait pas laquelle est fausse, on vide les deux
incoherent = F.coalesce(F.col("tmin") > F.col("tmax"), F.lit(False))
n_incoherent = large.filter(incoherent).count()
releves = (large
           .withColumn("_x", incoherent)
           .withColumn("tmax", F.when(~F.col("_x"), F.col("tmax")))
           .withColumn("tmin", F.when(~F.col("_x"), F.col("tmin")))
           .drop("_x"))

releves.write.mode("overwrite").parquet("data/clean/releves")

# table stations (fichier a largeur fixe)
ids = releves.select("station_id").distinct()
txt = spark.read.text("data/raw/ghcnd-stations.txt")
champ = lambda debut, taille: F.trim(F.substring("value", debut, taille))
stations = txt.select(
    champ(1, 11).alias("station_id"),
    champ(42, 30).alias("nom"),
    F.lit("Maroc").alias("pays"),
    F.lit(None).cast("string").alias("region"),   # a completer : absent du fichier NOAA
    champ(13, 8).cast("double").alias("latitude"),
    champ(22, 9).cast("double").alias("longitude"),
    champ(32, 6).cast("double").alias("altitude_m"),
).join(ids, "station_id")
stations.write.mode("overwrite").parquet("data/clean/stations")

rapport = [
    ("lignes lues (5 variables)", lues),
    ("rejet : valeur manquante", lues - n_present),
    ("rejet : QFLAG non vide", n_present - n_valide),
    ("rejet : doublon", n_valide - n_unique),
    ("jours avec TMIN > TMAX (tmin et tmax vides)", n_incoherent),
]
with open("data/clean/rapport_qualite.csv", "w", encoding="utf-8") as f:
    f.write("motif,nombre\n")
    for motif, n in rapport:
        f.write(f"{motif},{n}\n")
        print(f"{motif} : {n}")

# couverture par station : utile pour choisir les stations
releves.groupBy("station_id").agg(
    F.count("*").alias("jours"), F.count("tmax").alias("jours_tmax"),
    F.min("date").alias("debut"), F.max("date").alias("fin")
).join(stations.select("station_id", "nom"), "station_id") \
 .orderBy(F.desc("jours_tmax")).show(30, False)
spark.stop()
