"""Telecharge l'echantillon : stations marocaines, 2 annees GHCN-Daily."""
import gzip, io, urllib.request
from pathlib import Path

BASE = "https://www.ncei.noaa.gov/pub/data/ghcn/daily/"
ANNEES = [2023, 2024]
RAW = Path("data/raw")
RAW.mkdir(parents=True, exist_ok=True)

urllib.request.urlretrieve(BASE + "ghcnd-stations.txt", RAW / "ghcnd-stations.txt")

for annee in ANNEES:
    print("Annee", annee, "(quelques minutes)...")
    n = 0
    tmp = RAW / f"{annee}.tmp"
    with urllib.request.urlopen(f"{BASE}by_year/{annee}.csv.gz") as rep, \
         gzip.GzipFile(fileobj=rep) as gz, \
         open(tmp, "w", encoding="utf-8", newline="") as out:
        for ligne in io.TextIOWrapper(gz, encoding="utf-8"):
            if ligne.startswith("MO"):          # code pays du Maroc
                out.write(ligne)
                n += 1
    tmp.replace(RAW / f"maroc_{annee}.csv")     # pas de fichier a moitie ecrit
    print(n, "lignes")
