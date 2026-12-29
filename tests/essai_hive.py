"""Essai du metastore Hive partagé : écrit une table, la relit, puis la supprime.

    docker compose --profile hive up -d
    docker compose exec spark python3 tests/essai_hive.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from session import ouvrir  # noqa: E402

spark = ouvrir("essai-hive", catalogue="hive")
spark.sql("CREATE DATABASE IF NOT EXISTS essai_plateforme LOCATION '/climat/essai_hive'")
spark.sql("DROP TABLE IF EXISTS essai_plateforme.t")
spark.sql("SELECT 'S1' station_id, 38.5D tmax_p95").write.saveAsTable("essai_plateforme.t")
ok = spark.table("essai_plateforme.t").collect()[0].tmax_p95 == 38.5
spark.sql("DROP DATABASE essai_plateforme CASCADE")
print("ESSAI REUSSI" if ok else "ECHEC")
sys.exit(not ok)
