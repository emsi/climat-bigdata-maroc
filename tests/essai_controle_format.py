"""Essai du contrôle de format sur de petites tables fictives, dans un dossier HDFS à part.

    docker compose exec spark python3 tests/essai_controle_format.py
"""
import contextlib
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import controle_format  # noqa: E402
from session import ouvrir  # noqa: E402

DOSSIER = "/climat/essai_format"
spark = ouvrir("essai-format")


def ecrire(nom, sql):
    spark.sql(sql).write.mode("overwrite").parquet(f"{DOSSIER}/{nom}")


ecrire("stations", "SELECT 'S1' station_id, 'Essai' nom, 'MA' pays, 'Nord' region, "
                   "35.0D latitude, -5.0D longitude, 10.0D altitude_m")
ecrire("seuils", "SELECT 'S1' station_id, 7 mois, 38.5D tmax_p95")
ecrire("records", "SELECT 'S9' station_id, 'chaleur' type_record, 45.0D valeur, DATE'2023-08-11' date")
ecrire("previsions", "SELECT 'S1' station_id, '2024-01-01' date_prevue, 20.0D tmax_prevue, 'lin' modele "
                     "FROM range(2)")

sortie = io.StringIO()
sys.argv = ["controle_format.py", "--dossier", DOSSIER]
with contextlib.redirect_stdout(sortie):
    code = controle_format.main()
texte = sortie.getvalue()
print(texte)
attendus = ["[OK] stations", "[OK] seuils", "[ERREUR] records", "1 station(s) inconnue(s)",
            "[ERREUR] previsions", "date_prevue : type string, attendu date",
            "1 clé(s) en double", "[ABSENTE] releves"]
manque = [a for a in attendus if a not in texte]
print("ÉCHEC, absent de la sortie : " + str(manque) if manque or code != 1 else "ESSAI REUSSI")
sys.exit(bool(manque) or code != 1)
