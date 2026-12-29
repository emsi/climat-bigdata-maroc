"""Tests de l'ingestion avec un faux serveur NOAA local (aucun accès Internet)."""
import gzip
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from commun import lire_annees  # noqa: E402
from ingestion import controler, telecharger  # noqa: E402

DONNEES = bytes(range(256)) * 4000


class FauxServeur(BaseHTTPRequestHandler):
    version = '"v1"'
    couper = 0
    plages = []

    def do_GET(self):
        if self.path == "/absent":
            self.send_error(404)
            return
        if self.path == "/panne":
            self.send_error(503)
            return
        plage = self.headers.get("Range")
        FauxServeur.plages.append(plage)
        debut = 0
        if plage and self.headers.get("If-Range") == self.version:
            debut = int(plage[6:-1])
        corps = DONNEES[debut:]
        self.send_response(206 if debut else 200)
        self.send_header("ETag", self.version)
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        if FauxServeur.couper:
            FauxServeur.couper -= 1
            corps = corps[: len(corps) // 2]
        self.wfile.write(corps)

    def log_message(self, *_):
        pass


class TestTelechargement(unittest.TestCase):
    def setUp(self):
        FauxServeur.version, FauxServeur.couper, FauxServeur.plages = '"v1"', 0, []
        self.serveur = ThreadingHTTPServer(("127.0.0.1", 0), FauxServeur)
        threading.Thread(target=self.serveur.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.serveur.server_port}"
        self.temp = tempfile.TemporaryDirectory()
        self.cible = Path(self.temp.name) / "f.bin"

    def tearDown(self):
        self.serveur.shutdown()
        self.serveur.server_close()
        self.temp.cleanup()

    def test_reprise_apres_coupure(self):
        FauxServeur.couper = 2
        telecharger(self.url + "/f", self.cible, attente=0)
        self.assertEqual(self.cible.read_bytes(), DONNEES)
        self.assertEqual(FauxServeur.plages[1], f"bytes={len(DONNEES) // 2}-")

    def test_connexion_instable_finit_quand_meme(self):
        FauxServeur.couper = 8
        telecharger(self.url + "/f", self.cible, essais=3, attente=0)
        self.assertEqual(self.cible.read_bytes(), DONNEES)

    def test_version_changee_repart_de_zero(self):
        Path(f"{self.cible}.part").write_bytes(b"ancien contenu")
        Path(f"{self.cible}.version").write_text('"v0"')
        telecharger(self.url + "/f", self.cible, attente=0)
        self.assertEqual(self.cible.read_bytes(), DONNEES)

    def test_404_echoue_sans_insister(self):
        with self.assertRaises(OSError):
            telecharger(self.url + "/absent", self.cible, attente=0)
        self.assertFalse(self.cible.exists())

    def test_abandon_apres_tous_les_essais(self):
        with self.assertRaises(OSError):
            telecharger(self.url + "/panne", self.cible, essais=2, attente=0)
        self.assertFalse(self.cible.exists())


class TestControle(unittest.TestCase):
    def test_gzip_tronque_refuse(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "a.csv.gz"
            f.write_bytes(gzip.compress(b"a,b\n" * 1000))
            self.assertEqual(controler(f)[1], 1000)
            f.write_bytes(f.read_bytes()[:-10])
            with self.assertRaises((OSError, EOFError)):
                controler(f)

    def test_annees(self):
        self.assertEqual(lire_annees("1990,2024-2025"), [1990, 2024, 2025])
        self.assertEqual(len(lire_annees("1990-2025")), 36)
        with self.assertRaises(ValueError):
            lire_annees("2025-1990")


if __name__ == "__main__":
    unittest.main()
