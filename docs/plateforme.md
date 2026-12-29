# Plateforme : installation et utilisation

Lot de Rania Oulmidi :
environnement Docker, ingestion vers HDFS, banc de partitionnement, contrôle d'intégration.

**Membres de l'équipe : commencer par [demarrage_equipe.md](demarrage_equipe.md).**

## Démarrage

Prérequis : Docker Desktop, Git, environ 15 Go de disque libre (30 Go pour 1990-2025).

```
docker compose up -d
docker compose exec spark python3 src/ingestion.py --annees 2023-2024
docker compose exec spark python3 src/ingestion.py --annees 2023-2024 --verifier
```

Sans `--annees`, l'ingestion charge les 36 années 1990-2025 (environ 6 Go).
La commande peut être interrompue et relancée : rien n'est chargé deux fois.

| Service | Adresse depuis Windows | Adresse depuis les conteneurs |
|---|---|---|
| HDFS, interface web | http://localhost:29870 | `hdfs://namenode:9000` |
| Spark, pendant un traitement | http://localhost:24040 | |
| Kafka (`--profile streaming`) | `localhost:9092` | `kafka:9092` |
| Metastore Hive (`--profile hive`) | | `thrift://hive-metastore:9083` |

Mémoire : le socle tient sur un poste de 8 Go. Sur un poste plus puissant, créer un fichier `.env` :

```
SPARK_COEURS=8
SPARK_MEMOIRE=8g
```

Metastore Hive : après le premier démarrage réussi, ajouter `HIVE_REPRISE=true` dans `.env`,
sinon le conteneur essaie de recréer un schéma qui existe déjà.

`docker compose stop` arrête tout en gardant les données.
`docker compose down -v` **efface les données HDFS**.

## Organisation dans HDFS

| Dossier | Contenu | Responsable |
|---|---|---|
| `/climat/brut/ghcn_daily/annees` | `AAAA.csv.gz`, fichiers NOAA d'origine | Rania |
| `/climat/brut/ghcn_daily/metadonnees` | liste et inventaire des stations | Rania |
| `/climat/brut/manifestes` | source, taille, lignes et empreinte de chaque fichier | Rania |
| `/climat/banc` | copies du banc de partitionnement, supprimables | Rania |
| `/climat/tables/<nom>` | tables communes en Parquet | chaque lot |

Les fichiers annuels n'ont pas d'en-tête. Colonnes : station, date (AAAAMMJJ), variable,
valeur (unité brute), MFLAG, QFLAG, SFLAG, heure.

## Intégration

Le format commun est décrit dans [config/format_tables.json](../config/format_tables.json).
Chaque lot dépose sa table dans `/climat/tables/<nom>`, puis la contrôle :

```
docker compose exec spark python3 src/controle_format.py releves
docker compose exec spark python3 src/controle_format.py --strict
```

Le contrôle porte sur les colonnes, les types, les clés vides ou en double et les stations inconnues.

## Comparatif de partitionnement

```
docker compose exec spark python3 src/partitionnement.py tout --annees 2023-2024
```

Le rapport est écrit dans `resultats/`. Les réglages (station, mois, région, nombre de
groupes, essais) sont dans [config/projet.json](../config/projet.json).

## Tests

```
python -m unittest discover -s tests
docker compose exec spark python3 tests/essai_controle_format.py
docker compose --profile hive up -d --wait
docker compose exec spark python3 tests/essai_hive.py
```

## Source

NOAA, Global Historical Climatology Network - Daily (GHCN-Daily), version 3,
https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily
