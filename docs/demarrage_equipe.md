# Démarrer son lot

Tout le monde peut commencer avec deux années (2023 et 2024) : inutile d'attendre l'historique complet.

## Pour tous

1. Installer Docker Desktop et Git, puis récupérer le dépôt.
2. Démarrer et charger deux années (environ 400 Mo) :

```
docker compose up -d
docker compose exec spark python3 src/ingestion.py --annees 2023-2024
```

3. Créer sa branche : `git switch feature/<votre-branche>`, puis `git merge origin/main`.
4. Écrire ses scripts dans `src/`. Ouvrir Spark avec la session commune :

```python
from session import ouvrir
spark = ouvrir("mon-lot")
```

5. Déposer chaque table finie dans `/climat/tables/<nom>`, puis la contrôler :

```python
df.write.mode("overwrite").parquet("/climat/tables/seuils")
```
```
docker compose exec spark python3 src/controle_format.py seuils
```

Le script doit afficher `[OK]` avant toute demande de fusion. Les colonnes et les types
attendus sont dans [config/format_tables.json](../config/format_tables.json).

Sur un poste de 8 Go, ne lancer qu'un traitement Spark à la fois, et Hive ou Kafka
seulement quand on s'en sert.

## Aya : nettoyage, puis tableau de bord

- Lit : `/climat/brut/ghcn_daily/annees/*.csv.gz` et `/climat/brut/ghcn_daily/metadonnees/ghcnd-stations.txt`.
- Livre : `stations`, `releves`.
- **À livrer en premier** : l'échantillon commun. Tous les autres lots en dépendent.
- Les fichiers n'ont pas d'en-tête. `lire_csv` dans [src/partitionnement.py](../src/partitionnement.py)
  montre comment les lire. Une ligne contient une seule variable (TMAX, TMIN, PRCP...).
- `ghcnd-stations.txt` est à largeur fixe et ne donne pas la région des stations marocaines :
  prévoir une petite table station → région.
- Altitude inconnue : `-999.9`, à remplacer par une valeur vide.

## Maissae : analyse climatique

- Lit : `releves`, `stations`. Livre : `climat_saison`, `records`, `episodes`, `seuils`.
- **`seuils` d'abord** : Sara en a besoin.
- Hive : `docker compose --profile hive up -d --wait` (1 à 2 minutes de démarrage), puis `ouvrir("mon-lot", catalogue="hive")`.
- GHCN-Daily n'a aucun vent marocain après 1971 : les records de vent devront venir d'ISD.

## Imad : prévision

- Lit : `releves`, `stations`. Livre : `previsions`.
- Deux années suffisent pour écrire le code, pas pour les résultats : le découpage
  1990-2018 / 2019-2021 / 2022-2025 demande l'historique complet.

## Sara : streaming et alertes

- Lit : `seuils` (valeurs provisoires en attendant Maissae). Livre : `alertes`.
- Kafka : `docker compose --profile streaming up -d`. Adresse `kafka:9092` depuis les
  conteneurs, `localhost:9092` depuis Windows.
- Lire Kafka depuis Spark demande le module
  `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6` (option `--packages` de `spark-submit`).
- ISD : l'ancienne adresse NOAA redirige vers
  `https://noaa-global-hourly-pds.s3.amazonaws.com/AAAA/<station>.csv`
  (ex. `2024/60230099999.csv` pour Marrakech). **Les fichiers 2025 vérifiés s'arrêtent au
  24 août 2025** : choisir l'épisode à rejouer avant cette date.

## Stations marocaines (inventaire NOAA du 29 décembre 2026)

Température maximale annoncée au moins jusqu'en 2025 :

| Identifiant | Nom | | Identifiant | Nom |
|---|---|---|---|---|
| MO000060156 | Nouasseur | | MOM00060150 | Bassatine (Meknès) |
| MO000060195 | Midelt | | MOM00060155 | Anfa (Casablanca) |
| MO000060265 | Ouarzazate | | MOM00060220 | Essaouira |
| MOE00147752 | Tanger | | MOM00060230 | Ménara (Marrakech) |
| MOE00147755 | Oujda | | MOM00060318 | Saniat Rmel (Tétouan) |
| MOM00060135 | Salé | | | |

Ce sont des années de début et de fin : les trous restent à mesurer. Kénitra
(MOW00013017) s'arrête en 2019. Al Hoceima s'arrête en 1978.
