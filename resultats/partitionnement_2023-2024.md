# Comparatif de partitionnement, 2 année(s) : 2023-2024

Médiane de 5 essai(s). Gain : temps de la référence divisé par le temps mesuré (référence : CSV pour le jeu complet, Parquet par année pour l'échantillon).

Le CSV de référence est le fichier NOAA d'origine, compressé en gzip : son volume lu est donc un volume compressé.

Région testée : Nord du Maroc (Tanger, Tétouan).

## Stockage

| Organisation | Mo | Fichiers |
|---|---:|---:|
| CSV sans partition (référence) | 356 | 2 |
| Parquet par année | 278 | 2 |
| Parquet par année + regroupé par station | 202 | 16 |
| Échantillon : Parquet par année (témoin) | 1 | 2 |
| Échantillon : Parquet par station | 2 | 200 |

## Une station sur 2 an(s)

| Organisation | Temps médian (s) | min-max (s) | Lu (Mo) | Fichiers lus | Gain | Même réponse |
|---|---:|---:|---:|---:|---:|---|
| CSV sans partition (référence) | 86.04 | 73.19-407.66 | 355.73 | 2 | x1.0 | oui |
| Parquet par année | 29.56 | 14.92-35.04 | 223.52 | 2 | x2.9 | oui |
| Parquet par année + regroupé par station | 2.37 | 1.51-4.62 | 0.29 | 2 | x36.3 | oui |
| Échantillon : Parquet par année (témoin) | 1.19 | 0.64-3.53 | 0.6 | 2 | x1.0 | oui |
| Échantillon : Parquet par station | 1.04 | 0.63-3.71 | 0.01 | 1 | x1.1 | oui |

## Toutes les stations sur un mois (07/2024)

| Organisation | Temps médian (s) | min-max (s) | Lu (Mo) | Fichiers lus | Gain | Même réponse |
|---|---:|---:|---:|---:|---:|---|
| CSV sans partition (référence) | 126.25 | 89.55-582.83 | 355.73 | 2 | x1.0 | oui |
| Parquet par année | 27.33 | 17.43-37.19 | 120.31 | 1 | x4.6 | oui |
| Parquet par année + regroupé par station | 8.0 | 5.8-27.17 | 89.54 | 8 | x15.8 | oui |
| Échantillon : Parquet par année (témoin) | 0.71 | 0.32-6.76 | 0.3 | 1 | x1.0 | oui |
| Échantillon : Parquet par station | 6.13 | 4.58-11.09 | 1.07 | 200 | x0.1 | oui |

## Une région sur une saison (été 2024)

| Organisation | Temps médian (s) | min-max (s) | Lu (Mo) | Fichiers lus | Gain | Même réponse |
|---|---:|---:|---:|---:|---:|---|
| CSV sans partition (référence) | 82.03 | 75.36-414.18 | 355.73 | 2 | x1.0 | oui |
| Parquet par année | 11.62 | 10.45-44.54 | 111.59 | 1 | x7.1 | oui |
| Parquet par année + regroupé par station | 0.84 | 0.5-5.35 | 0.34 | 2 | x98.0 | oui |
| Échantillon : Parquet par année (témoin) | 1.01 | 0.42-3.22 | 0.31 | 1 | x1.0 | oui |
| Échantillon : Parquet par station | 0.81 | 0.37-3.62 | 0.02 | 2 | x1.3 | oui |
