# Gestion de la circulation des factures – Pipeline Big Data avec Apache Spark

Projet de module **Processus décisionnel Big Data** (Pr. BENHADDI Meriem, 2026/2027).

## Objectif

Suivre et analyser le circuit des factures fournisseurs d'une entreprise
(**réception → vérification → validation hiérarchique → paiement → archivage**) avec un pipeline
de traitement distribué Spark :

- base de données relationnelle (MySQL) des factures, acteurs, fournisseurs, statuts et paiements ;
- traitements **RDD**, **DataFrames** et **Spark SQL** : nettoyage, délais par étape, retards, goulots, KPI fournisseurs ;
- suivi **temps réel** des changements de statut (**Spark Structured Streaming**) ;
- analyse du circuit comme un **graphe d'acteurs** (degrés, PageRank), programmée **en RDD** ;
- **MLlib** : prévu après le cours MLlib (prédiction du retard de paiement).

Spécifications détaillées : [`docs/01_description_specifications.md`](docs/01_description_specifications.md) – Rapport : [`docs/RAPPORT.pdf`](docs/RAPPORT.pdf).

## Architecture

```
 data/generer_donnees.py ──► CSV ──► src/00_chargement_bd.py ──► MySQL « gestion_factures » (XAMPP)
                                      (spark.read.csv + write.jdbc)          │
                                                                              │ spark.read.jdbc
        ┌───────────────────────────────┬─────────────────────────┬──────────┴──────────────┐
        ▼                               ▼                         ▼                         ▼
 01_rdd.py (RDD)              02_dataframes.py           03_spark_sql.py          06_graphe_rdd.py
 statuts, montants,           nettoyage, délais (lag),   vues temporaires, KPI,    sommets/arêtes RDD,
 paires clé-valeur, lineage   retards, pivot, rank, UDF  goulots, write.jdbc       degrés, PageRank
        │                               │ facture_propre          │ kpi_*                  │ graphe_*
        └───────────────────────────────┴──────────► MySQL ◄──────┴────────────────────────┘
                                                        ▲
 04_streaming_serveur.py ──socket:9999──► 04_streaming_factures.py (Structured Streaming)
 (rejeu des événements)                    compteurs (complete) · alertes (append) · foreachBatch → MySQL
```

## Structure

```
projet_factures/
├── data/        generer_donnees.py + CSV générés (jeu fictif : 50 fournisseurs, 17 acteurs, 5 000 factures, ~24 000 événements)
├── sql/         schema.sql (création de la base)
├── src/         config.py, 00_chargement_bd.py, 01_rdd.py, 02_dataframes.py, 03_spark_sql.py,
│                04_streaming_serveur.py, 04_streaming_factures.py, 06_graphe_rdd.py
└── docs/        ANALYSE.md, 01_description_specifications.md, RAPPORT.pdf (+ source rapport.html), resultats/*.txt
```

## Installation (environnement des TP1 et TP5)

1. Java **17** (Spark 4.2 ne fonctionne pas avec Java 8) ; `config.py` force le JDK 17 d'Eclipse Adoptium s'il est présent (adapter `JDK17` sinon).
2. Python, Spark 4.2.0 (`C:\spark\spark-4.2.0-bin-hadoop3`), `pip install pyspark`, winutils (`HADOOP_HOME`).
3. XAMPP (MySQL) démarré, connecteur `mysql-connector-j-26.10.0.jar` dans `C:/spark/spark-4.2.0-bin-hadoop3/jars/` (chemin dans `src/config.py`, variable `JAR`).

## Lancement

```bash
# 1. Données et base
python data/generer_donnees.py
mysql -u root < sql/schema.sql          # ou import via phpMyAdmin
cd src
python 00_chargement_bd.py

# 2. Traitements batch
python 01_rdd.py
python 02_dataframes.py                 # crée facture_propre / historique_propre (utilisées ensuite)
python 03_spark_sql.py
python 06_graphe_rdd.py                 # ~6 min sous Windows

# 3. Streaming (deux terminaux, comme au TP6)
python 04_streaming_serveur.py          # terminal 1 (options : --vitesse 10, --interactif)
python 04_streaming_factures.py         # terminal 2 (Ctrl+C, ou --duree 60)
```

> **Note Windows** : le worker Python de Spark s'arrête parfois au démarrage (`Python worker exited unexpectedly`, `Connection reset`).
> La session est créée avec `local[1,4]` : jusqu'à 4 tentatives par tâche (reprise des tâches, Support 2 p. 56), ce qui rend les exécutions fiables.

## Exemples de résultats

Sorties complètes : [`docs/resultats/`](docs/resultats/).

**F4 – Délai moyen par étape** (`02_dataframes.py`)
```
|    statut|  nb|delai_moyen_j|delai_max_j|
|VALIDEE_N2|1027|         7.55|       44.9|
|     PAYEE|4143|          6.1|       47.5|
|VALIDEE_N1|4192|         4.26|       57.2|
|  VERIFIEE|4541|         2.19|       17.8|
```

**F6 – Goulots de validation N1** (`03_spark_sql.py`)
```
|validateur     |service     |nb_factures|montant_en_attente|attente_moy_j|
|Kenza Zniber   |Production  |13         |118615.07         |8.9          |
|Reda Chraibi   |Marketing   |6          |81389.91          |3.7          |
```

**F10 – Streaming : compteurs en temps réel** (`04_streaming_factures.py`, 400 événements rejoués)
```
|statut    |nb_evenements|montant_ttc|
|RECUE     |80           |564541.26  |
|PAYEE     |77           |688938.41  |
|REJETEE   |16           |72760.51   |
```

**F11 – Graphe : goulots et PageRank** (`06_graphe_rdd.py`)
```
Goulots : Kenza Zniber (CHEF_SERVICE) 8.98 j · Nadia Bennani (DAF) 7.55 j
PageRank : archivistes et trésoriers en tête (points de convergence du circuit)
```

## Vérification des exigences de Projet.pdf

| Exigence (Projet.pdf) | Où elle est réalisée | Statut |
|---|---|---|
| Choisir une idée / thème | `docs/ANALYSE.md` §3, `docs/01_description_specifications.md` §1 | ✅ Fait – **validation de l'enseignante à obtenir** |
| Document descriptif + spécifications fonctionnelles | `docs/01_description_specifications.md` (F1–F12) | ✅ Fait |
| Créer la base de données | `sql/schema.sql`, `data/generer_donnees.py`, `src/00_chargement_bd.py` | ✅ Fait |
| RDD | `src/01_rdd.py`, `src/06_graphe_rdd.py` | ✅ Fait |
| DataFrames | `src/02_dataframes.py` | ✅ Fait |
| Spark SQL | `src/03_spark_sql.py` | ✅ Fait |
| Spark Streaming | `src/04_streaming_serveur.py`, `src/04_streaming_factures.py` | ✅ Fait |
| MLlib | — (F12 prévue) | ⏳ **Non couvert** – en attente du cours MLlib |
| GraphX | `src/06_graphe_rdd.py` (graphe programmé en RDD : pas d'API GraphX en Python) | ⚠️ Partiel – choix validé : graphe en RDD |
| Enrichir l'application au fil du cours | Commits successifs E4a → E5c | 🔄 En cours (MLlib à ajouter) |
| Rapport : objectif, spécifications, étapes d'implémentation | `docs/RAPPORT.pdf` | ✅ Fait |
| Groupe de 3 à 4 personnes | Page de garde du rapport | ⚠️ Noms des membres à compléter |
| Présentation de l'avancement à chaque séance | Hors code (support : `docs/resultats/`) | — À faire en séance |
| Livraison en fin de module | — | — Date non précisée |
