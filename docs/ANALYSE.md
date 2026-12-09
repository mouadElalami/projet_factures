# ANALYSE – Projet de module « Processus décisionnel Big Data »

Sources lues : `Projet.pdf` (1 p.), `Support1_RappelBigData_Hadoop.pdf` (51 p.), `Support2_Spark.pdf` (56 p.), `SparkStreaming.pdf` (34 p.), `TP1` à `TP6`.
Enseignante : Pr. BENHADDI Meriem – Année 2026/2027.

---

## 1. Ce qu'exige Projet.pdf

### 1.1 Objectif (§ I)
Renforcer les compétences pour **concevoir, développer et optimiser des pipelines de traitement de données distribués avec Spark**, sur des cas d'usage concrets.

### 1.2 Étapes du déroulement (§ I « Travail à faire »)
| # | Étape | Livrable associé |
|---|-------|------------------|
| E1 | Choisir une idée / thème de projet (**validée par l'enseignante**) | Thème validé |
| E2 | Rédiger un **document descriptif** de l'idée, listant les **spécifications fonctionnelles** | Document descriptif |
| E3 | **Créer la base de données** | Base de données |
| E4 | Implémenter les fonctionnalités avec les technologies du cours/TP : **DataFrames, Spark SQL, etc.** | Code |
| E5 | Enrichir / améliorer l'application au fil du cours avec **Spark Streaming, MLlib, GraphX, etc.** | Code enrichi |

### 1.3 Livrables finaux (§ III)
1. Une **application** implémentant les concepts du cours/TP : **RDD, DataFrames, Spark SQL, Spark Streaming, MLlib, GraphX, etc.**
2. Un **rapport** : objectif, spécifications de l'application, étapes suivies pour l'implémentation.

### 1.4 Contraintes
- Travail en **groupe de 3 à 4 personnes** (§ II).
- Technologies : celles **vues en cours/TP**.
- **À chaque séance**, présentation de l'avancement à l'enseignante.

### 1.5 Dates
- Livraison : **« Fin du module »** (aucune date précise).

### 1.6 Critères d'évaluation
- **Aucun** critère d'évaluation n'est donné dans Projet.pdf.

---

## 2. Exigence → support de cours qui la couvre

| Exigence (Projet.pdf) | Support(s) | Notions / outils / méthodes |
|---|---|---|
| Environnement Spark | **TP1** | Java, Python, Spark 4.2.0 (hadoop3), winutils, `pip install pyspark`, VS Code |
| Pipelines distribués (objectif) | **Support2** p. 9-17, 35-56 ; **Support1** p. 5-7, 30-51 | Calcul distribué/parallèle, scalabilité, partitions, DAG, Job/Stage/Task, shuffle, lineage ; Hadoop/HDFS/MapReduce (rappel) |
| Choix du thème / justification Big Data | **Support1** p. 2-24 ; **Support2** p. 32-34 | 7 V (Volume, Vélocité, Variété, Véracité, Valeur, Variabilité, Visualisation) ; « DataFrame ou graphe ? » |
| Créer la base de données | **TP5** § I | MySQL via **XAMPP**, connecteur `mysql-connector-j-26.10.0.jar`, tables relationnelles |
| RDD | **TP2**, **TP3** ; Support2 p. 36-43 | `parallelize`, `textFile`, partitions, `glom` ; transformations (`map`, `filter`, `flatMap`, `distinct`, `union`…) ; actions (`count`, `reduce`, `take`…) ; paires clé-valeur (`reduceByKey`, `groupByKey`, `sortByKey`, `mapValues`, `countByKey`) |
| DataFrames | **TP4** | `createDataFrame`, `StructType`, `spark.read` (CSV/JSON/JDBC), `filter/select/withColumn`, `groupBy/agg`, `fillna`, dates, `join`, `when/otherwise`, Window (`rank`, `row_number`), `pivot`, `explode`, UDF, `dropDuplicates` |
| Spark SQL | **TP5** ; Support2 p. 29 | `spark.read.jdbc`, `createOrReplaceTempView`, `spark.sql(...)`, jointures, `GROUP BY`, `LEFT JOIN … IS NULL`, `COALESCE`, écriture `write.jdbc` ; vues temporaires `USING jdbc` ; Catalyst |
| Spark Streaming | **TP6** ; **SparkStreaming.pdf** | Structured Streaming, socket (`serveur_socket.py`), `readStream/writeStream`, `local[2]`, table sans limite, modes `append/update/complete`, micro-batch, trigger, checkpoint, state store, `awaitTermination` ; DStream (ancienne génération) |
| MLlib | Support2 p. 29 (définition seulement) | **Aucun TP / support détaillé reçu** |
| GraphX | Support2 p. 30-34 (définition, cas d'usage) | **Aucun TP reçu.** Le cours précise que GraphX opère au niveau RDD (PageRank, Connected Components, Pregel) |
| Rapport | — | Structure imposée : objectif, spécifications, étapes d'implémentation |

---

## 3. Adéquation du domaine choisi

**Domaine : circulation des factures** (réception → vérification → validation hiérarchique → paiement → archivage).

Verdict : **compatible**, on le garde.
- **BD relationnelle + DataFrames + Spark SQL** : très naturel (factures, fournisseurs, acteurs, historique des statuts) — même schéma que TP5 (Client/Produit/Commande).
- **Spark Streaming** : flux d'événements de changement de statut (socket, comme TP6) → tableau de bord temps réel (factures bloquées, montants en attente).
- **MLlib** : ex. prédire le retard de paiement / le rejet d'une facture.
- **GraphX** : graphe acteurs/fournisseurs (qui transmet à qui) → goulots d'étranglement (PageRank, composantes connexes) ; cohérent avec l'exemple « fraudes financières » du cours (Support2 p. 33-34).

Point faible : le volume réel et la « vélocité » sont plus faibles que pour un cas Uber/taxi (que le cours cite explicitement : Support2 p. 3, SparkStreaming p. 4, « Transport » p. 33). Si l'enseignante juge le thème peu « Big Data », Uber/taxi est l'alternative la plus alignée.

---

## 4. Exigences floues ou non couvertes – questions

1. **Thème** : l'idée doit être validée par l'enseignante. Est-ce déjà fait pour « circulation des factures » ?
2. **Groupe** : le projet est prévu pour 3-4 personnes. Faut-il mettre des noms de membres dans le rapport ?
3. **Document descriptif (E2)** : format attendu (Markdown, Word, PDF) ? Document séparé du rapport final ?
4. **Base de données (E3)** : MySQL/XAMPP comme dans TP5, c'est bien ça ? (XAMPP et le connecteur sont déjà présents sur ta machine.)
5. **MLlib** : aucun support reçu. Je l'implémente maintenant à partir des bases (`pyspark.ml`), ou j'attends le cours ?
6. **GraphX** : pas d'API Python (Scala/Java seulement) et aucun TP reçu. Options : (a) attendre le TP, (b) faire l'analyse de graphe en **RDD** avec les mêmes idées (degrés, PageRank itératif), (c) utiliser GraphFrames (non vu en cours). Lequel ?
7. **« etc. »** dans la liste des technologies : faut-il couvrir aussi Hadoop/HDFS (Support1) ?
8. **Rapport** : longueur / format (Word, PDF) ? Une **présentation** finale est-elle attendue (seules les présentations d'avancement par séance sont mentionnées) ?
9. **Critères d'évaluation et date exacte** : non précisés (« fin du module »).
10. **Environnement** : Java par défaut = 1.8, or Spark 4.2 exige Java 17+. JDK 17 est installé (`C:\Program Files\Eclipse Adoptium\jdk-17…`) : je le force dans les scripts via `JAVA_HOME`, OK ?
