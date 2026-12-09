"""E4b - DataFrames (TP4) : F3 nettoyage, F4 délais, F5 retards, F8 tableau croisé.

Écrit dans MySQL les tables nettoyées `facture_propre` et `historique_propre` (réutilisées par Spark SQL).
"""
from config import creer_session, lire_table, jdbc_url, connection_props
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType

DATE_REF = "2026-12-01"   # « aujourd'hui » du jeu de données

spark = creer_session("Factures-DataFrames")

facture = lire_table(spark, "facture")
hist = lire_table(spark, "historique_statut")
acteur = lire_table(spark, "acteur")
fournisseur = lire_table(spark, "fournisseur")
paiement = lire_table(spark, "paiement")

print("=" * 60)
print("Schéma de la table facture (lue en JDBC)")
print("=" * 60)
facture.printSchema()

# ------------------------------------------------------------------
print("=" * 60)
print("F3 - NETTOYAGE (valeurs NULL, doublons)")
print("=" * 60)
nb_null = facture.filter(F.col("montant_ht").isNull()).count()
print(f"montant_ht NULL : {nb_null}")
# Recalcul du HT à partir du TTC et de la TVA (when / otherwise)
facture_propre = facture.withColumn(
    "montant_ht",
    F.when(F.col("montant_ht").isNull(),
           F.round(F.col("montant_ttc") / (1 + F.col("tva")), 2))
     .otherwise(F.col("montant_ht")))
print(f"montant_ht NULL après correction : "
      f"{facture_propre.filter(F.col('montant_ht').isNull()).count()}")

# Doublons d'événements : même facture, statut, date et acteur -> on garde le 1er id
cle = ["id_facture", "statut", "date_statut", "id_acteur"]
w_dup = Window.partitionBy(*cle).orderBy("id_evenement")
hist_propre = hist.withColumn("rn", F.row_number().over(w_dup)) \
                  .filter(F.col("rn") == 1).drop("rn")
print(f"Événements : {hist.count()} -> {hist_propre.count()} après déduplication "
      f"(contrôle dropDuplicates : {hist.dropDuplicates(cle).count()})")

# ------------------------------------------------------------------
print("=" * 60)
print("F4 - DÉLAIS DE TRAITEMENT PAR ÉTAPE (Window lag)")
print("=" * 60)
w_fact = Window.partitionBy("id_facture").orderBy("date_statut")
etapes = hist_propre \
    .withColumn("date_prec", F.lag("date_statut").over(w_fact)) \
    .withColumn("duree_h", F.round(
        (F.unix_timestamp("date_statut") - F.unix_timestamp("date_prec")) / 3600, 1)) \
    .filter(F.col("date_prec").isNotNull())

etapes.groupBy("statut") \
    .agg(F.count("*").alias("nb"),
         F.round(F.avg("duree_h") / 24, 2).alias("delai_moyen_j"),
         F.round(F.max("duree_h") / 24, 1).alias("delai_max_j")) \
    .orderBy(F.desc("delai_moyen_j")).show()

print("Délai moyen par acteur (jours) – les 5 plus lents :")
etapes.join(acteur, "id_acteur") \
    .groupBy("id_acteur", "nom", "prenom", "role", "service") \
    .agg(F.round(F.avg("duree_h") / 24, 2).alias("delai_moyen_j"),
         F.count("*").alias("nb_actions")) \
    .orderBy(F.desc("delai_moyen_j")).show(5)

# Délai total réception -> paiement
delai_total = facture_propre.join(paiement, "id_facture") \
    .withColumn("delai_reception_paiement_j",
                F.datediff("date_paiement", F.to_date("date_reception")))
delai_total.select(
    F.round(F.avg("delai_reception_paiement_j"), 1).alias("moyenne_j"),
    F.min("delai_reception_paiement_j").alias("min_j"),
    F.max("delai_reception_paiement_j").alias("max_j")).show()

# ------------------------------------------------------------------
print("=" * 60)
print("F5 - FACTURES EN RETARD")
print("=" * 60)
ref = F.lit(DATE_REF).cast("date")
en_cours = ["RECUE", "VERIFIEE", "VALIDEE_N1", "VALIDEE_N2"]

retards = facture_propre.join(paiement.select("id_facture", "date_paiement"),
                              "id_facture", "left") \
    .withColumn("jours_retard",
        F.when(F.col("date_paiement").isNotNull(),
               F.datediff("date_paiement", "date_echeance"))
         .when(F.col("statut_actuel").isin(en_cours), F.datediff(ref, "date_echeance"))
         .otherwise(None)) \
    .withColumn("situation",
        F.when(F.col("statut_actuel") == "REJETEE", "Rejetée")
         .when(F.col("date_paiement").isNotNull() & (F.col("jours_retard") > 0), "Payée en retard")
         .when(F.col("date_paiement").isNotNull(), "Payée à temps")
         .when(F.col("jours_retard") > 0, "En retard (non payée)")
         .otherwise("En cours (dans les délais)"))

retards.groupBy("situation") \
    .agg(F.count("*").alias("nb"), F.round(F.sum("montant_ttc"), 2).alias("montant_ttc")) \
    .orderBy(F.desc("nb")).show(truncate=False)

print("Factures non payées les plus en retard :")
retards.filter(F.col("situation") == "En retard (non payée)") \
    .join(fournisseur.select("id_fournisseur", "raison_sociale"), "id_fournisseur") \
    .select("numero_facture", "raison_sociale", "statut_actuel", "date_echeance",
            "jours_retard", "montant_ttc") \
    .orderBy(F.desc("jours_retard")).show(5, truncate=False)

# ------------------------------------------------------------------
print("=" * 60)
print("F8 - TABLEAU CROISÉ statut x mois de réception (pivot), année 2026")
print("=" * 60)
facture_propre.filter(F.year("date_reception") == 2026) \
    .withColumn("mois", F.month("date_reception")) \
    .groupBy("mois").pivot("statut_actuel").agg(F.count("id_facture")) \
    .fillna(0).orderBy("mois").show(12)

# ------------------------------------------------------------------
print("=" * 60)
print("Classement des factures par montant dans chaque service (rank) + UDF")
print("=" * 60)
# UDF (TP4 Ex.14) : tranche de montant ; version sans UDF préférée en production
tranche_udf = F.udf(lambda m: "Grosse (>10k)" if m > 10000 else
                    ("Moyenne (2k-10k)" if m >= 2000 else "Petite (<2k)"), StringType())
w_serv = Window.partitionBy("service").orderBy(F.desc("montant_ttc"))
facture_propre.withColumn("tranche", tranche_udf("montant_ttc")) \
    .withColumn("rang", F.rank().over(w_serv)) \
    .filter(F.col("rang") <= 2) \
    .select("service", "rang", "numero_facture", "montant_ttc", "tranche") \
    .orderBy("service", "rang").show(truncate=False)

# ------------------------------------------------------------------
# Sauvegarde des données nettoyées pour l'étape Spark SQL
# Tables créées dans sql/schema.sql (types DATETIME) ; option truncate (TP5) : on vide
# la table sans la recréer, ce qui garde le schéma MySQL
for df, table in [(facture_propre, "facture_propre"), (hist_propre, "historique_propre")]:
    df.write.mode("overwrite").option("truncate", "true")       .jdbc(jdbc_url, table, properties=connection_props)
print("Tables 'facture_propre' et 'historique_propre' écrites dans MySQL")

spark.stop()
print("Session Spark arrêtée.")
