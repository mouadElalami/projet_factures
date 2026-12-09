"""E3 - Chargement de la base de données : CSV -> DataFrames -> MySQL (TP4 spark.read + TP5 write.jdbc).

Prérequis : MySQL (XAMPP) démarré et sql/schema.sql exécuté.
"""
import os
from config import creer_session, jdbc_url, connection_props, DATA, TABLES
from pyspark.sql.types import (StructType, StructField, IntegerType, StringType,
                               DoubleType, DateType, TimestampType)

spark = creer_session("Factures-Chargement")

# Schémas explicites (TP4 - Exercice 1.e : types contrôlés)
SCHEMAS = {
    "fournisseur": StructType([
        StructField("id_fournisseur", IntegerType(), False),
        StructField("raison_sociale", StringType(), True),
        StructField("ville", StringType(), True),
        StructField("secteur", StringType(), True),
        StructField("delai_contractuel", IntegerType(), True)]),
    "acteur": StructType([
        StructField("id_acteur", IntegerType(), False),
        StructField("nom", StringType(), True),
        StructField("prenom", StringType(), True),
        StructField("role", StringType(), True),
        StructField("service", StringType(), True)]),
    "facture": StructType([
        StructField("id_facture", IntegerType(), False),
        StructField("numero_facture", StringType(), True),
        StructField("id_fournisseur", IntegerType(), True),
        StructField("service", StringType(), True),
        StructField("date_emission", DateType(), True),
        StructField("date_reception", TimestampType(), True),
        StructField("date_echeance", DateType(), True),
        StructField("montant_ht", DoubleType(), True),
        StructField("tva", DoubleType(), True),
        StructField("montant_ttc", DoubleType(), True),
        StructField("statut_actuel", StringType(), True)]),
    "historique_statut": StructType([
        StructField("id_evenement", IntegerType(), False),
        StructField("id_facture", IntegerType(), True),
        StructField("statut", StringType(), True),
        StructField("date_statut", TimestampType(), True),
        StructField("id_acteur", IntegerType(), True)]),
    "paiement": StructType([
        StructField("id_paiement", IntegerType(), False),
        StructField("id_facture", IntegerType(), True),
        StructField("date_paiement", DateType(), True),
        StructField("montant_paye", DoubleType(), True),
        StructField("mode_paiement", StringType(), True)]),
}

# L'ordre de TABLES respecte les clés étrangères (parents avant enfants)
for table in TABLES:
    df = spark.read.csv(os.path.join(DATA, f"{table}.csv"), header=True,
                        schema=SCHEMAS[table], timestampFormat="yyyy-MM-dd HH:mm:ss")
    df.write.mode("append").jdbc(url=jdbc_url, table=table, properties=connection_props)
    relu = spark.read.jdbc(url=jdbc_url, table=table, properties=connection_props).count()
    print(f"{table:18s} : {df.count():6d} lignes CSV -> {relu:6d} lignes dans MySQL")

spark.stop()
