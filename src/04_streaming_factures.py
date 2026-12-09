"""E5a - F10 : suivi en temps réel des changements de statut (Structured Streaming, TP6).

Terminal 1 : python 04_streaming_serveur.py
Terminal 2 : python 04_streaming_factures.py            (Ctrl+C pour arrêter)
             python 04_streaming_factures.py --duree 60 (s'arrête seul après 60 s)
"""
import argparse
import os
import shutil
from config import creer_session, jdbc_url, connection_props, RACINE
from pyspark.sql import functions as F
from pyspark.sql.functions import split

ap = argparse.ArgumentParser()
ap.add_argument("--duree", type=int, default=0, help="durée en secondes (0 = infini)")
args = ap.parse_args()

SEUIL_ALERTE = 30000  # MAD
CHECKPOINT = os.path.join(RACINE, "checkpoint")
shutil.rmtree(CHECKPOINT, ignore_errors=True)  # source socket : pas de reprise possible

# local[2] : un thread reçoit les données du socket, l'autre calcule (SparkStreaming p.22)
# « ,4 » : reprise des tâches (voir config.py)
spark = creer_session("Factures-Streaming", master="local[2,4]")
spark.conf.set("spark.sql.shuffle.partitions", "4")

# 1. Source : flux socket (readStream) -> DataFrame à une colonne « value »
lignes = spark.readStream.format("socket") \
    .option("host", "localhost").option("port", 9999).load()

# 2. Transformation : découpage CSV -> colonnes typées
c = split(lignes.value, ",")
evts = lignes.select(
    F.to_timestamp(c.getItem(0)).alias("date_statut"),
    c.getItem(1).cast("int").alias("id_facture"),
    c.getItem(2).alias("statut"),
    c.getItem(3).cast("int").alias("id_acteur"),
    c.getItem(4).alias("service"),
    c.getItem(5).cast("double").alias("montant_ttc"),
).filter(F.col("statut").isNotNull())

# 3a. Compteurs par statut (agrégation avec état -> mode complete)
compteurs = evts.groupBy("statut").agg(
    F.count("*").alias("nb_evenements"),
    F.round(F.sum("montant_ttc"), 2).alias("montant_ttc"))

q1 = compteurs.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", os.path.join(CHECKPOINT, "compteurs")) \
    .queryName("compteurs_par_statut") \
    .start()

# 3b. Alertes : grosses factures rejetées ou validées par le DAF (sans état -> mode append)
alertes = evts.filter((F.col("montant_ttc") > SEUIL_ALERTE) &
                      F.col("statut").isin("REJETEE", "VALIDEE_N2", "PAYEE")) \
    .withColumn("alerte", F.concat(F.lit("Facture "), F.col("id_facture").cast("string"),
                                   F.lit(" ("), F.col("montant_ttc").cast("string"),
                                   F.lit(" MAD) -> "), F.col("statut")))

q2 = alertes.select("date_statut", "service", "alerte").writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", os.path.join(CHECKPOINT, "alertes")) \
    .queryName("alertes") \
    .start()


# 3c. Activité par service -> base MySQL (tableau de bord) via foreachBatch, mode update
def ecrire_mysql(batch_df, batch_id):
    batch_df.withColumn("batch_id", F.lit(batch_id)) \
        .write.mode("append").jdbc(jdbc_url, "stream_activite_service",
                                   properties=connection_props)


activite = evts.groupBy("service").agg(
    F.count("*").alias("nb_evenements"),
    F.sum(F.when(F.col("statut") == "PAYEE", F.col("montant_ttc")).otherwise(0))
     .alias("montant_paye"))

q3 = activite.writeStream \
    .outputMode("update") \
    .foreachBatch(ecrire_mysql) \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", os.path.join(CHECKPOINT, "activite")) \
    .queryName("activite_service_mysql") \
    .start()

print("Requêtes actives :", [q.name for q in spark.streams.active])
if args.duree:
    q1.awaitTermination(args.duree)
    for q in spark.streams.active:
        print(f"Arrêt de {q.name} – dernier état : {q.lastProgress and q.lastProgress['numInputRows']} lignes au dernier micro-lot")
        q.stop()
else:
    q1.awaitTermination()
spark.stop()
