"""E4a - F2 : traitements avec les RDD (TP2 création, TP3 transformations / actions / paires clé-valeur)."""
import os
from config import creer_session, lire_table, DATA

spark = creer_session("Factures-RDD")
sc = spark.sparkContext

print("=" * 60)
print("1. CRÉATION DE RDD")
print("=" * 60)
# --- Méthode 1 : textFile (fichier) ---
rdd_lignes = sc.textFile(os.path.join(DATA, "historique_statut.csv"), minPartitions=4)
entete = rdd_lignes.first()
rdd_hist = rdd_lignes.filter(lambda l: l != entete).map(lambda l: l.split(","))
print(f"Événements (textFile)   : {rdd_hist.count()}")
print(f"Nombre de partitions    : {rdd_hist.getNumPartitions()}")
print(f"Taille des partitions   : {rdd_hist.glom().map(len).collect()}")

# --- Méthode 2 : depuis la base (DataFrame JDBC -> RDD de Row) ---
rdd_fact = lire_table(spark, "facture").rdd
print(f"Factures (JDBC -> RDD)  : {rdd_fact.count()}")

# --- Méthode 3 : parallelize (petite collection locale) ---
ordre = sc.parallelize([("RECUE", 1), ("VERIFIEE", 2), ("VALIDEE_N1", 3), ("VALIDEE_N2", 4),
                        ("PAYEE", 5), ("ARCHIVEE", 6), ("REJETEE", 9)])

print("\n" + "=" * 60)
print("2. TRANSFORMATIONS ET ACTIONS")
print("=" * 60)
# map + countByKey : nombre de factures par statut actuel
par_statut = rdd_fact.map(lambda r: (r.statut_actuel, 1)).countByKey()
print("countByKey (statut actuel) :", dict(sorted(par_statut.items())))

# join avec l'ordre des étapes + sortBy pour afficher dans l'ordre du circuit
nb = rdd_fact.map(lambda r: (r.statut_actuel, 1)).reduceByKey(lambda a, b: a + b)
print("Statuts dans l'ordre du circuit :")
for statut, (ordre_s, n) in ordre.join(nb).sortBy(lambda x: x[1][0]).collect():
    print(f"  {ordre_s}. {statut:11s} → {n}")

# filter + actions numériques sur les montants TTC
montants = rdd_fact.map(lambda r: float(r.montant_ttc))
print(f"count={montants.count()}  sum={montants.sum():,.2f}  mean={montants.mean():,.2f}"
      f"  max={montants.max():,.2f}  min={montants.min():,.2f}")
gros = rdd_fact.filter(lambda r: float(r.montant_ttc) > 10000)
print(f"filter : {gros.count()} factures > 10 000 MAD (validation DAF requise)")
print(f"top(3) montants : {montants.top(3)}")
print(f"reduce (total)  : {montants.reduce(lambda a, b: a + b):,.2f}")

# distinct / subtract : factures ayant au moins un événement vs jamais rejetées
avec_evt = rdd_hist.map(lambda c: int(c[1])).distinct()
rejetees = rdd_hist.filter(lambda c: c[2] == "REJETEE").map(lambda c: int(c[1])).distinct()
print(f"distinct : {avec_evt.count()} factures avec historique ; "
      f"subtract : {avec_evt.subtract(rejetees).count()} jamais rejetées")

print("\n" + "=" * 60)
print("3. OPÉRATIONS SUR LES PAIRES (key-value)")
print("=" * 60)
# reduceByKey : montant total TTC par fournisseur
total_fourn = rdd_fact.map(lambda r: (r.id_fournisseur, float(r.montant_ttc))) \
                      .reduceByKey(lambda a, b: a + b)
print("Top 5 fournisseurs (montant TTC) :")
for f, m in total_fourn.sortBy(lambda x: x[1], ascending=False).take(5):
    print(f"  fournisseur {f:3d} → {m:,.2f} MAD")

# mapValues : montant moyen par service (somme, nombre) -> moyenne
moy_service = rdd_fact.map(lambda r: (r.service, (float(r.montant_ttc), 1))) \
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
    .mapValues(lambda v: round(v[0] / v[1], 2)) \
    .sortByKey()
print("mapValues (moyenne TTC par service) :", moy_service.collect())

# groupByKey : parcours (suite des statuts) de quelques factures
parcours = rdd_hist.map(lambda c: (int(c[1]), (c[3], c[2]))) \
                   .groupByKey() \
                   .mapValues(lambda v: [s for _, s in sorted(set(v))])
print("groupByKey (parcours de 3 factures) :")
for fid, p in parcours.sortByKey().take(3):
    print(f"  facture {fid} : {' → '.join(p)}")

# Nombre d'actions réalisées par acteur (charge de travail)
charge = rdd_hist.map(lambda c: (int(c[4]), 1)).reduceByKey(lambda a, b: a + b)
print("Top 5 acteurs (nombre d'actions) :", charge.sortBy(lambda x: -x[1]).take(5))

print("\n" + "=" * 60)
print("4. LINEAGE / DAG (Support2 p.56)")
print("=" * 60)
print(total_fourn.toDebugString().decode())

spark.stop()
print("\nSession Spark arrêtée.")
