"""E5c - F11 : analyse du circuit de validation comme un graphe, implémentée avec les RDD.

Support2 p.30 : « Un graphe GraphX est essentiellement deux RDD (un pour les sommets, un pour
les arêtes) ». GraphX n'ayant pas d'API Python, on construit ces deux RDD à la main et on
programme les algorithmes (degrés, triplets, PageRank) avec les opérations RDD des TP2/TP3.

  Sommets : acteurs (id_acteur, (nom, rôle, service))
  Arêtes  : A -> B quand une facture passe de l'acteur A à l'acteur B
            attributs : (nombre de factures transmises, délai moyen en heures)
"""
from datetime import datetime
from config import creer_session, lire_table, jdbc_url, connection_props

ITERATIONS = 15
AMORTI = 0.85  # facteur d'amortissement du PageRank

spark = creer_session("Factures-Graphe-RDD")
sc = spark.sparkContext

# ------------------------------------------------------------
# 1. Construction du graphe (RDD des sommets, RDD des arêtes)
# ------------------------------------------------------------
sommets = lire_table(spark, "acteur").rdd \
    .map(lambda r: (r.id_acteur, (f"{r.prenom} {r.nom}", r.role.strip(), r.service))) \
    .coalesce(1).cache()                       # 17 sommets : une seule partition suffit

hist = lire_table(spark, "historique_propre").rdd \
    .map(lambda r: (r.id_facture, (r.date_statut, r.id_acteur)))


def transmissions(evenements):
    """Suite chronologique des acteurs d'une facture -> liste d'arêtes (src, dst, heures)."""
    ev = sorted(evenements)
    return [((a1, a2), (d2 - d1).total_seconds() / 3600)
            for (d1, a1), (d2, a2) in zip(ev, ev[1:])]


aretes = hist.groupByKey() \
    .flatMap(lambda kv: transmissions(kv[1])) \
    .mapValues(lambda h: (1, h)) \
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]), numPartitions=1) \
    .map(lambda kv: (kv[0][0], kv[0][1], kv[1][0], round(kv[1][1] / kv[1][0], 1))) \
    .cache()                                   # (src, dst, nb_factures, delai_moyen_h)

print(f"Graphe : {sommets.count()} sommets, {aretes.count()} arêtes, "
      f"{aretes.map(lambda e: e[2]).sum()} transmissions")

noms = dict(sommets.collect())  # 17 acteurs : petite table de correspondance


def nom(i):
    return f"{noms[i][0]} ({noms[i][1]})"


# ------------------------------------------------------------
# 2. Degrés entrants / sortants (pondérés par le nombre de factures)
# ------------------------------------------------------------
deg_out = aretes.map(lambda e: (e[0], e[2])).reduceByKey(lambda a, b: a + b)
deg_in = aretes.map(lambda e: (e[1], e[2])).reduceByKey(lambda a, b: a + b)
degres = sommets.leftOuterJoin(deg_in) \
    .leftOuterJoin(deg_out) \
    .map(lambda kv: (kv[0], kv[1][0][1] or 0, kv[1][1] or 0))   # (id, in, out)

print("\n=== Degrés (factures reçues / transmises) ===")
for i, din, dout in degres.sortBy(lambda x: -x[1]).collect():
    print(f"  {nom(i):45s} in={din:5d}  out={dout:5d}")

# ------------------------------------------------------------
# 3. Triplets (src, arête, dst) : transmissions les plus lentes
# ------------------------------------------------------------
print("\n=== Triplets : transmissions les plus lentes (délai moyen, >= 30 factures) ===")
triplets = aretes.filter(lambda e: e[2] >= 30) \
    .sortBy(lambda e: -e[3]).take(8)
for src, dst, n, h in triplets:
    print(f"  {nom(src):35s} -> {nom(dst):35s} {n:5d} factures, {h / 24:5.1f} j")

# Goulot = acteur dont les arêtes ENTRANTES (temps pour qu'il traite) sont les plus lentes
print("\n=== Goulots : délai moyen de traitement par acteur (arêtes entrantes) ===")
goulots = aretes.map(lambda e: (e[1], (e[2], e[2] * e[3]))) \
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
    .mapValues(lambda v: round(v[1] / v[0] / 24, 2)) \
    .sortBy(lambda kv: -kv[1])
for i, j in goulots.take(5):
    print(f"  {nom(i):45s} {j:5.2f} j")

# ------------------------------------------------------------
# 4. PageRank itératif pondéré (même principe que GraphX.pageRank / Pregel)
# ------------------------------------------------------------
N = sommets.count()
# liens : src -> [(dst, poids normalisé)]
liens = aretes.map(lambda e: (e[0], (e[1], e[2]))).groupByKey() \
    .mapValues(lambda l: [(d, w / sum(x for _, x in l)) for d, w in l]).cache()
rangs = sommets.mapValues(lambda _: 1.0 / N)
ids_sources = set(liens.keys().collect())

for it in range(ITERATIONS):
    # masse des sommets sans arête sortante (archivistes, rejets) redistribuée à tous
    pendants = rangs.filter(lambda kv: kv[0] not in ids_sources).values().sum()
    contribs = liens.join(rangs).flatMap(
        lambda kv: [(d, kv[1][1] * w) for d, w in kv[1][0]])
    rangs = sommets.mapValues(lambda _: 0.0).union(contribs) \
        .reduceByKey(lambda a, b: a + b, numPartitions=1) \
        .mapValues(lambda s, p=pendants: (1 - AMORTI) / N + AMORTI * (s + p / N))
    # cache + localCheckpoint : on coupe le lineage à chaque itération (sinon le DAG
    # s'allonge et Spark recalcule toutes les itérations précédentes)
    rangs.cache()
    rangs.localCheckpoint()
    rangs.count()

pr = rangs.sortBy(lambda kv: -kv[1]).collect()
print(f"\n=== PageRank ({ITERATIONS} itérations, somme = {sum(v for _, v in pr):.3f}) ===")
for i, v in pr:
    print(f"  {nom(i):45s} {v:.4f}")

print("\n=== Lineage du RDD de PageRank (extrait) ===")
print("\n".join(rangs.toDebugString().decode().splitlines()[:8]))

# ------------------------------------------------------------
# 5. Sauvegarde : table des sommets enrichis (DataFrame -> MySQL)
# ------------------------------------------------------------
rang_dict = dict(pr)
goul_dict = dict(goulots.collect())
lignes = degres.map(lambda x: (x[0], noms[x[0]][0], noms[x[0]][1], noms[x[0]][2], x[1], x[2],
                               float(goul_dict.get(x[0], 0.0)), round(rang_dict[x[0]], 5)))
df = spark.createDataFrame(lignes, ["id_acteur", "acteur", "role", "service", "degre_entrant",
                                    "degre_sortant", "delai_traitement_j", "pagerank"])
df.write.mode("overwrite").option("truncate", "true") \
  .option("createTableColumnTypes", "acteur VARCHAR(100), role VARCHAR(20), service VARCHAR(50)") \
  .jdbc(jdbc_url, "graphe_acteurs", properties=connection_props)
aretes_df = spark.createDataFrame(aretes, ["src", "dst", "nb_factures", "delai_moyen_h"])
aretes_df.write.mode("overwrite").option("truncate", "true") \
  .jdbc(jdbc_url, "graphe_aretes", properties=connection_props)
print("\nTables 'graphe_acteurs' et 'graphe_aretes' écrites dans MySQL")

spark.stop()
print("Session Spark arrêtée.")
