"""E4c - Spark SQL (TP5) : F5 retards, F6 goulots (montant en attente), F7 KPI fournisseurs, F9 écriture MySQL."""
from config import creer_session, lire_table, jdbc_url, connection_props

DATE_REF = "2026-12-01"
spark = creer_session("Factures-SparkSQL")

# ============================================================
# 1. Vues temporaires
# ============================================================
# Option 1 (TP5) : DataFrame JDBC -> createOrReplaceTempView
for table in ["facture_propre", "historique_propre", "acteur", "fournisseur", "paiement"]:
    lire_table(spark, table).createOrReplaceTempView(table)

# Option 2 (TP5) : vue temporaire JDBC déclarée entièrement en SQL
spark.sql(f"""
CREATE OR REPLACE TEMPORARY VIEW fournisseur_sql
USING jdbc
OPTIONS (url '{jdbc_url}', dbtable 'fournisseur', user 'root', password '',
         driver 'com.mysql.cj.jdbc.Driver')
""")
print("Vues :", [t.name for t in spark.catalog.listTables()])

# Option 3 (TP5) : requête SQL poussée directement dans la lecture JDBC
q = "(SELECT * FROM facture_propre WHERE montant_ttc > 10000) AS grosses"
print("Factures > 10 000 MAD (requête JDBC) :",
      spark.read.jdbc(url=jdbc_url, table=q, properties=connection_props).count())

# ============================================================
# 2. F5 - Factures non payées dont l'échéance est dépassée
# ============================================================
print("\n=== F5 - Factures en retard (non payées) ===")
spark.sql(f"""
    SELECT f.numero_facture, fo.raison_sociale, f.statut_actuel, f.date_echeance,
           DATEDIFF(DATE '{DATE_REF}', f.date_echeance) AS jours_retard, f.montant_ttc
    FROM facture_propre f
    JOIN fournisseur_sql fo ON f.id_fournisseur = fo.id_fournisseur
    WHERE f.statut_actuel IN ('RECUE','VERIFIEE','VALIDEE_N1','VALIDEE_N2')
      AND f.date_echeance < DATE '{DATE_REF}'
    ORDER BY jours_retard DESC
""").show(truncate=False)

# ============================================================
# 3. F6 - Goulots : chez qui les factures en cours attendent-elles ?
# ============================================================
# Étape suivante attendue selon le statut actuel (règle métier du circuit)
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW en_attente AS
    SELECT f.id_facture, f.service, f.montant_ttc, f.statut_actuel,
           CASE f.statut_actuel
                WHEN 'RECUE'      THEN 'COMPTABLE'
                WHEN 'VERIFIEE'   THEN 'CHEF_SERVICE'
                WHEN 'VALIDEE_N1' THEN CASE WHEN f.montant_ttc > 10000 THEN 'DAF' ELSE 'TRESORIER' END
                WHEN 'VALIDEE_N2' THEN 'TRESORIER'
                WHEN 'PAYEE'      THEN 'ARCHIVISTE'
           END AS role_attendu,
           DATEDIFF(DATE '{DATE_REF}', h.derniere_date) AS jours_attente
    FROM facture_propre f
    JOIN (SELECT id_facture, MAX(date_statut) AS derniere_date
          FROM historique_propre GROUP BY id_facture) h
      ON f.id_facture = h.id_facture
    WHERE f.statut_actuel NOT IN ('ARCHIVEE','REJETEE')
""")

print("=== F6 - Montant en attente par rôle ===")
spark.sql("""
    SELECT role_attendu, COUNT(*) AS nb_factures,
           ROUND(SUM(montant_ttc), 2) AS montant_en_attente,
           ROUND(AVG(jours_attente), 1) AS attente_moy_j, MAX(jours_attente) AS attente_max_j
    FROM en_attente
    GROUP BY role_attendu
    ORDER BY montant_en_attente DESC
""").show()

print("=== F6 - Validation N1 : attente par chef de service ===")
goulots = spark.sql("""
    SELECT a.id_acteur, CONCAT(a.prenom, ' ', a.nom) AS validateur, a.service,
           COUNT(*) AS nb_factures, ROUND(SUM(e.montant_ttc), 2) AS montant_en_attente,
           ROUND(AVG(e.jours_attente), 1) AS attente_moy_j
    FROM en_attente e
    JOIN acteur a ON a.role = 'CHEF_SERVICE' AND a.service = e.service
    WHERE e.role_attendu = 'CHEF_SERVICE'
    GROUP BY a.id_acteur, a.prenom, a.nom, a.service
    ORDER BY montant_en_attente DESC
""")
goulots.show(truncate=False)

# ============================================================
# 4. F7 - KPI fournisseurs + classement (window function en SQL)
# ============================================================
print("=== F7 - KPI fournisseurs (top 10 par montant) ===")
kpi = spark.sql("""
    WITH base AS (
        SELECT f.id_fournisseur, f.montant_ttc, f.statut_actuel, f.date_echeance,
               p.date_paiement
        FROM facture_propre f
        LEFT JOIN paiement p ON f.id_facture = p.id_facture
    )
    SELECT fo.id_fournisseur, fo.raison_sociale, fo.secteur,
           COUNT(*)                                             AS nb_factures,
           ROUND(SUM(b.montant_ttc), 2)                         AS montant_total,
           ROUND(100 * AVG(CASE WHEN b.statut_actuel = 'REJETEE' THEN 1 ELSE 0 END), 1)
                                                                AS taux_rejet_pct,
           ROUND(100 * AVG(CASE WHEN b.date_paiement > b.date_echeance THEN 1 ELSE 0 END), 1)
                                                                AS taux_retard_pct,
           COALESCE(ROUND(AVG(DATEDIFF(b.date_paiement, b.date_echeance)), 1), 0)
                                                                AS ecart_moy_echeance_j,
           RANK() OVER (ORDER BY SUM(b.montant_ttc) DESC)       AS rang_montant,
           RANK() OVER (PARTITION BY fo.secteur ORDER BY SUM(b.montant_ttc) DESC)
                                                                AS rang_dans_secteur
    FROM base b
    JOIN fournisseur_sql fo ON b.id_fournisseur = fo.id_fournisseur
    GROUP BY fo.id_fournisseur, fo.raison_sociale, fo.secteur
""")
kpi.createOrReplaceTempView("kpi_fournisseur")
spark.sql("SELECT * FROM kpi_fournisseur ORDER BY rang_montant LIMIT 10").show(truncate=False)

print("=== F7 - Fournisseurs à risque (taux de rejet > 15 %) ===")
spark.sql("""
    SELECT raison_sociale, secteur, nb_factures, taux_rejet_pct
    FROM kpi_fournisseur WHERE taux_rejet_pct > 15
    ORDER BY taux_rejet_pct DESC
""").show(truncate=False)

print("=== Synthèse mensuelle 2026 (montant reçu / payé) ===")
synthese = spark.sql("""
    SELECT r.mois, r.nb_recues, r.montant_recu,
           COALESCE(p.montant_paye, 0) AS montant_paye
    FROM (SELECT MONTH(date_reception) AS mois, COUNT(*) AS nb_recues,
                 ROUND(SUM(montant_ttc), 2) AS montant_recu
          FROM facture_propre WHERE YEAR(date_reception) = 2026 GROUP BY MONTH(date_reception)) r
    LEFT JOIN (SELECT MONTH(date_paiement) AS mois, ROUND(SUM(montant_paye), 2) AS montant_paye
               FROM paiement WHERE YEAR(date_paiement) = 2026 GROUP BY MONTH(date_paiement)) p
      ON r.mois = p.mois
    ORDER BY r.mois
""")
synthese.show(12)

# ============================================================
# 5. F9 - Écriture des indicateurs dans MySQL (TP5 h)
# ============================================================
kpi.write.mode("overwrite").option("truncate", "true") \
   .option("createTableColumnTypes", "raison_sociale VARCHAR(100), secteur VARCHAR(50)") \
   .jdbc(url=jdbc_url, table="kpi_fournisseur", properties=connection_props)
goulots.write.mode("overwrite").option("truncate", "true") \
   .jdbc(url=jdbc_url, table="kpi_goulots_validation", properties=connection_props)
synthese.write.mode("overwrite").option("truncate", "true") \
   .jdbc(url=jdbc_url, table="kpi_synthese_mensuelle", properties=connection_props)
print("Tables 'kpi_fournisseur', 'kpi_goulots_validation', 'kpi_synthese_mensuelle' écrites dans MySQL")

spark.stop()
print("Session Spark arrêtée.")
