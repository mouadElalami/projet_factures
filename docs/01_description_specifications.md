# Document descriptif du projet – Gestion de la circulation des factures

**Module** : Processus décisionnel Big Data – Pr. BENHADDI Meriem – 2026/2027

## 1. Idée du projet

Dans une entreprise, chaque facture fournisseur suit un **circuit de traitement** : réception → vérification → validation hiérarchique → paiement → archivage.
Les retards de paiement (pénalités, mauvaise relation fournisseur) et les factures bloquées chez un validateur sont des problèmes fréquents.

L'application construit un **pipeline de traitement de données distribué avec Apache Spark** qui :
- centralise les factures, les acteurs et l'historique des statuts dans une base de données ;
- calcule des indicateurs décisionnels (délais, retards, montants en attente, performance fournisseurs) ;
- suit en **temps réel** les changements de statut (flux d'événements) ;
- analyse le **circuit de validation** comme un graphe d'acteurs pour détecter les goulots d'étranglement.

### Justification Big Data (les V du cours)
| V | Dans le projet |
|---|---|
| Volume | Des milliers de factures et des dizaines de milliers d'événements de statut, en croissance continue |
| Vélocité | Les changements de statut arrivent en continu → traitement de flux (Spark Streaming) |
| Variété | Données structurées (BD MySQL), CSV, flux texte (socket) |
| Véracité | Données imparfaites : valeurs manquantes, doublons → nettoyage |
| Valeur | Réduire les retards de paiement et les pénalités |
| Visualisation | Tableaux de synthèse (KPI) |

## 2. Acteurs

| Rôle | Action dans le circuit |
|---|---|
| RECEPTION (agent courrier) | Enregistre la facture reçue |
| COMPTABLE | Vérifie la facture (montants, TVA, bon de commande) |
| CHEF_SERVICE | Validation hiérarchique niveau 1 |
| DAF (directeur financier) | Validation niveau 2 (factures > 10 000 MAD) |
| TRESORIER | Exécute le paiement |
| ARCHIVISTE | Archive la facture |

## 3. Cycle de vie (statuts)

```
RECUE → VERIFIEE → VALIDEE_N1 → [VALIDEE_N2 si montant_ttc > 10 000] → PAYEE → ARCHIVEE
           ↘ REJETEE           ↘ REJETEE
```
Une facture rejetée sort du circuit (retour au fournisseur).

## 4. Données (base `gestion_factures`)

| Table | Colonnes principales |
|---|---|
| fournisseur | id_fournisseur, raison_sociale, ville, secteur, delai_contractuel (jours) |
| acteur | id_acteur, nom, prenom, role, service |
| facture | id_facture, numero_facture, id_fournisseur, service, date_emission, date_reception, date_echeance, montant_ht, tva, montant_ttc, statut_actuel |
| historique_statut | id_evenement, id_facture, statut, date_statut, id_acteur |
| paiement | id_paiement, id_facture, date_paiement, montant_paye, mode_paiement |

## 5. Spécifications fonctionnelles

| Code | Fonctionnalité | Technologie Spark |
|---|---|---|
| F1 | Créer et alimenter la base de données (factures, acteurs, fournisseurs, historique, paiements) | MySQL + `write.jdbc` |
| F2 | Compter les factures par statut et le montant total par fournisseur | RDD (`map`, `reduceByKey`, `countByKey`) |
| F3 | Nettoyer les données (valeurs NULL, doublons) | DataFrames (`fillna`, `dropDuplicates`, Window) |
| F4 | Calculer le délai de traitement de chaque étape et le délai total réception → paiement | DataFrames (dates, `join`, Window `lag`) |
| F5 | Lister les factures en retard (échéance dépassée et non payées) | DataFrames / Spark SQL |
| F6 | Calculer le montant en attente chez chaque validateur (goulots) | Spark SQL |
| F7 | Produire les KPI fournisseurs : nombre, montant, taux de rejet, retard moyen, classement | Spark SQL + Window (`rank`) |
| F8 | Produire un tableau croisé statut × mois | DataFrames (`pivot`) |
| F9 | Sauvegarder les indicateurs dans MySQL | `write.jdbc` |
| F10 | Suivre en temps réel les changements de statut : compteurs par statut, montant en cours, alertes sur les factures à gros montant | Structured Streaming (socket) |
| F11 | Analyser le circuit comme un graphe d'acteurs : degrés entrants/sortants, PageRank → acteurs centraux / goulots | Graphe en RDD |
| F12 | Prédire le retard de paiement d'une facture | MLlib (**à faire après le cours MLlib**) |
