"""Génère un jeu de données fictif mais réaliste (CSV) pour la circulation des factures.

Sorties : fournisseur.csv, acteur.csv, facture.csv, historique_statut.csv, paiement.csv
Anomalies volontaires (véracité) : quelques montant_ht NULL et quelques événements en double.
"""
import csv
import os
import random
from datetime import date, datetime, timedelta

random.seed(42)
ICI = os.path.dirname(os.path.abspath(__file__))
N_FACTURES = 5000
DEBUT = date(2025, 1, 1)
FIN = date(2026, 11, 30)          # « aujourd'hui » du jeu de données = 2026-12-01
AUJOURDHUI = datetime(2026, 12, 1, 9, 0)
SEUIL_N2 = 10000                  # au-delà : validation DAF obligatoire

VILLES = ["Casablanca", "Rabat", "Tanger", "Marrakech", "Fès", "Agadir", "Kénitra"]
SECTEURS = ["Informatique", "Fournitures", "Transport", "Maintenance", "Énergie",
            "Conseil", "Télécom", "Nettoyage"]
SERVICES = ["Informatique", "Achats", "RH", "Production", "Marketing"]
NOMS = ["Alami", "Bennani", "Idrissi", "Tazi", "Fassi", "Berrada", "Chraibi", "Lahlou",
        "Amrani", "Kettani", "Sqalli", "Ouazzani", "Benjelloun", "Hajji", "Naciri",
        "Zniber", "Bouzid", "Mansouri", "Rami", "Saidi", "Tahiri", "Filali"]
PRENOMS = ["Youssef", "Salma", "Omar", "Imane", "Karim", "Nadia", "Hamza", "Sara",
           "Mehdi", "Leila", "Anas", "Hiba", "Reda", "Meryem", "Yassine", "Kenza"]
MODES = ["Virement", "Chèque", "Effet"]


def ecrire(nom, entetes, lignes):
    with open(os.path.join(ICI, nom), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(entetes)
        w.writerows(lignes)
    print(f"{nom:24s} {len(lignes):6d} lignes")


def personne():
    return random.choice(NOMS), random.choice(PRENOMS)


# ---------------- Fournisseurs ----------------
fournisseurs = []
for i in range(1, 51):
    secteur = random.choice(SECTEURS)
    fournisseurs.append((i, f"{secteur[:4].upper()}-{random.choice(NOMS)} SARL {i}",
                         random.choice(VILLES), secteur, random.choice([30, 45, 60])))
# « fiabilité » cachée : certains fournisseurs envoient des factures souvent rejetées
fiab = {f[0]: random.choice([0.02, 0.05, 0.05, 0.10, 0.20]) for f in fournisseurs}

# ---------------- Acteurs ----------------
acteurs = []
aid = 0


def ajouter(role, service):
    global aid
    aid += 1
    n, p = personne()
    acteurs.append((aid, n, p, role, service))
    return aid


reception = [ajouter("RECEPTION", "Courrier") for _ in range(3)]
comptables = [ajouter("COMPTABLE", "Comptabilité") for _ in range(4)]
chefs = {s: ajouter("CHEF_SERVICE", s) for s in SERVICES}
daf = [ajouter("DAF", "Direction financière")]
tresoriers = [ajouter("TRESORIER", "Trésorerie") for _ in range(2)]
archivistes = [ajouter("ARCHIVISTE", "Archives") for _ in range(2)]
# un chef de service « lent » (goulot) et un comptable très sollicité
lenteur = {a[0]: 1.0 for a in acteurs}
lenteur[chefs["Production"]] = 3.0
lenteur[daf[0]] = 1.8

# ---------------- Factures, historique, paiements ----------------
factures, historique, paiements = [], [], []
eid = pid = 0


def evt(fid, statut, quand, acteur):
    global eid
    eid += 1
    historique.append((eid, fid, statut, quand.strftime("%Y-%m-%d %H:%M:%S"), acteur))


def avance(t, jours_moy, acteur):
    """Durée d'une étape (en heures) selon une loi exponentielle × lenteur de l'acteur."""
    h = random.expovariate(1 / (jours_moy * 24)) * lenteur[acteur] + random.uniform(1, 8)
    return t + timedelta(hours=h)


jours = (FIN - DEBUT).days
for fid in range(1, N_FACTURES + 1):
    f = random.choice(fournisseurs)
    service = random.choice(SERVICES)
    emission = DEBUT + timedelta(days=random.randint(0, jours))
    reception_dt = datetime.combine(emission, datetime.min.time()) + timedelta(
        days=random.randint(1, 10), hours=random.randint(8, 17))
    reception_dt = min(reception_dt, AUJOURDHUI - timedelta(hours=random.randint(1, 20)))
    echeance = emission + timedelta(days=f[4])
    ht = round(random.lognormvariate(8.3, 1.0), 2)        # médiane ~ 4 000 MAD
    tva = 0.20 if f[3] != "Transport" else 0.14
    ttc = round(ht * (1 + tva), 2)

    t = reception_dt
    statut = "RECUE"
    evt(fid, "RECUE", t, random.choice(reception))
    circuit = [("VERIFIEE", comptables, 2), ("VALIDEE_N1", [chefs[service]], 3)]
    if ttc > SEUIL_N2:
        circuit.append(("VALIDEE_N2", daf, 4))
    circuit += [("PAYEE", tresoriers, 6), ("ARCHIVEE", archivistes, 5)]

    for st, qui, moy in circuit:
        a = random.choice(qui)
        t = avance(t, moy, a)
        if t > AUJOURDHUI:          # étape pas encore réalisée : facture en cours
            break
        if st in ("VERIFIEE", "VALIDEE_N1") and random.random() < fiab[f[0]]:
            evt(fid, "REJETEE", t, a)
            statut = "REJETEE"
            break
        evt(fid, st, t, a)
        statut = st
        if st == "PAYEE":
            pid += 1
            paiements.append((pid, fid, t.strftime("%Y-%m-%d"), ttc, random.choice(MODES)))

    ht_csv = "" if random.random() < 0.01 else ht           # ~1 % de NULL
    factures.append((fid, f"FAC-{emission.year}-{fid:05d}", f[0], service,
                     emission.isoformat(), reception_dt.strftime("%Y-%m-%d %H:%M:%S"),
                     echeance.isoformat(), ht_csv, tva, ttc, statut))

# ~0,5 % d'événements dupliqués (double saisie)
for e in random.sample(historique, len(historique) // 200):
    eid += 1
    historique.append((eid,) + e[1:])

ecrire("fournisseur.csv", ["id_fournisseur", "raison_sociale", "ville", "secteur",
                           "delai_contractuel"], fournisseurs)
ecrire("acteur.csv", ["id_acteur", "nom", "prenom", "role", "service"], acteurs)
ecrire("facture.csv", ["id_facture", "numero_facture", "id_fournisseur", "service",
                       "date_emission", "date_reception", "date_echeance", "montant_ht",
                       "tva", "montant_ttc", "statut_actuel"], factures)
ecrire("historique_statut.csv", ["id_evenement", "id_facture", "statut", "date_statut",
                                 "id_acteur"], historique)
ecrire("paiement.csv", ["id_paiement", "id_facture", "date_paiement", "montant_paye",
                        "mode_paiement"], paiements)
