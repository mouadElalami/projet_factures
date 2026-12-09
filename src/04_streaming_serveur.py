"""E5a - Serveur socket (sur le modèle de serveur_socket.py du TP6).

Émet sur localhost:9999 des événements de changement de statut, une ligne CSV par événement :
    date_statut,id_facture,statut,id_acteur,service,montant_ttc

Modes :
    python 04_streaming_serveur.py              -> rejoue les événements de nov. 2026 (2 événements/s)
    python 04_streaming_serveur.py --vitesse 20 -> 20 événements/s
    python 04_streaming_serveur.py --interactif -> saisie manuelle comme au TP6
"""
import argparse
import csv
import os
import socket
import time

DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")

ap = argparse.ArgumentParser()
ap.add_argument("--vitesse", type=float, default=2.0, help="événements par seconde")
ap.add_argument("--depuis", default="2026-11-01", help="rejouer les événements depuis cette date")
ap.add_argument("--max", type=int, default=0, help="nombre max d'événements (0 = tous)")
ap.add_argument("--interactif", action="store_true")
ap.add_argument("--clients", type=int, default=3,
                help="nombre de connexions attendues (une par requête de streaming Spark)")
args = ap.parse_args()


def evenements():
    """Événements historiques (ordre chronologique) enrichis du service et du montant."""
    with open(os.path.join(DATA, "facture.csv"), encoding="utf-8") as f:
        fact = {r["id_facture"]: r for r in csv.DictReader(f)}
    with open(os.path.join(DATA, "historique_statut.csv"), encoding="utf-8") as f:
        evts = [r for r in csv.DictReader(f) if r["date_statut"] >= args.depuis]
    evts.sort(key=lambda r: r["date_statut"])
    for r in evts:
        fa = fact[r["id_facture"]]
        yield ",".join([r["date_statut"], r["id_facture"], r["statut"], r["id_acteur"],
                        fa["service"], fa["montant_ttc"]])


s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("localhost", 9999))
s.listen(args.clients)
print(f"En attente de Spark sur le port 9999 ({args.clients} connexion(s))...")

# Différence avec le TP6 : en Structured Streaming chaque requête (writeStream.start())
# ouvre sa propre connexion socket -> on attend toutes les connexions et on diffuse
# chaque événement à toutes.
clients = []
while len(clients) < args.clients:
    conn, addr = s.accept()
    clients.append(conn)
    print("Spark connecté :", addr)


def envoyer(ligne):
    for conn in clients:
        conn.sendall((ligne + "\n").encode("utf-8"))


try:
    if args.interactif:
        print("Format : date_statut,id_facture,statut,id_acteur,service,montant_ttc")
        while True:
            envoyer(input("> "))
    else:
        time.sleep(3)  # laisser les requêtes Spark démarrer
        for n, ligne in enumerate(evenements(), 1):
            envoyer(ligne)
            if n % 50 == 0:
                print(f"{n} événements envoyés (dernier : {ligne})")
            if args.max and n >= args.max:
                break
            time.sleep(1 / args.vitesse)
        print("Fin du rejeu.")
        time.sleep(15)  # laisser Spark traiter le dernier micro-lot
except (KeyboardInterrupt, BrokenPipeError, ConnectionResetError, EOFError):
    pass
finally:
    for conn in clients:
        conn.close()
    s.close()
