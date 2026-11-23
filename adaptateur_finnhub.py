import os
import json
import time
import websocket
from collections import Counter
from dotenv import load_dotenv
from confluent_kafka import Producer, KafkaException

load_dotenv()
CLE = os.getenv("FINNHUB_API_KEY")
URL = f"wss://ws.finnhub.io?token={CLE}"

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,
})
TOPIC = "trades-bruts"
FICHIER_SYMBOLES = "symboles_finnhub.json"

with open(FICHIER_SYMBOLES) as f:
    univers = json.load(f)
SYMBOLES = [s["symbole"] for s in univers["symboles"]]

CHAMPS_OBLIGATOIRES = ["s", "p", "v", "t"]
compteur = Counter()
par_symbole = Counter()
etat = {"derniere_reception": None}


def controler(d):
    for champ in CHAMPS_OBLIGATOIRES:
        if champ not in d:
            return "champ_manquant"
    try:
        prix = float(d["p"])
        quantite = float(d["v"])
    except (ValueError, TypeError):
        return "nombre_invalide"
    if prix <= 0:
        return "prix_invalide"
    if quantite <= 0:
        return "quantite_invalide"
    return None


def normaliser(d):
    prix = float(d["p"])
    quantite = float(d["v"])
    return {
        "source": "finnhub",
        "symbole": d["s"],
        "classe_actif": "action",
        "trade_id": None,
        "prix": prix,
        "quantite": quantite,
        "montant_usd": round(prix * quantite, 2),
        "sens": None,
        "conditions": d.get("c"),
        "ts_trade": d["t"],
        "ts_reception": int(time.time() * 1000),
    }


def rapport_livraison(err, msg):
    if err is not None:
        compteur["echecs_livraison"] += 1
        if compteur["echecs_livraison"] <= 5:
            print(time.strftime("%H:%M:%S"), "ECHEC LIVRAISON :", err)
    else:
        compteur["livres"] += 1


def on_open(ws):
    compteur["connexions"] += 1
    print(time.strftime("%H:%M:%S"), "Connecté à Finnhub (connexion n°", compteur["connexions"], ")")
    # Mesure de la coupure, puisqu'on ne peut pas compter les trades manqués sans identifiant
    if etat["derniere_reception"] is not None:
        duree = round(time.time() - etat["derniere_reception"])
        compteur["secondes_de_coupure"] += duree
        print(time.strftime("%H:%M:%S"), "COUPURE : aucun trade reçu pendant", duree, "secondes")
    # L'abonnement est refait à chaque connexion, sinon Finnhub n'enverrait plus rien
    for symbole in SYMBOLES:
        ws.send(json.dumps({"type": "subscribe", "symbol": symbole}))


def on_message(ws, message):
    data = json.loads(message)
    if data.get("type") == "error":
        print(time.strftime("%H:%M:%S"), "ERREUR FINNHUB :", data.get("msg"))
        return
    if data.get("type") != "trade":
        return
    etat["derniere_reception"] = time.time()
    for d in data["data"]:
        motif = controler(d)
        if motif:
            compteur[motif] += 1
            print("REJET :", motif, d)
            continue
        trade = normaliser(d)
        producer.produce(TOPIC, key=trade["symbole"], value=json.dumps(trade),
                         callback=rapport_livraison)
        producer.poll(0)
        compteur["acceptes"] += 1
        par_symbole[trade["symbole"]] += 1
        if compteur["acceptes"] % 1000 == 0:
            print(time.strftime("%H:%M:%S"), "Bilan :", dict(compteur))


def on_error(ws, error):
    print(time.strftime("%H:%M:%S"), "Erreur :", error)


def on_close(ws, code, msg):
    print(time.strftime("%H:%M:%S"), "Connexion fermée")


if __name__ == "__main__":
    try:
        producer.list_topics(timeout=5)
    except KafkaException:
        print("ERREUR : Kafka injoignable sur localhost:9092. Lance 'docker compose up -d'.")
        exit(1)

    print("Univers du", univers["date"], ":", len(SYMBOLES), "actions")
    ws = websocket.WebSocketApp(URL, on_open=on_open, on_message=on_message, on_error=on_error, on_close=on_close)
    try:
        ws.run_forever(ping_interval=20, ping_timeout=10, reconnect=5)
    finally:
        print("Arrêt : envoi des derniers messages à Kafka (10 s maximum)...")
        try:
            restants = producer.flush(10)
        except KeyboardInterrupt:
            restants = len(producer)
            print("Envoi interrompu")
        if restants > 0:
            print("ATTENTION :", restants, "messages NON livrés à Kafka (perdus)")
        print("Bilan :", dict(compteur))
        absents = [s for s in SYMBOLES if par_symbole[s] == 0]
        print("Actions sans aucun trade :", absents if absents else "aucune")