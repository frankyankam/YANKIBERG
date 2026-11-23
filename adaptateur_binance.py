import json
import time
import websocket
from collections import Counter
from confluent_kafka import Producer, KafkaException

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,
})
TOPIC = "trades-bruts"
FICHIER_SYMBOLES = "symboles_binance.json"

with open(FICHIER_SYMBOLES) as f:
    univers = json.load(f)
CATEGORIE = {s["symbole"]: s["categorie"] for s in univers["symboles"]}
flux = "/".join(f"{s.lower()}@trade" for s in CATEGORIE)
URL = f"wss://data-stream.binance.vision/stream?streams={flux}"

CHAMPS_OBLIGATOIRES = ["s", "t", "p", "q", "T", "m"]
compteur = Counter()
dernier_id = {}


def controler(d):
    for champ in CHAMPS_OBLIGATOIRES:
        if champ not in d:
            return "champ_manquant"
    try:
        prix = float(d["p"])
        quantite = float(d["q"])
    except (ValueError, TypeError):
        return "nombre_invalide"
    if prix <= 0:
        return "prix_invalide"
    if quantite <= 0:
        return "quantite_invalide"
    return None


def normaliser(d):
    prix = float(d["p"])
    quantite = float(d["q"])
    return {
        "source": "binance",
        "symbole": d["s"],
        "classe_actif": CATEGORIE.get(d["s"], "inconnue"),
        "trade_id": d["t"],
        "prix": prix,
        "quantite": quantite,
        "montant_usd": round(prix * quantite, 2),
        "sens": "vente" if d["m"] else "achat",
        "conditions": None,
        "ts_trade": d["T"],
        "ts_reception": int(time.time() * 1000),
    }


def verifier_continuite(trade):
    symbole = trade["symbole"]
    tid = trade["trade_id"]
    if symbole in dernier_id:
        attendu = dernier_id[symbole] + 1
        if tid > attendu:
            manque = tid - attendu
            compteur["trades_manques"] += manque
            print(time.strftime("%H:%M:%S"), "TROU", symbole, ":", manque, "trades manquants, de", attendu, "à", tid - 1)
        elif tid < attendu:
            compteur["doublons_ou_desordre"] += 1
            return
    dernier_id[symbole] = tid


def rapport_livraison(err, msg):                                     # NOUVEAU
    if err is not None:
        compteur["echecs_livraison"] += 1
        if compteur["echecs_livraison"] <= 5:
            print(time.strftime("%H:%M:%S"), "ECHEC LIVRAISON :", err)
    else:
        compteur["livres"] += 1


def on_open(ws):
    compteur["connexions"] += 1
    print(time.strftime("%H:%M:%S"), "Connecté à Binance (connexion n°", compteur["connexions"], ")")


def on_message(ws, message):
    data = json.loads(message)
    d = data.get("data", {})
    motif = controler(d)
    if motif:
        compteur[motif] += 1
        print("REJET :", motif, d)
        return
    trade = normaliser(d)
    verifier_continuite(trade)
    producer.produce(TOPIC, key=trade["symbole"], value=json.dumps(trade),
                     callback=rapport_livraison)                     # MODIFIÉ
    producer.poll(0)
    compteur["acceptes"] += 1
    if compteur["acceptes"] % 5000 == 0:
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

    print("Univers du", univers["date"], ":", len(CATEGORIE), "symboles",
          dict(Counter(CATEGORIE.values())))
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