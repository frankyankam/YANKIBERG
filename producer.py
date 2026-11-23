from confluent_kafka import Producer
import socket
import time
import json 
import random
from datetime import datetime


conf = {'bootstrap.servers': 'localhost:9092', 'client.id': socket.gethostname()}

producer = Producer(conf)


# 2. Le callback qui confirme si l'envoi a marché ou non
def acked(err, msg):
    if err is not None:
        print("echec de l'envoi du message: %s: %s" %(str(msg), str(err)))
    else:
        print("envoi du message reussi: %s:" %(str(msg)))
        
# 3. Prix de départ
prix= {"AAPL": 150, "MSTF": 200 ,"GOOGL": 200}
# 4. Boucle infinie
while True:
    # 5. Faire varier le prix : ajoute un petit montant aléatoire au prix actuel
    #    random.uniform(-1, 1) donne un nombre aléatoire entre -1 et 1
    for symbole in prix:

        est_anomalie = random.random() < 0.02

        if est_anomalie:
            variation= random.uniform(-15,15)
        else:
            variation= random.uniform(-1,1)

        prix[symbole]= prix[symbole] + variation

        # 6. Construire le message sous forme de dictionnaire Python
        message = {
        "symbole":symbole,
        "prix":round(prix[symbole], 2),
        "volume": random.randint(1000, (50000)),
        "horodatage":datetime.now().isoformat(),
        "anomalie": est_anomalie
        
        
    }

        # 7. Transformer le dictionnaire en texte JSON
        valeur = json.dumps(message)

        # 8. Envoyer le message dans le topic market-prices
        producer.produce('market-prices', value= valeur, callback=acked)

        # 9. Déclencher les callbacks en attente (max 1 seconde d'attente)
        producer.poll(1)

        # 10. Afficher ce qui vient d'être envoyé, pour suivre en direct dans ta console
        print(valeur)

    # 11. Attendre avant le prochain prix
    time.sleep(5)