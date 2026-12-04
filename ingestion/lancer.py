"""
Lance un programme de la chaîne (adaptateur ou chargeur) dans son conteneur.

Le programme tourne comme processus enfant :
  - quand Docker arrête le conteneur (SIGTERM), on transmet un Ctrl+C (SIGINT) au programme :
    il passe par son bloc « finally » et envoie à Kafka ses derniers messages avant de s'arrêter ;
  - si le programme plante ou s'arrête, ce lanceur s'arrête avec le même code, et Docker
    relance le conteneur (restart: unless-stopped).

Usage (dans docker-compose) : python /opt/ingestion/lancer.py adaptateur_binance.py [arguments]
"""

import signal
import subprocess
import sys
import time


def main():
    if len(sys.argv) < 2:
        sys.exit("Usage : python lancer.py <programme.py> [arguments]")
    programme = sys.argv[1:]
    print(time.strftime("%H:%M:%S"), "Démarrage de", " ".join(programme), flush=True)
    enfant = subprocess.Popen([sys.executable, "-u", *programme])

    def relayer(signum, frame):
        print(time.strftime("%H:%M:%S"), "Arrêt demandé par Docker : arrêt propre du programme", flush=True)
        enfant.send_signal(signal.SIGINT)

    signal.signal(signal.SIGTERM, relayer)
    signal.signal(signal.SIGINT, relayer)
    code = enfant.wait()
    print(time.strftime("%H:%M:%S"), f"Le programme s'est arrêté (code {code})", flush=True)
    sys.exit(code)


if __name__ == "__main__":
    main()
