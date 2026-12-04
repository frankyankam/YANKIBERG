"""
Simule un plantage : tue brutalement (SIGKILL) le programme lancé par lancer.py dans ce conteneur.

Utilisé uniquement par tester_reprise.py, via « docker exec <conteneur> python /opt/ingestion/simuler_panne.py ».
Le programme meurt sans pouvoir rien envoyer, exactement comme lors d'un vrai plantage ;
lancer.py s'arrête alors, et Docker doit relancer le conteneur seul.
"""

import os
import signal
from pathlib import Path


def main():
    tues = 0
    for dossier in Path("/proc").iterdir():
        if not dossier.name.isdigit() or int(dossier.name) in (1, os.getpid()):
            continue
        try:
            commande = (dossier / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="ignore")
        except OSError:
            continue
        if ".py" in commande and "lancer.py" not in commande and "simuler_panne.py" not in commande:
            os.kill(int(dossier.name), signal.SIGKILL)
            print("Processus tué :", commande.strip())
            tues += 1
    if tues == 0:
        print("Aucun programme trouvé à tuer.")


if __name__ == "__main__":
    main()
