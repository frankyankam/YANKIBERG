"""
Étape S2b : fait passer un programme Python sur le port sécurisé de Kafka (9093).

Pour le fichier donné, le script :
  1. remplace le réglage "bootstrap.servers": ... par **config_kafka("<compte>"),
     qui apporte l'adresse du port sécurisé, le compte, son mot de passe et le certificat ;
  2. ajoute la ligne « from config_kafka import config_kafka » sous l'import de confluent_kafka ;
  3. affiche la modification, ligne par ligne, avant de l'enregistrer.

Chaque fichier reçoit le compte qui correspond à son rôle (tableau COMPTES ci-dessous).
Le script refuse d'agir s'il ne trouve pas exactement un réglage "bootstrap.servers",
et ne touche jamais deux fois au même fichier.
Pour annuler une modification : git checkout -- <fichier>

Lancement (racine du projet, un fichier à la fois) :
    python passer_au_port_securise.py adaptateur_binance.py
"""

import difflib
import re
import sys
from pathlib import Path

COMPTES = {
    "adaptateur_binance.py": "adaptateur",
    "adaptateur_finnhub.py": "adaptateur",
    "simulateur_charge.py": "adaptateur",
    "charger_barres.py": "chargeur",
    "creer_topics.py": "admin",
    "lire_topic.py": "admin",
}
IMPORT = "from config_kafka import config_kafka"
REGLAGE = re.compile(r'"bootstrap\.servers"\s*:\s*[^,}\n]+')


def main():
    if len(sys.argv) != 2:
        sys.exit(f"Usage : python {Path(__file__).name} <fichier>   (fichiers prévus : {', '.join(COMPTES)})")
    fichier = Path(sys.argv[1])
    if fichier.name not in COMPTES:
        sys.exit(f"{fichier.name} n'est pas prévu. Fichiers prévus : {', '.join(COMPTES)}")
    if not fichier.exists():
        sys.exit(f"{fichier} introuvable : lance le script depuis la racine du projet.")
    if not Path("config_kafka.py").exists():
        sys.exit("config_kafka.py absent de la racine du projet : copie-le d'abord.")

    compte = COMPTES[fichier.name]
    avant = fichier.read_text(encoding="utf-8")
    if IMPORT in avant:
        sys.exit(f"{fichier} utilise déjà config_kafka : rien à faire.")

    reglages = REGLAGE.findall(avant)
    if len(reglages) != 1:
        sys.exit(f"{len(reglages)} réglage(s) \"bootstrap.servers\" trouvé(s) dans {fichier}, 1 attendu : "
                 "modification à faire à la main, rien n'a été changé.")
    apres = REGLAGE.sub(f'**config_kafka("{compte}")', avant)

    lignes = apres.splitlines(keepends=True)
    position = next((i for i, l in enumerate(lignes) if l.startswith("from confluent_kafka")), None)
    if position is None:
        sys.exit(f"Pas de ligne « from confluent_kafka ... » dans {fichier} : rien n'a été changé.")
    lignes.insert(position + 1, IMPORT + "\n")
    apres = "".join(lignes)

    print(f"Modification de {fichier} (compte Kafka : {compte}) :\n")
    for ligne in difflib.unified_diff(avant.splitlines(), apres.splitlines(),
                                      "avant", "après", lineterm="", n=1):
        print("   " + ligne)
    fichier.write_text(apres, encoding="utf-8")
    print(f"\n{fichier} enregistré. Pour annuler : git checkout -- {fichier}")


if __name__ == "__main__":
    main()
