"""
Étape S2b, partie Spark : fait passer les deux étages du pipeline sur le port sécurisé de Kafka.

Pour spark/pipeline_qualite.py et spark/barres.py, le script :
  1. remplace chaque .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
     par .options(**options_kafka()), qui apporte le port sécurisé, le compte spark,
     son mot de passe et le certificat (voir spark/config_kafka_spark.py) ;
  2. ajoute « from config_kafka_spark import options_kafka » sous le premier import pyspark ;
  3. affiche les modifications avant de les enregistrer.

Il attend exactement 2 remplacements par fichier (une lecture et une écriture Kafka)
et ne modifie rien s'il trouve autre chose. Pour annuler : git checkout -- spark/<fichier>

Lancement (racine du projet) :
    python passer_spark_au_port_securise.py
"""

import difflib
import sys
from pathlib import Path

FICHIERS = [Path("spark/pipeline_qualite.py"), Path("spark/barres.py")]
ANCIEN = '.option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)'
NOUVEAU = ".options(**options_kafka())"
IMPORT = "from config_kafka_spark import options_kafka"


def preparer(fichier):
    """Renvoie (avant, après) ou arrête le script si le fichier n'a pas la forme attendue."""
    avant = fichier.read_text(encoding="utf-8")
    if IMPORT in avant:
        print(f"{fichier} utilise déjà options_kafka : rien à faire.")
        return None
    nombre = avant.count(ANCIEN)
    if nombre != 2:
        sys.exit(f"{nombre} occurrence(s) de {ANCIEN} dans {fichier}, 2 attendues : rien n'a été changé.")
    lignes = avant.replace(ANCIEN, NOUVEAU).splitlines(keepends=True)
    position = next((i for i, l in enumerate(lignes) if l.startswith("from pyspark")), None)
    if position is None:
        sys.exit(f"Pas de ligne « from pyspark ... » dans {fichier} : rien n'a été changé.")
    lignes.insert(position + 1, IMPORT + "\n")
    return avant, "".join(lignes)


def main():
    if not Path("spark/config_kafka_spark.py").exists():
        sys.exit("spark/config_kafka_spark.py absent : copie-le d'abord dans le dossier spark/.")
    manquants = [f for f in FICHIERS if not f.exists()]
    if manquants:
        sys.exit(f"Introuvable(s) : {', '.join(map(str, manquants))}. Lance le script depuis la racine du projet.")

    # On vérifie les deux fichiers avant d'en modifier un seul.
    modifications = {f: preparer(f) for f in FICHIERS}
    for fichier, resultat in modifications.items():
        if resultat is None:
            continue
        avant, apres = resultat
        print(f"\nModification de {fichier} :")
        for ligne in difflib.unified_diff(avant.splitlines(), apres.splitlines(),
                                          "avant", "après", lineterm="", n=1):
            print("   " + ligne)
        fichier.write_text(apres, encoding="utf-8")
        print(f"{fichier} enregistré.")


if __name__ == "__main__":
    main()
