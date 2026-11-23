"""
Compare les scénarios de la simulation Big Data (par exemple 4 et 6 cœurs Spark).

Lit les synthèses produites par analyser_simulation.py
(simulation_resultats_<scenario>.csv) et trace sur un même graphique,
pour chaque scénario, la durée moyenne des lots de l'étage 2 (le goulot)
en fonction du débit, avec la limite du déclencheur (10 s).

Lancement (racine du projet, venv activé ; matplotlib requis) :
    python comparer_scenarios.py                      # tous les simulation_resultats_*.csv
    python comparer_scenarios.py 4coeurs 6coeurs      # scénarios choisis
"""

import csv
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

DECLENCHEUR_S = 10
COULEURS = ["#2b6fe0", "#e07b2b", "#2e9e5b", "#8e44ad"]


def lire(scenario):
    with open(f"simulation_resultats_{scenario}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main():
    scenarios = sys.argv[1:] or sorted(
        p.stem.removeprefix("simulation_resultats_") for p in Path(".").glob("simulation_resultats_*.csv"))
    if not scenarios:
        sys.exit("Aucun fichier simulation_resultats_*.csv : lance d'abord analyser_simulation.py.")

    fig, ax = plt.subplots(figsize=(8, 4.8))
    print(f"{'Scénario':<10} {'Débit maximal tenu':>20}")
    for scenario, couleur in zip(scenarios, COULEURS):
        lignes = lire(scenario)
        debits = [int(l["debit_vise"]) for l in lignes]
        moyennes = [float(l["lot_moyen_etage2_s"]) for l in lignes]
        maximums = [float(l["lot_max_etage2_s"]) for l in lignes]
        ax.plot(debits, moyennes, "o-", color=couleur, label=f"{scenario} : durée moyenne")
        ax.plot(debits, maximums, ":", color=couleur, alpha=0.6, label=f"{scenario} : durée maximale")
        tenus = [d for d, l in zip(debits, lignes) if l["tenu"] == "oui"]
        print(f"{scenario:<10} {max(tenus) if tenus else 0:>14} trades/s")

    ax.axhline(DECLENCHEUR_S, color="#c0392b", linestyle="--", linewidth=1, label="déclencheur : 10 s")
    ax.set_xlabel("débit envoyé (trades par seconde)")
    ax.set_ylabel("durée d'un lot de l'étage 2 (s)")
    ax.set_title("Durée des lots de l'étage 2 (calcul des barres) selon le débit")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8)
    fig.tight_layout()
    sortie = Path("simulation_comparaison.png")
    fig.savefig(sortie, dpi=150)
    print(f"Graphique : {sortie}")


if __name__ == "__main__":
    main()
