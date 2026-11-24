"""
Analyse de la simulation Big Data (test de montée en charge).

Relie les paliers du simulateur (simulation_paliers.csv) aux mesures de chaque
lot Spark (spark/execution/mesures/progression_*.csv) et calcule, pour chaque palier :
  - le débit envoyé par le simulateur ;
  - le débit réellement lu par l'étage 1 (contrôle qualité) ;
  - la durée moyenne et maximale des lots, pour l'étage 1 et pour l'étage 2
    (requête la plus lente, celle qui limite le pipeline) ;
  - le retard accumulé : trades envoyés mais pas encore lus par Spark ;
  - un verdict : le pipeline tient-il ce débit ?

Un palier est tenu si la durée moyenne des lots reste sous le déclencheur
(10 s) à chaque étage et si le retard reste sous 2 déclencheurs (20 s de trades).
Le retard est exprimé en secondes de trades : environ 10 s est normal, car le
lot en cours (un déclencheur) n'est pas encore compté comme lu.

Produit un tableau dans le terminal, un CSV de synthèse et un graphique PNG.

Lancement (racine du projet, venv activé ; matplotlib requis) :
    python analyser_simulation.py                                   # dernier fichier de mesures
    python analyser_simulation.py --scenario 4coeurs
    python analyser_simulation.py --mesures spark/execution/mesures/progression_20261120_101500.csv
"""

import argparse
import csv
import sys
from datetime import datetime
from pathlib import Path

DECLENCHEUR_MS = 10_000
RETARD_MAX_S = 2 * DECLENCHEUR_MS / 1000   # au-delà, les trades attendent plus de deux lots
REQUETE_ETAGE1 = "binance"          # requête de l'étage 1 qui reçoit les trades simulés
REQUETES_ETAGE1 = {"binance", "finnhub", "rejets"}


def heure(texte):
    return datetime.fromisoformat(texte.replace("Z", "+00:00"))


def lire_csv(chemin):
    with open(chemin, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def dernier_fichier_mesures():
    fichiers = sorted(Path("spark/execution/mesures").glob("progression_*.csv"))
    if not fichiers:
        sys.exit("Aucun fichier spark/execution/mesures/progression_*.csv.")
    return fichiers[-1]


def moyenne(valeurs):
    return sum(valeurs) / len(valeurs) if valeurs else 0.0


def envoyes_avant(paliers, t):
    """Nombre de trades envoyés par le simulateur jusqu'à l'instant t (débit supposé régulier)."""
    total = 0.0
    for p in paliers:
        debut, fin = heure(p["debut_utc"]), heure(p["fin_utc"])
        if t >= fin:
            total += int(p["envoyes"])
        elif t > debut:
            total += int(p["envoyes"]) * (t - debut).total_seconds() / (fin - debut).total_seconds()
    return total


def lus_avant(lots_etage1, t):
    """Nombre de trades lus par la requête binance de l'étage 1 dans les lots démarrés avant t."""
    return sum(float(l["lignes_entree"]) for l in lots_etage1 if heure(l["heure_utc"]) < t)


def analyser(paliers, mesures):
    lots_etage1 = [m for m in mesures if m["requete"] == REQUETE_ETAGE1]
    debut_simulation = heure(paliers[0]["debut_utc"])
    # Trades déjà lus avant la simulation (vrais trades ou anciens essais) : exclus du retard
    deja_lus = lus_avant(lots_etage1, debut_simulation)

    resultats = []
    for p in paliers:
        debut, fin = heure(p["debut_utc"]), heure(p["fin_utc"])
        duree_s = (fin - debut).total_seconds()
        dans = [m for m in mesures if debut <= heure(m["heure_utc"]) < fin]
        e1 = [m for m in dans if m["requete"] == REQUETE_ETAGE1]
        e2 = [m for m in dans if m["requete"] not in REQUETES_ETAGE1]

        par_requete = {}
        for m in e2:
            par_requete.setdefault(m["requete"], []).append(float(m["duree_lot_ms"]))
        requete_lente, durees_lente = max(par_requete.items(), key=lambda kv: moyenne(kv[1]),
                                          default=("-", []))

        retard_fin = envoyes_avant(paliers, fin) - (lus_avant(lots_etage1, fin) - deja_lus)
        duree_e1 = moyenne([float(m["duree_lot_ms"]) for m in e1])
        duree_e2 = moyenne(durees_lente)
        debit_envoye = int(p["envoyes"]) / duree_s
        retard_s = max(0.0, retard_fin) / debit_envoye if debit_envoye else 0.0
        tenu = (duree_e1 < DECLENCHEUR_MS and duree_e2 < DECLENCHEUR_MS
                and retard_s <= RETARD_MAX_S)

        resultats.append({
            "scenario": p["scenario"],
            "debit_vise": int(p["debit_vise"]),
            "debit_envoye": round(int(p["envoyes"]) / duree_s),
            "debit_lu_etage1": round(sum(float(m["lignes_entree"]) for m in e1) / duree_s),
            "lot_moyen_etage1_s": round(duree_e1 / 1000, 1),
            "lot_max_etage1_s": round(max((float(m["duree_lot_ms"]) for m in e1), default=0) / 1000, 1),
            "requete_la_plus_lente": requete_lente,
            "lot_moyen_etage2_s": round(duree_e2 / 1000, 1),
            "lot_max_etage2_s": round(max(durees_lente, default=0) / 1000, 1),
            "retard_fin_palier": max(0, round(retard_fin)),
            "retard_fin_palier_s": round(retard_s, 1),
            "tenu": "oui" if tenu else "non",
        })
    return resultats


def afficher(resultats):
    print(f"\n{'Visé':>6} {'Envoyé':>7} {'Lu ét.1':>8} | {'Lot ét.1 moy/max':>17} | "
          f"{'Lot ét.2 moy/max':>17} {'(requête la plus lente)':<24} | {'Retard':>8} {'(en s)':>7} | Tenu")
    for r in resultats:
        print(f"{r['debit_vise']:>6} {r['debit_envoye']:>7} {r['debit_lu_etage1']:>8} | "
              f"{r['lot_moyen_etage1_s']:>7} s / {r['lot_max_etage1_s']:>5} s | "
              f"{r['lot_moyen_etage2_s']:>7} s / {r['lot_max_etage2_s']:>5} s {r['requete_la_plus_lente']:<24} | "
              f"{r['retard_fin_palier']:>8} {r['retard_fin_palier_s']:>6} s | {r['tenu']}")
    tenus = [r["debit_vise"] for r in resultats if r["tenu"] == "oui"]
    print(f"\nDébit maximal tenu : {max(tenus)} trades/s" if tenus
          else "\nAucun palier tenu.")


def tracer(resultats, chemin_png):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib absent : graphique non produit (pip install matplotlib).")
        return
    vises = [r["debit_vise"] for r in resultats]
    fig, (g1, g2) = plt.subplots(1, 2, figsize=(12, 4.5))

    g1.plot(vises, [r["debit_envoye"] for r in resultats], "o--", color="#888888", label="envoyé")
    g1.plot(vises, [r["debit_lu_etage1"] for r in resultats], "o-", color="#2b6fe0", label="lu par Spark (étage 1)")
    g1.set_xlabel("débit visé (trades/s)")
    g1.set_ylabel("trades par seconde")
    g1.set_title("Le débit lu décroche quand le pipeline sature")
    g1.legend()
    g1.grid(alpha=0.3)

    g2.plot(vises, [r["lot_moyen_etage1_s"] for r in resultats], "o-", color="#2b6fe0", label="étage 1 (qualité)")
    g2.plot(vises, [r["lot_moyen_etage2_s"] for r in resultats], "o-", color="#e07b2b", label="étage 2 (barres, requête la plus lente)")
    g2.axhline(DECLENCHEUR_MS / 1000, color="#c0392b", linestyle=":", label="déclencheur : 10 s")
    g2.set_xlabel("débit visé (trades/s)")
    g2.set_ylabel("durée moyenne d'un lot (s)")
    g2.set_title("Au-dessus de 10 s, le retard s'accumule")
    g2.legend()
    g2.grid(alpha=0.3)

    fig.tight_layout()
    fig.savefig(chemin_png, dpi=150)
    print(f"Graphique : {chemin_png}")


def main():
    parser = argparse.ArgumentParser(description="Analyse du test de montée en charge.")
    parser.add_argument("--mesures", help="fichier progression_*.csv (défaut : le plus récent)")
    parser.add_argument("--paliers", default="simulation_paliers.csv")
    parser.add_argument("--scenario", help="ne garder que ce scénario (défaut : le dernier joué)")
    args = parser.parse_args()

    chemin_mesures = Path(args.mesures) if args.mesures else dernier_fichier_mesures()
    mesures = lire_csv(chemin_mesures)
    paliers = lire_csv(args.paliers)
    scenario = args.scenario or paliers[-1]["scenario"]
    # Les paliers du scénario qui ont eu lieu pendant ce fichier de mesures
    debut_mesures = min(heure(m["heure_utc"]) for m in mesures)
    paliers = [p for p in paliers if p["scenario"] == scenario and heure(p["debut_utc"]) >= debut_mesures]
    if not paliers:
        sys.exit(f"Aucun palier du scénario « {scenario} » pendant {chemin_mesures}.")

    print(f"Mesures : {chemin_mesures} ({len(mesures)} lots) | scénario : {scenario} | {len(paliers)} paliers")
    resultats = analyser(paliers, mesures)
    afficher(resultats)

    sortie = Path(f"simulation_resultats_{scenario}.csv")
    with open(sortie, "w", newline="", encoding="utf-8") as f:
        ecrivain = csv.DictWriter(f, fieldnames=list(resultats[0]))
        ecrivain.writeheader()
        ecrivain.writerows(resultats)
    print(f"Synthèse : {sortie}")
    tracer(resultats, Path(f"simulation_{scenario}.png"))


if __name__ == "__main__":
    main()