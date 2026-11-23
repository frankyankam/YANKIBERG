import csv
import statistics
import time

import requests

URL = "https://data-api.binance.vision/api/v3/time"
DUREE = 300            # durée totale de la mesure, en secondes
INTERVALLE = 2         # une mesure toutes les 2 secondes
RESOLUTION = 1         # l'heure de Binance est donnée à la milliseconde près
SEUIL_SAUT = 50        # écart (ms) entre horloge murale et horloge monotone = correction de l'horloge
FICHIER = "mesure_horloge.csv"

session = requests.Session()
session.get(URL)       # ouverture de la connexion à l'avance

mesures = []
sauts = []             # corrections de l'horloge, mesurées sans Binance
invalides = 0          # mesures pendant lesquelles l'horloge a sauté
echecs = 0

debut_mono = time.monotonic()
prec_mur, prec_mono = time.time() * 1000, time.monotonic() * 1000

print(f"Mesure pendant {DUREE} s, une mesure toutes les {INTERVALLE} s...")
while time.monotonic() - debut_mono < DUREE:
    # 1. Détection directe des sauts : temps écoulé selon les deux horloges
    mur, mono = time.time() * 1000, time.monotonic() * 1000
    ecart = (mur - prec_mur) - (mono - prec_mono)
    if abs(ecart) > SEUIL_SAUT:
        sauts.append((round(time.monotonic() - debut_mono), round(ecart)))
    prec_mur, prec_mono = mur, mono

    # 2. Mesure du décalage avec Binance (méthode de Cristian)
    try:
        t0, t0_mono = time.time() * 1000, time.monotonic() * 1000
        serveur = session.get(URL, timeout=5).json()["serverTime"]
        t1, t1_mono = time.time() * 1000, time.monotonic() * 1000
    except requests.RequestException:
        echecs += 1
        time.sleep(INTERVALLE)
        continue

    aller_retour = t1_mono - t0_mono                    # durée réelle, horloge monotone
    if abs((t1 - t0) - aller_retour) > SEUIL_SAUT:      # l'horloge a sauté pendant la mesure
        invalides += 1
        time.sleep(INTERVALLE)
        continue

    decalage = (t0 + t1) / 2 - serveur
    incertitude = aller_retour / 2 + RESOLUTION         # borne de type B
    mesures.append({
        "secondes": round(time.monotonic() - debut_mono, 1),
        "aller_retour_ms": round(aller_retour, 1),
        "decalage_ms": round(decalage, 1),
        "incertitude_ms": round(incertitude, 1),
        "decalage_min_ms": round(decalage - incertitude, 1),
        "decalage_max_ms": round(decalage + incertitude, 1),
    })
    time.sleep(INTERVALLE)

# Enregistrement
with open(FICHIER, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=mesures[0].keys())
    writer.writeheader()
    writer.writerows(mesures)

# Synthèse
decalages = [m["decalage_ms"] for m in mesures]
allers_retours = [m["aller_retour_ms"] for m in mesures]
meilleure = min(mesures, key=lambda m: m["aller_retour_ms"])

# Vitesse de dérive entre deux corrections : médiane des pentes entre mesures successives,
# en ignorant les intervalles qui contiennent un saut
pentes = []
for a, b in zip(mesures, mesures[1:]):
    variation = b["decalage_ms"] - a["decalage_ms"]
    if abs(variation) < 200:
        pentes.append(variation / (b["secondes"] - a["secondes"]))

print()
print("Mesures valides :", len(mesures), "| invalides (saut pendant la mesure) :", invalides, "| échecs :", echecs)
print(f"Aller-retour (ms)   : min {min(allers_retours):.0f} | médiane {statistics.median(allers_retours):.0f} | max {max(allers_retours):.0f}")
print(f"Décalage (ms)       : min {min(decalages):.0f} | médiane {statistics.median(decalages):.0f} | max {max(decalages):.0f}")
print(f"Dispersion (type A) : écart-type {statistics.stdev(decalages):.0f} ms")
print(f"Meilleure mesure    : {meilleure['decalage_ms']:.0f} ms ± {meilleure['incertitude_ms']:.0f} ms "
      f"(aller-retour {meilleure['aller_retour_ms']:.0f} ms)")
if pentes:
    print(f"Dérive entre sauts  : {statistics.median(pentes):.1f} ms par seconde (médiane)")
print(f"Sauts de l'horloge  : {len(sauts)}")
for seconde, taille in sauts:
    sens = "en arrière" if taille < 0 else "en avant"
    print(f"   à {seconde} s : {abs(taille)} ms {sens}")
if len(sauts) >= 2:
    print(f"Intervalle moyen entre sauts : {(sauts[-1][0] - sauts[0][0]) / (len(sauts) - 1):.0f} s")
print("Détail enregistré dans", FICHIER)