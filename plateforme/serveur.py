"""
Yankiberg : l'interface web de la plateforme (API + page web).

L'API lit PostgreSQL (compte « plateforme », lecture seule, TLS vérifié) et sert :
  GET /api/symboles     symboles d'un marché : cours, variation, plus haut, plus bas, volume, VWAP
  GET /api/barres       bougies d'un symbole pour un horizon (10s, 1min, 5min)
  GET /api/flux         flux en direct (Server-Sent Events) : bougies nouvelles ou mises à jour
  GET /api/actualites   actualités d'un symbole
  GET /api/classements  hausses, baisses, plus volatils, plus échangés
  GET /api/sante        dernier état de chaque service (DAG Airflow sante_plateforme)

Sécurité :
  - HTTPS uniquement (certificat signé par l'autorité de la plateforme) ;
  - connexion obligatoire (compte « analyste », mot de passe de .env), cookie de session
    signé, Secure, HttpOnly, SameSite=Strict, valable 8 heures ;
  - 5 échecs de connexion depuis une même adresse : connexion bloquée 5 minutes ;
  - en-têtes de sécurité (CSP, interdiction d'affichage dans un cadre, etc.) ;
  - requêtes SQL paramétrées, symboles et horizons vérifiés.
"""

import hmac
import json
import os
import re
import ssl
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import uvicorn
from fastapi import FastAPI, Form, HTTPException, Query, Request
from fastapi.responses import FileResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.sessions import SessionMiddleware

ICI = Path(__file__).resolve().parent
STATIQUE = ICI / "static"
UTILISATEUR = "analyste"
MOT_DE_PASSE = os.environ.get("PLATEFORME_MOT_DE_PASSE", "")
SOURCES = {"binance", "finnhub"}
HORIZONS = {"10s": 10, "1min": 60, "5min": 300}
HISTORIQUE = {"10s": "3 hours", "1min": "2 days", "5min": "10 days"}   # historique chargé par horizon
SYMBOLE_VALIDE = re.compile(r"^[A-Z0-9.\-]{1,20}$")
DUREE_FLUX_S = 600              # un flux dure 10 minutes, puis le navigateur se reconnecte seul
PERIODE_FLUX_S = 2

PG = {
    "host": os.environ.get("PG_HOTE", "postgres"),
    "port": int(os.environ.get("PG_PORT", "5432")),
    "dbname": "pfe", "user": "plateforme",
    "password": os.environ.get("PLATEFORME_PG_PASSWORD", ""),
    "sslmode": "verify-full",
    "sslrootcert": os.environ.get("CA_PLATEFORME", "/certs/ca.crt"),
    "connect_timeout": 10,
}

app = FastAPI(title="Yankiberg", docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(SessionMiddleware, secret_key=os.environ.get("PLATEFORME_CLE_SESSION", ""),
                   session_cookie="session_plateforme", max_age=8 * 3600,
                   same_site="strict", https_only=True)

ENTETES = {
    "Content-Security-Policy": ("default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
                                "img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; "
                                "base-uri 'self'; form-action 'self'"),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}


@app.middleware("http")
async def entetes_securite(request: Request, suite):
    reponse = await suite(request)
    for nom, valeur in ENTETES.items():
        reponse.headers.setdefault(nom, valeur)
    return reponse


# ---------------------------------------------------------------- connexion
echecs = defaultdict(list)       # adresse -> heures des derniers échecs


def connecte(request: Request):
    return request.session.get("utilisateur") == UTILISATEUR


def exiger_connexion(request: Request):
    if not connecte(request):
        raise HTTPException(status_code=401, detail="connexion requise")


@app.get("/connexion")
def page_connexion():
    return FileResponse(STATIQUE / "connexion.html")


@app.post("/connexion")
def connexion(request: Request, utilisateur: str = Form(...), mot_de_passe: str = Form(...)):
    adresse = request.client.host if request.client else "?"
    maintenant = time.monotonic()
    echecs[adresse] = [t for t in echecs[adresse] if maintenant - t < 300]
    if len(echecs[adresse]) >= 5:
        return RedirectResponse("/connexion?erreur=bloque", status_code=303)
    valide = bool(MOT_DE_PASSE) and hmac.compare_digest(utilisateur.encode(), UTILISATEUR.encode()) \
        and hmac.compare_digest(mot_de_passe.encode(), MOT_DE_PASSE.encode())
    if not valide:
        echecs[adresse].append(maintenant)
        return RedirectResponse("/connexion?erreur=1", status_code=303)
    echecs.pop(adresse, None)
    request.session.clear()
    request.session["utilisateur"] = UTILISATEUR
    return RedirectResponse("/", status_code=303)


@app.post("/deconnexion")
def deconnexion(request: Request):
    request.session.clear()
    return RedirectResponse("/connexion", status_code=303)


@app.get("/")
def accueil(request: Request):
    if not connecte(request):
        return RedirectResponse("/connexion", status_code=303)
    return FileResponse(STATIQUE / "index.html")


# ---------------------------------------------------------------- données
def verifier(source=None, symbole=None, horizon=None):
    if source is not None and source not in SOURCES:
        raise HTTPException(400, "source inconnue")
    if symbole is not None and not SYMBOLE_VALIDE.match(symbole):
        raise HTTPException(400, "symbole invalide")
    if horizon is not None and horizon not in HORIZONS:
        raise HTTPException(400, "horizon inconnu")


def lire(sql, parametres=()):
    with psycopg.connect(**PG) as conn:
        curseur = conn.execute(sql, parametres)
        colonnes = [c.name for c in curseur.description]
        return [dict(zip(colonnes, ligne)) for ligne in curseur.fetchall()]


def nombre(valeur):
    return None if valeur is None else float(valeur)


# Statistiques de chaque symbole sur les 24 heures précédant SA dernière barre d'une minute
# (les actions ne cotent pas la nuit : la période suit les données disponibles).
SQL_SYMBOLES = """
WITH fin AS (
    SELECT symbole, max(debut_fenetre) AS derniere
    FROM barres WHERE source = %(source)s AND horizon = '1min' AND symbole NOT LIKE 'SIM%%'
    GROUP BY symbole
)
SELECT b.symbole,
       max(b.classe_actif) AS classe,
       (array_agg(b.cloture   ORDER BY b.debut_fenetre DESC))[1] AS cours,
       (array_agg(b.ouverture ORDER BY b.debut_fenetre))[1]      AS ouverture,
       max(b.plus_haut) AS haut, min(b.plus_bas) AS bas,
       sum(b.montant_usd) AS montant, sum(b.volume) AS volume, sum(b.nb_trades) AS trades,
       max(f.derniere) AS derniere
FROM barres b JOIN fin f ON f.symbole = b.symbole
WHERE b.source = %(source)s AND b.horizon = '1min' AND b.debut_fenetre > f.derniere - interval '24 hours'
GROUP BY b.symbole
ORDER BY sum(b.montant_usd) DESC NULLS LAST
"""


def symboles(source):
    resultat = []
    for l in lire(SQL_SYMBOLES, {"source": source}):
        cours, ouverture = nombre(l["cours"]), nombre(l["ouverture"])
        volume, montant = nombre(l["volume"]), nombre(l["montant"])
        resultat.append({
            "symbole": l["symbole"], "classe": l["classe"], "cours": cours,
            "variation": (cours / ouverture - 1) * 100 if cours and ouverture else None,
            "haut": nombre(l["haut"]), "bas": nombre(l["bas"]),
            "montant": montant, "trades": int(l["trades"] or 0),
            "vwap": montant / volume if montant and volume else None,
            "derniere": l["derniere"].isoformat() if l["derniere"] else None,
        })
    return resultat


@app.get("/api/symboles")
def api_symboles(request: Request, source: str = "binance"):
    exiger_connexion(request)
    verifier(source=source)
    return symboles(source)


COLONNES_BARRE = ("EXTRACT(EPOCH FROM debut_fenetre)::bigint AS t, ouverture, plus_haut, plus_bas, cloture, "
                  "volume, definitive, charge_le")


def en_bougie(l):
    return {"time": int(l["t"]), "open": float(l["ouverture"]), "high": float(l["plus_haut"]),
            "low": float(l["plus_bas"]), "close": float(l["cloture"]), "volume": float(l["volume"] or 0),
            "definitive": bool(l["definitive"])}


@app.get("/api/barres")
def api_barres(request: Request, source: str, symbole: str, horizon: str = "1min",
               limite: int = Query(600, ge=10, le=3000)):
    exiger_connexion(request)
    verifier(source, symbole, horizon)
    # Seulement l'historique utile à l'horizon, compté depuis la dernière bougie du symbole :
    # sinon l'échelle des prix s'étire sur des semaines et les bougies du jour deviennent minuscules.
    lignes = lire(f"SELECT {COLONNES_BARRE} FROM barres WHERE source = %(s)s AND symbole = %(y)s AND horizon = %(h)s "
                  "AND debut_fenetre > (SELECT max(debut_fenetre) FROM barres "
                  "                     WHERE source = %(s)s AND symbole = %(y)s AND horizon = %(h)s) - %(p)s::interval "
                  "ORDER BY debut_fenetre DESC LIMIT %(l)s",
                  {"s": source, "y": symbole, "h": horizon, "p": HISTORIQUE[horizon], "l": limite})
    return [en_bougie(l) for l in reversed(lignes)]


@app.get("/api/flux")
def api_flux(request: Request, source: str, symbole: str, horizon: str = "1min"):
    """Toutes les 2 secondes, envoie les bougies écrites ou modifiées depuis le dernier envoi."""
    exiger_connexion(request)
    verifier(source, symbole, horizon)

    def evenements():
        debut = time.monotonic()
        depuis = datetime.now(timezone.utc)
        yield "retry: 3000\n\n"
        with psycopg.connect(**PG, autocommit=True) as conn:
            while time.monotonic() - debut < DUREE_FLUX_S:
                curseur = conn.execute(
                    f"SELECT {COLONNES_BARRE} FROM barres WHERE source = %s AND symbole = %s AND horizon = %s "
                    "AND charge_le > %s ORDER BY debut_fenetre", (source, symbole, horizon, depuis))
                colonnes = [c.name for c in curseur.description]
                lignes = [dict(zip(colonnes, l)) for l in curseur.fetchall()]
                if lignes:
                    depuis = max(l["charge_le"] for l in lignes)
                    yield f"data: {json.dumps([en_bougie(l) for l in lignes])}\n\n"
                else:
                    yield ": rien de neuf\n\n"          # commentaire : garde la connexion ouverte
                time.sleep(PERIODE_FLUX_S)

    return StreamingResponse(evenements(), media_type="text/event-stream",
                             headers={"X-Accel-Buffering": "no"})


@app.get("/api/actualites")
def api_actualites(request: Request, symbole: str, limite: int = Query(40, ge=1, le=200)):
    exiger_connexion(request)
    verifier(symbole=symbole)
    lignes = lire("SELECT EXTRACT(EPOCH FROM a.publie_le)::bigint AS t, a.titre, a.source, a.url, a.resume "
                  "FROM actualites a JOIN actualites_symboles s ON s.id = a.id WHERE s.symbole = %s "
                  "ORDER BY a.publie_le DESC LIMIT %s", (symbole, limite))
    return [{"time": int(l["t"]), "titre": l["titre"], "source": l["source"],
             "url": l["url"] if (l["url"] or "").startswith(("https://", "http://")) else None,
             "resume": l["resume"]} for l in lignes]


@app.get("/api/classements")
def api_classements(request: Request, source: str = "binance"):
    exiger_connexion(request)
    verifier(source=source)
    liste = [s for s in symboles(source) if s["variation"] is not None]
    for s in liste:
        s["amplitude"] = (s["haut"] - s["bas"]) / s["bas"] * 100 if s["haut"] and s["bas"] else 0
    return {
        "hausses": sorted([s for s in liste if s["variation"] > 0], key=lambda s: -s["variation"])[:5],
        "baisses": sorted([s for s in liste if s["variation"] < 0], key=lambda s: s["variation"])[:5],
        "volatils": sorted(liste, key=lambda s: -s["amplitude"])[:5],
        "echanges": sorted(liste, key=lambda s: -(s["montant"] or 0))[:5],
    }


@app.get("/api/sante")
def api_sante(request: Request):
    exiger_connexion(request)
    lignes = lire("SELECT DISTINCT ON (service) service, etat, detail, "
                  "EXTRACT(EPOCH FROM (now() - controle_le)) / 60 AS minutes "
                  "FROM sante_plateforme ORDER BY service, controle_le DESC")
    return [{"service": l["service"], "etat": l["etat"], "detail": l["detail"],
             "minutes": round(float(l["minutes"]), 1)} for l in lignes]


app.mount("/static", StaticFiles(directory=STATIQUE), name="static")

if __name__ == "__main__":
    for nom in ("PLATEFORME_MOT_DE_PASSE", "PLATEFORME_CLE_SESSION", "PLATEFORME_PG_PASSWORD"):
        if not os.environ.get(nom):
            raise SystemExit(f"{nom} manquant")
    config = uvicorn.Config(app, host="0.0.0.0", port=8443,
                            ssl_certfile=os.environ.get("CERTIFICAT", "/certs/plateforme/plateforme.crt"),
                            ssl_keyfile=os.environ.get("CLE", "/certs/plateforme/plateforme.key"),
                            server_header=False, proxy_headers=False)
    config.load()
    config.ssl.minimum_version = ssl.TLSVersion.TLSv1_3      # TLS 1.3 minimum, comme le reste de la plateforme
    uvicorn.Server(config).run()
