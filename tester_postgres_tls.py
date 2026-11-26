"""
Étape S4 : tests de sécurité de PostgreSQL. Aucun test ne modifie la base.

  1. Chaque compte se connecte en TLS vérifié (verify-full) ; la session est bien chiffrée.
  2. Une connexion SANS chiffrement est refusée, même avec le bon mot de passe.
  3. Un serveur dont le certificat n'est pas signé par notre autorité est refusé
     (simulé avec une fausse autorité créée pour le test).
  4. Un serveur joint sous un nom absent du certificat est refusé (protection contre
     un imposteur qui aurait un certificat valable, mais pour un autre nom).
  5. Grafana : sa source de données répond, et ses connexions à PostgreSQL sont chiffrées.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python tester_postgres_tls.py
"""

import base64
import datetime
import json
import os
import ssl
import sys
import tempfile
import urllib.request
from pathlib import Path

import psycopg
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from config_postgres import MOTS_DE_PASSE, config_postgres

echecs = 0


def resultat(ok, texte, detail=""):
    global echecs
    echecs += not ok
    print(f"  {'OK    ' if ok else 'ÉCHEC '} {texte}" + (f"\n         {detail}" if detail and not ok else ""))


def refusee(**parametres):
    """Tente une connexion ; renvoie le message d'erreur si elle est refusée, None si elle réussit."""
    try:
        psycopg.connect(**parametres).close()
        return None
    except psycopg.OperationalError as e:
        return str(e).strip().splitlines()[-1] if str(e).strip() else repr(e)


def fausse_autorite(dossier):
    """Crée un certificat d'autorité qui n'a rien à voir avec la nôtre."""
    cle = ec.generate_private_key(ec.SECP256R1())
    sujet = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Fausse autorite de test")])
    maintenant = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(sujet).issuer_name(sujet)
            .public_key(cle.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(maintenant).not_valid_after(maintenant + datetime.timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(cle, hashes.SHA256()))
    chemin = Path(dossier) / "fausse_ca.crt"
    chemin.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(chemin)


def main():
    print("1. Connexions TLS vérifiées")
    for compte in MOTS_DE_PASSE:
        try:
            with psycopg.connect(**config_postgres(compte)) as conn:
                chiffre, version = conn.execute(
                    "SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()").fetchone()
            resultat(chiffre, f"{compte:<16} connecté, session chiffrée ({version})")
        except psycopg.OperationalError as e:
            resultat(False, f"{compte:<16} ne se connecte pas", str(e).strip())

    base = config_postgres("ecrivain_barres")

    print("2. Connexion sans chiffrement")
    erreur = refusee(**{**base, "sslmode": "disable", "sslrootcert": None})
    resultat(erreur is not None, "refusée par PostgreSQL malgré le bon mot de passe",
             "la connexion non chiffrée a été ACCEPTÉE")
    if erreur:
        print(f"         ({erreur})")

    with tempfile.TemporaryDirectory() as dossier:
        print("3. Serveur non signé par notre autorité")
        erreur = refusee(**{**base, "sslrootcert": fausse_autorite(dossier)})
        resultat(erreur is not None, "refusé par le client avant l'envoi du mot de passe",
                 "le client a fait confiance à une autre autorité")
        if erreur:
            print(f"         ({erreur})")

    print("4. Serveur joint sous un nom absent du certificat")
    # hostaddr : adresse réellement jointe ; host : nom que le certificat doit porter
    erreur = refusee(**{**base, "host": "faux-serveur.exemple", "hostaddr": "127.0.0.1"})
    resultat(erreur is not None, "refusé par le client (nom non conforme)",
             "le client a accepté un certificat qui ne porte pas ce nom")
    if erreur:
        print(f"         ({erreur})")

    print("5. Grafana")
    port = os.getenv("GRAFANA_PORT_HOTE", "3000")
    identifiants = base64.b64encode(f"admin:{os.getenv('GRAFANA_ADMIN_PASSWORD', '')}".encode()).decode()
    requete = urllib.request.Request(f"https://localhost:{port}/api/datasources/uid/pg-barres/health",
                                     headers={"Authorization": f"Basic {identifiants}"})
    # Grafana est en HTTPS (étape S5) : son certificat est vérifié avec notre autorité
    contexte = ssl.create_default_context(cafile=config_postgres("pfe_admin")["sslrootcert"])
    try:
        with urllib.request.urlopen(requete, timeout=20, context=contexte) as reponse:
            corps = json.load(reponse)
        resultat(corps.get("status") == "OK", f"source de données : {corps.get('message')}", str(corps))
    except urllib.error.HTTPError as e:
        resultat(False, "source de données en erreur", e.read().decode(errors="replace")[:300])
    except OSError as e:
        resultat(False, "Grafana injoignable", str(e))

    with psycopg.connect(**config_postgres("pfe_admin")) as conn:
        sessions = conn.execute(
            "SELECT s.ssl, s.version FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) "
            "WHERE a.usename = 'lecteur_grafana'").fetchall()
    if sessions:
        chiffrees = sum(1 for chiffre_g, _ in sessions if chiffre_g)
        resultat(chiffrees == len(sessions),
                 f"{chiffrees}/{len(sessions)} connexion(s) de Grafana chiffrée(s) ({sessions[0][1]})")
    else:
        print("  (aucune connexion de Grafana ouverte à cet instant : voir le contrôle de la source ci-dessus)")

    print(f"\n{'Tous les tests sont passés.' if not echecs else f'{echecs} test(s) en échec.'}")
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
