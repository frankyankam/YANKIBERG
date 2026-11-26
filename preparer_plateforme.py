"""
Préparation de l'interface web de la plateforme (service « plateforme »).

1. Génère dans .env, s'ils manquent (rien n'est remplacé) :
     PLATEFORME_MOT_DE_PASSE   mot de passe du compte « analyste » de l'interface
     PLATEFORME_CLE_SESSION    clé qui signe les cookies de session
     PLATEFORME_PG_PASSWORD    mot de passe du compte PostgreSQL « plateforme »
     PLATEFORME_UID            ton numéro d'utilisateur Linux (le conteneur lit ainsi sa clé privée)
   Les noms sont ajoutés à .env.example, sans les valeurs.
2. PostgreSQL (TLS vérifié, compte pfe_admin) : compte « plateforme », en LECTURE SEULE sur
   barres, actualites, actualites_symboles et sante_plateforme.
3. Certificat HTTPS de l'interface, signé par l'autorité de la plateforme, pour localhost et
   127.0.0.1 (noms permis par la contrainte de noms de l'autorité) : certs/plateforme/.
   Il n'est créé que s'il n'existe pas (option --forcer pour le refaire).
4. Vérifications : le compte lit les barres, ne peut pas les modifier ; le certificat est valide.

Aucun secret n'est affiché. Relançable sans risque.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python preparer_plateforme.py
"""

import argparse
import datetime
import ipaddress
import os
import secrets
import sys
from pathlib import Path

import psycopg
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from cryptography.x509.verification import PolicyBuilder, Store
from dotenv import dotenv_values
from psycopg import sql

from config_postgres import config_postgres

FICHIER_ENV = Path(".env")
FICHIER_EXEMPLE = Path(".env.example")
CA_CRT, CA_KEY = Path("certs/ca/ca.crt"), Path("certs/ca/ca.key")
DOSSIER_CERT = Path("certs/plateforme")
TABLES = ["barres", "actualites", "actualites_symboles", "sante_plateforme"]


def ajouter_lignes(fichier, lignes):
    contenu = fichier.read_text(encoding="utf-8") if fichier.exists() else ""
    if contenu and not contenu.endswith("\n"):
        contenu += "\n"
    fichier.write_text(contenu + "".join(l + "\n" for l in lignes), encoding="utf-8")


def preparer_env():
    env = dotenv_values(FICHIER_ENV)
    valeurs = {"PLATEFORME_MOT_DE_PASSE": secrets.token_urlsafe(18),
               "PLATEFORME_CLE_SESSION": secrets.token_hex(32),
               "PLATEFORME_PG_PASSWORD": secrets.token_hex(24),
               "PLATEFORME_UID": str(os.getuid())}
    manquants = [n for n in valeurs if not env.get(n)]
    if manquants:
        ajouter_lignes(FICHIER_ENV, [f"{n}={valeurs[n]}" for n in manquants])
        os.chmod(FICHIER_ENV, 0o600)
        print(f"Ajouté à .env : {', '.join(manquants)}")
    exemple = dotenv_values(FICHIER_EXEMPLE) if FICHIER_EXEMPLE.exists() else {}
    absents = [n for n in valeurs if n not in exemple]
    if absents:
        ajouter_lignes(FICHIER_EXEMPLE, [f"{n}=" for n in absents])
    return dotenv_values(FICHIER_ENV)


def preparer_postgres(env):
    with psycopg.connect(**config_postgres("pfe_admin"), autocommit=True) as conn:
        existe = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'plateforme'").fetchone()
        conn.execute(sql.SQL("{} ROLE plateforme WITH LOGIN PASSWORD {}").format(
            sql.SQL("ALTER" if existe else "CREATE"), sql.Literal(env["PLATEFORME_PG_PASSWORD"])))
        conn.execute("ALTER ROLE plateforme SET default_transaction_read_only = on")
        conn.execute("GRANT CONNECT ON DATABASE pfe TO plateforme")
        conn.execute("GRANT USAGE ON SCHEMA public TO plateforme")
        conn.execute(sql.SQL("GRANT SELECT ON {} TO plateforme").format(
            sql.SQL(", ").join(sql.Identifier(t) for t in TABLES)))
    print("PostgreSQL : compte plateforme prêt (lecture seule).")


def creer_certificat(forcer):
    crt, cle = DOSSIER_CERT / "plateforme.crt", DOSSIER_CERT / "plateforme.key"
    if crt.exists() and not forcer:
        print("Certificat de l'interface : existe déjà (--forcer pour le refaire).")
        return crt
    cert_ca = x509.load_pem_x509_certificate(CA_CRT.read_bytes())
    cle_ca = serialization.load_pem_private_key(CA_KEY.read_bytes(), password=None)
    cle_srv = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    maintenant = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost"),
                                     x509.NameAttribute(NameOID.ORGANIZATION_NAME, "Plateforme marches PFE")]))
            .issuer_name(cert_ca.subject).public_key(cle_srv.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(maintenant - datetime.timedelta(minutes=5))
            .not_valid_after(maintenant + datetime.timedelta(days=365))
            .add_extension(x509.SubjectAlternativeName([
                x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=True, key_encipherment=True, content_commitment=False,
                                         data_encipherment=False, key_agreement=False, key_cert_sign=False,
                                         crl_sign=False, encipher_only=False, decipher_only=False), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(cle_srv.public_key()), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(cle_ca.public_key()), critical=False)
            .sign(cle_ca, hashes.SHA256()))
    DOSSIER_CERT.mkdir(parents=True, exist_ok=True)
    crt.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    cle.write_bytes(cle_srv.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                          serialization.NoEncryption()))
    os.chmod(cle, 0o600)
    print(f"Certificat de l'interface créé : {crt} (localhost, 127.0.0.1, valable 365 jours)")
    return crt


def verifier(env, crt):
    echecs = 0
    parametres = {**config_postgres("pfe_admin"), "user": "plateforme", "password": env["PLATEFORME_PG_PASSWORD"]}
    with psycopg.connect(**parametres) as conn:
        n, = conn.execute("SELECT count(*) FROM barres").fetchone()
        print(f"  OK      le compte plateforme lit les barres ({n})")
        try:
            with conn.transaction():
                conn.execute("DELETE FROM barres WHERE false")
            echecs += 1
            print("  ERREUR  le compte plateforme peut modifier les barres")
        except (psycopg.errors.InsufficientPrivilege, psycopg.errors.ReadOnlySqlTransaction):
            print("  OK      le compte plateforme ne peut pas modifier les barres")
    cert = x509.load_pem_x509_certificate(crt.read_bytes())
    PolicyBuilder().store(Store([x509.load_pem_x509_certificate(CA_CRT.read_bytes())])) \
        .build_server_verifier(x509.DNSName("localhost")).verify(cert, [])
    print("  OK      le certificat de l'interface est valide pour localhost (signé par l'autorité)")
    return echecs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--forcer", action="store_true", help="refaire le certificat de l'interface")
    args = parser.parse_args()
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    env = preparer_env()
    preparer_postgres(env)
    crt = creer_certificat(args.forcer)
    print("\nVérifications :")
    if verifier(env, crt):
        sys.exit("\nVérification en échec.")
    print("\nInterface prête. Étape suivante : docker compose up -d --build plateforme")


if __name__ == "__main__":
    main()
