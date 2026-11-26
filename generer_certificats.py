"""
Étape S1 de la sécurisation : autorité de certification et certificats TLS.

Crée dans certs/ (dossier exclu de Git) :
  certs/ca/ca.crt            certificat de l'autorité : distribué à tous les clients
  certs/ca/ca.key            clé privée de l'autorité : la pièce la plus sensible, à ne jamais copier ailleurs
  certs/kafka/kafka.crt      certificat du broker Kafka (noms : broker, localhost, 127.0.0.1)
  certs/kafka/kafka.key      sa clé privée
  certs/kafka/kafka.p12      même clé + certificat au format PKCS12, protégé par mot de passe (lu par Java)
  certs/postgres/server.crt  certificat de PostgreSQL (noms : postgres, localhost, 127.0.0.1)
  certs/postgres/server.key  sa clé privée
  certs/grafana/grafana.crt  certificat de Grafana (noms : grafana, localhost, 127.0.0.1)
  certs/grafana/grafana.key  sa clé privée

Chaque certificat porte les noms par lesquels les clients joignent le service :
le nom du conteneur (réseau interne Docker) et localhost (programmes de la machine).
Un client TLS refuse la connexion si le nom qu'il a appelé n'est pas dans le certificat.

Le mot de passe du fichier PKCS12 est lu dans .env (KAFKA_KEYSTORE_PASSWORD).

Lancement (racine du projet, venv activé ; pip install cryptography) :
    python generer_certificats.py
    python generer_certificats.py --forcer     # recrée TOUT, y compris l'autorité
"""

import argparse
import datetime
import ipaddress
import os
import shutil
import sys
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from dotenv import load_dotenv

DOSSIER = Path("certs")
DUREE_AUTORITE_JOURS = 3 * 365
DUREE_SERVEUR_JOURS = 365
TAILLE_CLE = 3072              # RSA 3072 bits : recommandation de l'ANSSI au-delà de 2030
ORGANISATION = "Plateforme marches PFE"

SERVICES = {
    "kafka": {"fichier": "kafka", "noms": ["broker", "localhost"]},
    "postgres": {"fichier": "server", "noms": ["postgres", "localhost"]},
    "grafana": {"fichier": "grafana", "noms": ["grafana", "localhost"]},
}
# Noms pour lesquels l'autorité a le droit de signer (contrainte de noms, voir creer_autorite)
NOMS_AUTORISES = sorted({n for conf in SERVICES.values() for n in conf["noms"]})


def nouvelle_cle():
    return rsa.generate_private_key(public_exponent=65537, key_size=TAILLE_CLE)


def nom(cn):
    return x509.Name([
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, ORGANISATION),
        x509.NameAttribute(NameOID.COMMON_NAME, cn),
    ])


def ecrire_cle(cle, chemin):
    """Clé privée au format PKCS#8 (le seul accepté par Kafka en PEM), lisible par son propriétaire seul."""
    chemin.write_bytes(cle.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ))
    os.chmod(chemin, 0o600)


def ecrire_certificat(cert, chemin):
    chemin.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def creer_autorite(maintenant):
    cle = nouvelle_cle()
    sujet = nom(f"{ORGANISATION} - autorite de certification")
    cert = (
        x509.CertificateBuilder()
        .subject_name(sujet)
        .issuer_name(sujet)
        .public_key(cle.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(maintenant - datetime.timedelta(minutes=5))
        .not_valid_after(maintenant + datetime.timedelta(days=DUREE_AUTORITE_JOURS))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(digital_signature=True, key_cert_sign=True, crl_sign=True,
                                     content_commitment=False, key_encipherment=False,
                                     data_encipherment=False, key_agreement=False,
                                     encipher_only=False, decipher_only=False), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(cle.public_key()), critical=False)
        # Contrainte de noms : l'autorité ne peut signer QUE pour les noms de la plateforme.
        # Même si sa clé était volée, un certificat pour un autre nom (une banque, google.com...)
        # serait refusé par les navigateurs et les clients TLS. Indispensable dès que l'on
        # ajoute cette autorité aux autorités de confiance de Windows.
        .add_extension(x509.NameConstraints(
            permitted_subtrees=[x509.DNSName(n) for n in NOMS_AUTORISES]
                               + [x509.IPAddress(ipaddress.ip_network("127.0.0.1/32"))],
            excluded_subtrees=None), critical=True)
        .sign(cle, hashes.SHA256())
    )
    return cle, cert


def creer_certificat_serveur(noms, cle_ca, cert_ca, maintenant):
    cle = nouvelle_cle()
    sans = [x509.DNSName(n) for n in noms] + [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    cert = (
        x509.CertificateBuilder()
        .subject_name(nom(noms[0]))
        .issuer_name(cert_ca.subject)
        .public_key(cle.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(maintenant - datetime.timedelta(minutes=5))
        .not_valid_after(maintenant + datetime.timedelta(days=DUREE_SERVEUR_JOURS))
        .add_extension(x509.SubjectAlternativeName(sans), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.KeyUsage(digital_signature=True, key_encipherment=True,
                                     content_commitment=False, data_encipherment=False,
                                     key_agreement=False, key_cert_sign=False, crl_sign=False,
                                     encipher_only=False, decipher_only=False), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(cle.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(cle_ca.public_key()), critical=False)
        .sign(cle_ca, hashes.SHA256())
    )
    return cle, cert


def main():
    parser = argparse.ArgumentParser(description="Crée l'autorité de certification et les certificats TLS.")
    parser.add_argument("--forcer", action="store_true",
                        help="supprime et recrée tous les certificats, y compris l'autorité")
    args = parser.parse_args()

    load_dotenv(Path(".env"))       # le .env du dossier où l'on lance le script (racine du projet)
    mot_de_passe_p12 = os.getenv("KAFKA_KEYSTORE_PASSWORD")
    if not mot_de_passe_p12:
        sys.exit("KAFKA_KEYSTORE_PASSWORD absent de .env (génère-le avec : openssl rand -hex 24).")

    if DOSSIER.exists():
        if not args.forcer:
            sys.exit("Le dossier certs/ existe déjà. Recréer l'autorité invaliderait tous les certificats "
                     "en service : relance avec --forcer seulement si c'est voulu.")
        shutil.rmtree(DOSSIER)

    maintenant = datetime.datetime.now(datetime.timezone.utc)
    (DOSSIER / "ca").mkdir(parents=True)
    cle_ca, cert_ca = creer_autorite(maintenant)
    ecrire_cle(cle_ca, DOSSIER / "ca" / "ca.key")
    ecrire_certificat(cert_ca, DOSSIER / "ca" / "ca.crt")
    print(f"Autorité de certification : certs/ca/ca.crt (valable {DUREE_AUTORITE_JOURS} jours, "
          f"limitée aux noms : {', '.join(NOMS_AUTORISES)}, 127.0.0.1)")

    for service, conf in SERVICES.items():
        dossier = DOSSIER / service
        dossier.mkdir()
        cle, cert = creer_certificat_serveur(conf["noms"], cle_ca, cert_ca, maintenant)
        ecrire_cle(cle, dossier / f"{conf['fichier']}.key")
        ecrire_certificat(cert, dossier / f"{conf['fichier']}.crt")
        if service == "kafka":
            (dossier / "kafka.p12").write_bytes(pkcs12.serialize_key_and_certificates(
                name=b"kafka", key=cle, cert=cert, cas=[cert_ca],
                encryption_algorithm=serialization.BestAvailableEncryption(mot_de_passe_p12.encode()),
            ))
            os.chmod(dossier / "kafka.p12", 0o600)
        print(f"{service:<9} : certs/{service}/{conf['fichier']}.crt  noms : {', '.join(conf['noms'])}, 127.0.0.1")

    print(f"\nCertificats valables {DUREE_SERVEUR_JOURS} jours. Ne jamais publier le dossier certs/.")


if __name__ == "__main__":
    main()
