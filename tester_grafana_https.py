"""
Étape S5 : tests de sécurité de Grafana (HTTPS) et de l'autorité de certification.
Aucun test ne modifie Grafana.

  1. Grafana répond en HTTPS, certificat vérifié avec notre autorité, en TLS 1.3.
  2. Une requête en HTTP simple (non chiffrée) n'est pas servie.
  3. Un client limité à TLS 1.2 est refusé (version minimale : TLS 1.3).
  4. Le cookie de session porte les protections Secure, HttpOnly et SameSite=Strict.
  5. Contrainte de noms : un certificat pour un autre nom (www.google.com), signé avec la
     vraie clé de notre autorité, est refusé. Le certificat est fabriqué en mémoire,
     uniquement pour le test, et n'est jamais écrit sur le disque.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python tester_grafana_https.py
"""

import datetime
import http.client
import json
import os
import ssl
import sys
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from cryptography.x509.verification import PolicyBuilder, Store, VerificationError
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent
load_dotenv(RACINE / ".env")
CA_CRT = RACINE / "certs" / "ca" / "ca.crt"
CA_KEY = RACINE / "certs" / "ca" / "ca.key"
GRAFANA_CRT = RACINE / "certs" / "grafana" / "grafana.crt"
HOTE = "localhost"
PORT = int(os.getenv("GRAFANA_PORT_HOTE", "3000"))

echecs = 0


def resultat(ok, texte, detail=""):
    global echecs
    echecs += not ok
    print(f"  {'OK    ' if ok else 'ÉCHEC '} {texte}" + (f"\n         {detail}" if detail else ""))


def contexte(**options):
    ctx = ssl.create_default_context(cafile=str(CA_CRT))
    for nom, valeur in options.items():
        setattr(ctx, nom, valeur)
    return ctx


def certificat_pirate(cle_ca, cert_ca, nom):
    """Certificat complet et bien formé pour `nom`, signé avec la vraie clé de l'autorité."""
    cle = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    maintenant = datetime.datetime.now(datetime.timezone.utc)
    return (x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, nom)]))
            .issuer_name(cert_ca.subject).public_key(cle.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(maintenant).not_valid_after(maintenant + datetime.timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(nom)]), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=True, key_encipherment=True,
                                         content_commitment=False, data_encipherment=False,
                                         key_agreement=False, key_cert_sign=False, crl_sign=False,
                                         encipher_only=False, decipher_only=False), critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(cle.public_key()), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(cle_ca.public_key()),
                           critical=False)
            .sign(cle_ca, hashes.SHA256()))


def verifier(cert_ca, cert, nom):
    """Vérification complète (chaîne, dates, usages, contrainte de noms) ; renvoie l'erreur ou None."""
    try:
        PolicyBuilder().store(Store([cert_ca])).build_server_verifier(x509.DNSName(nom)).verify(cert, [])
        return None
    except VerificationError as e:
        return str(e)


def main():
    print("1. HTTPS vérifié")
    try:
        conn = http.client.HTTPSConnection(HOTE, PORT, context=contexte(), timeout=10)
        conn.request("GET", "/api/health")
        version = conn.sock.version()              # version TLS négociée pour cette connexion
        reponse = conn.getresponse()
        reponse.read()
        resultat(reponse.status == 200 and version == "TLSv1.3",
                 f"Grafana répond en HTTPS ({version}), certificat vérifié par notre autorité")
        conn.close()
    except (OSError, ssl.SSLError) as e:
        resultat(False, "connexion HTTPS impossible", str(e))

    print("2. HTTP simple, sans chiffrement")
    try:
        conn = http.client.HTTPConnection(HOTE, PORT, timeout=10)
        conn.request("GET", "/api/health")
        reponse = conn.getresponse()
        corps = reponse.read().decode(errors="replace").strip()
        resultat(reponse.status != 200, f"non servi (réponse {reponse.status} : {corps[:70]})",
                 "" if reponse.status != 200 else "Grafana a répondu en clair")
    except OSError as e:
        resultat(True, f"non servi ({type(e).__name__})")

    print("3. Client limité à TLS 1.2")
    try:
        conn = http.client.HTTPSConnection(HOTE, PORT, timeout=10,
                                           context=contexte(maximum_version=ssl.TLSVersion.TLSv1_2))
        conn.request("GET", "/api/health")
        conn.getresponse().read()
        resultat(False, "accepté", "Grafana accepte encore TLS 1.2")
    except (ssl.SSLError, OSError) as e:
        resultat(True, f"refusé ({getattr(e, 'reason', None) or type(e).__name__})")

    print("4. Cookie de session")
    try:
        conn = http.client.HTTPSConnection(HOTE, PORT, context=contexte(), timeout=10)
        conn.request("POST", "/login",
                     body=json.dumps({"user": "admin", "password": os.getenv("GRAFANA_ADMIN_PASSWORD", "")}),
                     headers={"Content-Type": "application/json"})
        reponse = conn.getresponse()
        reponse.read()
        cookies = [c for c in reponse.headers.get_all("Set-Cookie") or [] if c.startswith("grafana_session=")]
        if reponse.status != 200 or not cookies:
            resultat(False, f"connexion admin impossible (réponse {reponse.status})")
        else:
            attributs = {a.strip().split("=")[0].lower(): a.strip() for a in cookies[0].split(";")[1:]}
            for attendu, cle in (("Secure", "secure"), ("HttpOnly", "httponly"), ("SameSite=Strict", "samesite")):
                present = attributs.get(cle, "").lower() == attendu.lower()
                resultat(present, f"{attendu:<16} présent", "" if present else f"cookie : {attributs}")
        conn.close()
    except (OSError, ssl.SSLError) as e:
        resultat(False, "connexion HTTPS impossible", str(e))

    print("5. Contrainte de noms de l'autorité")
    cert_ca = x509.load_pem_x509_certificate(CA_CRT.read_bytes())
    erreur = verifier(cert_ca, x509.load_pem_x509_certificate(GRAFANA_CRT.read_bytes()), HOTE)
    resultat(erreur is None, "le vrai certificat de Grafana est accepté pour localhost", erreur or "")
    cle_ca = serialization.load_pem_private_key(CA_KEY.read_bytes(), password=None)
    erreur = verifier(cert_ca, certificat_pirate(cle_ca, cert_ca, "www.google.com"), "www.google.com")
    resultat(erreur is not None, "un certificat pour www.google.com, signé avec NOTRE clé, est refusé",
             f"({erreur})" if erreur else "accepté : l'autorité n'a pas de contrainte de noms")

    print(f"\n{'Tous les tests sont passés.' if not echecs else f'{echecs} test(s) en échec.'}")
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
