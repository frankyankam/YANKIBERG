# Yankiberg

**Plateforme Big Data d'analyse des marchés financiers en temps réel**

Projet de fin d'études, Master 2 Data & Intelligence Artificielle, Institut F2I, 2026.
Auteur : Frank Yankam.

Yankiberg collecte en continu les transactions réelles de 50 paires de cryptomonnaies (Binance) et de 40 actions américaines (Finnhub), contrôle leur qualité, les agrège en barres de prix sur trois horizons, puis les restitue à un analyste dans une interface web dédiée, avec les actualités de chaque symbole. Toute la plateforme repose sur des logiciels libres, dans une architecture Kappa, et chaque résultat annoncé ci-dessous a été mesuré.

![Yankiberg : BTCUSDT en barres d'une minute, classements et actualités](docs/img/yankiberg.png)

## Sommaire

- [Ce que fait la plateforme](#ce-que-fait-la-plateforme)
- [Architecture](#architecture)
- [Résultats mesurés](#résultats-mesurés)
- [Technologies](#technologies)
- [Installation](#installation)
- [Utilisation](#utilisation)
- [Tests et vérifications](#tests-et-vérifications)
- [Sécurité](#sécurité)
- [Limites et perspectives](#limites-et-perspectives)
- [Structure du dépôt](#structure-du-dépôt)

## Ce que fait la plateforme

- **Collecte en temps réel** des trades de Binance (50 paires, univers mis à jour par des règles mesurables) et de Finnhub (40 grandes capitalisations américaines), convertis dans un format commun de 11 champs.
- **Contrôle de la qualité** : 12 règles de validité, dédoublonnage prouvé, watermark propre à chaque source. Le principe : écarter l'impossible, jamais l'inhabituel.
- **Barres de prix** de 10 secondes, 1 minute et 5 minutes (ouverture, plus haut, plus bas, clôture, volume, VWAP), avec la bougie en cours de formation mise à jour en direct.
- **Interface Yankiberg** : liste des symboles, chandeliers en direct, classements du marché, actualités du symbole et état de la plateforme, sur un seul écran.
- **Supervision** : Airflow contrôle chaque maillon de la chaîne toutes les 5 minutes ; Grafana affiche l'état des services, alerte en cas de panne et surveille Airflow lui-même.
- **Actualités financières** collectées toutes les 30 minutes et reliées aux symboles suivis.
- **Reprise automatique** : chaque service est relancé seul par Docker après un plantage, dans l'ordre de démarrage voulu.

## Architecture

![Architecture de Yankiberg](docs/img/architecture.png)

Une architecture **Kappa** : toutes les données passent par un journal unique, Kafka, et chaque étape lit un topic pour en écrire un autre. Chaque étape peut ainsi être vérifiée et reconstruite en relisant le journal.

**Le parcours d'un trade** : l'adaptateur le reçoit par WebSocket, le convertit au format commun et le publie dans `trades-bruts`. L'étage 1 de Spark le contrôle et le dédoublonne, puis l'écrit dans `trades-valides` (ou `trades-rejetes`, avec le motif du rejet). L'étage 2 l'intègre aux barres de son symbole, publiées dans `barres`. Le chargeur écrit ces barres dans PostgreSQL de façon idempotente, et Yankiberg et Grafana les affichent.

## Résultats mesurés

| Mesure | Résultat |
|---|---|
| Trades perdus ou dupliqués entre l'adaptateur et la base | aucun, prouvé par des comptages indépendants à chaque étape |
| Barres comparées aux barres officielles de Binance | 511 identiques sur 511, sur 8 champs |
| Dédoublonnage, comparé à une vérification indépendante | 13 633 messages, 7 011 uniques, 6 622 doublons : identique |
| Capacité du pipeline, mesurée sur notre poste | 1 500 trades/s avec 4 cœurs, 3 000 avec 6 cœurs |
| Pic réel observé | environ 690 trades/s, à l'ouverture de New York |
| Relance automatique après un plantage simulé | 3 s pour chacun des quatre services de la chaîne |
| Tentatives de contournement de la sécurité | toutes refusées |

Les valeurs de capacité dépendent de la machine et des réglages ; la méthode de mesure et l'identification du goulot d'étranglement (l'étage des barres) restent valables sur une autre infrastructure.

## Technologies

| Composant | Version | Rôle |
|---|---|---|
| Apache Kafka | 4.3.1, mode KRaft | journal unique des données |
| Apache Spark | 4.2.0, Structured Streaming | contrôle qualité et calcul des barres |
| PostgreSQL | 18.7 | stockage des barres, des actualités et de l'état des services |
| Grafana | 13.3.1 | supervision et alertes |
| Apache Airflow | 3.3.2, LocalExecutor | surveillance et collecte des actualités |
| FastAPI, Uvicorn | 0.165.0, 0.54.0 | serveur de Yankiberg |
| Lightweight Charts | 5.3.0, licence Apache 2.0 | graphiques en chandeliers |
| Python | 3.12 | adaptateurs, chargeur, scripts |
| Docker Compose | | déploiement de toute la plateforme |

## Installation

### Prérequis

- Linux, ou Windows avec WSL2, et Docker (Docker Desktop sous Windows) ;
- au moins 8 Go de mémoire et 6 cœurs disponibles pour Docker ;
- Python 3.12 sur la machine, pour les scripts de préparation ;
- une clé gratuite de l'API Finnhub (https://finnhub.io).

### Étapes

Toutes les commandes se lancent depuis la racine du dépôt, environnement virtuel activé.

**1. Environnement Python**

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

**2. Secrets**

```bash
cp .env.example .env
```

Ouvre `.env` et renseigne chaque variable. Mets ta clé Finnhub dans `FINNHUB_API_KEY`. Pour les autres mots de passe, génère des valeurs aléatoires, une par variable :

```bash
python -c "import secrets; print(secrets.token_hex(24))"
```

`.env` est exclu de Git : il ne doit jamais être commité ni partagé.

**3. Certificats et fichiers de sécurité**

```bash
python generer_certificats.py
python preparer_kafka_securite.py
python preparer_airflow.py
```

**4. Kafka et PostgreSQL, puis comptes, droits et topics**

```bash
docker compose up -d broker postgres
python creer_comptes_kafka.py
python configurer_droits_kafka.py
python creer_topics.py
```

**5. Comptes de la surveillance, des actualités et de l'interface**

```bash
python preparer_surveillance.py
python preparer_actualites.py
python preparer_plateforme.py
```

**6. Toute la plateforme**

```bash
docker compose up -d --build
docker compose ps
```

Le pipeline Spark met une à deux minutes à devenir sain ; les adaptateurs et le chargeur démarrent ensuite automatiquement.

**7. Tableaux de bord et alertes de Grafana**

```bash
python creer_tableau_sante.py
python creer_tableaux_actualites.py
```

**8. Faire confiance à l'autorité de certification de la plateforme** (Windows, une seule fois)

Dans une invite de commandes Windows, depuis le dossier du projet :

```
certutil -user -addstore Root certs\ca\ca.crt
```

L'autorité est limitée aux noms de la plateforme (localhost, broker, postgres, grafana, 127.0.0.1) : elle ne peut pas servir à imiter un autre site.

## Utilisation

| Interface | Adresse |
|---|---|
| Yankiberg | https://localhost:8443 |
| Grafana | https://localhost:3000 |
| Airflow | http://localhost:8090 |
| Spark, cluster | http://localhost:8080 |
| Spark, traitement en cours | http://localhost:4040 |

Tous les ports sont publiés uniquement sur 127.0.0.1 : aucun service n'est joignable depuis une autre machine.

**Commandes utiles**

```bash
docker compose logs -f adaptateur-binance     # suivre un service
docker compose stop spark-pipeline            # arrêter le pipeline proprement
docker compose up -d                          # tout relancer
```

Après une mise à jour de l'univers des symboles :

```bash
docker compose up -d --force-recreate adaptateur-binance
```

La santé de la plateforme se suit dans Grafana, tableau de bord « Santé de la plateforme » :

![Tableau de bord Santé de la plateforme dans Grafana](docs/img/grafana_sante.png)

## Tests et vérifications

| Script | Ce qu'il vérifie |
|---|---|
| `test_controle_qualite.py` | les 12 règles de validité, sur 20 cas construits à la main |
| `verifier_doublons.py` | le dédoublonnage, par une relecture indépendante du topic |
| `comparer_klines.py` | les barres, comparées aux barres officielles de Binance |
| `simulateur_charge.py`, `analyser_simulation.py` | la capacité du pipeline, par paliers de débit |
| `tester_reprise.py` | la relance automatique de chaque service après un plantage simulé |
| `tester_postgres_tls.py`, `tester_grafana_https.py` | le chiffrement et les tentatives de contournement |
| `verifier_secrets.py` | l'absence de secret dans les fichiers suivis par Git |
| `verifier_historique.py` | l'absence de secret dans tout l'historique Git |

## Sécurité

- Chiffrement TLS de la chaîne de données : Kafka (SASL_SSL), PostgreSQL (TLS 1.3, vérification complète du serveur), Grafana et Yankiberg (HTTPS, TLS 1.3).
- Authentification par compte : SCRAM-SHA-512 pour Kafka, SCRAM-SHA-256 pour PostgreSQL.
- Moindre privilège : chaque programme a son propre compte, limité à ses besoins (ACL Kafka, rôles PostgreSQL ; Grafana et Yankiberg en lecture seule).
- Aucun secret dans le code : `.env` et `certs/` sont exclus de Git, et chaque conteneur ne reçoit que son propre mot de passe.
- Chaque protection a été prouvée par une tentative de contournement, qui a échoué.

Restent à traiter pour une mise en production : le chiffrement des échanges internes de Spark et de l'interface d'Airflow, un gestionnaire de secrets, la réplication de Kafka et le renouvellement automatique des certificats.

## Limites et perspectives

- La détection des mouvements anormaux a été démontrée sur données simulées ; son application aux données réelles, avec un seuil propre à la volatilité de chaque symbole, est la principale perspective.
- Les trades manqués lors d'une coupure sont détectés, mais pas encore récupérés par l'API REST de Binance.
- Le flux gratuit de Finnhub ne contient qu'une partie des transactions des actions.
- La plateforme tourne sur une seule machine, avec un seul broker Kafka.

## Structure du dépôt

```
adaptateur_binance.py, adaptateur_finnhub.py   collecte des trades
charger_barres.py                              chargement des barres dans PostgreSQL
config_kafka.py, config_postgres.py            connexions sécurisées, communes à tous les programmes
spark/                                         pipeline Spark (étages 1 et 2) et son lanceur
ingestion/                                     image Docker des adaptateurs et du chargeur
plateforme/                                    interface Yankiberg (FastAPI et page web)
airflow/                                       DAG de surveillance et d'actualités
grafana/                                       sources de données et tableaux de bord
postgres/                                      initialisation de la base et règles d'accès
docker-compose.yaml                            description de toute la plateforme
```

## Note sur les outils utilisés

Un assistant d'intelligence artificielle a servi d'outil de travail pour l'aide à l'écriture du code, la recherche documentaire et la relecture. Les choix d'architecture, les décisions techniques, les tests et la validation de chaque résultat sont ceux de l'auteur.
