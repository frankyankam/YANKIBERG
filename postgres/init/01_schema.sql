-- Barres de prix calculées par le pipeline (étage 2), une ligne par
-- (source, symbole, horizon, début de fenêtre). Alimentée par charger_barres.py.
-- Une barre est d'abord provisoire (fenêtre ouverte, mise à jour à chaque lot Spark),
-- puis définitive (fenêtre close) : la version définitive la remplace et la fige.
-- Exécuté automatiquement au premier démarrage de PostgreSQL (volume de données vide).
CREATE TABLE barres (
    -- Identité de la barre
    source          text              NOT NULL,
    classe_actif    text              NOT NULL,
    symbole         text              NOT NULL,
    horizon         text              NOT NULL,
    debut_fenetre   timestamptz       NOT NULL,
    fin_fenetre     timestamptz       NOT NULL,

    -- Prix (OHLC)
    ouverture       double precision  NOT NULL,
    plus_haut       double precision  NOT NULL,
    plus_bas        double precision  NOT NULL,
    cloture         double precision  NOT NULL,

    -- Volumes
    volume          double precision  NOT NULL,
    montant_usd     double precision  NOT NULL,
    nb_trades       integer           NOT NULL,
    volume_achat    double precision,             -- vide pour Finnhub (sens non fourni)
    volume_vente    double precision,             -- vide pour Finnhub (sens non fourni)
    vwap            double precision  NOT NULL,

    -- Statut : false = barre en cours de formation, true = barre close et figée
    definitive      boolean           NOT NULL,

    -- Traçabilité : heure d'écriture en base (latence = charge_le - fin_fenetre)
    charge_le       timestamptz       NOT NULL DEFAULT now(),

    -- Clé unique de l'upsert, et index des requêtes Grafana
    PRIMARY KEY (source, symbole, horizon, debut_fenetre),

    -- On écarte l'impossible, comme le contrôle qualité de l'étage 1
    CHECK (source IN ('binance', 'finnhub')),
    CHECK (horizon IN ('10s', '1min', '5min')),
    CHECK (nb_trades > 0),
    CHECK (volume > 0),
    CHECK (plus_bas <= plus_haut)
);