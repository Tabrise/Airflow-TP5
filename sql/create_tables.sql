-- =============================================================================
-- Script de création des tables — TP 5 OpenAQ Pipeline
-- =============================================================================

CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id            SERIAL      PRIMARY KEY,

    -- Lieu de mesure
    location      TEXT        NOT NULL,   -- nom de la station de mesure
    city          TEXT,
    country       TEXT        NOT NULL,   -- code pays (ex : FR, DE, US)
    latitude      NUMERIC(9, 6),          -- WGS84, null si absent
    longitude     NUMERIC(9, 6),          -- WGS84, null si absent

    -- Mesure
    parameter     TEXT        NOT NULL,   -- polluant : pm25, pm10, no2, o3, co...
    value         NUMERIC,               -- valeur mesurée
    unit          TEXT,                  -- unité : µg/m³, ppm, ppb...
    last_updated  TIMESTAMP,             -- date/heure de la dernière mesure

    -- Métadonnée d'ingestion
    fetched_at    TIMESTAMP   NOT NULL,  -- horodatage du fetch

    -- Unicité : une même mesure ne doit pas être chargée deux fois
    CONSTRAINT measurements_unique UNIQUE (location, parameter, last_updated)
);

-- Index utiles pour les requêtes analytiques
CREATE INDEX IF NOT EXISTS idx_aq_country   ON air_quality_measurements (country);
CREATE INDEX IF NOT EXISTS idx_aq_parameter ON air_quality_measurements (parameter);
CREATE INDEX IF NOT EXISTS idx_aq_updated   ON air_quality_measurements (last_updated);
