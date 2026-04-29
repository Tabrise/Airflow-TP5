-- Création de la base de données dédiée aux données qualité de l'air
CREATE DATABASE qualite_air;

\connect qualite_air;

CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id            SERIAL      PRIMARY KEY,
    location      TEXT        NOT NULL,
    city          TEXT,
    country       TEXT        NOT NULL,
    latitude      NUMERIC(9, 6),
    longitude     NUMERIC(9, 6),
    parameter     TEXT        NOT NULL,
    value         NUMERIC,
    unit          TEXT,
    last_updated  TIMESTAMP,
    fetched_at    TIMESTAMP   NOT NULL,
    CONSTRAINT measurements_unique UNIQUE (location, parameter, last_updated)
);
