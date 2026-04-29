# TP 5 — Ajouter robustesse et contrôle qualité

## Objectif

Pipeline Airflow robuste qui récupère des mesures de qualité de l'air depuis l'API **OpenAQ**, applique un contrôle qualité, et bloque le chargement PostgreSQL si les données sont invalides.

---

## Structure du projet

```
tp5/
├── dags/
│   └── openaq_pipeline.py    # DAG Airflow robuste
├── sql/
│   └── create_tables.sql     # Script DDL PostgreSQL
├── docker-compose.yml        # Stack Docker (Airflow + PostgreSQL)
├── init_db.sql               # Création de la base qualite_air
└── README.md
```

---

## API utilisée

**OpenAQ v3** — `https://api.openaq.org/v3/measurements`

Fournit les mesures de polluants par station : PM2.5, PM10, NO2, O3, CO…

### Différence v2 → v3

| | v2 `/latest` | v3 `/measurements` |
|---|---|---|
| Structure | 1 station → liste de mesures imbriquée | **Plat** : 1 résultat = 1 mesure |
| Champ date | `lastUpdated` (string) | `date.utc` + `date.local` (objet) |
| Filtre pays | `?country=FR` | `?countries_id=FR` |
| Champ pays | `"country": "FR"` | `"country": "FR"` (identique) |

---

## Graphe du DAG

```
create_tables_if_not_exist
           ↓
  fetch_air_quality_data       ← retries=3 | execution_timeout=5min
           ↓
    check_data_quality          ← BranchPythonOperator | aucun retry
        /             \
load_measurements   report_quality_failure
   (retries=1)       (AirflowFailException)
```

| Tâche | Rôle |
|---|---|
| `create_tables_if_not_exist` | Crée la table PostgreSQL si elle n'existe pas |
| `fetch_air_quality_data` | Appelle l'API OpenAQ, pousse les résultats en XCom |
| `check_data_quality` | Analyse la qualité des données et choisit la branche suivante |
| `load_measurements_to_postgres` | Insère les mesures valides en base |
| `report_quality_failure` | Affiche un rapport d'erreur lisible et échoue la tâche |

---

## Robustesse — Choix justifiés

### Retries

| Tâche | Retries | Justification |
|---|---|---|
| `fetch_air_quality_data` | **3** | L'API publique peut renvoyer des erreurs 5xx ou des timeouts réseau de façon transitoire. Un retry avec délai de 2 minutes a de bonnes chances de réussir. |
| `load_measurements_to_postgres` | **1** | Une erreur de connexion à PostgreSQL peut être transitoire (redémarrage, saturation). Un seul retry suffit. |
| `check_data_quality` | **0** | Si les données échouent le contrôle qualité, les relire ne changera rien. Retry inutile et trompeur. |
| `report_quality_failure` | **0** | Tâche de reporting pur, aucune opération à rejouer. |
| `create_tables_if_not_exist` | **0** | Problème structurel de connexion DB — ne se résout pas par retry. |

### Timeout

`fetch_air_quality_data` : `execution_timeout=timedelta(minutes=5)`

L'appel API ne devrait jamais dépasser quelques secondes. Un timeout à 5 minutes garantit qu'un appel bloqué (ex : panne réseau silencieuse) libère le worker Airflow et déclenche un retry propre plutôt que de bloquer indéfiniment.

---

## Contrôles qualité

### Contrôles BLOQUANTS → chargement interdit

| # | Contrôle | Seuil |
|---|---|---|
| 1 | Nombre minimum d'enregistrements reçus | < `min_records` (défaut : 5) |
| 2 | Taux d'enregistrements avec `location`, `country` ou `parameter` manquant | > 50 % |
| 3 | Taux d'enregistrements sans valeur numérique (`value` null ou non-nombre) | > 50 % |

### Contrôles NON-BLOQUANTS (warnings)

| # | Contrôle | Action |
|---|---|---|
| 4 | Valeurs de mesure négatives | Warning loggé |
| 5 | Coordonnées GPS hors plage (lat ∉ [-90,90] ou lon ∉ [-180,180]) | Warning loggé |
| 6 | Doublons (même location + paramètre + date) | Warning loggé |

> Les warnings n'empêchent pas le chargement : ils signalent des anomalies mineures tout en laissant passer les données exploitables.

---

## Exemple de rapport qualité

**Cas nominal (chemin vert) :**
```
=================================================================
RAPPORT QUALITÉ — 87 enregistrements analysés
=================================================================
[WARNING] 3 mesure(s) avec valeur négative
✓ Contrôle qualité RÉUSSI → chargement autorisé
```

**Cas d'échec (chemin rouge) :**
```
=================================================================
RAPPORT QUALITÉ — 2 enregistrements analysés
=================================================================
[BLOQUANT] Seulement 2 enregistrement(s) reçus — minimum attendu : 5
=================================================================
ÉCHEC DU CONTRÔLE QUALITÉ — CHARGEMENT BLOQUÉ
=================================================================
Aucune donnée n'a été écrite en base.
```

---

## Table PostgreSQL

```sql
CREATE TABLE IF NOT EXISTS air_quality_measurements (
    id            SERIAL      PRIMARY KEY,
    location      TEXT        NOT NULL,   -- nom de la station
    city          TEXT,
    country       TEXT        NOT NULL,   -- code pays (FR, DE...)
    latitude      NUMERIC(9, 6),
    longitude     NUMERIC(9, 6),
    parameter     TEXT        NOT NULL,   -- pm25, pm10, no2, o3, co...
    value         NUMERIC,
    unit          TEXT,                   -- µg/m³, ppm, ppb...
    last_updated  TIMESTAMP,
    fetched_at    TIMESTAMP   NOT NULL,
    CONSTRAINT measurements_unique UNIQUE (location, parameter, last_updated)
);
```

---

## Installation et lancement

### Prérequis
- Docker Desktop installé et démarré

### Démarrage

```bash
# Depuis D:\Airflow TP5\

# 1. Initialiser Airflow (une seule fois)
docker compose up airflow-init

# 2. Lancer toute la stack
docker compose up -d
```

Interface Airflow → **http://localhost:8081**
Login : `admin` / Mot de passe : `admin`

> Les ports sont décalés (8081, 5433) pour éviter les conflits si le TP 2B tourne en parallèle.

### Connexion PostgreSQL dans Airflow

**Admin → Connections → + Add**

| Champ | Valeur |
|---|---|
| Conn Id | `postgres_default` |
| Conn Type | `Postgres` |
| Host | `postgres` |
| Schema | `qualite_air` |
| Login | `airflow` |
| Password | `airflow` |
| Port | `5432` |

### Lancer le DAG

Activer `openaq_pipeline` dans l'UI → **Trigger DAG ▶**

### Tester le blocage du chargement

Déclencher le DAG avec une config qui force l'échec :

```json
{ "min_records": 9999 }
```

La tâche `check_data_quality` redirige vers `report_quality_failure` → la tâche échoue avec un message clair et aucune donnée n'est insérée.

### Arrêt

```bash
docker compose down
```
