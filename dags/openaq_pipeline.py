"""
DAG : openaq_pipeline
Pipeline robuste : OpenAQ API v3 → contrôle qualité → PostgreSQL

Différence v2 → v3 :
  L'endpoint v3 /measurements retourne des enregistrements PLATS :
  chaque résultat est une mesure individuelle (1 paramètre, 1 valeur, 1 date),
  contrairement à v2 /latest qui regroupait plusieurs mesures par station.
  Le champ date est désormais {"utc": "...", "local": "..."} et le filtre
  pays s'appelle "countries_id" au lieu de "country".

Robustesse :
  - fetch_air_quality_data : retries=3 (pannes réseau / API transitoires)
  - load_measurements_to_postgres : retries=1 (connexion DB transitoire)
  - check_data_quality : aucun retry (des données invalides restent invalides)
  - execution_timeout sur fetch (5 min max pour l'appel API)
  - BranchPythonOperator : route vers le chargement OU vers le rapport d'erreur

Chemin nominal  : fetch → quality_check → load
Chemin d'échec  : fetch → quality_check → report_quality_failure
"""

from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.trigger_rule import TriggerRule

# ─── Paramétrage centralisé ──────────────────────────────────────────────────
PIPELINE_CONFIG = {
    "api_url":           "https://api.openaq.org/v3/measurements",
    "limit":             100,
    "country":           "FR",              # filtre pays — code ISO (ex : FR, DE, US)
    "postgres_conn_id":  "postgres_default",
    # ── Seuils du contrôle qualité ──
    "min_records":       5,                 # nombre minimum d'enregistrements attendus
    "max_invalid_ratio": 0.5,              # taux max de lignes avec champs manquants (50 %)
}

CREATE_TABLES_SQL = """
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
"""


# ─── Tâche 1 : Récupération des données ──────────────────────────────────────

def fetch_air_quality_data(**context):
    """
    Interroge l'API OpenAQ et pousse les résultats bruts en XCom.

    Pourquoi des retries ici ?
    L'API publique peut renvoyer des erreurs 5xx ou des timeouts réseau de
    manière transitoire. Un retry avec délai a de bonnes chances de réussir
    au second ou troisième essai sans intervention humaine.

    Pourquoi un execution_timeout ?
    L'appel API ne devrait jamais prendre plus de 5 minutes. Sans timeout,
    une réponse bloquée immobiliserait le worker Airflow indéfiniment.

    Note v3 : le filtre pays s'appelle "countries_id" (et non "country" comme en v2).
    Chaque résultat est une mesure individuelle et plate (pas de liste imbriquée).
    """
    params   = context["params"]
    url      = params.get("api_url",  PIPELINE_CONFIG["api_url"])
    limit    = params.get("limit",    PIPELINE_CONFIG["limit"])
    country  = params.get("country",  PIPELINE_CONFIG["country"])

    # En v3 le filtre pays s'appelle "countries_id" (code ISO 2 lettres)
    api_params = {"limit": limit}
    if country:
        api_params["countries_id"] = country

    print(f"Appel API : {url} | params : {api_params}")

    # timeout=(connect, read) en secondes
    response = requests.get(url, params=api_params, timeout=(10, 60))
    response.raise_for_status()

    results = response.json().get("results", [])

    if not results:
        raise AirflowFailException(
            "L'API OpenAQ v3 a répondu avec une liste vide. "
            "Vérifier l'URL, les paramètres de filtre ou la disponibilité de l'API."
        )

    context["ti"].xcom_push(key="raw_results", value=results)
    print(f"✓ {len(results)} mesures récupérées depuis OpenAQ v3")


# ─── Tâche 2 : Contrôle qualité (BranchPythonOperator) ───────────────────────

def check_data_quality(**context):
    """
    Analyse la qualité des données et retourne l'id de la prochaine tâche.

    Contrôles BLOQUANTS (→ report_quality_failure) :
      1. Nombre d'enregistrements < min_records
      2. Taux de champs obligatoires manquants (location / country / parameter) > max_invalid_ratio
      3. Taux de mesures sans valeur numérique > max_invalid_ratio

    Contrôles NON-BLOQUANTS (warnings, le pipeline continue) :
      4. Valeurs de mesure négatives
      5. Coordonnées hors plage [-90/90, -180/180]
      6. Doublons (location + paramètre + date UTC)

    Note v3 : chaque résultat est déjà une mesure individuelle et plate.
    Le champ date est {"utc": "...", "local": "..."},
    le champ country est une chaîne (code ISO).

    Pourquoi aucun retry ?
    Si les données échouent le contrôle qualité, relancer la tâche ne modifiera
    pas les données déjà reçues. Un retry serait inutile et trompeur.
    """
    ti      = context["ti"]
    params  = context["params"]
    results = ti.xcom_pull(key="raw_results", task_ids="fetch_air_quality_data")

    min_records       = params.get("min_records",       PIPELINE_CONFIG["min_records"])
    max_invalid_ratio = params.get("max_invalid_ratio", PIPELINE_CONFIG["max_invalid_ratio"])

    total    = len(results)
    errors   = []
    warnings = []

    # ── Contrôle 1 : nombre minimum ───────────────────────────────────────────
    if total < min_records:
        errors.append(
            f"[BLOQUANT] Seulement {total} enregistrement(s) reçus "
            f"— minimum attendu : {min_records}"
        )

    # ── Compteurs pour les contrôles par enregistrement ───────────────────────
    # En v3 chaque résultat = 1 mesure (structure plate, pas de tableau imbriqué)
    missing_fields_count  = 0
    missing_value_count   = 0
    negative_values_count = 0
    invalid_coords_count  = 0
    seen_keys             = set()
    duplicate_count       = 0

    for r in results:
        # Contrôle 2 : champs obligatoires (location, country, parameter)
        if not r.get("location") or not r.get("country") or not r.get("parameter"):
            missing_fields_count += 1

        # Contrôle 3 : valeur numérique présente
        value = r.get("value")
        if value is None or not isinstance(value, (int, float)):
            missing_value_count += 1
            continue  # pas de valeur → on saute les contrôles suivants sur la valeur

        # Contrôle 4 : valeur négative
        if value < 0:
            negative_values_count += 1

        # Contrôle 5 : coordonnées GPS valides
        coords = r.get("coordinates") or {}
        lat    = coords.get("latitude")
        lon    = coords.get("longitude")
        if lat is not None and lon is not None:
            if not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
                invalid_coords_count += 1

        # Contrôle 6 : doublons sur (location, parameter, date UTC)
        # En v3 la date est dans r["date"]["utc"]
        date_utc  = (r.get("date") or {}).get("utc")
        dedup_key = (r.get("location"), r.get("parameter"), date_utc)
        if dedup_key in seen_keys:
            duplicate_count += 1
        seen_keys.add(dedup_key)

    # ── Évaluation des seuils bloquants ───────────────────────────────────────
    missing_ratio = missing_fields_count / total if total > 0 else 1
    no_value_ratio = missing_value_count / total  if total > 0 else 1

    if missing_ratio > max_invalid_ratio:
        errors.append(
            f"[BLOQUANT] {missing_fields_count}/{total} enregistrements "
            f"({missing_ratio:.0%}) ont des champs obligatoires manquants "
            f"— seuil : {max_invalid_ratio:.0%}"
        )

    if no_value_ratio > max_invalid_ratio:
        errors.append(
            f"[BLOQUANT] {missing_value_count}/{total} enregistrements "
            f"({no_value_ratio:.0%}) n'ont pas de valeur numérique "
            f"— seuil : {max_invalid_ratio:.0%}"
        )

    # ── Warnings ──────────────────────────────────────────────────────────────
    if negative_values_count > 0:
        warnings.append(f"[WARNING] {negative_values_count} mesure(s) avec valeur négative")
    if invalid_coords_count > 0:
        warnings.append(f"[WARNING] {invalid_coords_count} enregistrement(s) avec coordonnées invalides")
    if duplicate_count > 0:
        warnings.append(f"[WARNING] {duplicate_count} doublon(s) détecté(s) (location+paramètre+date)")

    # ── Rapport de qualité ────────────────────────────────────────────────────
    print("=" * 65)
    print(f"RAPPORT QUALITÉ — {total} enregistrements analysés")
    print("=" * 65)
    for msg in warnings:
        print(msg)
    for msg in errors:
        print(msg)
    print("=" * 65)

    quality_report = {
        "total":    total,
        "errors":   errors,
        "warnings": warnings,
        "status":   "failed" if errors else "passed",
    }
    ti.xcom_push(key="quality_report", value=quality_report)

    if errors:
        print("✗ Contrôle qualité ÉCHOUÉ → chargement bloqué")
        return "report_quality_failure"

    print("✓ Contrôle qualité RÉUSSI → chargement autorisé")
    return "load_measurements_to_postgres"


# ─── Tâche 3a : Chargement (chemin nominal) ──────────────────────────────────

def load_measurements_to_postgres(**context):
    """
    Insère les mesures dans PostgreSQL.

    Pourquoi 1 retry ?
    Une erreur de connexion à la base peut être transitoire (redémarrage,
    saturation momentanée). Un seul retry suffit ; au-delà, le problème
    mérite une intervention manuelle.
    """
    ti      = context["ti"]
    results = ti.xcom_pull(key="raw_results", task_ids="fetch_air_quality_data")

    hook   = PostgresHook(postgres_conn_id=PIPELINE_CONFIG["postgres_conn_id"])
    conn   = hook.get_conn()
    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO air_quality_measurements
            (location, city, country, latitude, longitude,
             parameter, value, unit, last_updated, fetched_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (location, parameter, last_updated) DO NOTHING;
    """

    fetched_at = datetime.utcnow()
    loaded     = 0
    skipped    = 0

    # En v3 chaque résultat est une mesure individuelle et plate :
    # pas de boucle imbriquée sur "measurements" comme en v2.
    for r in results:
        try:
            location = r.get("location")
            city     = r.get("city")
            country  = r.get("country")          # code ISO string (ex : "FR")
            coords   = r.get("coordinates") or {}
            lat      = coords.get("latitude")
            lon      = coords.get("longitude")

            # En v3 la date est un objet {"utc": "...", "local": "..."}
            raw_date     = (r.get("date") or {}).get("utc")
            last_updated = (
                datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
                if raw_date else None
            )

            cursor.execute(insert_sql, (
                location, city, country, lat, lon,
                r.get("parameter"), r.get("value"),
                r.get("unit"), last_updated, fetched_at,
            ))
            loaded += 1
        except Exception as exc:
            print(f"[WARN] Mesure ignorée ({r.get('location')} / {r.get('parameter')}) : {exc}")
            skipped += 1

    conn.commit()
    cursor.close()
    conn.close()

    print(f"✓ {loaded} mesure(s) chargée(s) | {skipped} ignorée(s)")


# ─── Tâche 3b : Rapport d'erreur (chemin d'échec) ────────────────────────────

def report_quality_failure(**context):
    """
    Produit une sortie d'erreur lisible et fait échouer la tâche
    pour signaler clairement dans l'UI Airflow que le chargement a été bloqué.

    Pourquoi aucun retry ?
    C'est une tâche de reporting, pas d'opération métier. Elle doit juste
    remonter l'information proprement, une seule fois.
    """
    ti     = context["ti"]
    report = ti.xcom_pull(key="quality_report", task_ids="check_data_quality") or {}

    print("=" * 65)
    print("ÉCHEC DU CONTRÔLE QUALITÉ — CHARGEMENT BLOQUÉ")
    print("=" * 65)
    print(f"Enregistrements analysés : {report.get('total', '?')}")
    print()
    for err in report.get("errors", []):
        print(err)
    for warn in report.get("warnings", []):
        print(warn)
    print("=" * 65)
    print("Aucune donnée n'a été écrite en base.")

    raise AirflowFailException(
        "Contrôle qualité échoué — chargement bloqué. "
        "Consulter les logs de la tâche 'check_data_quality' pour le détail."
    )


# ─── Définition du DAG ───────────────────────────────────────────────────────

default_args = {
    "owner":            "data_team",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
}

with DAG(
    dag_id="openaq_pipeline",
    default_args=default_args,
    description="Pipeline OpenAQ robuste avec contrôle qualité et blocage du chargement",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    params={
        "api_url":           PIPELINE_CONFIG["api_url"],
        "limit":             PIPELINE_CONFIG["limit"],
        "country":           PIPELINE_CONFIG["country"],
        "min_records":       PIPELINE_CONFIG["min_records"],
        "max_invalid_ratio": PIPELINE_CONFIG["max_invalid_ratio"],
    },
    tags=["openaq", "qualite_air", "robustesse"],
) as dag:

    # ── Création des tables (idempotente) ─────────────────────────────────────
    # Pas de retry : si la DB est inaccessible à cette étape, le problème
    # est structurel et ne se résoudra pas seul.
    create_tables = PostgresOperator(
        task_id="create_tables_if_not_exist",
        postgres_conn_id=PIPELINE_CONFIG["postgres_conn_id"],
        sql=CREATE_TABLES_SQL,
    )

    # ── Fetch : retries + timeout justifiés (voir docstring) ─────────────────
    fetch_data = PythonOperator(
        task_id="fetch_air_quality_data",
        python_callable=fetch_air_quality_data,
        retries=3,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=5),
    )

    # ── Contrôle qualité : branche, aucun retry ───────────────────────────────
    quality_check = BranchPythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
    )

    # ── Chemin nominal : chargement avec 1 retry ──────────────────────────────
    load_data = PythonOperator(
        task_id="load_measurements_to_postgres",
        python_callable=load_measurements_to_postgres,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    # ── Chemin d'échec : rapport lisible, aucun retry ─────────────────────────
    failure_report = PythonOperator(
        task_id="report_quality_failure",
        python_callable=report_quality_failure,
    )

    # ─── Graphe ───────────────────────────────────────────────────────────────
    #
    #  create_tables
    #       ↓
    #  fetch_air_quality_data   (retries=3, timeout=5min)
    #       ↓
    #  check_data_quality       (BranchPythonOperator, aucun retry)
    #      /               \
    #  load_measurements   report_quality_failure
    #  (retries=1)         (AirflowFailException)
    #
    create_tables >> fetch_data >> quality_check >> [load_data, failure_report]
