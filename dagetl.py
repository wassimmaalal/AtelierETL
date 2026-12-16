"""Collecte HTTP, agrégation par pays et chargement du fait packet_size."""

from __future__ import annotations

import csv
import io
import logging
from collections import defaultdict

import pendulum
from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

COUNTRIES = ("FR", "DE", "GB", "ES", "IT", "BE")


@dag(
    dag_id="etl_packet_size",
    description="Télécharge un CSV HTTP et charge les sommes de packet_size par pays.",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["etl", "http", "postgres"],
)
def etl_packet_size():
    @task
    def extract_and_aggregate() -> dict[str, int]:
        response = HttpHook(method="GET", http_conn_id="source_http").run(
            endpoint="/sample.csv"
        )
        response.raise_for_status()

        totals: dict[str, int] = defaultdict(int)
        reader = csv.DictReader(io.StringIO(response.text))
        required = {"id", "country", "request", "packet_size"}
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            raise ValueError(f"En-têtes CSV attendus : {sorted(required)}")

        for row in reader:
            country = (row.get("country") or "").strip().upper()
            if country not in COUNTRIES:
                logging.warning("Pays ignoré car absent de la dimension : %s", country)
                continue
            try:
                packet_size = int(row["packet_size"])
            except (TypeError, ValueError) as error:
                raise ValueError(f"packet_size invalide pour la ligne {row}") from error
            totals[country] += packet_size

        return dict(totals)

    @task
    def load_facts(totals: dict[str, int]) -> None:
        hook = PostgresHook(postgres_conn_id="warehouse")
        with hook.get_conn() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """CREATE TABLE IF NOT EXISTS dim_measure (
                           measure_key SMALLINT PRIMARY KEY,
                           measure_name TEXT NOT NULL UNIQUE
                       )"""
                )
                cursor.execute(
                    """CREATE TABLE IF NOT EXISTS dim_country (
                           country_key CHAR(2) PRIMARY KEY,
                           country_name TEXT NOT NULL
                       )"""
                )
                cursor.execute(
                    """CREATE TABLE IF NOT EXISTS fact_packet_size (
                           country_key CHAR(2) NOT NULL REFERENCES dim_country(country_key),
                           measure_key SMALLINT NOT NULL REFERENCES dim_measure(measure_key),
                           packet_size_sum BIGINT NOT NULL,
                           PRIMARY KEY (country_key, measure_key)
                       )"""
                )
                cursor.execute(
                    """INSERT INTO dim_measure (measure_key, measure_name)
                       VALUES (1, 'packet_size')
                       ON CONFLICT (measure_key) DO UPDATE
                       SET measure_name = EXCLUDED.measure_name"""
                )
                cursor.executemany(
                    """INSERT INTO dim_country (country_key, country_name)
                       VALUES (%s, %s)
                       ON CONFLICT (country_key) DO UPDATE
                       SET country_name = EXCLUDED.country_name""",
                    [(country, country) for country in COUNTRIES],
                )
                # Une exécution remplace le résultat précédent du fichier source.
                cursor.execute("DELETE FROM fact_packet_size WHERE measure_key = 1")
                cursor.executemany(
                    """INSERT INTO fact_packet_size
                           (country_key, measure_key, packet_size_sum)
                       VALUES (%s, 1, %s)""",
                    sorted(totals.items()),
                )
            connection.commit()
        logging.info("Sommes chargées par pays : %s", totals)

    load_facts(extract_and_aggregate())


etl_packet_size()
