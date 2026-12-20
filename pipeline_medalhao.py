import argparse
import json
import logging
import math
from datetime import datetime
from typing import Optional

import pandas as pd
import psycopg2
import requests
from prefect import flow, get_run_logger, task
from prefect.logging.loggers import flow_run_logger
from prefect.runtime import flow_run
from psycopg2.extras import execute_values

import config

RATE_INDICATORS = {"FP.CPI.TOTL.ZG", "SL.UEM.TOTL.ZS"}

_fallback_logger = logging.getLogger("worldbank_pipeline")


def open_database_connection():
    return psycopg2.connect(config.DB_DSN)


def parse_finite_float(value) -> Optional[float]:
    """Retorna float valido ou None se for nulo, NaN ou infinito."""
    if value is None or pd.isna(value):
        return None
    numeric_value = float(value)
    return numeric_value if math.isfinite(numeric_value) else None


def clean_optional_text(value) -> Optional[str]:
    if value is None or pd.isna(value):
        return None
    cleaned = str(value).strip()
    return cleaned or None


def record_audit_log(
    run_id: str,
    stage: str,
    date_range: str,
    status: str,
    records_count: int = 0,
    details: Optional[str] = None,
) -> None:
    with open_database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO pipeline_audit_log
                    (run_id, flow_name, stage, date_range, status, records_count, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (run_id, "worldbank-macro-pipeline", stage, date_range, status, records_count, details),
            )
        connection.commit()


def validate_api_payload(payload, context: str) -> None:
    """A World Bank API pode retornar erro com HTTP 200; forca excecao para acionar retry."""
    if isinstance(payload, dict) and payload.get("message"):
        raise RuntimeError(f"Erro da World Bank API ({context}): {payload['message']}")
    if isinstance(payload, list) and len(payload) == 1 and isinstance(payload[0], dict):
        if payload[0].get("message"):
            raise RuntimeError(f"Erro da World Bank API ({context}): {payload[0]['message']}")
    if not isinstance(payload, list) or len(payload) < 2:
        raise RuntimeError(f"Resposta inesperada da World Bank API ({context}).")


def resolve_run_id(provided_run_id: Optional[str] = None) -> str:
    if provided_run_id:
        return provided_run_id
    return str(getattr(flow_run, "id", None) or f"local-{int(datetime.now().timestamp())}")


def handle_pipeline_failure(flow_obj, flow_run_obj, state) -> None:
    """Hook executado quando o flow falha: registra log na UI do Prefect e grava FAILED no banco."""
    error_message = getattr(state, "message", None) or "Erro desconhecido"
    run_id = str(getattr(flow_run_obj, "id", "unknown"))
    parameters = getattr(flow_run_obj, "parameters", None) or {}
    date_range = parameters.get("date_range") or config.WB_DATE_RANGE

    try:
        logger = flow_run_logger(flow_run=flow_run_obj, flow=flow_obj)
    except Exception:
        logger = _fallback_logger

    logger.error(f"[ALERTA] Flow '{flow_obj.name}' falhou (run_id={run_id}): {error_message}")

    try:
        record_audit_log(run_id, "flow", date_range, "FAILED", 0, str(error_message)[:500])
    except Exception as audit_error:
        logger.error(f"[ALERTA] Nao foi possivel gravar falha na auditoria: {audit_error}")



def fetch_countries(countries: str, simulate_failure: bool = False) -> list[dict]:
    if simulate_failure:
        raise RuntimeError("Falha simulada na chamada a World Bank API (paises).")

    url = f"{config.WB_BASE_URL}/country/{countries}"
    params = {"format": "json", "per_page": config.WB_PER_PAGE}
    response = requests.get(url, params=params, timeout=config.WB_TIMEOUT_SECONDS)
    response.raise_for_status()

    payload = response.json()
    validate_api_payload(payload, f"countries={countries}")
    return payload[1] or []


def fetch_indicators(
    countries: str,
    indicators: str,
    date_range: str,
    simulate_failure: bool = False,
) -> list[dict]:
    if simulate_failure:
        raise RuntimeError(f"Falha simulada na extracao para janela {date_range}.")

    url = f"{config.WB_BASE_URL}/country/{countries}/indicator/{indicators}"
    current_page = 1
    total_pages = 1
    records: list[dict] = []

    while current_page <= total_pages:
        params = {
            "source": 2,
            "date": date_range,
            "format": "json",
            "per_page": config.WB_PER_PAGE,
            "page": current_page,
        }
        response = requests.get(url, params=params, timeout=config.WB_TIMEOUT_SECONDS)
        response.raise_for_status()

        payload = response.json()
        validate_api_payload(payload, f"date={date_range}, page={current_page}")

        metadata = payload[0] or {}
        page_records = payload[1] or []
        total_pages = int(metadata.get("pages") or 0)
        records.extend(page_records)

        if total_pages == 0:
            break
        current_page += 1

    return records


@task(name="extrair-e-salvar-bronze", retries=3, retry_delay_seconds=[5, 10, 15], tags=["bronze"])
def task_bronze(
    countries: str,
    indicators: str,
    date_range: str,
    run_id: str,
    simulate_failure: bool = False,
) -> dict:
    logger = get_run_logger()
    logger.info(f"Iniciando Bronze | countries={countries} | range={date_range}")

    countries_payload = fetch_countries(countries, simulate_failure=simulate_failure)
    indicators_payload = fetch_indicators(countries, indicators, date_range, simulate_failure=simulate_failure)

    # Deduplica em memoria pela chave primaria antes do upsert
    country_rows = list({
        (record.get("id") or "").strip().upper(): (
            (record.get("id") or "").strip().upper(),
            json.dumps(record),
            run_id,
        )
        for record in countries_payload
        if record.get("id")
    }.values())

    indicator_rows_by_key = {}
    for record in indicators_payload:
        country_iso3 = (record.get("countryiso3code") or "").strip().upper()
        indicator_code = ((record.get("indicator") or {}).get("id") or "").strip()
        year_raw = record.get("date")
        if country_iso3 and indicator_code and year_raw:
            year = int(year_raw)
            indicator_rows_by_key[(country_iso3, indicator_code, year)] = (
                country_iso3,
                indicator_code,
                year,
                json.dumps(record),
                run_id,
            )
    indicator_rows = list(indicator_rows_by_key.values())

    with open_database_connection() as connection:
        with connection.cursor() as cursor:
            if country_rows:
                execute_values(
                    cursor,
                    """
                    INSERT INTO bronze_worldbank_countries (country_iso3, payload, run_id)
                    VALUES %s
                    ON CONFLICT (country_iso3) DO UPDATE
                    SET payload = EXCLUDED.payload,
                        run_id = EXCLUDED.run_id,
                        ingested_at = NOW()
                    """,
                    country_rows,
                )
            if indicator_rows:
                execute_values(
                    cursor,
                    """
                    INSERT INTO bronze_worldbank_raw (country_iso3, indicator_code, year, payload, run_id)
                    VALUES %s
                    ON CONFLICT (country_iso3, indicator_code, year) DO UPDATE
                    SET payload = EXCLUDED.payload,
                        run_id = EXCLUDED.run_id,
                        ingested_at = NOW()
                    """,
                    indicator_rows,
                )
        connection.commit()

    record_audit_log(
        run_id,
        "bronze",
        date_range,
        "SUCCESS",
        len(indicator_rows),
        f"countries={len(country_rows)}",
    )
    logger.info(f"Bronze concluida: {len(country_rows)} paises e {len(indicator_rows)} registros.")
    return {"countries": len(country_rows), "indicators": len(indicator_rows)}


# ---------------------------------------------------------------------------
# Camada SILVER: le da Bronze no PostgreSQL, limpa, tipa e enriquece
# ---------------------------------------------------------------------------

@task(name="limpar-e-salvar-silver", retries=2, retry_delay_seconds=5, tags=["silver"])
def task_silver(countries: str, indicators: str, date_range: str, run_id: str) -> int:
    logger = get_run_logger()
    start_year, end_year = config.separar_janela_anos(date_range)
    country_list = [code.strip().upper() for code in countries.split(";") if code.strip()]
    indicator_list = [code.strip() for code in indicators.split(";") if code.strip()]

    with open_database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT payload FROM bronze_worldbank_countries")
            raw_countries = [row[0] for row in cursor.fetchall()]

            cursor.execute(
                """
                SELECT payload FROM bronze_worldbank_raw
                WHERE year BETWEEN %s AND %s
                  AND country_iso3 = ANY(%s)
                  AND indicator_code = ANY(%s)
                """,
                (start_year, end_year, country_list, indicator_list),
            )
            raw_indicators = [row[0] for row in cursor.fetchall()]

    country_metadata_map = {}
    for country_payload in raw_countries:
        country_iso3 = (country_payload.get("id") or "").strip().upper()
        if country_iso3:
            country_metadata_map[country_iso3] = {
                "region": (country_payload.get("region") or {}).get("value"),
                "income_level": (country_payload.get("incomeLevel") or {}).get("value"),
            }

    # Limpa, descarta nulos/infinitos e deduplica pela chave (pais, indicador, ano)
    cleaned_records_by_key = {}
    for item in raw_indicators:
        value = parse_finite_float(item.get("value"))
        if value is None:
            continue

        country_iso3 = (item.get("countryiso3code") or "").strip().upper()
        country_name = ((item.get("country") or {}).get("value") or "").strip()
        indicator_info = item.get("indicator") or {}
        indicator_code = (indicator_info.get("id") or "").strip()
        indicator_name = (indicator_info.get("value") or "").strip()
        year_raw = item.get("date")
        if not country_iso3 or not indicator_code or not year_raw:
            continue

        year = int(year_raw)
        metadata = country_metadata_map.get(country_iso3, {})
        cleaned_records_by_key[(country_iso3, indicator_code, year)] = (
            country_iso3,
            country_name,
            clean_optional_text(metadata.get("region")),
            clean_optional_text(metadata.get("income_level")),
            indicator_code,
            indicator_name,
            year,
            value,
        )

    silver_rows = list(cleaned_records_by_key.values())
    if silver_rows:
        with open_database_connection() as connection:
            with connection.cursor() as cursor:
                execute_values(
                    cursor,
                    """
                    INSERT INTO silver_macro_indicators
                        (country_iso3, country_name, region, income_level, indicator_code, indicator_name, year, value)
                    VALUES %s
                    ON CONFLICT (country_iso3, indicator_code, year) DO UPDATE
                    SET country_name = EXCLUDED.country_name,
                        region = EXCLUDED.region,
                        income_level = EXCLUDED.income_level,
                        indicator_name = EXCLUDED.indicator_name,
                        value = EXCLUDED.value,
                        updated_at = NOW()
                    """,
                    silver_rows,
                )
            connection.commit()

    record_audit_log(run_id, "silver", date_range, "SUCCESS", len(silver_rows))
    logger.info(f"Silver concluida: {len(silver_rows)} validos (brutos={len(raw_indicators)}).")
    return len(silver_rows)


# ---------------------------------------------------------------------------
# Camada GOLD: le todo o historico da Silver e calcula YoY + resumo regional
# ---------------------------------------------------------------------------

@task(name="agregar-e-salvar-gold", retries=2, retry_delay_seconds=5, tags=["gold"])
def task_gold(date_range: str, run_id: str) -> dict:
    logger = get_run_logger()

    with open_database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT country_iso3, country_name, region, income_level,
                       indicator_code, indicator_name, year, value
                FROM silver_macro_indicators
                ORDER BY country_iso3, indicator_code, year
                """
            )
            rows = cursor.fetchall()
            columns = [column[0] for column in cursor.description]

    if not rows:
        record_audit_log(run_id, "gold", date_range, "SUCCESS", 0, "regional_summary=0")
        return {"metrics": 0, "regional_summary": 0}

    metrics_df = pd.DataFrame(rows, columns=columns)
    metrics_df = metrics_df.sort_values(["country_iso3", "indicator_code", "year"]).reset_index(drop=True)

    # Calcula variacao anual apenas entre anos consecutivos (evita YoY falso em lacunas)
    previous_year = metrics_df.groupby(["country_iso3", "indicator_code"])["year"].shift(1)
    previous_value = metrics_df.groupby(["country_iso3", "indicator_code"])["value"].shift(1)

    yoy_pct_values = []
    yoy_pp_values = []
    for record, prev_year, prev_val in zip(metrics_df.itertuples(index=False), previous_year, previous_value):
        yoy_pct = None
        yoy_pp = None
        if pd.notna(prev_year) and (record.year - int(prev_year)) == 1 and pd.notna(prev_val):
            prev_val_float = float(prev_val)
            if record.indicator_code in RATE_INDICATORS:
                yoy_pp = round(record.value - prev_val_float, 4)
            elif prev_val_float != 0:
                calculated_pct = ((record.value - prev_val_float) / prev_val_float) * 100.0
                if math.isfinite(calculated_pct):
                    yoy_pct = round(calculated_pct, 4)
        yoy_pct_values.append(yoy_pct)
        yoy_pp_values.append(yoy_pp)

    metrics_df["yoy_change_pct"] = yoy_pct_values
    metrics_df["yoy_change_pp"] = yoy_pp_values

    gold_rows = [
        (
            record.country_iso3,
            record.country_name,
            clean_optional_text(record.region),
            clean_optional_text(record.income_level),
            record.indicator_code,
            record.indicator_name,
            int(record.year),
            float(record.value),
            parse_finite_float(record.yoy_change_pct),
            parse_finite_float(record.yoy_change_pp),
        )
        for record in metrics_df.itertuples(index=False)
    ]

    # Resumo agregado por regiao, indicador e ano
    regional_df = metrics_df[
        metrics_df["region"].notna() & (metrics_df["region"].astype(str).str.strip() != "")
    ]
    if regional_df.empty:
        regional_rows = []
    else:
        summary_df = (
            regional_df.groupby(["region", "indicator_code", "indicator_name", "year"], as_index=False)
            .agg(
                countries_count=("country_iso3", "nunique"),
                avg_value=("value", "mean"),
                min_value=("value", "min"),
                max_value=("value", "max"),
                avg_yoy_change_pct=("yoy_change_pct", "mean"),
                avg_yoy_change_pp=("yoy_change_pp", "mean"),
            )
        )
        regional_rows = [
            (
                record.region,
                record.indicator_code,
                record.indicator_name,
                int(record.year),
                int(record.countries_count),
                parse_finite_float(round(record.avg_value, 4) if pd.notna(record.avg_value) else None),
                parse_finite_float(round(record.min_value, 4) if pd.notna(record.min_value) else None),
                parse_finite_float(round(record.max_value, 4) if pd.notna(record.max_value) else None),
                parse_finite_float(round(record.avg_yoy_change_pct, 4) if pd.notna(record.avg_yoy_change_pct) else None),
                parse_finite_float(round(record.avg_yoy_change_pp, 4) if pd.notna(record.avg_yoy_change_pp) else None),
            )
            for record in summary_df.itertuples(index=False)
        ]

    with open_database_connection() as connection:
        with connection.cursor() as cursor:
            execute_values(
                cursor,
                """
                INSERT INTO gold_macro_metrics
                    (country_iso3, country_name, region, income_level, indicator_code, indicator_name,
                     year, value, yoy_change_pct, yoy_change_pp)
                VALUES %s
                ON CONFLICT (country_iso3, indicator_code, year) DO UPDATE
                SET country_name = EXCLUDED.country_name,
                    region = EXCLUDED.region,
                    income_level = EXCLUDED.income_level,
                    indicator_name = EXCLUDED.indicator_name,
                    value = EXCLUDED.value,
                    yoy_change_pct = EXCLUDED.yoy_change_pct,
                    yoy_change_pp = EXCLUDED.yoy_change_pp,
                    computed_at = NOW()
                """,
                gold_rows,
            )
            if regional_rows:
                execute_values(
                    cursor,
                    """
                    INSERT INTO gold_regional_summary
                        (region, indicator_code, indicator_name, year, countries_count,
                         avg_value, min_value, max_value, avg_yoy_change_pct, avg_yoy_change_pp)
                    VALUES %s
                    ON CONFLICT (region, indicator_code, year) DO UPDATE
                    SET indicator_name = EXCLUDED.indicator_name,
                        countries_count = EXCLUDED.countries_count,
                        avg_value = EXCLUDED.avg_value,
                        min_value = EXCLUDED.min_value,
                        max_value = EXCLUDED.max_value,
                        avg_yoy_change_pct = EXCLUDED.avg_yoy_change_pct,
                        avg_yoy_change_pp = EXCLUDED.avg_yoy_change_pp,
                        computed_at = NOW()
                    """,
                    regional_rows,
                )
        connection.commit()

    record_audit_log(
        run_id,
        "gold",
        date_range,
        "SUCCESS",
        len(gold_rows),
        f"regional_summary={len(regional_rows)}",
    )
    logger.info(f"Gold concluida: {len(gold_rows)} metricas e {len(regional_rows)} resumos regionais.")
    return {"metrics": len(gold_rows), "regional_summary": len(regional_rows)}


@flow(name="worldbank-bronze-flow", description="Camada Bronze: ingere dados brutos da World Bank API v2.")
def bronze_flow(
    countries: Optional[str] = None,
    indicators: Optional[str] = None,
    date_range: Optional[str] = None,
    simulate_failure: bool = False,
    run_id: Optional[str] = None,
):
    countries_param = countries or config.WB_COUNTRIES
    indicators_param = indicators or config.WB_INDICATORS
    date_range_param = date_range or config.WB_DATE_RANGE
    config.separar_janela_anos(date_range_param)
    return task_bronze(
        countries_param,
        indicators_param,
        date_range_param,
        resolve_run_id(run_id),
        simulate_failure=simulate_failure,
    )


@flow(name="worldbank-silver-flow", description="Camada Silver: limpa e enriquece lendo da Bronze.")
def silver_flow(
    countries: Optional[str] = None,
    indicators: Optional[str] = None,
    date_range: Optional[str] = None,
    run_id: Optional[str] = None,
):
    countries_param = countries or config.WB_COUNTRIES
    indicators_param = indicators or config.WB_INDICATORS
    date_range_param = date_range or config.WB_DATE_RANGE
    config.separar_janela_anos(date_range_param)
    return task_silver(countries_param, indicators_param, date_range_param, resolve_run_id(run_id))


@flow(name="worldbank-gold-flow", description="Camada Gold: calcula YoY e resumo regional lendo da Silver.")
def gold_flow(
    date_range: Optional[str] = None,
    run_id: Optional[str] = None,
):
    date_range_param = date_range or config.WB_DATE_RANGE
    config.separar_janela_anos(date_range_param)
    return task_gold(date_range_param, resolve_run_id(run_id))


@flow(
    name="worldbank-macro-pipeline",
    description="Pipeline Medalhao completo (Bronze -> Silver -> Gold).",
    on_failure=[handle_pipeline_failure],
)
def worldbank_pipeline(
    countries: Optional[str] = None,
    indicators: Optional[str] = None,
    date_range: Optional[str] = None,
    simulate_failure: bool = False,
):
    logger = get_run_logger()
    countries_param = countries or config.WB_COUNTRIES
    indicators_param = indicators or config.WB_INDICATORS
    date_range_param = date_range or config.WB_DATE_RANGE
    config.separar_janela_anos(date_range_param)
    run_id = resolve_run_id()

    logger.info(
        f"=== Iniciando pipeline | countries={countries_param} | range={date_range_param} | run_id={run_id} ==="
    )
    bronze_summary = bronze_flow(
        countries_param,
        indicators_param,
        date_range_param,
        simulate_failure=simulate_failure,
        run_id=run_id,
    )
    silver_count = silver_flow(countries_param, indicators_param, date_range_param, run_id=run_id)
    gold_summary = gold_flow(date_range_param, run_id=run_id)

    return {
        "run_id": run_id,
        "bronze": bronze_summary,
        "silver": silver_count,
        "gold": gold_summary,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--countries", type=str, default=None, help="ISO3 separados por ';'.")
    parser.add_argument("--indicators", type=str, default=None, help="Codigos separados por ';'.")
    parser.add_argument("--date-range", type=str, default=None, help="Janela ex: 2016:2025.")
    parser.add_argument("--simulate-failure", action="store_true", help="Forca falha para testar retry.")
    args = parser.parse_args()

    worldbank_pipeline(
        countries=args.countries,
        indicators=args.indicators,
        date_range=args.date_range,
        simulate_failure=args.simulate_failure,
    )