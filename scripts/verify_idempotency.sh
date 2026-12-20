#!/usr/bin/env bash
set -euo pipefail

DATE_RANGE="${1:-2016:2025}"
END_YEAR="${DATE_RANGE##*:}"
PG_USER="${POSTGRES_USER:-postgres}"
PG_DB="${POSTGRES_DB:-warehouse}"

get_counts() {
  docker compose exec -T postgres psql -U "${PG_USER}" -d "${PG_DB}" -Atc \
    "SELECT 'bronze_countries', COUNT(*) FROM bronze_worldbank_countries
     UNION ALL
     SELECT 'bronze_raw', COUNT(*) FROM bronze_worldbank_raw
     UNION ALL
     SELECT 'silver', COUNT(*) FROM silver_macro_indicators
     UNION ALL
     SELECT 'gold_metrics', COUNT(*) FROM gold_macro_metrics
     UNION ALL
     SELECT 'gold_regional', COUNT(*) FROM gold_regional_summary
     ORDER BY 1;"
}

get_yoy_non_null() {
  docker compose exec -T postgres psql -U "${PG_USER}" -d "${PG_DB}" -Atc \
    "SELECT COUNT(*) FROM gold_macro_metrics
     WHERE year = ${END_YEAR}
       AND (yoy_change_pct IS NOT NULL OR yoy_change_pp IS NOT NULL);"
}

echo ">>> [1/5] Primeira execucao para janela ${DATE_RANGE}..."
docker compose exec -T prefect-worker python /app/pipeline_medalhao.py --date-range "${DATE_RANGE}"

COUNTS_1="$(get_counts)"
YOY_1="$(get_yoy_non_null)"
echo ">>> [2/5] Contagem apos 1a execucao:"
echo "${COUNTS_1}"
echo "    Registros com YoY preenchido em ${END_YEAR}: ${YOY_1}"

echo ">>> [3/5] Segunda execucao (idempotencia na mesma janela ${DATE_RANGE})..."
docker compose exec -T prefect-worker python /app/pipeline_medalhao.py --date-range "${DATE_RANGE}"

COUNTS_2="$(get_counts)"
echo ">>> [4/5] Contagem apos 2a execucao:"
echo "${COUNTS_2}"

if [[ "${COUNTS_1}" != "${COUNTS_2}" ]]; then
  echo "ERRO: Contagens divergiram apos reexecucao da mesma janela!" >&2
  exit 1
fi

echo ">>> [5/5] Execucao parcial (${END_YEAR}:${END_YEAR}) para validar preservacao de YoY..."
docker compose exec -T prefect-worker python /app/pipeline_medalhao.py --date-range "${END_YEAR}:${END_YEAR}"

COUNTS_3="$(get_counts)"
YOY_3="$(get_yoy_non_null)"
echo "    Registros com YoY preenchido em ${END_YEAR}: ${YOY_3}"

if [[ "${COUNTS_1}" != "${COUNTS_3}" ]]; then
  echo "ERRO: Contagens divergiram apos execucao parcial ${END_YEAR}:${END_YEAR}!" >&2
  exit 1
fi

if [[ "${YOY_1}" != "${YOY_3}" ]]; then
  echo "ERRO: Valores YoY de ${END_YEAR} foram perdidos apos execucao parcial (antes=${YOY_1}, depois=${YOY_3})!" >&2
  exit 1
fi

echo "OK: Idempotencia e preservacao de contexto YoY validadas nas 3 camadas!"
