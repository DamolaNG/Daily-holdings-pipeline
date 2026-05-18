#!/usr/bin/env bash
# Orchestrate the daily pipeline end-to-end for one business date.
# Real prod was Airflow + KEDA-scaled consumers; this is a single-box
# version for the simulated project.

set -euo pipefail

BUSINESS_DATE="${1:?usage: run_pipeline.sh YYYY-MM-DD}"
LOG_DIR="./logs/${BUSINESS_DATE}"
mkdir -p "${LOG_DIR}"

echo "[1/4] bootstrap topics"
./scripts/bootstrap_topics.sh "${BUSINESS_DATE}"

echo "[2/4] start consumers"
python -m src.processing.validator         --business-date "${BUSINESS_DATE}" \
    > "${LOG_DIR}/validator.log" 2>&1 &
VAL_PID=$!
python -m src.processing.enricher          --business-date "${BUSINESS_DATE}" \
    > "${LOG_DIR}/enricher.log" 2>&1 &
ENR_PID=$!
python -m src.loader.snowflake_sink        --business-date "${BUSINESS_DATE}" \
    > "${LOG_DIR}/sink.log" 2>&1 &
SINK_PID=$!
trap "kill ${VAL_PID} ${ENR_PID} ${SINK_PID} 2>/dev/null || true" EXIT

echo "[3/4] producers"
for c in SSB BNYM NORTHERN; do
  python -m src.ingestion.custodian_file_producer \
      --custodian-id "${c}" --business-date "${BUSINESS_DATE}" \
      | tee -a "${LOG_DIR}/producers.log"
done
for c in JPMC STATE_STREET; do
  python -m src.ingestion.custodian_api_producer \
      --custodian-id "${c}" --business-date "${BUSINESS_DATE}" \
      | tee -a "${LOG_DIR}/producers.log"
done

echo "[4/4] producers done; consumers will drain. tail ${LOG_DIR}/*.log to follow."
wait
