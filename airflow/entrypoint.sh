#!/usr/bin/env bash
set -euo pipefail

airflow db migrate
if ! airflow users list --output table | grep -Fq "${AIRFLOW_ADMIN_USER:-airflow}"; then
  airflow users create \
    --role Admin \
    --username "${AIRFLOW_ADMIN_USER:-airflow}" \
    --email "admin@example.local" \
    --firstname "Local" \
    --lastname "Admin" \
    --password "${AIRFLOW_ADMIN_PASSWORD}"
fi

airflow scheduler &
scheduler_pid=$!
trap 'kill "$scheduler_pid" 2>/dev/null || true' EXIT
exec airflow webserver
