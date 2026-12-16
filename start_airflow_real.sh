#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
compose=(
  docker compose
  --env-file "$project_dir/.env.airflow-real"
  -f "$project_dir/deploy/airflow/compose.yaml"
  -f "$project_dir/deploy/airflow/compose.real.yaml"
)

"${compose[@]}" config --quiet
"${compose[@]}" up -d --no-build --pull never
"${compose[@]}" ps
"${compose[@]}" exec -T scheduler airflow dags list-import-errors
