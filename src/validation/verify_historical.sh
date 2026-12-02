#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

TARGET="${1:-.}"

echo "=== VERIFY VERSIONED EVIDENCE ==="

python src/validation/verify_release.py \
  --root "$TARGET"

echo "=== RESTORE HISTORICAL ARTIFACTS ==="

python src/validation/restore_artifacts.py \
  --root "$TARGET"

cd "$TARGET"

echo "=== GENERATE HTML REPORTS ==="

if [ ! -f artifacts/eda/01_eda.executed.html ]; then

  docker compose -p velosiped-verification \
    run --rm -T analytics \
    jupyter nbconvert --to html \
    artifacts/eda/01_eda.executed.ipynb \
    --output-dir=artifacts/eda \
    --output=01_eda.executed

fi

if [ ! -f artifacts/spatial/02_spatial_clustering.executed.html ]; then

  docker compose -p velosiped-verification \
    run --rm -T analytics \
    jupyter nbconvert --to html \
    artifacts/spatial/02_spatial_clustering.executed.ipynb \
    --output-dir=artifacts/spatial \
    --output=02_spatial_clustering.executed

fi

echo "=== HISTORICAL ANALYTICAL TESTS ==="

echo "Eight physical-artifact tests require the full environment."
echo "They are explicitly deselected in historical mode only."

docker compose -p velosiped-verification \
  run --rm -T analytics \
  python -m pytest tests/ -v --tb=short \
  --deselect=tests/test_eda_artifacts.py::test_dataset_integrity \
  --deselect=tests/test_lakehouse_artifacts.py::test_bronze_transaction_log \
  --deselect=tests/test_lakehouse_artifacts.py::test_gold_tables_and_grains \
  --deselect=tests/test_lakehouse_artifacts.py::test_compaction_transaction_log \
  --deselect=tests/test_lakehouse_artifacts.py::test_time_travel_transaction_log \
  --deselect=tests/test_scalable_artifacts.py::test_full_dataset_training \
  --deselect=tests/test_scalable_artifacts.py::test_behavior_assignments \
  --deselect=tests/test_warehouse_artifacts.py::test_scd2_actual_delta_merge

echo "[OK] Historical validation completed"
