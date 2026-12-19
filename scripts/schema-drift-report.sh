#!/bin/bash
# Generate a deterministic database schema drift report for CI (Issue #1755).
#
# In full mode (default, with Postgres available via PGHOST/PGPORT/PGUSER/PGPASSWORD):
#   1. Applies all up-migrations to a fresh database and dumps normalized DDL.
#   2. Reverts and reapplies all migrations (or compares against a fresh second apply)
#      to verify zero schema drift across migration cycles.
#   3. Emits `schema-drift-report.md` and `schema-drift-report.json` in --output-dir.
#
# Usage:
#   scripts/schema-drift-report.sh [--check-only] [--fail-on-drift] [--output-dir DIR] [migrations-dir]

set -euo pipefail

CHECK_ONLY=0
FAIL_ON_DRIFT=0
OUTPUT_DIR="target/schema-drift"
MIGRATIONS_DIR=""

while [ "$#" -gt 0 ]; do
    case "$1" in
        --check-only)
            CHECK_ONLY=1
            shift
            ;;
        --fail-on-drift)
            FAIL_ON_DRIFT=1
            shift
            ;;
        --output-dir)
            OUTPUT_DIR="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [--check-only] [--fail-on-drift] [--output-dir DIR] [migrations-dir]"
            exit 0
            ;;
        -*)
            echo "ERROR: unknown option: $1" >&2
            exit 2
            ;;
        *)
            MIGRATIONS_DIR="$1"
            shift
            ;;
    esac
done

MIGRATIONS_DIR="${MIGRATIONS_DIR:-migrations}"
mkdir -p "$OUTPUT_DIR"

REPORT_MD="$OUTPUT_DIR/schema-drift-report.md"
REPORT_JSON="$OUTPUT_DIR/schema-drift-report.json"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

mapfile -t UPS < <(find "$MIGRATIONS_DIR" -maxdepth 1 -name '*.sql' ! -name '*.down.sql' | sort)
if [ "${#UPS[@]}" -eq 0 ]; then
    echo "ERROR: no migrations found in $MIGRATIONS_DIR" >&2
    exit 1
fi

if [ "$CHECK_ONLY" -eq 1 ]; then
    MISSING_DOWN=0
    for up in "${UPS[@]}"; do
        [ -f "${up%.sql}.down.sql" ] || MISSING_DOWN=$((MISSING_DOWN + 1))
    done

    HAS_DRIFT="false"
    STATUS="NO DRIFT"
    if [ "$MISSING_DOWN" -gt 0 ]; then
        HAS_DRIFT="true"
        STATUS="DRIFT DETECTED"
    fi

    cat >"$REPORT_MD" <<EOF
# Database Schema Drift Report (Static Check)

- **Status**: \`${STATUS}\`
- **Migrations Directory**: \`${MIGRATIONS_DIR}\`
- **Up Migrations**: ${#UPS[@]}
- **Missing Down Pairs**: ${MISSING_DOWN}
EOF

    cat >"$REPORT_JSON" <<EOF
{
  "mode": "check_only",
  "migrations_dir": "${MIGRATIONS_DIR}",
  "up_migrations": ${#UPS[@]},
  "missing_down_pairs": ${MISSING_DOWN},
  "has_drift": ${HAS_DRIFT}
}
EOF

    echo "Wrote static schema drift report to $REPORT_MD and $REPORT_JSON"
    if [ "$FAIL_ON_DRIFT" -eq 1 ] && [ "$HAS_DRIFT" = "true" ]; then
        exit 1
    fi
    exit 0
fi

DRIFT_DB_A="schema_drift_initial"
DRIFT_DB_B="schema_drift_reapplied"

admin_sql() {
    psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "$1" >/dev/null
}

recreate_db() {
    admin_sql "DROP DATABASE IF EXISTS \"$1\""
    admin_sql "CREATE DATABASE \"$1\""
}

run_file() {
    local db="$1" file="$2"
    local args=(-X -q -v ON_ERROR_STOP=1 -d "$db" -f "$file")
    if ! head -n 1 "$file" | grep -q -- '-- no-transaction'; then
        args+=(--single-transaction)
    fi
    psql "${args[@]}" >"$WORK_DIR/psql.log" 2>&1 || {
        cat "$WORK_DIR/psql.log" >&2
        return 1
    }
}

dump_schema() {
    pg_dump --schema-only --no-owner --no-privileges \
        --exclude-table=_sqlx_migrations -d "$1" \
        | grep -v -E '^(--|SET |SELECT pg_catalog\.set_config|\\(un)?restrict )' \
        | sed '/^$/d' >"$2"
}

recreate_db "$DRIFT_DB_A"
for up in "${UPS[@]}"; do
    run_file "$DRIFT_DB_A" "$up"
done
dump_schema "$DRIFT_DB_A" "$WORK_DIR/expected.sql"

recreate_db "$DRIFT_DB_B"
for up in "${UPS[@]}"; do
    run_file "$DRIFT_DB_B" "$up"
done
for ((i = ${#UPS[@]} - 1; i >= 0; i--)); do
    down="${UPS[$i]%.sql}.down.sql"
    [ -f "$down" ] && run_file "$DRIFT_DB_B" "$down"
done
for up in "${UPS[@]}"; do
    run_file "$DRIFT_DB_B" "$up"
done
dump_schema "$DRIFT_DB_B" "$WORK_DIR/actual.sql"

TABLE_COUNT_EXPECTED="$(grep -c '^CREATE TABLE ' "$WORK_DIR/expected.sql" || true)"
TABLE_COUNT_ACTUAL="$(grep -c '^CREATE TABLE ' "$WORK_DIR/actual.sql" || true)"
INDEX_COUNT_EXPECTED="$(grep -cE '^CREATE (UNIQUE )?INDEX ' "$WORK_DIR/expected.sql" || true)"
INDEX_COUNT_ACTUAL="$(grep -cE '^CREATE (UNIQUE )?INDEX ' "$WORK_DIR/actual.sql" || true)"

HAS_DRIFT="false"
STATUS="NO DRIFT"
DIFF_LINES=0
if ! diff -u "$WORK_DIR/expected.sql" "$WORK_DIR/actual.sql" >"$WORK_DIR/schema.diff"; then
    HAS_DRIFT="true"
    STATUS="DRIFT DETECTED"
    DIFF_LINES="$(wc -l <"$WORK_DIR/schema.diff" | tr -d ' ')"
fi

cat >"$REPORT_MD" <<EOF
# Database Schema Drift Report

- **Status**: \`${STATUS}\`
- **Migrations Checked**: ${#UPS[@]}
- **Tables**: ${TABLE_COUNT_EXPECTED} expected / ${TABLE_COUNT_ACTUAL} actual
- **Indexes**: ${INDEX_COUNT_EXPECTED} expected / ${INDEX_COUNT_ACTUAL} actual
- **Diff Lines**: ${DIFF_LINES}
EOF

if [ "$HAS_DRIFT" = "true" ]; then
    {
        echo ""
        echo "## Schema Diff"
        echo ""
        echo '```diff'
        head -n 200 "$WORK_DIR/schema.diff"
        echo '```'
    } >>"$REPORT_MD"
else
    {
        echo ""
        echo "No schema drift detected between initial migration apply and post-roundtrip reapply."
    } >>"$REPORT_MD"
fi

cat >"$REPORT_JSON" <<EOF
{
  "mode": "postgres_roundtrip",
  "migrations_dir": "${MIGRATIONS_DIR}",
  "migrations_checked": ${#UPS[@]},
  "table_count_expected": ${TABLE_COUNT_EXPECTED},
  "table_count_actual": ${TABLE_COUNT_ACTUAL},
  "index_count_expected": ${INDEX_COUNT_EXPECTED},
  "index_count_actual": ${INDEX_COUNT_ACTUAL},
  "diff_lines": ${DIFF_LINES},
  "has_drift": ${HAS_DRIFT}
}
EOF

echo "Wrote schema drift report to $REPORT_MD and $REPORT_JSON"

if [ "$FAIL_ON_DRIFT" -eq 1 ] && [ "$HAS_DRIFT" = "true" ]; then
    exit 1
fi
