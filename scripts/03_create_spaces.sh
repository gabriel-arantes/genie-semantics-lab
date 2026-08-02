#!/usr/bin/env bash
# Create the BEFORE and AFTER Genie spaces from the templates in genie/.
#
# Usage:
#   DATABRICKS_CONFIG_PROFILE=<profile> ./scripts/03_create_spaces.sh
# Optional env vars:
#   LAB_CATALOG (default my_catalog), LAB_SCHEMA (default genie_semantics_lab)
#   LAB_WAREHOUSE_ID (default: workspace default warehouse)
set -euo pipefail
cd "$(dirname "$0")/.."

CATALOG="${LAB_CATALOG:-my_catalog}"
SCHEMA="${LAB_SCHEMA:-genie_semantics_lab}"
FQ="${CATALOG}.${SCHEMA}"

WAREHOUSE_ID="${LAB_WAREHOUSE_ID:-$(databricks experimental aitools tools get-default-warehouse)}"
ME="$(databricks current-user me -o json | jq -r '.userName')"
PARENT="/Workspace/Users/${ME}/genie_semantics_lab"
databricks workspace mkdirs "$PARENT"

create_space() {
  local template="$1" title="$2" description="$3" out_var="$4"
  local space_json space_id
  space_json="$(sed "s/__FQ__/${FQ}/g" "$template")"
  space_id="$(databricks genie create-space --json "{
    \"warehouse_id\": \"${WAREHOUSE_ID}\",
    \"title\": \"${title}\",
    \"description\": \"${description}\",
    \"parent_path\": \"${PARENT}\",
    \"serialized_space\": $(echo "$space_json" | jq -c '.' | jq -Rs '.')
  }" -o json | jq -r '.space_id')"
  echo "${title}: ${space_id}"
  printf -v "$out_var" '%s' "$space_id"
}

create_space genie/space_before.json \
  "News Engagement — BEFORE (raw tables)" \
  "Raw tables only, no semantic curation. Part of the genie-semantics-lab before/after demo." \
  BEFORE_ID

create_space genie/space_after.json \
  "News Engagement — AFTER (semantic layer)" \
  "Curated views + business definitions + example SQL. Part of the genie-semantics-lab before/after demo." \
  AFTER_ID

cat > .spaces.env <<EOF
BEFORE_SPACE_ID=${BEFORE_ID}
AFTER_SPACE_ID=${AFTER_ID}
EOF
echo "Space IDs written to .spaces.env"
