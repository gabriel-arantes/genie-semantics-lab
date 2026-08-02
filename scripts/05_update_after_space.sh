#!/usr/bin/env bash
# Push edits in genie/space_after.json back to the AFTER space.
# This is the improvement loop: edit the JSON, run this, re-run the eval.
#
# Usage: DATABRICKS_CONFIG_PROFILE=<profile> ./scripts/05_update_after_space.sh
set -euo pipefail
cd "$(dirname "$0")/.."

CATALOG="${LAB_CATALOG:-my_catalog}"
SCHEMA="${LAB_SCHEMA:-genie_semantics_lab}"
FQ="${CATALOG}.${SCHEMA}"

source .spaces.env

SPACE_JSON="$(sed "s/__FQ__/${FQ}/g" genie/space_after.json)"
databricks genie update-space "$AFTER_SPACE_ID" --json "{
  \"serialized_space\": $(echo "$SPACE_JSON" | jq -c '.' | jq -Rs '.')
}" > /dev/null
echo "AFTER space ${AFTER_SPACE_ID} updated."
