#!/bin/bash
# Imports the MovingSense Kibana objects (data view, Lens, map, dashboard) into Kibana.
# Existing objects with the same id are overwritten.
set -euo pipefail

KIBANA="${KIBANA:-http://localhost:5601}"
cd "$(dirname "$0")"

curl -sf -X POST "$KIBANA/api/saved_objects/_import?overwrite=true" \
  -H 'kbn-xsrf: true' --form file=@movingsense_saved_objects.ndjson \
  | python3 -c 'import json,sys; r=json.load(sys.stdin); print("success:", r["success"], "| imported:", [s["type"] + "/" + s["id"] for s in r.get("successResults", [])])'
