#!/bin/bash
# Installs the MovingSense index template and creates the data stream, BEFORE Logstash
# writes the first event (otherwise Elasticsearch would guess the field types).
# Security is disabled in DockerSetup/elk_kafka/elasticsearch/config/elasticsearch.yml,
# so no credentials are needed.
set -euo pipefail

ES="${ES:-http://localhost:9200}"
STREAM="metrics-movingsense-default"
cd "$(dirname "$0")"

echo "1. Index template 'movingsense'"
curl -sf -X PUT "$ES/_index_template/movingsense" \
  -H 'Content-Type: application/json' -d @index_template.json
echo

echo "2. Check which template the data stream would get"
curl -sf -X POST "$ES/_index_template/_simulate_index/$STREAM" \
  | python3 -c 'import json,sys; r=json.load(sys.stdin); print("   overrides lower-priority templates:", [t["name"] for t in r.get("overlapping", [])]); print("   fields:", sorted(r["template"]["mappings"]["properties"]))'

echo "3. Data stream $STREAM (already exists = fine)"
curl -s -X PUT "$ES/_data_stream/$STREAM"
echo
curl -sf "$ES/$STREAM/_mapping?pretty"
