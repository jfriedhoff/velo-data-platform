#!/bin/bash
# MovingSense: start over with empty data.
#
# Removes everything a generator run has produced, so a new run does not mix
# with an old one (every generator start sends days of history with new values):
#   1. Kafka: deletes the topic and recreates it
#   2. Spark: deletes the Delta table and the checkpoint of the streaming job
#
# Before running: stop the generator and the Spark streaming query (or the
# notebook kernel). If the generator still runs, Kafka recreates the topic
# automatically with the default number of partitions instead of PARTITIONS.
#
# Run from any folder, in a shell where `docker` works:
#   ElasticSpark/reset.sh        asks for confirmation
#   ElasticSpark/reset.sh -y     no confirmation

set -euo pipefail

# --- Settings (keep the same as the generator and the Spark job) -----------------
TOPIC="movingsense"
PARTITIONS=3                              # = KAFKA_NUM_PARTITIONS in DockerSetup/elk_kafka/docker-compose.yml
# Relative to the repo root (mounted as /home/jovyan/work in the sparkjupyter container)
DELTA_PATH="spark-warehouse/movingsense_zone_avg"
CHECKPOINT_PATH="spark-warehouse/_checkpoints/movingsense_zone_avg"

NETWORK="datacomponents"
KAFKA_TOOLS_IMAGE="apache/kafka:3.8.0"    # kafka-native has no CLI tools, so use this image for them
# ---------------------------------------------------------------------------------

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if [[ "${1:-}" != "-y" ]]; then
    echo "This deletes all MovingSense data: Kafka topic '$TOPIC',"
    echo "the Delta table '$DELTA_PATH' and its checkpoint."
    echo "Stop the generator and the Spark streaming query first."
    read -r -p "Continue? [y/N] " answer
    [[ "$answer" == "y" || "$answer" == "Y" ]] || { echo "Cancelled."; exit 0; }
fi

echo "[1/2] Kafka: deleting and recreating topic '$TOPIC' with $PARTITIONS partitions"
docker run --rm --network "$NETWORK" "$KAFKA_TOOLS_IMAGE" sh -c "
    BIN=/opt/kafka/bin
    SERVER=kafka:9092
    \$BIN/kafka-topics.sh --bootstrap-server \$SERVER --delete --if-exists --topic $TOPIC
    # deleting is asynchronous: wait until the topic is really gone
    for i in \$(seq 1 30); do
        \$BIN/kafka-topics.sh --bootstrap-server \$SERVER --list | grep -qx $TOPIC || break
        sleep 1
    done
    \$BIN/kafka-topics.sh --bootstrap-server \$SERVER --create --topic $TOPIC \
        --partitions $PARTITIONS --replication-factor 1
    \$BIN/kafka-topics.sh --bootstrap-server \$SERVER --describe --topic $TOPIC | head -1
"

echo "[2/2] Spark: deleting Delta table and checkpoint"
rm -rf "${REPO_ROOT:?}/$DELTA_PATH" "${REPO_ROOT:?}/$CHECKPOINT_PATH"
echo "  removed $DELTA_PATH and $CHECKPOINT_PATH"

echo "Done. Start the generator, then the Spark streaming job."
