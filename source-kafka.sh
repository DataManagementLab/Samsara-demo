#!/usr/bin/bash 

# Configurable variables
export ENV_DIR="environment"


export LOG_DIR="/tmp/kraft-combined-logs"  # KRaft storage
BROKER_LOGS="$ENV_DIR/kafka_2.13-4.1.0/logs/server.log"

CURRENT_DIR="$(pwd)"

CONFIG="config.json"

RUN_TOPIC=$(jq -r '.run_topic' "$CONFIG")

#Topic Config
KAFKA_TOPIC=$(jq -r ".topics.$RUN_TOPIC.kafka_topic" "$CONFIG")
VIDEO_SENDER=$(jq -r ".topics.$RUN_TOPIC.video_sender" "$CONFIG")

# Set JAVA_HOME variable
export JAVA_HOME="$PWD/$ENV_DIR/jdk-17.0.9"
export PATH="$JAVA_HOME/bin:$PATH"
declare -A QUERIES

while IFS="=" read -r key value; do
    QUERIES["$key"]="$value"
done < <(
    jq -r --arg run_topic "$RUN_TOPIC" '.topics[$run_topic].queries | to_entries[] | "\(.key)=\(.value)"' "$CONFIG"

)


echo "+---------- CONFIG ----------+"
echo "Run Topic: $RUN_TOPIC"
echo
echo "Kafka Topic: $KAFKA_TOPIC"
echo "Video Sender: $VIDEO_SENDER"
echo
echo "+-------- CONFIG END --------+"

echo

# Clean old Kafka logs
if [ -d "$LOG_DIR" ]; then
    echo "Cleaning old Kafka log."
    rm -rf "$LOG_DIR"
fi

# Clean previous broker log
if [ -f "$BROKER_LOGS" ]; then
    echo "Cleaning old Kafka broker log."
    rm -f "$BROKER_LOGS"
fi

# Format Kafka storage
UUID=$("$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-storage.sh" random-uuid)
"$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-storage.sh" format --standalone -t "$UUID" -c "$ENV_DIR/kafka_2.13-4.1.0/config/server.properties"


# Start Kafka in daemon mode
echo
echo "Starting Kafka broker."
"$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-server-start.sh" -daemon "$ENV_DIR/kafka_2.13-4.1.0/config/server.properties"

# Wait for broker to be ready
echo "Waiting for Kafka broker to be ready."

MAX_WAIT=60
WAITED=0
until "$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-topics.sh" --list --bootstrap-server localhost:9092 >/dev/null 2>&1; do
    sleep 2
    WAITED=$((WAITED+2))
    if [ $WAITED -ge $MAX_WAIT ]; then
        echo "Kafka broker did not start in time. Check logs at $BROKER_LOGS"
        exit 1
    fi
done
echo "Kafka broker is ready."

# Create topic with retries
echo "Creating topic '$KAFKA_TOPIC'."
"$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-topics.sh" \
        --create --topic "$KAFKA_TOPIC" \
        --bootstrap-server localhost:9092 \
        --partitions 1 --replication-factor 1 --if-not-exists

for QUERY in "${!QUERIES[@]}"; do
	echo "Creating topic '$QUERY'."
	"$ENV_DIR/kafka_2.13-4.1.0/bin/kafka-topics.sh" \
			--create --topic "$QUERY" \
			--bootstrap-server localhost:9092 \
			--partitions 1 --replication-factor 1 --if-not-exists
done

