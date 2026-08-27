#!/usr/bin/bash

# ---------------------------------------------------------------
# Working directory
# ---------------------------------------------------------------
#
# Every relative path below -- .env, config.json, environment/ -- used to be
# resolved against the CALLER's working directory, so this script only worked
# when invoked from the repository root. The failure was not obvious: JAVA_HOME
# was built from $PWD, and Flink's bash-java-utils.sh does not check that
# JAVA_HOME exists. A wrong path silently became JAVA_RUN=java, which is not on
# PATH on a fresh box, so the version probe produced an empty string and
# config.sh died with
#
#   config.sh: line 288: > 17 : syntax error: operand expected
#
# 200 lines away from the actual mistake. Anchoring to the script's own
# directory makes the invocation directory irrelevant.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# .env is shared with the client and stays at the repository root, one level
# above this script now that it lives in server/.
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env"
cd "$SCRIPT_DIR"

[ -f "$ENV_FILE" ] || { echo "Error: $ENV_FILE not found." >&2; exit 1; }

[ -n "$1" ] && sed -i "s|^KAFKA_PORT=.*|KAFKA_PORT=$1|" "$ENV_FILE" && KAFKA_PORT="$1"
[ -n "$2" ] && sed -i "s|^KAFKA_CONTROLLER_PORT=.*|KAFKA_CONTROLLER_PORT=$2|" "$ENV_FILE" && KAFKA_CONTROLLER_PORT="$2"
[ -n "$3" ] && sed -i "s|^KAFKA_LOG_DIR=.*|KAFKA_LOG_DIR=$3|" "$ENV_FILE" && KAFKA_LOG_DIR="$3"

# Reload the updated values
set -a
source "$ENV_FILE"
set +a

# Allow version overrides from .env while keeping sensible defaults.
export FLINK_VERSION="${FLINK_VERSION:-1.20.3}"
export KAFKA_VERSION="${KAFKA_VERSION:-4.1.2}"
export KAFKA_SCALA_VERSION="${KAFKA_SCALA_VERSION:-2.13}"
export FLINK_DIR_NAME="${FLINK_DIR_NAME:-flink-${FLINK_VERSION}}"
export KAFKA_DIR_NAME="${KAFKA_DIR_NAME:-kafka_${KAFKA_SCALA_VERSION}-${KAFKA_VERSION}}"

# ---------------------------------------------------------------
# Listener layout
# ---------------------------------------------------------------
#
# These used to all be one value derived from KAFKA_BOOTSTRAP_SERVERS, which
# cannot work off a single machine, because they mean three different things:
#
#   listeners             a BIND. Only addresses actually on a local network
#                         interface are valid. On EC2 the Elastic IP is 1:1
#                         NAT at the internet gateway and never appears on the
#                         NIC, so binding it fails with errno 99,
#                         "Cannot assign requested address".
#   advertised.listeners  what clients are TOLD to reconnect to. Has to be an
#                         address the presenter laptop can reach.
#   ADMIN_BOOTSTRAP       what this script's own kafka-topics.sh calls dial.
#
# Defaults reproduce the previous local behaviour exactly.

KAFKA_BIND_HOST="${KAFKA_BIND_HOST:-0.0.0.0}"
KAFKA_ADVERTISED_HOST="${KAFKA_ADVERTISED_HOST:-localhost}"

if [ -n "${KAFKA_INTERNAL_PORT:-}" ]; then
    # Dual listener. Use this when clients on this machine cannot reach
    # KAFKA_ADVERTISED_HOST -- on EC2, when the instance will not route back
    # to its own Elastic IP. INTERNAL binds localhost by construction, so it
    # is unreachable from outside and needs no security group rule.
    LISTENERS="INTERNAL://localhost:$KAFKA_INTERNAL_PORT,EXTERNAL://$KAFKA_BIND_HOST:$KAFKA_PORT,CONTROLLER://localhost:$KAFKA_CONTROLLER_PORT"
    ADVERTISED="INTERNAL://localhost:$KAFKA_INTERNAL_PORT,EXTERNAL://$KAFKA_ADVERTISED_HOST:$KAFKA_PORT"
    PROTOCOL_MAP="INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"
    INTER_BROKER="INTERNAL"
    ADMIN_BOOTSTRAP="localhost:$KAFKA_INTERNAL_PORT"
    LISTENER_MODE="dual (internal $KAFKA_INTERNAL_PORT + external $KAFKA_PORT)"
else
    # Single listener. Everything, including this script and the on-box Flink
    # and server.py, goes through the advertised address.
    #
    # ADMIN_BOOTSTRAP deliberately uses the advertised host rather than
    # localhost: a Kafka AdminClient bootstraps and then follows the metadata
    # to whatever is advertised, so it ends up there regardless. Dialling it
    # directly turns a confusing hang during topic creation into an immediate
    # connection error that names the unreachable address.
    LISTENERS="PLAINTEXT://$KAFKA_BIND_HOST:$KAFKA_PORT,CONTROLLER://localhost:$KAFKA_CONTROLLER_PORT"
    ADVERTISED="PLAINTEXT://$KAFKA_ADVERTISED_HOST:$KAFKA_PORT"
    PROTOCOL_MAP="PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
    INTER_BROKER="PLAINTEXT"
    ADMIN_BOOTSTRAP="$KAFKA_ADVERTISED_HOST:$KAFKA_PORT"
    LISTENER_MODE="single ($KAFKA_PORT)"
fi

# Configurable variables
export ENV_DIR="environment"
rm -rf kraft-combined-logs

CURRENT_DIR="$(pwd)"

# ---------------------------------------------------------------
# JAVA_HOME
# ---------------------------------------------------------------
#
# This has to be exported BEFORE the two Flink calls below, not after them.
# It used to sit further down, past the topic-creation block, so `flink cancel`
# and `stop-cluster.sh` ran without it and failed -- silently, because both
# swallow their output. Nothing was ever actually stopped.
export JAVA_HOME="$SCRIPT_DIR/$ENV_DIR/jdk-17.0.9"
export PATH="$JAVA_HOME/bin:$PATH"

# Fail here, loudly, rather than let Flink turn a bad JAVA_HOME into a syntax
# error inside its own config.sh. See the header comment.
if [ ! -x "$JAVA_HOME/bin/java" ]; then
    echo "ERROR: no usable JDK at $JAVA_HOME" >&2
    echo "       Run ./setup.sh first -- it installs the JDK into $ENV_DIR/." >&2
    exit 1
fi

# Tear the cluster down wholesale. There used to be a `flink cancel -a` here to
# stop jobs gracefully first, which was pointless twice over: `cancel` takes a
# single job id and has no -a/--all flag, so it was rejected every time (hidden
# by 2>/dev/null), and this script wipes the Kafka log directory a few lines
# below anyway, so there is no state worth shutting down cleanly for.
#
# It also avoided a real cost: with no JobManager up, the Flink client retries
# the connection for ~60s before failing. stop-cluster.sh works off PID files
# instead, so it returns immediately when nothing is running.
echo "Stopping Flink cluster..."

"$ENV_DIR/$FLINK_DIR_NAME/bin/stop-cluster.sh" || true

sleep 5

export LOG_DIR="$KAFKA_LOG_DIR"


BROKER_LOGS="$ENV_DIR/$KAFKA_DIR_NAME/logs/server.log"

CONFIG_FILE="$ENV_DIR/$KAFKA_DIR_NAME/config/server.properties"

# Example: Overwriting or ensuring log.dirs points to your desired path
if [ -f "$CONFIG_FILE" ]; then
    echo "Updating $CONFIG_FILE dynamically..."
    
    # Ensure log.dirs points precisely to your LOG_DIR variable
    # This uses sed to replace the line starting with log.dirs=
    if grep -q "^log.dirs=" "$CONFIG_FILE"; then
        sed -i "s|^log.dirs=.*|log.dirs=$LOG_DIR|" "$CONFIG_FILE"
    else
        echo "log.dirs=$LOG_DIR" >> "$CONFIG_FILE"
    fi
fi

echo "Stopping old Kafka..."
pkill -f kafka.Kafka || true
pkill -f kafka-server-start || true
sleep 5

echo "Cleaning Kafka data..."
rm -rf "$LOG_DIR"
mkdir -p "$LOG_DIR"


CONFIG="config.json"

RUN_TOPIC=$(jq -r '.run_topic' "$CONFIG")

#Topic Config
KAFKA_TOPIC=$(jq -r ".topics.$RUN_TOPIC.kafka_topic" "$CONFIG")

# JAVA_HOME is exported above, before the Flink calls that need it.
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
echo
echo "Listener mode:  $LISTENER_MODE"
echo "Binds:          $LISTENERS"
echo "Advertises:     $ADVERTISED"
echo "Admin dials:    $ADMIN_BOOTSTRAP"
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
UUID=$("$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-storage.sh" random-uuid)
"$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-storage.sh" format --standalone -t "$UUID" -c "$ENV_DIR/$KAFKA_DIR_NAME/config/server.properties"


# Start Kafka in daemon mode
echo
echo "Starting Kafka broker."
#
# controller.quorum.bootstrap.servers is overridden because the stock
# server.properties pins it to localhost:9093 while the CONTROLLER listener
# above moves to $KAFKA_CONTROLLER_PORT. Leaving them disagreeing is asking
# for trouble the moment anything stops papering over it.
"$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-server-start.sh" \
    -daemon \
    "$ENV_DIR/$KAFKA_DIR_NAME/config/server.properties" \
    --override "listeners=$LISTENERS" \
    --override "advertised.listeners=$ADVERTISED" \
    --override "listener.security.protocol.map=$PROTOCOL_MAP" \
    --override "inter.broker.listener.name=$INTER_BROKER" \
    --override "controller.quorum.bootstrap.servers=localhost:$KAFKA_CONTROLLER_PORT"
# Wait for broker to be ready
echo "Waiting for Kafka broker to be ready."

MAX_WAIT=60
WAITED=0
until "$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-topics.sh" --list --bootstrap-server "$ADMIN_BOOTSTRAP" >/dev/null 2>&1; do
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
"$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-topics.sh" \
        --create --topic "$KAFKA_TOPIC" \
    --bootstrap-server "$ADMIN_BOOTSTRAP" \
        --partitions 1 --replication-factor 1 --if-not-exists

for QUERY in "${!QUERIES[@]}"; do
	echo "Creating topic '$QUERY'."
    "$ENV_DIR/$KAFKA_DIR_NAME/bin/kafka-topics.sh" \
			--create --topic "$QUERY" \
            --bootstrap-server "$ADMIN_BOOTSTRAP" \
			--partitions 1 --replication-factor 1 --if-not-exists
done

