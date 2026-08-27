#!/usr/bin/bash

# Anchor to the script's own directory so the invocation directory is
# irrelevant. See the longer note at the top of source-kafka.sh: JAVA_HOME was
# built from $PWD, and a JAVA_HOME that does not exist surfaces as a syntax
# error inside Flink's config.sh rather than as an error here.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# .env is shared with the client and stays at the repository root, one level
# above this script now that it lives in server/.
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
cd "$SCRIPT_DIR"

if [[ -f "$REPO_ROOT/.env" ]]; then
    set -a
    source "$REPO_ROOT/.env"
    set +a
fi

# Configurable variables
ENV_DIR="environment"
FLINK_VERSION="${FLINK_VERSION:-1.20.3}"
FLINK_DIR_NAME="${FLINK_DIR_NAME:-flink-${FLINK_VERSION}}"

CONFIG="config.json"

#RUN_TOPIC=$(jq -r '.run_topic' "$CONFIG")
RUN_TOPIC="car_color"


CURRENT_DIR="$(pwd)"
FLINK_TEMP_DIR="$CURRENT_DIR/flink-temp"

export _JAVA_OPTIONS=-Djava.io.tmpdir="$FLINK_TEMP_DIR"
# Set JAVA_HOME variable
export JAVA_HOME="$SCRIPT_DIR/$ENV_DIR/jdk-17.0.9"
export PATH="$JAVA_HOME/bin:$PATH"

# Fail here, loudly, rather than let Flink turn a bad JAVA_HOME into a syntax
# error inside its own config.sh.
if [ ! -x "$JAVA_HOME/bin/java" ]; then
    echo "ERROR: no usable JDK at $JAVA_HOME" >&2
    echo "       Run ./setup.sh first -- it installs the JDK into $ENV_DIR/." >&2
    exit 1
fi

echo "Set JAVA_HOME to $JAVA_HOME"
echo


# Read queries and their job paths
declare -A QUERIES


while IFS="=" read -r key value; do
    QUERIES["$key"]="$value"
done < <(
    jq -r --arg run_topic "$RUN_TOPIC" '.topics[$run_topic].queries | to_entries[] | "\(.key)=\(.value)"' "$CONFIG"

)

echo
echo "Stopping running Flink clusters."
"$ENV_DIR/$FLINK_DIR_NAME/bin/stop-cluster.sh"

mkdir -p "$FLINK_TEMP_DIR"

echo "+---------- QUERIES ----------+"
# Start Flink cluster
echo
"$ENV_DIR/$FLINK_DIR_NAME/bin/start-cluster.sh"


for QUERY in "${!QUERIES[@]}"; do

	echo
	echo "Processing query: $QUERY - ${QUERIES[$QUERY]}."

	nohup "$ENV_DIR/$FLINK_DIR_NAME/bin/flink" run -d \
		-Dio.tmp.dirs="$FLINK_TEMP_DIR" \
		-Dpython.tmp.dir="$FLINK_TEMP_DIR" \
		-py "$CURRENT_DIR/${QUERIES[$QUERY]}" \
		--pyFiles "$CURRENT_DIR/llm_call.py,$CURRENT_DIR/helper_functions.py,$CURRENT_DIR/config.json"

	echo "Waiting for the Flink job to be submitted."

	JOB_ID=""

	while [ -z "$JOB_ID" ]; do
		JOB_ID=$("$ENV_DIR/$FLINK_DIR_NAME/bin/flink" list | awk -F' : ' -v job="$QUERY" '$3 ~ ("^" job " \\(") { print $2 }')
		if [ -z "$JOB_ID" ]; then
			echo "No jobs yet, waiting."
			sleep 5
		fi
	done

	echo "Job submitted with Job ID: $JOB_ID"
done
