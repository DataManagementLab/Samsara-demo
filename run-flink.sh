#!/usr/bin/bash 


# Configurable variables
ENV_DIR="environment"

CONFIG="config.json"

#RUN_TOPIC=$(jq -r '.run_topic' "$CONFIG")
RUN_TOPIC="car_color"

QUERY_NAME="dfki_car_color"

CURRENT_DIR="$(pwd)"

# Set JAVA_HOME variable
export JAVA_HOME="$PWD/$ENV_DIR/jdk-17.0.9"
export PATH="$JAVA_HOME/bin:$PATH"
echo "Set JAVA_HOME to $PWD/$ENV_DIR/jdk-17.0.9" 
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
"$ENV_DIR/flink-1.20.3/bin/stop-cluster.sh"

echo "+---------- QUERIES ----------+"
# Start Flink cluster
echo
"$ENV_DIR/flink-1.20.3/bin/start-cluster.sh"


for QUERY in "${!QUERIES[@]}"; do

	echo
	echo "Processing query: $QUERY - ${QUERIES[$QUERY]}."

	nohup "$ENV_DIR/flink-1.20.3/bin/flink" run -d \
		-py "$CURRENT_DIR/${QUERIES[$QUERY]}" \
		--pyFiles llm_call.py,helper_functions.py,config.json

	echo "Waiting for the Flink job to be submitted."

	JOB_ID=""

	while [ -z "$JOB_ID" ]; do
		JOB_ID=$("$ENV_DIR/flink-1.20.3/bin/flink" list | awk -F' : ' -v job="$QUERY" '$3 ~ ("^" job " \\(") { print $2 }')
		if [ -z "$JOB_ID" ]; then
			echo "No jobs yet, waiting."
			sleep 5
		fi
	done

	echo "Job submitted with Job ID: $JOB_ID"
done



