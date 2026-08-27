#!/usr/bin/bash 

# Server-side runtimes: the JDK, Flink and Kafka that the broker and the Flink
# cluster need. Roughly a gigabyte, and useless on a camera/client machine --
# the conda environment both sides share lives in ../setup.sh, which this
# script calls first so that running this alone still sets up everything.
#
# Anchor to this script's own directory. It lives in server/ alongside the
# environment/ tree it populates, while .env and conda_env.yml are shared with
# the client and stay at the repository root one level up. Without this,
# `bash server/setup.sh` run from the root would install the JDK into the wrong
# directory -- JAVA_HOME below was built from $(pwd), not from the script.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
cd "$SCRIPT_DIR"

if [[ -f "$REPO_ROOT/.env" ]]; then
    set -a
    source "$REPO_ROOT/.env"
    set +a
fi

# Shared: conda env + Node. Idempotent, so re-running this script is cheap.
#
# Deliberately NOT fatal. A failure here -- a conda channel refusing to resolve,
# no network for apt -- must not stop the JDK/Flink/Kafka downloads below, which
# are independent of it and which aws/remote-setup.sh verifies separately. It
# used to be `|| exit 1`, and a conda Terms-of-Service prompt then left the
# instance with no runtimes at all.
bash "$REPO_ROOT/setup.sh" || SHARED_SETUP_FAILED=1

ENV_DIR="environment"
mkdir -p "$ENV_DIR"

FLINK_VERSION="${FLINK_VERSION:-1.20.3}"
KAFKA_VERSION="${KAFKA_VERSION:-4.1.2}"
KAFKA_SCALA_VERSION="${KAFKA_SCALA_VERSION:-2.13}"
FLINK_DIR_NAME="${FLINK_DIR_NAME:-flink-${FLINK_VERSION}}"
KAFKA_DIR_NAME="${KAFKA_DIR_NAME:-kafka_${KAFKA_SCALA_VERSION}-${KAFKA_VERSION}}"

# Download JDK

if [ ! -d "$ENV_DIR/jdk-17.0.9" ]; then

    echo "JDK was not found. Downloading jdk-17.0.9 ..."

    wget -P "$ENV_DIR" https://download.oracle.com/java/17/archive/jdk-17.0.9_linux-x64_bin.tar.gz
    tar -xvzf "$ENV_DIR/jdk-17.0.9_linux-x64_bin.tar.gz" -C "$ENV_DIR/"
    rm "$ENV_DIR/jdk-17.0.9_linux-x64_bin.tar.gz"

    # wget -P "$ENV_DIR" https://download.oracle.com/java/17/archive/jdk-17.0.9_linux-aarch64_bin.tar.gz
    # tar -xvzf "$ENV_DIR/jdk-17.0.9_linux-aarch64_bin.tar.gz" -C "$ENV_DIR/"
    # rm "$ENV_DIR/jdk-17.0.9_linux-aarch64_bin.tar.gz"

else

    echo "JDK was already downloaded."

fi




# Download Apache Flink and JARs

if [ ! -d "$ENV_DIR/$FLINK_DIR_NAME" ]; then

    echo "Apache Flink was not found. Downloading flink-$FLINK_VERSION ..."

    wget -P "$ENV_DIR/" "https://dlcdn.apache.org/flink/flink-$FLINK_VERSION/flink-$FLINK_VERSION-bin-scala_2.12.tgz"

    tar -xvzf "$ENV_DIR/flink-$FLINK_VERSION-bin-scala_2.12.tgz" -C "$ENV_DIR/"
    rm "$ENV_DIR/flink-$FLINK_VERSION-bin-scala_2.12.tgz"

    wget -P "$ENV_DIR/$FLINK_DIR_NAME/lib" "https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/3.4.0-1.20/flink-connector-kafka-3.4.0-1.20.jar"
    wget -P "$ENV_DIR/$FLINK_DIR_NAME/lib" "https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar"
    
else

    echo "Apache Flink was already downloaded."

fi

# Download Apache Kafka

if [ ! -d "$ENV_DIR/$KAFKA_DIR_NAME" ]; then

    echo "Apache Kafka was not found. Downloading kafka-$KAFKA_SCALA_VERSION-$KAFKA_VERSION ..."

    wget -P "$ENV_DIR/" "https://downloads.apache.org/kafka/$KAFKA_VERSION/kafka_${KAFKA_SCALA_VERSION}-$KAFKA_VERSION.tgz"
    tar -xvzf "$ENV_DIR/kafka_${KAFKA_SCALA_VERSION}-$KAFKA_VERSION.tgz" -C "$ENV_DIR/"
    rm "$ENV_DIR/kafka_${KAFKA_SCALA_VERSION}-$KAFKA_VERSION.tgz"

else

    echo "Apache Kafka was already downloaded."

fi

export JAVA_HOME="$SCRIPT_DIR/environment/jdk-17.0.9"

echo
echo "Server runtimes ready in $SCRIPT_DIR/$ENV_DIR/"

if [[ -n "${SHARED_SETUP_FAILED:-}" ]]; then
    echo
    echo "WARNING: ../setup.sh failed -- the conda env is probably missing." >&2
    echo "         Runtimes above are fine; re-run ../setup.sh to fix the env." >&2
    exit 1
fi
