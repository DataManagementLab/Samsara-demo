#!/usr/bin/bash

# Shared setup: the Python environment both sides need, plus Node for building
# the frontend.
#
# A client machine -- one that only runs client/camera-capture.py and
# client/video_receiver.py -- needs ONLY this script. The JDK, Flink and Kafka
# downloads live in server/setup.sh and are roughly a gigabyte that a camera
# laptop has no use for.
#
# server/setup.sh calls this first, so running that alone on the server still
# does everything it did before the split.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Must match `name:` in conda_env.yml.
CONDA_ENV_NAME="${CONDA_ENV_NAME:-demo}"

# ---------------------------------------------------------------
# Conda environment
# ---------------------------------------------------------------

if ! command -v conda &> /dev/null; then
    echo "Error: conda is not on PATH. Install Miniconda or Anaconda first." >&2
    exit 1
fi

# Checked rather than run unconditionally: `conda env create` exits non-zero
# when the environment already exists, which used to make this script's exit
# code meaningless. aws/remote-setup.sh had to work around exactly that.
if conda env list | awk '{print $1}' | grep -qx "$CONDA_ENV_NAME"; then
    echo "Conda env '$CONDA_ENV_NAME' already exists."
else
    # conda_env.yml lists the `defaults` channel, and Anaconda now refuses to
    # resolve it until its Terms of Service are accepted -- on a fresh machine
    # `conda env create` dies with CondaToSNonInteractiveError before it
    # installs anything. Accepting is a no-op once done, and the guard keeps
    # this working on conda builds predating the `tos` subcommand.
    if conda tos --help >/dev/null 2>&1; then
        for channel in https://repo.anaconda.com/pkgs/main \
                       https://repo.anaconda.com/pkgs/r; do
            conda tos accept --override-channels --channel "$channel" \
                >/dev/null 2>&1 || true
        done
    fi

    echo "Creating conda env '$CONDA_ENV_NAME' from conda_env.yml (takes a while) ..."
    conda env create -f "$SCRIPT_DIR/conda_env.yml" || exit 1
fi

# ---------------------------------------------------------------
# Node.js and npm
# ---------------------------------------------------------------
#
# Only needed to build frontend/. The AWS instance never builds the page --
# aws/deploy.sh rsyncs a dist/ that was built on the laptop -- so this matters
# on whichever machine you run `npm run build` from.

if ! command -v npm &> /dev/null; then
    echo "npm was not found. Installing nodejs and npm via apt ..."
    sudo apt-get update
    sudo apt-get install -y nodejs npm
else
    echo "npm is already installed."
fi

echo
echo "Shared setup complete. Activate the environment with:"
echo "    conda activate $CONDA_ENV_NAME"
