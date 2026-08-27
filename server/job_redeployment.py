import json
import subprocess
import os
from pathlib import Path
import sys
import time


# This file lives in server/, which is where environment/, config.json and the
# Flink jobs also live -- so SERVER_DIR is what every path below is built from.
# configs.py is one level further up, shared with the client, so the repository
# root has to go on sys.path before importing it.
SERVER_DIR = Path(__file__).resolve().parent
sys.path.append(str(SERVER_DIR.parent))

from configs import FLINK_REST_URL

# Was Path.home() / "samsara-demo-systems-lab-2026" / "flink-temp", which
# hardcoded the clone location and pointed one directory above the one
# run-flink.sh actually uses.
FLINK_TEMP_DIR = str(SERVER_DIR / "flink-temp")

os.environ["TMPDIR"] = FLINK_TEMP_DIR
os.environ["TEMP"] = FLINK_TEMP_DIR
os.environ["TMP"] = FLINK_TEMP_DIR

# The Flink CLI is a shell script that refuses to start without JAVA_HOME, and
# it reports that on STDOUT with exit code 1 -- never on stderr. server.py
# inherits whatever environment uvicorn was launched in, which normally has no
# JAVA_HOME, so both `flink cancel` and `flink run` from here died immediately
# with an error message that the caller below used to discard.
#
# Deriving it from the repository layout makes this independent of how the
# server was started. It previously worked only by accident, when uvicorn
# happened to be launched from a shell that had already sourced run-flink.sh or
# source-kafka.sh, which export JAVA_HOME as a side effect.
#
# setdefault, so an intentionally configured JAVA_HOME still wins.
JAVA_HOME = os.environ.setdefault(
    "JAVA_HOME", str(SERVER_DIR / "environment" / "jdk-17.0.9")
)
os.environ["PATH"] = f"{JAVA_HOME}/bin:{os.environ.get('PATH', '')}"

# Absolute, so it does not depend on the caller's working directory.
FLINK_BIN_PATH = str(SERVER_DIR / "environment" / "flink-1.20.3" / "bin" / "flink")

# config.json maps each Flink job name to its script, and run-flink.sh reads the
# same mapping to submit them -- so reading it here keeps one source of truth.
#
# The filename used to be built by appending ".py" to the job name, which meant
# the two could never diverge. Reading the mapping instead keeps them separate:
# the key is the Flink job name and also the Kafka output topic that server.py
# and video_receiver.py consume, while the value is the script to submit. They
# happen to line up today ("naive" -> queries/naive.py) and nothing here relies
# on that continuing to be true.
with open(SERVER_DIR / "config.json") as _f:
    _CONFIG = json.load(_f)

_QUERIES = _CONFIG["topics"][_CONFIG["run_topic"]]["queries"]


def _resolve_job(job_type):
    """Map "naive"/"opt" to (flink job name, script filename)."""
    for name, path in _QUERIES.items():
        if job_type in name:
            return name, os.path.basename(path)
    raise KeyError(
        'No query in config.json whose name contains "{}"; have {}'.format(
            job_type, sorted(_QUERIES)
        )
    )

def jobReset(job_type, flink_path, code_dir, log_fn=None):
    """Cancel and re-submit a Flink job.

    log_fn(message, level) is an optional callback used to stream progress,
    stdout/stderr and errors to a caller (e.g. a WebSocket). When it is not
    provided the function falls back to plain print(), so the CLI/standalone
    behaviour is unchanged. Instead of calling sys.exit() on failure (which
    would kill a server thread) the function now logs the error and returns.
    """

    def log(message, level="info"):
        if log_fn:
            log_fn(message, level)
        else:
            print(message)

    def run_cmd_logged(cmd):
        """Run a subprocess, forwarding its stdout/stderr to log()."""
        log("$ " + " ".join(str(c) for c in cmd))
        proc = subprocess.run(cmd, capture_output=True, text=True)
        for line in (proc.stdout or "").splitlines():
            if line.strip():
                log(line)
        if proc.stderr:
            level = "error" if proc.returncode != 0 else "info"
            for line in proc.stderr.splitlines():
                if line.strip():
                    log(line, level)
        return proc

    if job_type not in ("naive", "opt"):
        log('Input must be either "naive" or "opt", provided: ' + str(job_type), "error")
        return

    expected_name, script_name = _resolve_job(job_type)

    # flink_path and code_dir arrive as FLINK_BIN and FLINK_JOB_DIR from .env
    # as relative paths, which only resolve when the caller's working directory
    # happens to be server/. Honour them when absolute, otherwise derive from
    # this file's location, which is true no matter who started uvicorn.
    flink_bin = flink_path if os.path.isabs(flink_path) else FLINK_BIN_PATH
    if not os.path.isabs(code_dir):
        code_dir = os.path.join(str(SERVER_DIR), "queries", "")

    # Fetch jobs overview
    result = run_cmd_logged(["curl", "-s", f"{FLINK_REST_URL}" + "/jobs/overview"])
    if result.returncode != 0:
        log("Failed to fetch jobs overview", "error")
        return

    try:
        data = json.loads(result.stdout)
    except json.JSONDecodeError as e:
        log("Failed to parse jobs overview: " + str(e), "error")
        return

    jobs = data.get("jobs", [])

    job_id = None
    job_name = None

    for job in jobs:
        if (
            job.get("state") == "RUNNING"
            and job_type in job.get("name", "")
        ):
            job_id = job.get("jid")
            job_name = job.get("name")
            # Not logged here: the else-branch below logs the same line through
            # log(), which reaches the browser. This print only ever went to the
            # server console, duplicating it.
            break

    if not job_id or not job_name:
        log("No matching RUNNING job found in the list")
        log("Starting the {} job first.".format(
            "naive" if job_type == "naive" else "optimised"))
        job_name = expected_name
    else:
        log(f"Found job '{job_name}' with ID {job_id}")
        # Cancel the job
        try:
            cancel = run_cmd_logged([flink_bin, "cancel", str(job_id)])

            if cancel.returncode != 0:
                # Fall back through stdout and then the exit code. The CLI
                # reports its own startup failures on stdout, so relying on
                # stderr alone produced "Failed to cancel job:" with nothing
                # after the colon -- the one line naming the cause was dropped.
                detail = (
                    cancel.stderr.strip()
                    or cancel.stdout.strip()
                    or f"exit status {cancel.returncode}"
                )
                log(f"Failed to cancel job: {detail}", "error")
                return

            log(f"Waiting for '{job_name}' to release its Flink slot...")

            deadline = time.time() + 20

            while time.time() < deadline:
                job_status = subprocess.run(
                    [
                        "curl",
                        "-s",
                        f"{FLINK_REST_URL}/jobs/{job_id}",
                    ],
                    capture_output=True,
                    text=True,
                )

                cluster_status = subprocess.run(
                    [
                        "curl",
                        "-s",
                        f"{FLINK_REST_URL}/overview",
                    ],
                    capture_output=True,
                    text=True,
                )

                try:
                    old_state = json.loads(job_status.stdout).get("state")
                    available_slots = json.loads(
                        cluster_status.stdout
                    ).get("slots-available", 0)
                except json.JSONDecodeError:
                    old_state = None
                    available_slots = 0

                if (
                    old_state in {"CANCELED", "FAILED", "FINISHED"}
                    and available_slots >= 1
                ):
                    log(
                        f"Old job is {old_state}; "
                        f"{available_slots} slot(s) available"
                    )
                    break

                time.sleep(0.5)

            else:
                log(
                    f"Timed out waiting for '{job_name}' "
                    "to release its resources",
                    "error",
                )
                return

        except subprocess.CalledProcessError as e:
            log(f"Failed to cancel job: {e}", "error")
            sys.exit(1)

    # Re-submit the job
    job_py_path = os.path.join(code_dir, script_name)

    FLINK_TEMP_DIR = f"{SERVER_DIR}/flink-temp"
    os.environ["_JAVA_OPTIONS"] = f"-Djava.io.tmpdir={FLINK_TEMP_DIR}"

    run_cmd = [
        flink_bin,
        "run", "-d",
        f"-Dio.tmp.dirs={FLINK_TEMP_DIR}",
        f"-Dpython.tmp.dir={FLINK_TEMP_DIR}",
        "-py", job_py_path,
        "--pyFiles",
        f"{SERVER_DIR}/llm_call.py,{SERVER_DIR}/helper_functions.py,{SERVER_DIR}/config.json",
    ]

    try:
        # Submit the job. Logged rather than check=True: CalledProcessError
        # stringifies to the exit status only, so the CLI's own explanation --
        # which it writes to stdout -- never reached the caller.
        submit = run_cmd_logged(run_cmd)

        if submit.returncode != 0:
            detail = (
                submit.stderr.strip()
                or submit.stdout.strip()
                or f"exit status {submit.returncode}"
            )
            log(f"Failed to submit job: {detail}", "error")
            return

        # Extract JobID from flink output
        job_id = None
        for line in submit.stdout.splitlines():
            if "Job has been submitted with JobID" in line:
                job_id = line.split()[-1]
                break

        if job_id is None:
            log("Submitted, but could not determine JobID", "error")
            return

        # Wait until RUNNING or FAILED
        timeout = 15  # seconds
        start = time.time()

        while time.time() - start < timeout:
            status = subprocess.run(
                [
                    "curl",
                    "-s",
                    f"{FLINK_REST_URL}/jobs/{job_id}",
                ],
                capture_output=True,
                text=True,
            )

            try:
                state = json.loads(status.stdout)["state"]
            except Exception:
                time.sleep(0.5)
                continue

            if state == "RUNNING":
                log(f"Re-submitted job '{job_name}'")
                return

            if state == "FAILED":
                exc = subprocess.run(
                    [
                        "curl",
                        "-s",
                        f"{FLINK_REST_URL}/jobs/{job_id}/exceptions",
                    ],
                    capture_output=True,
                    text=True,
                )

                try:
                    root = json.loads(exc.stdout).get(
                        "root-exception",
                        "Unknown reason",
                    )

                    # Only the first line
                    # root = root.split("\n")[0]

                except Exception:
                    root = "Unknown reason"

                log(f"Job failed: {root}", "error")
                return

            time.sleep(0.5)

        log("Job submission timed out", "error")

    except subprocess.CalledProcessError as e:
        log(f"Failed to submit job: {e}", "error")