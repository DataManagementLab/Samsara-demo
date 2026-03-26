#!/usr/bin/env python3

import sys
import json
import subprocess

FLINK_REST_URL = "http://localhost:8081/jobs/overview"


def jobReset(job_type, flink_path, code_dir):
    if job_type not in ("naive", "opt"):
        print('Input must be either "naive" or "opt", provided:' + job_type)
        sys.exit(1)

    flink_cancel_cmd = "./"+flink_path+" cancel" 
    flink_run_cmd = "./"+flink_path

    # Fetch jobs overview
    try:
        result = subprocess.run(
            ["curl", "-s", FLINK_REST_URL],
            check=True,
            capture_output=True,
            text=True
        )
    except subprocess.CalledProcessError as e:
        print("Failed to fetch jobs overview:", e)
        sys.exit(1)

    data = json.loads(result.stdout)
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
            break

    if not job_id or not job_name:
        print("No matching RUNNING job found")
        return

    print(f"Found job '{job_name}' with ID {job_id}")

    # Cancel the job
    try:
        subprocess.run(
            flink_cancel_cmd.split() + [str(job_id)],
            check=True
        )

    except subprocess.CalledProcessError as e:
        print("Failed to cancel job:", e)
        sys.exit(1)

    # Re-submit the job
    job_py_path = f"{code_dir}{job_name}.py"

    extra_files = ["llm_call.py", "helper_functions.py", "config.json"]

    run_cmd = [
        flink_run_cmd,
        "run",
        "-d",
        "-py",
        job_py_path,
        "--pyFiles",
        ','.join(extra_files)
    ]
    try:
        subprocess.run(run_cmd, check=True)
        print(f"Re-submitted job '{job_name}'")
    except subprocess.CalledProcessError as e:
        print("Failed to re-submit job:", e)
        sys.exit(1)


