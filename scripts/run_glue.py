"""Start the Glue silver job for one day, wait for it, and print state, duration and DPU-seconds.

    python scripts/run_glue.py <job-name> YYYY-MM-DD

Polling get_job_run is free. Exits non-zero if the run didn't succeed.
"""

from __future__ import annotations

import sys
import time
from datetime import date

import boto3

RUNNING = {"STARTING", "RUNNING", "WAITING", "STOPPING"}


def start(glue, job: str, day: str, attempts: int = 6) -> str:
    """Glue keeps counting a run as active for a short while after it reports SUCCEEDED, and the job
    allows one run at a time, so back-to-back runs can get ConcurrentRunsExceeded. Back off and retry."""
    for attempt in range(attempts):
        try:
            return glue.start_job_run(JobName=job, Arguments={"--DATE_RECEIVED": day})["JobRunId"]
        except glue.exceptions.ConcurrentRunsExceededException:
            if attempt == attempts - 1:
                raise
            wait = 15 * 2**attempt
            print(f"Previous run still closing; retrying in {wait}s", flush=True)
            time.sleep(wait)
    raise AssertionError("unreachable")


def main() -> None:
    job, day = sys.argv[1], date.fromisoformat(sys.argv[2]).isoformat()
    glue = boto3.client("glue")
    run_id = start(glue, job, day)
    print(f"Started {job} for {day}: {run_id}", flush=True)

    while (run := glue.get_job_run(JobName=job, RunId=run_id)["JobRun"])["JobRunState"] in RUNNING:
        print(".", end="", flush=True)
        time.sleep(20)
    print()

    print(f"State:       {run['JobRunState']}")
    print(f"Seconds:     {run.get('ExecutionTime')}")
    print(f"DPU-seconds: {run.get('DPUSeconds')}  (Flex jobs report billed DPU-seconds here)")
    if run.get("ErrorMessage"):
        print(f"Error:       {run['ErrorMessage']}")
    sys.exit(0 if run["JobRunState"] == "SUCCEEDED" else 1)


if __name__ == "__main__":
    main()
