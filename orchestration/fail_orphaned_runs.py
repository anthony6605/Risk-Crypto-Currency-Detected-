"""Close the runs a killed container left in progress. The dagster service runs this before Dagster starts.

Runs execute as processes inside the dagster container, so when the container starts, no run
from before can still be alive. Dagster's default run launcher can't see that their process is
gone, so they would stay STARTED forever, and with max_concurrent_runs: 1 one of them blocks
every other job (docs/decisions.md, entry 8).
"""

import dagster as dg

MESSAGE = "The dagster container stopped while this run was in progress. Closed when Dagster started again."


def fail_orphaned_runs(instance):
    """Mark STARTING and STARTED runs as failed and CANCELING runs as canceled. Returns their run ids."""
    status = dg.DagsterRunStatus
    in_progress = [status.STARTING, status.STARTED, status.CANCELING]
    runs = instance.get_runs(filters=dg.RunsFilter(statuses=in_progress))
    for run in runs:
        if run.status == status.CANCELING:
            instance.report_run_canceled(run, MESSAGE)
        else:
            instance.report_run_failed(run, MESSAGE)
    return [run.run_id for run in runs]


def main():
    with dg.DagsterInstance.get() as instance:
        closed = fail_orphaned_runs(instance)
    names = ", ".join(closed) or "none"
    print(f"Closed {len(closed)} run(s) left in progress by the last container: {names}")


if __name__ == "__main__":
    main()
