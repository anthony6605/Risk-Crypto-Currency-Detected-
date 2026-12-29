import pytest

dg = pytest.importorskip("dagster", reason="Dagster is only installed in the Docker image")

from orchestration.definitions import defs  # noqa: E402

DIGEST = dg.AssetKey("risk_digest")
WATCHLIST = dg.AssetKey(["marts", "mart_trader_watchlist"])


def assets_in(job_name):
    return set(defs.resolve_job_def(job_name).asset_layer.selected_asset_keys)


def test_daily_catalog_does_not_send_the_digest():
    # The digest is downstream of the catalog, so it would be emailed twice a day
    selected = assets_in("daily_catalog")
    assert WATCHLIST in selected
    assert DIGEST not in selected


def test_only_the_digest_job_sends_the_digest():
    jobs = [job.name for job in defs.resolve_all_job_defs() if not job.name.startswith("__")]
    assert [name for name in jobs if DIGEST in assets_in(name)] == ["daily_digest"]


def test_live_risk_history_is_in_the_lineage():
    graph = defs.resolve_asset_graph()
    staging = dg.AssetKey(["staging", "stg_live_risk_history"])
    assert dg.AssetKey(["riskcoin", "live_risk_history"]) in graph.get(staging).parent_keys


def run_history(monkeypatch, failed_coins):
    from orchestration.definitions import coingecko_history

    calls = []

    def fake_run_once():
        calls.append(1)
        return failed_coins

    monkeypatch.setattr("src.jobs.load_history.run_once", fake_run_once)
    result = dg.materialize([coingecko_history], raise_on_error=False)
    return result, len(calls)


def test_history_with_failed_coins_is_not_retried(monkeypatch):
    # A retry would reload all 100 coins for a few; the next daily run picks the failed ones up
    result, calls = run_history(monkeypatch, ["foo", "bar"])
    assert not result.success
    assert calls == 1
    failure = next(e for e in result.all_events if e.is_step_failure)
    assert failure.step_failure_data.user_failure_data.metadata["failed_coins"].value == "foo, bar"


def test_history_with_no_failed_coins_succeeds(monkeypatch):
    result, calls = run_history(monkeypatch, [])
    assert result.success
    assert calls == 1


def test_history_still_retries_errors_that_stop_the_whole_run():
    # Only the failed-coins Failure opts out; a crash (database down) keeps the retry policy
    from orchestration.definitions import RETRY, coingecko_history

    assert coingecko_history.op.retry_policy == RETRY


def test_runs_left_in_progress_by_a_killed_container_are_closed_at_startup():
    # max_concurrent_runs is 1, so one run stuck in STARTED would block every other job.
    # (Dagster won't build a fake QUEUED run without a job origin; the kill test in
    # docs/decisions.md entry 8 showed real queued runs then start.)
    from orchestration.fail_orphaned_runs import fail_orphaned_runs

    status = dg.DagsterRunStatus
    with dg.DagsterInstance.ephemeral() as instance:
        for run_id, run_status in [("started", status.STARTED), ("starting", status.STARTING),
                                   ("canceling", status.CANCELING), ("not_started", status.NOT_STARTED),
                                   ("done", status.SUCCESS)]:
            instance.add_run(dg.DagsterRun(job_name="any_job", run_id=run_id, status=run_status))

        closed = fail_orphaned_runs(instance)

        assert sorted(closed) == ["canceling", "started", "starting"]
        after = {run_id: instance.get_run_by_id(run_id).status
                 for run_id in ["started", "starting", "canceling", "not_started", "done"]}
        assert after == {"started": status.FAILURE, "starting": status.FAILURE,
                         "canceling": status.CANCELED, "not_started": status.NOT_STARTED,
                         "done": status.SUCCESS}
        assert fail_orphaned_runs(instance) == []  # nothing left to close
