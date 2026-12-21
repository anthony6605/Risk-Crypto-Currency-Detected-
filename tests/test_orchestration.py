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
