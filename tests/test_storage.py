"""Tests for idempotent storage, trading-days rebuild, previous close lookup, and meta.json."""

from __future__ import annotations

from tw_market_data.storage import DataStore, read_json_if_exists, write_json_if_changed


def test_idempotent_writes_and_meta_no_empty_bump(tmp_path):
    store = DataStore(tmp_path)
    assert store.ensure_nojekyll() is True
    assert store.ensure_nojekyll() is False

    close_doc = {"date": "2026-11-26", "fields": ["o", "h", "l", "c", "ch", "v", "s"], "q": {"0050": [92.0, 93.0, 91.5, 92.85, 0.5, 1000, 0]}}
    assert write_json_if_changed(store.close_path("2026-11-26"), close_doc) is True
    assert write_json_if_changed(store.close_path("2026-11-26"), close_doc) is False

    assert store.rebuild_trading_days() == 1
    assert store.rebuild_trading_days() == 0
    assert read_json_if_exists(store.trading_days_path(2026)) == ["2026-11-26"]

    assert store.update_meta(exright_synced_date="2026-11-26", any_file_changed=True) is True
    meta1 = read_json_if_exists(store.meta_path())
    assert meta1["schema"] == 1
    assert meta1["lastTradingDay"] == "2026-11-26"
    assert meta1["datasets"]["close"] == "2026-11-26"
    assert meta1["datasets"]["exright"] == "2026-11-26"

    # Re-running with no changes must NOT rewrite meta.json (no generatedAt churn!)
    assert store.update_meta(exright_synced_date="2026-11-26", any_file_changed=False) is False

    # Previous close lookup finds 2026-11-26 when querying 2026-11-27
    prev = store.load_previous_close_map("2026-11-27")
    assert prev == {"0050": 92.85}
    assert store.load_previous_close_map("2026-11-26") == {}
