import pytest
from postgres_mvcc_wal.core import (MvccTable, RowVersion, WriteAheadLog,
    northharvest_scenario)

def test_insert_then_read():
    t = MvccTable(); x = t.begin()
    t.insert(x, "NH-1", "oats")
    assert t.read("NH-1", snapshot_xid=x + 1) == "oats"

def test_snapshot_before_insert_sees_nothing():
    t = MvccTable(); x = t.begin()
    t.insert(x, "NH-1", "oats")
    assert t.read("NH-1", snapshot_xid=x) is None

def test_old_snapshot_sees_old_version():
    table, x1, x2 = northharvest_scenario()
    assert table.read("NH-1001", snapshot_xid=x2)["qty"] == 3

def test_new_snapshot_sees_new_version():
    table, x1, x2 = northharvest_scenario()
    assert table.read("NH-1001", snapshot_xid=x2 + 1)["qty"] == 5

def test_update_keeps_both_versions():
    table, _, _ = northharvest_scenario()
    assert table.stats() == {"versions": 2, "dead_versions": 1, "live_versions": 1}

def test_delete_hides_from_new_snapshots():
    t = MvccTable(); x1 = t.begin()
    t.insert(x1, "NH-1", "oats")
    x2 = t.begin(); t.delete(x2, "NH-1")
    assert t.read("NH-1", snapshot_xid=x2 + 1) is None
    assert t.read("NH-1", snapshot_xid=x2) == "oats"

def test_update_missing_key_raises():
    t = MvccTable(); x = t.begin()
    with pytest.raises(KeyError):
        t.update(x, "missing", 1)

def test_delete_missing_key_raises():
    t = MvccTable(); x = t.begin()
    with pytest.raises(KeyError):
        t.delete(x, "missing")

def test_visibility_rules_directly():
    v = RowVersion("k", "v", xmin=5, xmax=9)
    assert MvccTable.visible(v, snapshot_xid=5) is False
    assert MvccTable.visible(v, snapshot_xid=6) is True
    assert MvccTable.visible(v, snapshot_xid=9) is True
    assert MvccTable.visible(v, snapshot_xid=10) is False

def test_vacuum_removes_dead_versions():
    table, x1, x2 = northharvest_scenario()
    removed = table.vacuum(oldest_active_xid=x2 + 1)
    assert removed == 1
    assert table.stats()["versions"] == 1

def test_vacuum_keeps_versions_old_snapshot_needs():
    table, x1, x2 = northharvest_scenario()
    removed = table.vacuum(oldest_active_xid=x2)
    assert removed == 0
    assert table.read("NH-1001", snapshot_xid=x2)["qty"] == 3

def test_read_after_vacuum_still_correct():
    table, x1, x2 = northharvest_scenario()
    table.vacuum(oldest_active_xid=x2 + 1)
    assert table.read("NH-1001", snapshot_xid=x2 + 1)["qty"] == 5

def test_wal_lsn_rises():
    wal = WriteAheadLog()
    assert wal.append("insert", "a", 1)["lsn"] == 1
    assert wal.append("insert", "b", 2)["lsn"] == 2

def test_wal_replay_rebuilds_state():
    wal = WriteAheadLog()
    wal.append("insert", "NH-1", "oats")
    wal.append("update", "NH-1", "oats x5")
    wal.append("insert", "NH-2", "honey")
    state, last = wal.replay()
    assert state == {"NH-1": "oats x5", "NH-2": "honey"} and last == 3

def test_wal_replay_applies_delete():
    wal = WriteAheadLog()
    wal.append("insert", "NH-1", "oats")
    wal.append("delete", "NH-1")
    state, _ = wal.replay()
    assert state == {}

def test_wal_replay_is_idempotent_by_lsn():
    wal = WriteAheadLog()
    wal.append("insert", "NH-1", "oats")
    wal.append("update", "NH-1", "oats x5")
    state, last = wal.replay()
    state2, last2 = wal.replay(state=state, applied_lsn=last)
    assert state2 == state and last2 == last

def test_wal_replay_from_checkpoint():
    wal = WriteAheadLog()
    wal.append("insert", "NH-1", "oats")
    wal.append("insert", "NH-2", "honey")
    state, last = wal.replay(state={"NH-1": "oats"}, applied_lsn=1)
    assert state == {"NH-1": "oats", "NH-2": "honey"} and last == 2

def test_wal_unknown_op_rejected():
    wal = WriteAheadLog()
    wal.append("truncate", "NH-1")
    with pytest.raises(ValueError):
        wal.replay()

def test_crash_recovery_scenario():
    wal = WriteAheadLog()
    wal.append("insert", "NH-1", {"qty": 3})
    wal.append("update", "NH-1", {"qty": 5})
    # Crash: in-memory state is lost; only the log survives.
    recovered, _ = wal.replay()
    assert recovered == {"NH-1": {"qty": 5}}

def test_xids_are_unique_and_rising():
    t = MvccTable()
    assert [t.begin() for _ in range(3)] == [1, 2, 3]
