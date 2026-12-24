"""MVCC visibility, WAL replay, vacuum: an offline simulation.

Fictional NorthHarvest orders. No database server is contacted.
"""
from dataclasses import dataclass


@dataclass
class RowVersion:
    key: str
    value: object
    xmin: int            # transaction that created this version
    xmax: int = None     # transaction that deleted/replaced it, if any


class MvccTable:
    """Each update creates a new version; old versions stay for readers."""

    def __init__(self):
        self.versions = []   # list[RowVersion], append-only until vacuum
        self.next_xid = 1

    def begin(self):
        xid = self.next_xid
        self.next_xid += 1
        return xid

    def insert(self, xid, key, value):
        self.versions.append(RowVersion(key, value, xmin=xid))

    def update(self, xid, key, value):
        current = self._latest_live(key)
        if current is None:
            raise KeyError(key)
        current.xmax = xid
        self.versions.append(RowVersion(key, value, xmin=xid))

    def delete(self, xid, key):
        current = self._latest_live(key)
        if current is None:
            raise KeyError(key)
        current.xmax = xid

    def _latest_live(self, key):
        live = [v for v in self.versions if v.key == key and v.xmax is None]
        return live[-1] if live else None

    @staticmethod
    def visible(version, snapshot_xid):
        """Visible to a snapshot if created before it and not yet deleted
        by a transaction that finished before the snapshot."""
        if version.xmin >= snapshot_xid:
            return False
        if version.xmax is not None and version.xmax < snapshot_xid:
            return False
        return True

    def read(self, key, snapshot_xid):
        candidates = [v for v in self.versions
                      if v.key == key and self.visible(v, snapshot_xid)]
        return candidates[-1].value if candidates else None

    def vacuum(self, oldest_active_xid):
        """Remove versions no active or future snapshot can still see."""
        kept, removed = [], 0
        for v in self.versions:
            dead = v.xmax is not None and v.xmax < oldest_active_xid
            if dead:
                removed += 1
            else:
                kept.append(v)
        self.versions = kept
        return removed

    def stats(self):
        dead = sum(1 for v in self.versions if v.xmax is not None)
        return {"versions": len(self.versions), "dead_versions": dead,
                "live_versions": len(self.versions) - dead}


class WriteAheadLog:
    """Append-only log of changes, each stamped with a rising LSN."""

    def __init__(self):
        self.records = []
        self.next_lsn = 1

    def append(self, op, key, value=None):
        record = {"lsn": self.next_lsn, "op": op, "key": key, "value": value}
        self.next_lsn += 1
        self.records.append(record)
        return record

    def replay(self, state=None, applied_lsn=0):
        """Rebuild state from the log. Records at or below applied_lsn are
        skipped, so replaying twice (crash during recovery) is safe."""
        state = dict(state or {})
        last = applied_lsn
        for record in self.records:
            if record["lsn"] <= applied_lsn:
                continue
            if record["op"] in ("insert", "update"):
                state[record["key"]] = record["value"]
            elif record["op"] == "delete":
                state.pop(record["key"], None)
            else:
                raise ValueError(f"unknown op {record['op']}")
            last = record["lsn"]
        return state, last


def northharvest_scenario():
    table = MvccTable()
    x1 = table.begin()
    table.insert(x1, "NH-1001", {"item": "oats", "qty": 3})
    x2 = table.begin()
    table.update(x2, "NH-1001", {"item": "oats", "qty": 5})
    return table, x1, x2
