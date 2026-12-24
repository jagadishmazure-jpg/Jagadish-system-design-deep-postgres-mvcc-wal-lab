import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from postgres_mvcc_wal.core import northharvest_scenario, WriteAheadLog
table, x1, x2 = northharvest_scenario()
assert table.read("NH-1001", x2)["qty"] == 3
assert table.read("NH-1001", x2 + 1)["qty"] == 5
assert table.vacuum(oldest_active_xid=x2 + 1) == 1
wal = WriteAheadLog()
wal.append("insert", "NH-1", 1); wal.append("delete", "NH-1")
assert wal.replay()[0] == {}
print("PASS mvcc/wal gate: snapshot visibility, vacuum, WAL replay verified")
