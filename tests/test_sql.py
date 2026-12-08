"""Runs the real DDL in an embedded ClickHouse (chdb) and checks the parse and rollup logic.
The Kafka tables are skipped because they need a broker."""
import pathlib

import pytest

chdb = pytest.importorskip("chdb")
from chdb import session  # noqa: E402

from generator.events import stream, to_json  # noqa: E402

SQL = pathlib.Path(__file__).resolve().parents[1] / "sql"


def statements(path):
    return [s.strip() for s in path.read_text().split(";") if s.strip()]


@pytest.fixture(scope="module")
def engine(tmp_path_factory):
    # chdb allows one data path per process, so share one session and isolate tests by database
    s = session.Session(str(tmp_path_factory.mktemp("chdb")))
    yield s
    s.close()


@pytest.fixture()
def db(engine, request):
    name = "t_" + request.node.name.replace("[", "_").replace("]", "")
    engine.query(f"CREATE DATABASE {name}")
    engine.query(f"USE {name}")
    for f in ("01_tables.sql", "03_metrics.sql"):
        for stmt in statements(SQL / f):
            engine.query(stmt)
    yield engine


def load(db, events):
    rows = ",".join("('" + to_json(e).replace("'", "\\'") + "')" for e in events)
    db.query(f"INSERT INTO events_raw (payload) VALUES {rows}")


def scalar(db, q):
    return db.query(q, "TSV").bytes().decode().strip()


def test_raw_payload_is_parsed_into_typed_columns(db):
    events = list(stream(200, seed=1, n_accounts=5))
    load(db, events)
    assert scalar(db, "SELECT count() FROM events") == "200"
    first = events[0]
    row = scalar(db, f"SELECT account_id, event_type, toString(amount) FROM events "
                     f"WHERE event_id = '{first['event_id']}'").split("\t")
    assert int(row[0]) == first["account_id"]
    assert row[1] == first["type"]
    assert abs(float(row[2]) - first["amount"]) < 0.005


def test_rollup_matches_a_direct_aggregate(db):
    load(db, list(stream(2000, seed=2, n_accounts=20)))
    direct = scalar(db, """SELECT sum(amount) FROM events WHERE event_type = 'payment_completed'""")
    rolled = scalar(db, "SELECT sum(completed_amount) FROM daily_account_metrics")
    assert direct == rolled
    assert scalar(db, "SELECT sum(txn_count) FROM daily_account_metrics") == "2000"


def test_report_query_runs_and_failure_rate_is_a_fraction(db):
    load(db, list(stream(3000, seed=3, n_accounts=30)))
    out = scalar(db, (SQL / "queries" / "failure_rate_by_day.sql").read_text().rstrip().rstrip(";"))
    assert out
    for line in out.splitlines():
        assert 0 <= float(line.split("\t")[3]) <= 1
