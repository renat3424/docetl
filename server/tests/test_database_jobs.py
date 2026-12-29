import json
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.app.database import Database, Profile, Source, Target
from server.app.database_jobs import whole_pipeline, worker
from server.app.routes.database import router, storage

KEY = "ac" * 32


def test_nullable_clickhouse_blank_bounds(tmp_path, monkeypatch):
    from contextlib import nullcontext

    db = Database(tmp_path, Profile(name="mock", engine="clickhouse", database="demo"))
    monkeypatch.setattr(db, "open", nullcontext)
    monkeypatch.setattr(db, "columns", lambda *_: {"rbsId": "Nullable(Int64)"})
    max_id = 2**63 - 1
    calls = []

    def rows(con, sql, params=None):
        calls.append((sql, params))
        if "MIN(" in sql:
            yield {"dw_first": -10, "dw_last": max_id}
        else:
            yield {"rbsId": -10}
            yield {"rbsId": max_id}

    monkeypatch.setattr(db, "rows", rows)
    source = Source(
        profile="mock",
        table="messages",
        columns=["rbsId"],
        partition={
            "kind": "keyset",
            "columns": ["rbsId"],
            "start": "",
            "end": "",
            "size": 500,
            "minimum": 1,
            "preview": 0,
            "groups": [],
        },
    )
    assert len(list(db.sample(source, 10))) == 2
    assert (
        len(calls) == 1 and "IS NOT NULL" in calls[0][0] and "LIMIT 10" in calls[0][0]
    )
    frozen = db.resolve_bounds(source)
    assert frozen.partition.bounds() == (-10, 2**63)
    assert len(list(db.read(frozen, window=frozen.partition.first()))) == 2
    assert calls[-1][1] == {"dw_lo": -10, "dw_hi": max_id}


@pytest.mark.parametrize("sql", [False, True])
def test_automatic_id_job(setup, sql):
    client, store = setup
    with store.database("source").open(True) as con:
        con.execute("INSERT INTO reviews(id,day) VALUES(NULL,'2026-01-03')")
    job = partitioned("keyset")
    source = job["source"]
    source["partition"].update(start="", end="", size=2)
    if sql:
        source["sql"] = "SELECT id AS row_id FROM reviews WHERE day >= '2026-01-02'"
        source["partition"]["columns"] = ["row_id"]
    else:
        source.update(date="day", start="2026-01-02")
    data = {"source": source, "namespace": "test", "mode": "preview"}
    result = client.post("/database/load", json=data)
    key = source["partition"]["columns"][0]
    assert [r[key] for r in result.json()] == [2, 3], result.text
    run = store.start(job)
    assert store.unpack(store.state(run)["config"])["source"]["partition"]["end"] == "8"
    with store.database("source").open(True) as con:
        con.execute("INSERT INTO reviews(id,day) VALUES(8,'2026-01-08')")

    def mark(config, path, data):
        return transform(
            config, path, (json.dumps({"id": json.loads(r)[key]}) for r in data)
        )

    worker(store, run, mark)
    assert store.state(run)["uploaded"] == 6, store.state(run)["error"]


def test_optional_id_bounds(setup):
    _, store = setup
    source = partitioned("keyset")["source"]
    db = store.database("source")
    for start, end, expected in [("", "5", (1, 5)), ("3", "", (3, 8))]:
        source["partition"].update(start=start, end=end)
        assert db.resolve_bounds(Source(**source)).partition.bounds() == expected
    with store.database("source").open(True) as con:
        con.execute("UPDATE reviews SET id=NULL")
    with pytest.raises(ValueError, match="non-null"):
        db.resolve_bounds(Source(**source))


def test_mssql_template_parameters(tmp_path, monkeypatch):
    from contextlib import nullcontext

    db = Database(tmp_path, Profile(name="mock", engine="mssql", database="demo"))
    calls = []

    def rows(con, sql, params):
        calls.append((sql, params))
        yield {"id": 12}

    monkeypatch.setattr(db, "open", nullcontext)
    monkeypatch.setattr(db, "rows", rows)
    source = Source(
        profile="mock",
        sql="SELECT id FROM reviews AS r WHERE {{partition_filter}}",
        partition={
            "kind": "number",
            "columns": ["r.id"],
            "start": "10",
            "end": "20",
            "size": 8,
        },
    )
    assert list(db.sample(source, 10)) == [{"id": 12}]
    sql, params = calls[0]
    assert "[r].[id] >= %(dw_lo)s" in sql and "[r].[id] < %(dw_hi)s" in sql
    assert params == {"dw_lo": 10, "dw_hi": 18}


def test_exhausted_minimum_preserves_progress(setup, monkeypatch):
    _, store = setup
    job = partitioned()
    job["source"]["partition"]["minimum"] = 3
    job["resources"] = {"prefetch": False}
    original = Database.read

    def exhaust(self, *args, window=None, **kwargs):
        if window.lo >= 4:
            raise RuntimeError("Code: 241 MEMORY_LIMIT_EXCEEDED")
        yield from original(self, *args, window=window, **kwargs)

    monkeypatch.setattr(Database, "read", exhaust)
    run = store.start(job)
    worker(store, run, transform)
    state = store.state(run)
    assert state["status"] == "paused" and state["uploaded"] == 3
    assert "cannot shrink further" in state["error"]


def test_audit_and_cost_pause(setup):
    client, store = setup
    job = partitioned()
    p = job["source"]["partition"]
    p["groups"] = ["order"]
    result = client.post(
        "/database/audit",
        json={"profile": "source", "table": "reviews", "partition": p},
    )
    assert "vary within" in result.json()["message"]
    job["resources"] = {"cost_limit": 0.05}
    run = store.start(job)
    worker(store, run, transform)
    info = store.state(run)
    assert info["status"] == "paused" and info["uploaded"] == 2
    assert "threshold" in info["error"]


def test_buffer_and_retry(setup, monkeypatch):
    _, store = setup
    job = partitioned()
    job["resources"] = {"reserve_mb": 10**10}
    run = store.start(job)
    worker(store, run, transform)
    assert store.state(run)["status"] == "waiting"
    job["resources"] = {}
    store.update(run, status="queued", config=store.pack(job))
    calls = 0

    def flaky(*args):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("timeout")
        return transform(*args)

    worker(store, run, flaky)
    assert store.state(run)["uploaded"] == 7, store.state(run)["error"]
    assert store.details(run)[0]["retries"] == 1


def test_duplicate_key_and_nulls(setup):
    _, store = setup
    with store.database("source").open(True) as con:
        con.execute("INSERT INTO reviews(id) VALUES (3),(NULL)")
    job = partitioned("keyset")
    run = store.start(job)
    worker(store, run, transform)
    assert "unique integer" in store.state(run)["error"]
    assert store.state(run)["uploaded"] == 0


def test_multiple_million_rows(setup):
    import os

    if not os.getenv("DOCWRANGLER_STRESS_TEST"):
        pytest.skip("Set DOCWRANGLER_STRESS_TEST to run the large SQLite fixture")
    _, store = setup
    with store.database("source").open(True) as con:
        con.execute("DELETE FROM reviews")
        con.execute("CREATE UNIQUE INDEX review_id ON reviews(id)")
        con.execute("""WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<2000000)
            INSERT INTO reviews(id) SELECT i FROM n""")
    job = partitioned("keyset")
    job["source"]["columns"] = ["id"]
    job["source"]["partition"].update(size=50000, end="2000001")
    job.update(chunk=10000, resources={"buffer_mb": 8})
    job["target"].update(initial=500, maximum=10000)
    run = store.start(job)

    def bounded(config, path, data):
        assert (store.path / (run + ".db")).stat().st_size < 8 * 1024**2
        return transform(config, path, data)

    worker(store, run, bounded)
    state = store.state(run)
    assert state["uploaded"] == 2000000, state["error"]
    with store.database("destination").open() as con:
        assert con.execute("SELECT COUNT(*),SUM(id) FROM labels").fetchone() == (
            2000000,
            2000001000000,
        )


def partitioned(kind="number"):
    job = spec()
    job["source"]["partition"] = {
        "kind": kind,
        "columns": ["id"],
        "start": "1",
        "end": "8",
        "size": 3,
    }
    return job


@pytest.mark.parametrize("kind", ["number", "keyset", "date"])
def test_windows(setup, kind):
    _client, store = setup
    job = partitioned(kind)
    if kind == "date":
        job["source"]["partition"].update(
            columns=["day"], start="2026-01-01", end="2026-01-08", size=1440
        )
    else:
        with store.database("source").open(True) as con:
            con.execute("DELETE FROM reviews WHERE id=4")
    run = store.start(job)
    worker(store, run, transform)
    info = store.state(run)
    assert info["status"] == "completed", info["error"]
    with store.database("destination").open() as con:
        assert sorted(i for (i,) in con.execute("SELECT id FROM labels")) == [
            i for i in range(1, 8) if kind == "date" or i != 4
        ]
    assert store.details(run)[0]["parts"] >= 2


def test_template_sample(setup):
    client, _ = setup
    source = partitioned()["source"]
    source.update(
        sql="SELECT id FROM reviews WHERE {{partition_filter}} AND id<>6 ORDER BY id"
    )
    source["partition"]["preview"] = 1
    data = {"mode": "preview", "namespace": "test", "source": source}
    result = client.post("/database/load", json=data)
    assert result.json() == [{"id": 4}, {"id": 5}], result.text
    for sql in (
        "SELECT * FROM reviews",
        "SELECT '{{partition_filter}}'",
        "SELECT * FROM reviews WHERE {{partition_filter}} OR 1=1",
        "SELECT * FROM reviews WHERE 1=1 -- {{partition_filter}}",
    ):
        source["sql"] = sql
        assert client.post("/database/load", json=data).status_code == 400


def test_split_partial_and_resume(setup, monkeypatch):
    _, store = setup
    job = partitioned()
    job["resources"] = {"prefetch": False}
    run = store.start(job)
    original = Database.read
    windows = []

    def split(self, *args, window=None, **kwargs):
        windows.append(window.lo)
        if window.width > 1:
            yield {"id": 999}
            raise RuntimeError("Code: 241 MEMORY_LIMIT_EXCEEDED")
        yield from original(self, *args, window=window, **kwargs)

    monkeypatch.setattr(Database, "read", split)

    def pause(*args):
        store.update(run, status="pausing")
        return transform(*args)

    worker(store, run, pause)
    assert store.state(run)["status"] == "paused"
    assert windows == [1, 1]
    store.update(run, status="queued")
    worker(store, run, transform)
    assert windows == [1, *range(1, 8)]
    assert store.state(run)["uploaded"] == 7
    assert store.details(run)[0]["retries"] == 1


def test_global_once(setup):
    _, store = setup
    job = partitioned()
    job["pipeline"]["operations"] = [{"type": "reduce"}]
    run = store.start(job)
    counts = []

    def all_rows(config, path, data):
        rows = list(data)
        counts.append(len(rows))
        return transform(config, path, rows)

    worker(store, run, all_rows)
    assert counts == [7]


def test_simulate_restart(setup):
    from cryptography.fernet import Fernet

    from server.app.database_jobs import Store
    from server.app.routes.database import processes, refresh, server_secret

    _, store = setup
    job = partitioned()
    job["pipeline"] = {
        "default_model": "gpt-4o-mini",
        "datasets": {
            "input": {"type": "file", "source": "local", "path": "preview.json"}
        },
        "operations": [{"type": "map", "name": "noop", "drop_keys": ["order"]}],
        "pipeline": {
            "steps": [
                {"name": "data_processing", "input": "input", "operations": ["noop"]}
            ],
            "output": {"type": "file", "path": "output.json"},
        },
    }
    job["fields"] = {"id": "integer"}
    run = store.start(job)
    store.arm(run, job, server_secret(store.path.parent))
    store.update(run, status="running")
    refresh(Store(store.path, Fernet.generate_key()))
    proc = processes[run]
    proc.join(120)
    assert store.state(run)["status"] == "completed", store.state(run)["error"]
    assert store.state(run)["uploaded"] == 7
    assert store.query("SELECT ticket FROM runtime")[0]["ticket"] is None
    refresh(store)


def test_hash_and_binding(tmp_path, monkeypatch):
    from contextlib import nullcontext

    db = Database(
        tmp_path, Profile(name="mock", engine="clickhouse", database="default")
    )
    captured = []

    def rows(con, sql, params=None):
        captured.append((sql, params))
        yield {"id": 1}

    monkeypatch.setattr(db, "open", nullcontext)
    monkeypatch.setattr(db, "rows", rows)
    source = Source(
        profile="mock",
        sql="SELECT id FROM t WHERE {{partition_filter}} GROUP BY id",
        partition={
            "kind": "hash",
            "columns": ["id", "threadId"],
            "size": 8,
            "preview": 4,
        },
    )
    list(db.sample(source, 10))
    assert "cityHash64(" in captured[0][0] and "% 8 = 4" in captured[0][0]
    source.partition = Source(**partitioned()["source"]).partition
    list(db.sample(source, 10))
    assert captured[1][1] == {"dw_lo": 1, "dw_hi": 4}


def test_clickhouse_custom_sql_limits(tmp_path, monkeypatch):
    from contextlib import nullcontext

    db = Database(
        tmp_path, Profile(name="local", engine="clickhouse", database="default")
    )
    queries = []

    def rows(con, sql):
        queries.append(sql)
        yield from ({"x": n} for n in range(12))

    monkeypatch.setattr(db, "open", nullcontext)
    monkeypatch.setattr(db, "rows", rows)
    sql = "SELECT id, groupArray(text) FROM t GROUP BY id ORDER BY id"
    source = Source(profile="local", sql=sql + ";")
    assert len(list(db.read(source, 10))) == 10
    assert queries[-1] == sql + "\nLIMIT 10"
    assert len(list(db.read(source))) == 12
    assert queries[-1] == sql
    source.limit = 3
    source.sql = sql + " LIMIT 2"
    list(db.read(source, 10))
    assert queries[-1] == f"SELECT * FROM (\n{source.sql}\n)\nLIMIT 3"
    source.sql = sql + " SETTINGS max_threads=2"
    assert len(list(db.read(source, 10))) == 3
    assert queries[-1] == source.sql


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setenv("DOCETL_HOME_DIR", str(tmp_path))
    app = FastAPI()
    app.include_router(router)
    client = TestClient(app, headers={"X-Database-Key": KEY})
    for name in ("source", "destination"):
        r = client.post(
            "/database/profiles?save=true&create=true",
            json={"name": name, "engine": "sqlite", "database": name + ".db"},
        )
        assert r.is_success, r.text
    store = storage(KEY)
    with store.database("source").open(True) as con:
        con.execute('CREATE TABLE reviews(id INTEGER, "order" TEXT, day TEXT)')
        con.executemany(
            "INSERT INTO reviews VALUES(?,?,?)",
            [(i, "Привет", f"2026-01-0{i} 14:00:00") for i in range(1, 8)],
        )
    return client, store


def test_sqlite_transfer(setup):
    client, _store = setup
    download = client.get("/database/sqlite?profile=source")
    assert download.content.startswith(b"SQLite format 3")
    files = {"file": ("snapshot.sqlite", download.content)}
    assert client.post("/database/sqlite", files=files).is_success
    assert client.post("/database/sqlite", files=files).status_code == 400
    profile = {"engine": "sqlite", "name": "clone", "database": "snapshot.sqlite"}
    assert client.post("/database/profiles?save=true", json=profile).is_success
    assert client.get("/database/metadata?profile=clone").json() == ["reviews"]


def spec():
    return {
        "name": "classify",
        "source": {"profile": "source", "table": "reviews", "columns": ["id", "order"]},
        "target": Target(
            profile="destination", table="labels", initial=2, maximum=4
        ).model_dump(),
        "fields": {"id": "integer", "label": "string"},
        "chunk": 2,
        "pipeline": {"operations": [{"type": "map"}]},
    }


def transform(config, path, data):
    rows = [{"id": json.loads(r)["id"], "label": "✅"} for r in data]
    (path / "output.json").write_text(json.dumps(rows), encoding="utf-8")
    return 0.1


def test_preview_and_csv(setup):
    client, _store = setup
    data = {
        "source": dict(
            spec()["source"], date="day", start="2026-01-02", end="2026-01-03"
        ),
        "namespace": "demo",
        "mode": "preview",
    }
    r = client.post("/database/load", json=data)
    assert r.json() == [{"id": 2, "order": "Привет"}, {"id": 3, "order": "Привет"}], (
        r.text
    )
    data["mode"] = "csv"
    data["source"] = {
        "profile": "source",
        "sql": "SELECT id FROM reviews ORDER BY id DESC",
        "limit": 2,
    }
    path = client.post("/database/load", json=data).json()["path"]
    assert json.loads(Path(path).read_bytes()) == [{"id": 7}, {"id": 6}]
    for sql in ("DELETE FROM reviews", "SELECT 1; DELETE FROM reviews"):
        data["source"]["sql"] = sql
        assert client.post("/database/load", json=data).status_code == 400
    data["source"]["sql"] = (
        "SELECT a.id FROM reviews a,reviews b,reviews c,reviews d,reviews e,reviews f"
    )
    data["source"]["limit"] = None
    assert client.post("/database/load", json=data).status_code == 400


def test_recovery_after_remote_commit(setup, monkeypatch):
    _client, store = setup
    run = store.start(spec())
    insert = Database.upload

    def fail(*args):
        insert(*args)
        raise OSError("network lost")

    monkeypatch.setattr(Database, "upload", fail)
    worker(store, run, transform)
    assert store.state(run)["error"] == "network lost"
    monkeypatch.setattr(Database, "upload", insert)
    store.update(run, status="queued")
    worker(store, run, transform)
    job = store.state(run)
    assert job["status"] == "completed", job["error"]
    assert (
        job["uploaded"] == 7 and job["batch"] == 4 and job["cost"] == pytest.approx(0.4)
    )
    dst = store.database("destination")
    with dst.open() as con:
        assert con.execute("SELECT id FROM labels ORDER BY id").fetchall() == [
            (i,) for i in range(1, 8)
        ]
    target = Target(profile="destination", table="labels", create=False)
    dst.validate(target, spec()["fields"])
    with pytest.raises(ValueError, match="Schema mismatch"):
        dst.validate(target, {"id": "string"})
    with pytest.raises(ValueError, match="already exists"):
        dst.validate(Target(**spec()["target"]), spec()["fields"])


def test_pause_and_global(setup):
    _client, store = setup
    job = spec()
    job["pipeline"]["operations"] = [{"type": "reduce"}]
    assert whole_pipeline(job["pipeline"])

    def reduce(config, path, data):
        assert len(list(data)) == 7
        (path / "output.json").write_text('[{"id":1,"label":"group"}]')
        return 0

    run = store.start(job)
    store.update(run, status="pausing")
    worker(store, run, reduce)
    assert store.state(run)["status"] == "paused"
    store.update(run, status="queued")
    worker(store, run, reduce)
    assert store.state(run)["uploaded"] == 1


def test_real_pipeline(setup):
    pytest.importorskip("litellm")
    client, _store = setup
    payload = spec()
    pipeline = payload.pop("pipeline")
    pipeline.update(
        default_model="gpt-4o-mini",
        datasets={"input": {"type": "file", "path": "preview.json", "source": "local"}},
        operations=[
            {
                "name": "mark",
                "type": "code_map",
                "code": "def transform(doc):\n    return {'label': 'done'}",
            }
        ],
        pipeline={
            "steps": [
                {"name": "data_processing", "input": "input", "operations": ["mark"]}
            ],
            "output": {"type": "file", "path": "out.json"},
        },
    )
    payload["config"] = json.dumps(pipeline)
    check = client.post("/database/jobs?check=true", json=payload)
    assert check.json()["whole"], check.text
    assert client.get("/database/jobs").json() == []
    response = client.post("/database/jobs", json=payload)
    assert response.is_success, response.text
    for _ in range(180):
        info = client.get("/database/jobs").json()[0]
        if info["status"] in ("failed", "completed"):
            break
        time.sleep(0.5)
    assert info["status"] == "completed" and info["uploaded"] == 7, info


@pytest.mark.parametrize("kind", ["map", "parallel_map"])
def test_concurrency(kind):
    pytest.importorskip("litellm")
    from threading import Lock
    from types import SimpleNamespace

    from docetl.operations.map import MapOperation, ParallelMapOperation

    lock = Lock()
    active = peak = 0

    def call(*args, **kwargs):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(active, peak)
        time.sleep(0.04)
        with lock:
            active -= 1
        return SimpleNamespace(response={"label": "x"}, validated=True, total_cost=0)

    api = SimpleNamespace(
        call_llm=call, parse_llm_response=lambda response, **kw: [response]
    )
    runner = SimpleNamespace(config={}, api=api, is_cancelled=False)
    config = {
        "type": kind,
        "name": "label",
        "max_concurrency": 2,
        "output": {"schema": {"label": "string"}},
    }
    prompt = "Label {{ input.text }}"
    if kind == "map":
        config.update(prompt=prompt, max_batch_size=3)
        op = MapOperation(runner, config, "gpt-4o-mini", 8)
    else:
        config.update(prompts=[{"prompt": prompt, "output_keys": ["label"]}])
        op = ParallelMapOperation(runner, config, "gpt-4o-mini", 8)
    results, _ = op.execute([{"text": str(i)} for i in range(12)])
    assert len(results) == 12 and peak == 2
