import json
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.app.database import Database, Target
from server.app.database_jobs import whole_pipeline, worker
from server.app.routes.database import router, storage

KEY = "ac" * 32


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
    client, store = setup
    download = client.get("/database/sqlite?profile=source")
    assert download.content.startswith(b"SQLite format 3")
    files = {"file": ("snapshot.sqlite", download.content)}
    assert client.post("/database/sqlite", files=files).is_success
    assert client.post("/database/sqlite", files=files).status_code == 400
    profile = {"engine": "sqlite", "name": "clone", "database": "snapshot.sqlite"}
    assert client.post("/database/profiles?save=true", json=profile).is_success
    assert client.get("/database/metadata?profile=clone").json() == ["reviews"]


def spec():
    return dict(
        name="classify",
        source=dict(profile="source", table="reviews", columns=["id", "order"]),
        target=Target(
            profile="destination", table="labels", initial=2, maximum=4
        ).model_dump(),
        fields={"id": "integer", "label": "string"},
        chunk=2,
        pipeline={"operations": [{"type": "map"}]},
    )


def transform(config, path, data):
    rows = [{"id": json.loads(r)["id"], "label": "✅"} for r in data]
    (path / "output.json").write_text(json.dumps(rows), encoding="utf-8")
    return 0.1


def test_preview_and_csv(setup):
    client, store = setup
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
    client, store = setup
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
    client, store = setup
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
    client, store = setup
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
