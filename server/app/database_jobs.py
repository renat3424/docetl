"""Persistent job spool. A job owns its input snapshot and frozen pipeline."""

import base64
import hmac
import json
import random
import shutil
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from cryptography.fernet import Fernet

from .database import Database, Profile, Source, Target, encode


class Store:
    def __init__(self, path: Path, key: bytes):
        self.path = path
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.cipher_key = key
        self.cipher = Fernet(key)
        with closing(self.connect()) as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS profiles(name TEXT PRIMARY KEY, config BLOB);
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, name TEXT, config BLOB, status TEXT, error TEXT DEFAULT '',
              total INTEGER DEFAULT 0, processed INTEGER DEFAULT 0, produced INTEGER DEFAULT 0,
              uploaded INTEGER DEFAULT 0, cost REAL DEFAULT 0, batch INTEGER,
              ready INTEGER DEFAULT 0, created INTEGER DEFAULT 0, seconds REAL DEFAULT 0,
              preview BLOB);
            CREATE TABLE IF NOT EXISTS runtime(id TEXT PRIMARY KEY, ticket BLOB,current TEXT DEFAULT '',
              parts INTEGER DEFAULT 0,buffer INTEGER DEFAULT 0,fraction REAL DEFAULT 0,
              retries INTEGER DEFAULT 0,crashes INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS events(id TEXT, at REAL, message TEXT);
            CREATE INDEX IF NOT EXISTS event_job ON events(id);
            """)

    def metrics(self, run, **values):
        assignments = ",".join(f"{key}=?" for key in values)
        self.query(
            f"UPDATE runtime SET {assignments} WHERE id=?", (*values.values(), run)
        )

    def event(self, run, message, retry=False):
        with closing(self.connect()) as db, db:
            db.execute("INSERT INTO events VALUES(?,?,?)", (run, time.time(), message))
            db.execute(
                "DELETE FROM events WHERE id=? AND rowid NOT IN (SELECT rowid FROM events WHERE id=? ORDER BY rowid DESC LIMIT 50)",
                (run, run),
            )
            if retry:
                db.execute("UPDATE runtime SET retries=retries+1 WHERE id=?", (run,))

    def active_key(self, run):
        # Recovery grants access to this run only, never the browser's profile key.
        return base64.urlsafe_b64encode(
            hmac.digest(self.cipher_key, run.encode(), "sha256")
        )

    def recovery_ticket(self, run, spec, secret):
        key = self.active_key(run)
        return secret.encrypt(key + Fernet(key).encrypt(encode(spec).encode()))

    def arm(self, run, spec, secret):
        envelope = self.recovery_ticket(run, spec, secret)
        with closing(self.connect()) as con, con:
            con.execute("INSERT OR IGNORE INTO runtime(id) VALUES(?)", (run,))
            con.execute(
                "UPDATE runtime SET ticket=?, crashes=0 WHERE id=?", (envelope, run)
            )
            con.execute("UPDATE jobs SET status='queued',error='' WHERE id=?", (run,))

    def details(self, run):
        return self.query(
            "SELECT current,parts,buffer,fraction,retries FROM runtime WHERE id=?",
            (run,),
        )

    def connect(self):
        return sqlite3.connect(self.path / "jobs.db", timeout=30)

    def pack(self, value):
        return self.cipher.encrypt(encode(value).encode())

    def unpack(self, value):
        return json.loads(self.cipher.decrypt(value))

    def query(self, sql, args=()):
        with closing(self.connect()) as con, con:
            con.row_factory = sqlite3.Row
            return [dict(row) for row in con.execute(sql, args)]

    def profile(self, name):
        rows = self.query("SELECT config FROM profiles WHERE name=?", (name,))
        if not rows:
            raise ValueError("Unknown connection")
        return Profile(**self.unpack(rows[0]["config"]))

    def database(self, name):
        return Database(self.path, self.profile(name))

    def start(self, spec, secret=None):
        source = Source(**spec["source"])
        if source.partition and source.partition.needs_bounds:
            spec["source"] = (
                self.database(source.profile)
                .resolve_bounds(source)
                .model_dump(mode="json")
            )
        run = str(uuid4())
        spec["src"] = self.profile(spec["source"]["profile"]).model_dump()
        spec["dst"] = self.profile(spec["target"]["profile"]).model_dump()
        with closing(self.connect()) as con, con:
            con.execute(
                "INSERT INTO jobs(id,name,config,status,batch) VALUES(?,?,?,'queued',?)",
                (run, spec["name"], self.pack(spec), spec["target"]["initial"]),
            )
            if secret:
                con.execute(
                    "INSERT INTO runtime(id,ticket) VALUES(?,?)",
                    (run, self.recovery_ticket(run, spec, secret)),
                )
        return run

    def state(self, run):
        rows = self.query("SELECT * FROM jobs WHERE id=?", (run,))
        if not rows:
            raise ValueError("Unknown job")
        return rows[0]

    def update(self, run, **values):
        assignments = ",".join(k + "=?" for k in values)
        self.query(f"UPDATE jobs SET {assignments} WHERE id=?", (*values.values(), run))


def execute(pipeline, directory, data):
    import copy

    from docetl.runner import DSLRunner

    config = copy.deepcopy(pipeline)
    source = directory / "input.json"
    output = directory / "output.json"
    with source.open("w", encoding="utf-8") as file:
        file.write("[")
        for i, row in enumerate(data):
            if i:
                file.write(",")
            file.write(row)
        file.write("]")
    config["datasets"]["input"]["path"] = str(source)
    config["pipeline"]["output"] = {"type": "file", "path": str(output)}
    config["interactive_ui"] = False
    runner = DSLRunner(config)
    try:
        return runner.load_run_save()
    finally:
        runner.reset_env()


def whole_pipeline(pipeline):
    return any(
        op["type"] not in ("map", "parallel_map", "filter")
        or any(
            op.get(key)
            for key in (
                "sample",
                "calibrate",
                "limit",
                "batch_prompt",
                "retriever",
                "tools",
                "agent",
                "cascade",
                "clustering_method",
            )
        )
        for op in pipeline["operations"]
    )


def project(row, fields):
    output = {}
    for key, kind in fields.items():
        if key not in row:
            raise ValueError(
                f"Pipeline result has no field '{key}'. Check the output selection."
            )
        value = row[key]
        if value is not None:
            if kind == "string":
                value = value if isinstance(value, str) else encode(value)
            elif kind == "boolean":
                if type(value) is not bool:
                    raise ValueError(f"{key} must be boolean")
                value = int(value)
            elif kind == "integer" and type(value) is not int:
                raise ValueError(f"{key} must be an integer")
            elif kind == "number" and type(value) not in (int, float):
                raise ValueError(f"{key} must be a number")
        output[key] = value
    return output


class Hold(Exception):
    """Retryable failure requiring operator action."""


def retryable(exc):
    return isinstance(exc, (TimeoutError, ConnectionError)) or any(
        x in str(exc).lower()
        for x in (
            "timed out",
            "timeout",
            "connection reset",
            "connection refused",
            "temporarily unavailable",
            "too many requests",
            "rate limit",
            "service unavailable",
            "database is locked",
            "http 429",
            "http 503",
            "deadlock victim",
        )
    )


def process(store, run, state, spec, spool, execute_fn):
    import ijson

    from .partitions import Window, memory_error

    src = Database(store.path, Profile(**spec["src"]))
    dst = Database(store.path, Profile(**spec["dst"]))
    source = Source(**spec["source"])
    part = source.partition
    target = Target(**spec["target"])
    fields = spec["fields"]
    pipeline = spec["pipeline"]
    whole = whole_pipeline(pipeline)
    resources = spec.get("resources", {})
    max_bytes = resources.get("buffer_mb", 2048) * 1024**2
    reserve = resources.get("reserve_mb", 5120) * 1024**2
    ceiling = resources.get("cost_limit")
    spool.executescript("""
        CREATE TABLE IF NOT EXISTS source(id INTEGER PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS pending(id INTEGER PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS progress(processed INTEGER, produced INTEGER, cost REAL);
        INSERT INTO progress SELECT 0,0,0 WHERE NOT EXISTS(SELECT 1 FROM progress);
        CREATE TABLE IF NOT EXISTS extraction(cursor TEXT,width INTEGER,total INTEGER,finished INTEGER,parts INTEGER);
    """)
    processed, produced, cost = spool.execute("SELECT * FROM progress").fetchone()
    cursor = spool.execute("SELECT * FROM extraction").fetchone()
    if not cursor:
        first = part.first() if part else Window(0, 1, 1)
        # Import legacy single-query snapshots. Unfinished legacy reads restart.
        if not state["ready"]:
            spool.execute("DELETE FROM source")
        cursor = (
            str(first.lo),
            first.width,
            state["total"] if state["ready"] else 0,
            state["ready"],
            0,
        )
        spool.execute("INSERT INTO extraction VALUES(?,?,?,?,?)", cursor)
        spool.commit()
    low, width, count, finished, parts = cursor
    window = Window(int(low), width, part.bounds()[1] if part else 1)
    uploaded = state["uploaded"]
    batch = state["batch"]
    started = time.monotonic()
    path = store.path / (run + ".db")
    stopped = threading.Event()

    def report(**values):
        store.update(
            run, seconds=state["seconds"] + time.monotonic() - started, **values
        )

    def interrupted():
        return stopped.is_set() or store.state(run)["status"] not in (
            "running",
            "retrying",
        )

    def retry(fn):
        for attempt in range(5):
            try:
                return fn()
            except Exception as exc:
                if not retryable(exc) or memory_error(exc):
                    raise
                if attempt == 4:
                    raise Hold(f"Automatic retries exhausted: {exc}") from exc
                delay = 2**attempt + random.random()
                store.event(
                    run,
                    f"Transient {type(exc).__name__}. Retry {attempt + 1}/4 in {delay:.1f}s",
                    retry=True,
                )
                store.query(
                    "UPDATE jobs SET status='retrying' WHERE id=? AND status='running'",
                    (run,),
                )
                until = time.monotonic() + delay
                while time.monotonic() < until:
                    if interrupted():
                        raise Hold("Interrupted during retry") from exc
                    time.sleep(0.2)
                store.query(
                    "UPDATE jobs SET status='running' WHERE id=? AND status='retrying'",
                    (run,),
                )

    def space(additional=0):
        if shutil.disk_usage(store.path).free < reserve + additional:
            raise Hold("Free disk space below reserve. Free space and resume.")

    def usage():
        pages = (
            spool.execute("PRAGMA page_count").fetchone()[0]
            - spool.execute("PRAGMA freelist_count").fetchone()[0]
        )
        return pages * spool.execute("PRAGMA page_size").fetchone()[0]

    def progress():
        report(
            total=count,
            ready=int(finished),
            processed=processed,
            produced=produced,
            cost=cost,
        )
        store.metrics(
            run,
            parts=parts,
            buffer=usage(),
            fraction=1
            if finished
            else (
                (window.lo - part.bounds()[0]) / (window.stop - part.bounds()[0])
                if part
                else 0
            ),
        )

    def extract(w, budget, remaining):
        # A failed read has no effect on the durable cursor or any LLM calls.
        tmp = tempfile.TemporaryFile(dir=store.path)  # noqa: SIM115 - ownership transfers to stage()
        n = size = 0
        last = None
        try:
            space()
            with closing(
                src.read(source, remaining, window=w if part else None)
            ) as rows:
                for n, row in enumerate(rows, 1):
                    payload = encode(row).encode() + b"\n"
                    size += len(payload)
                    if size > budget:
                        raise Hold(
                            "Partition buffer exceeded. Use smaller partitions or increase the buffer."
                        )
                    if n % 4096 == 1 or len(payload) > 65536:
                        space(len(payload))
                        if interrupted():
                            raise Hold("Extraction interrupted")
                    tmp.write(payload)
                    if part and part.kind == "keyset":
                        last = row[part.columns[0]]
            tmp.seek(0)
            return tmp, n, size, last
        except BaseException:
            tmp.close()
            raise

    def remaining():
        return source.limit - count if source.limit else None

    def stage(prefetched):
        nonlocal window, count, parts, finished
        while True:
            w = window
            label = w.label(part) if part else "Single query"
            store.metrics(run, current=label)
            try:
                if prefetched:
                    future = prefetched
                    prefetched = None
                    try:
                        result = future.result()
                    except Exception as exc:
                        if not retryable(exc) and not isinstance(exc, Hold):
                            raise
                        result = retry(
                            lambda w=w: extract(w, max_bytes - usage(), remaining())
                        )
                else:
                    result = retry(
                        lambda w=w: extract(w, max_bytes - usage(), remaining())
                    )
                break
            except Exception as exc:
                smaller = w.shrink(part) if part else None
                if not memory_error(exc):
                    raise
                if not smaller:
                    raise Hold(f"{label} cannot shrink further: {exc}") from exc
                window = smaller
                spool.execute("UPDATE extraction SET width=?", (window.width,))
                spool.commit()
                store.event(
                    run, f"Split {label}. Retrying {window.label(part)}", retry=True
                )
        tmp, n, size, last = result
        high = w.end(part) if part else 1
        if part and part.kind == "keyset" and n == w.width:
            high = last + 1
        next_count = count + n
        done = high >= w.stop or next_count == source.limit
        with tmp, spool:
            space(size)
            if size + usage() > max_bytes:
                raise Hold(
                    "Source buffer full. Increase the buffer or narrow the job range."
                )
            spool.executemany(
                "INSERT INTO source VALUES(?,?)",
                ((count + i, line.decode()) for i, line in enumerate(tmp, 1)),
            )
            spool.execute(
                "UPDATE extraction SET cursor=?,width=?,total=?,finished=?,parts=?",
                (str(high), w.width, next_count, int(done), parts + 1),
            )
        count = next_count
        finished = done
        parts += 1
        window = Window(high, w.width, w.stop)
        progress()

    progress()
    if interrupted():
        return
    space()
    retry(lambda: dst.validate(target, fields, resume=bool(state["created"])))
    if target.create and not state["created"]:
        dst.create(target, fields)
        report(created=1)
    last_flush = time.monotonic()

    def flush(force=False):
        nonlocal batch, uploaded, last_flush
        while produced > uploaded and (
            force
            or produced - uploaded >= batch
            or time.monotonic() - last_flush >= target.wait
        ):
            chunk = []
            size = 0
            for i, data in spool.execute(
                "SELECT id,data FROM pending WHERE id>? ORDER BY id LIMIT ?",
                (uploaded, batch),
            ):
                chunk.append((i, json.loads(data)))
                size += len(data)
                if size >= 8_000_000:
                    break
            if not chunk:
                raise ValueError("Missing pending output")
            try:
                retry(lambda chunk=chunk: dst.upload(target, fields, run, chunk))
            except Exception as exc:
                if len(chunk) < 2 or not (
                    memory_error(exc)
                    or any(
                        t in str(exc).lower()
                        for t in (
                            "packet too large",
                            "too many sql variables",
                            "request entity too large",
                            "max_insert_block_size",
                        )
                    )
                ):
                    raise
                batch = max(1, len(chunk) // 2)
                report(batch=batch)
                continue
            if not uploaded:
                report(preview=store.pack([row for _, row in chunk[:5]]))
            uploaded = chunk[-1][0]
            if len(chunk) == batch:
                batch = min(target.maximum, batch * 2)
            report(uploaded=uploaded, batch=batch)
            spool.execute("DELETE FROM pending WHERE id<=?", (uploaded,))
            spool.commit()
            last_flush = time.monotonic()

    def run_chunk(directory, end):
        # A failed Future retains its traceback and generators. Close the cursor
        # explicitly so an unconsumed input cannot lock out the next checkpoint.
        with closing(sqlite3.connect(path)) as read, closing(read.cursor()) as cursor:
            cursor.execute(
                "SELECT data FROM source WHERE id>? AND id<=? ORDER BY id",
                (processed, end),
            )
            return execute_fn(pipeline, directory, (r[0] for r in cursor))

    flush(True)
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = None
        try:
            while not interrupted():
                if processed == count and finished:
                    break
                if ceiling and cost >= ceiling:
                    flush(True)
                    raise Hold(
                        "Cost threshold reached. Raise the threshold before resuming."
                    )
                if not finished and (whole or processed == count):
                    if produced > uploaded:
                        flush(True)
                    stage(future)
                    future = None
                    continue
                space()
                if (
                    not finished
                    and not future
                    and usage() < max_bytes // 2
                    and resources.get("prefetch", True)
                ):
                    future = pool.submit(extract, window, max_bytes // 2, remaining())
                end = count if whole else min(count, processed + spec["chunk"])
                with TemporaryDirectory(dir=store.path) as temp:
                    directory = Path(temp)

                    def compute(directory=directory, end=end, produced=produced):
                        task = pool.submit(run_chunk, directory, end)
                        failure = None
                        while not task.done():
                            wait([task], timeout=1)
                            if not failure and produced > uploaded:
                                try:
                                    flush()
                                except Exception as exc:  # noqa: BLE001 - checkpoint the paid result before raising
                                    failure = exc
                        return task.result(), failure

                    delta, failure = retry(compute)
                    cost += delta
                    with (directory / "output.json").open("rb") as file, spool:
                        for row in ijson.items(file, "item", use_float=True):
                            produced += 1
                            spool.execute(
                                "INSERT INTO pending VALUES(?,?)",
                                (produced, encode(project(row, fields))),
                            )
                        spool.execute(
                            "UPDATE progress SET processed=?,produced=?,cost=?",
                            (end, produced, cost),
                        )
                        spool.execute("DELETE FROM source WHERE id<=?", (end,))
                    processed = end
                progress()
                if failure:
                    raise failure
                flush(usage() >= max_bytes // 2)
            flush(True)
            progress()
        finally:
            stopped.set()
            if future and not future.cancel() and not future.exception():
                future.result()[0].close()


def worker(store, run, execute_fn=execute, spec=None):
    # A SQLite write lock is released by the OS even when the process crashes.
    with closing(sqlite3.connect(store.path / (run + ".lease"), timeout=0)) as lease:
        try:
            lease.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError:
            return
        try:
            store.query("INSERT OR IGNORE INTO runtime(id) VALUES(?)", (run,))
            store.query(
                "UPDATE jobs SET status='running' WHERE id=? AND status IN ('queued','retrying','interrupted')",
                (run,),
            )
            state = store.state(run)
            if state["status"] == "running":
                store.event(run, "Worker started from the last durable checkpoint")
                with closing(
                    sqlite3.connect(store.path / (run + ".db"), timeout=30)
                ) as spool:
                    process(
                        store,
                        run,
                        state,
                        spec or store.unpack(state["config"]),
                        spool,
                        execute_fn,
                    )
            elif state["status"] not in ("pausing", "stopping"):
                return
            store.query(
                """UPDATE jobs SET status=CASE status WHEN 'pausing' THEN 'paused'
                       WHEN 'stopping' THEN 'stopped' ELSE 'completed' END WHERE id=?""",
                (run,),
            )
        except Exception as exc:  # noqa: BLE001 - persist worker failures for the Jobs panel
            status = store.state(run)["status"]
            reason = str(exc)[:1000]
            if status == "stopping":
                status = "stopped"
            elif status == "pausing":
                status = "paused"
            elif "disk space" in reason.lower() or "disk is full" in reason.lower():
                status = "waiting"
            else:
                status = "paused" if isinstance(exc, Hold) else "failed"
            store.update(run, status=status, error=reason)
        finally:
            status = store.state(run)["status"]
            store.event(run, f"Worker {status}")
            if status != "waiting":
                store.metrics(run, ticket=None)
            if status in ("completed", "stopped"):
                (store.path / (run + ".db")).unlink(missing_ok=True)
                store.metrics(run, buffer=0)
