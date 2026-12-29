import React, { useEffect, useState } from "react";
import { Database, ListChecks } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogTitle,
  DialogDescription,
} from "@/components/ui/dialog";
import { getBackendUrl } from "@/lib/api-config";
import type { File, Operation } from "@/app/types";

const control = "border bg-background rounded-md p-2 min-w-0 w-full text-sm";
const grid = "grid grid-cols-2 gap-3";
const blankSource = {
  partition: null as Partition | null,
  profile: "",
  table: "",
  columns: [] as string[],
  date: "",
  start: null as string | null,
  end: null as string | null,
  sql: "",
  limit: null as number | null,
};
const blankTarget = {
  profile: "",
  table: "",
  create: true,
  initial: 500,
  maximum: 10000,
  wait: 60,
};
const blankConnection = {
  name: "",
  engine: "sqlite",
  database: "",
  host: "",
  port: 0,
  user: "",
  password: "",
  secure: true,
};
type Partition = {
  kind: "date" | "number" | "hash" | "keyset";
  columns: string[];
  start: string;
  end: string;
  size: number;
  minimum: number;
  preview: number;
  groups: string[];
};
const defaults = {
  buffer_mb: 2048,
  reserve_mb: 5120,
  prefetch: true,
  cost_limit: null as number | null,
};
type Plan = {
  strategy: string;
  estimated?: number;
  first?: string;
  last?: string;
};

function PartitionPanel({
  source,
  change,
  sql,
  names,
  insert,
  engine,
}: {
  source: typeof blankSource;
  change: (p: Partition | null) => void;
  sql: boolean;
  names: string[];
  insert: () => void;
  engine: string;
}) {
  const p = source.partition;
  const [advanced, setAdvanced] = useState(
    Boolean(p && (p.kind !== "keyset" || p.start || p.end)),
  );
  const [table, setTable] = useState("");
  const [report, setReport] = useState("");
  const [checking, setChecking] = useState(false);
  useEffect(() => {
    setReport("");
  }, [source, table]);
  function edit(patch: Partial<Partition>) {
    change({ ...p, ...patch });
  }
  const hash = p?.kind === "hash",
    date = p?.kind === "date",
    keyset = p?.kind === "keyset";
  function chooseID(id: string) {
    change(
      id
        ? {
            kind: "keyset",
            columns: [id],
            size: keyset ? p.size : 5000,
            minimum: keyset ? p.minimum : 1,
            start: keyset ? p.start : "",
            end: keyset ? p.end : "",
            groups: [],
            preview: 0,
          }
        : null,
    );
  }
  const idControl = sql ? (
    <label className="block">
      Unique integer ID in query results (optional)
      <input
        className={control}
        placeholder="Column name or alias, e.g. threadId"
        value={keyset ? p.columns[0] || "" : ""}
        onChange={(e) => chooseID(e.target.value.trim())}
      />
    </label>
  ) : (
    <label className="block">
      Unique integer ID (optional)
      <select
        className={control}
        value={keyset ? p.columns[0] || "" : ""}
        onChange={(e) => chooseID(e.target.value)}
      >
        <option value="">None · use a single query</option>
        {names.map((name) => (
          <option key={name}>{name}</option>
        ))}
      </select>
    </label>
  );
  const units = date ? "minutes" : keyset ? "rows" : "IDs";
  async function audit() {
    setChecking(true);
    try {
      const result = await api("audit", {
        profile: source.profile,
        table: sql ? table : source.table,
        partition: p,
      });
      setReport(result.message);
    } catch (e) {
      setReport(e.message);
    } finally {
      setChecking(false);
    }
  }
  return (
    <section className="space-y-3 rounded-lg border p-3">
      <div className="flex items-center justify-between gap-2">
        <strong>
          {advanced ? "Advanced extraction" : "Automatic extraction"}
        </strong>
        <button
          type="button"
          className="text-xs underline"
          onClick={() => {
            if (advanced && p && (!keyset || p.start || p.end)) {
              if (
                !window.confirm(
                  "Switch to automatic extraction and clear the custom range?",
                )
              )
                return;
              change(keyset ? { ...p, start: "", end: "" } : null);
            }
            setAdvanced(!advanced);
          }}
        >
          {advanced ? "Use automatic" : "Advanced settings"}
        </button>
      </div>
      {!advanced ? (
        <>
          {idControl}
          <p className="text-xs text-muted-foreground">
            {keyset
              ? "DocWrangler detects the ID range, skips null IDs and reads up to " +
                p.size.toLocaleString() +
                " rows per page. The ID must be unique for every result row."
              : "Use one query for small datasets. For larger jobs choose a unique ID to read in pages."}
          </p>
          {sql && (
            <p className="text-xs text-muted-foreground">
              For expensive GROUP BY queries, use Advanced settings to filter
              before aggregation.
            </p>
          )}
        </>
      ) : (
        <>
          <label className="block font-medium">
            Source extraction
            <select
              className={control}
              value={p?.kind || ""}
              onChange={(e) => {
                const kind = e.target.value as Partition["kind"];
                change(
                  kind
                    ? {
                        kind,
                        columns:
                          kind === "date" && source.date ? [source.date] : [],
                        start: "",
                        end: "",
                        size: {
                          date: 1440,
                          number: 100000,
                          hash: 100,
                          keyset: 5000,
                        }[kind],
                        minimum: 1,
                        preview: 0,
                        groups: [],
                      }
                    : null,
                );
              }}
            >
              <option value="">Single query</option>
              <option value="date">Date ranges</option>
              <option value="number">Integer ranges</option>
              <option value="keyset">Pages by unique integer ID</option>
              {engine === "clickhouse" && (
                <option value="hash">ClickHouse hash buckets</option>
              )}
            </select>
          </label>
          {p && (
            <>
              {keyset ? (
                idControl
              ) : sql ? (
                <>
                  <label className="block">
                    {hash
                      ? "Hash columns, separated by commas"
                      : "Partition column"}
                    <input
                      className={control}
                      placeholder={
                        date
                          ? "threadStartTime"
                          : hash
                            ? "rbsId, threadId"
                            : "id"
                      }
                      value={p.columns.join(",")}
                      onChange={(e) =>
                        edit({
                          columns: e.target.value
                            .split(",")
                            .map((x) => x.trimStart()),
                        })
                      }
                    />
                  </label>
                  <Button
                    size="sm"
                    variant="outline"
                    type="button"
                    onClick={insert}
                  >
                    Insert partition filter
                  </Button>
                  <p className="text-xs text-muted-foreground">
                    Place the cursor in the source WHERE clause before
                    aggregation. Join the filter with AND. Check that grouping,
                    sorting and limits make sense separately for each partition.
                  </p>
                </>
              ) : hash ? (
                <div className="max-h-32 overflow-auto">
                  Hash columns
                  {names.map((k) => (
                    <label className="block" key={k}>
                      <input
                        type="checkbox"
                        checked={p.columns.includes(k)}
                        onChange={(e) =>
                          edit({
                            columns: e.target.checked
                              ? [...p.columns, k]
                              : p.columns.filter((x) => x !== k),
                          })
                        }
                      />{" "}
                      {k}
                    </label>
                  ))}
                </div>
              ) : (
                <Select
                  label="Partition column"
                  options={names}
                  value={p.columns[0] || ""}
                  change={(k) => edit({ columns: [k] })}
                />
              )}
              {hash ? (
                <p className="text-xs">
                  Buckets keep identical keys together. Each query may scan the
                  entire table.
                </p>
              ) : (
                <>
                  <div className={grid}>
                    {(["start", "end"] as const).map((k) => (
                      <label key={k}>
                        {k === "start"
                          ? "Start (inclusive)"
                          : "End (exclusive)"}
                        <input
                          placeholder={keyset ? "Automatic" : undefined}
                          type={date ? "datetime-local" : "text"}
                          className={control}
                          value={p[k]}
                          onChange={(e) => edit({ [k]: e.target.value })}
                        />
                      </label>
                    ))}
                  </div>
                  <p className="text-xs text-muted-foreground">
                    {date ? "Use database local time. " : ""}Use a fixed range
                    of completed data. Null keys are excluded.{" "}
                    {keyset
                      ? "Leave either bound blank to detect it automatically."
                      : "Use a key shared by every row of each group."}
                  </p>
                </>
              )}
              <div className={grid}>
                <label>
                  {hash ? "Buckets" : "Initial " + units}
                  <input
                    className={control}
                    type="number"
                    min={1}
                    value={p.size}
                    onChange={(e) => edit({ size: +e.target.value })}
                  />
                </label>
                {!hash && (
                  <label>
                    Minimum {units}
                    <input
                      className={control}
                      type="number"
                      min={1}
                      value={p.minimum}
                      onChange={(e) => edit({ minimum: +e.target.value })}
                    />
                  </label>
                )}
                {!keyset && (
                  <label>
                    Preview partition (from 1)
                    <input
                      className={control}
                      type="number"
                      min={1}
                      value={p.preview + 1}
                      onChange={(e) => edit({ preview: +e.target.value - 1 })}
                    />
                  </label>
                )}
              </div>
              <details className="space-y-2">
                <summary className="cursor-pointer">Check source keys</summary>
                <p className="text-xs">
                  Optional check across the underlying table. It can scan the
                  entire table and ignores query filters. A view can be used to
                  narrow the check.
                </p>
                {sql && (
                  <label>
                    Underlying table in this database
                    <input
                      className={control}
                      value={table}
                      onChange={(e) => setTable(e.target.value)}
                    />
                  </label>
                )}
                {!keyset && (
                  <label>
                    Optional group columns
                    <input
                      placeholder="rbsId, threadId"
                      className={control}
                      value={p.groups.join(",")}
                      onChange={(e) =>
                        edit({
                          groups: e.target.value
                            ? e.target.value
                                .split(",")
                                .map((s) => s.trimStart())
                            : [],
                        })
                      }
                    />
                  </label>
                )}
                <Button
                  variant="outline"
                  size="sm"
                  disabled={checking}
                  onClick={audit}
                >
                  {checking ? "Checking…" : "Check keys"}
                </Button>
                {report && <p role="status">{report}</p>}
              </details>
              <p className="text-xs">
                Preview and Sample read one partition. Run with All starts at
                the beginning. Partitioned jobs require a database destination.
              </p>
            </>
          )}
        </>
      )}
    </section>
  );
}

export type DatabaseConfig = {
  resources?: typeof defaults;
  source: typeof blankSource;
  target: typeof blankTarget | null;
  chunk: number;
  key: string;
  columns: Record<string, string>;
};

function accessKey() {
  const storageKey = "docwrangler-database-key";
  let key = localStorage.getItem(storageKey);
  if (!key) {
    key = Array.from(crypto.getRandomValues(new Uint8Array(32)), (n) =>
      n.toString(16).padStart(2, "0"),
    ).join("");
    localStorage.setItem(storageKey, key);
  }
  return key;
}

async function api(path: string, data?: unknown) {
  const res = await fetch(getBackendUrl() + "/database/" + path, {
    method: data ? "POST" : "GET",
    cache: "no-store",
    headers: {
      "Content-Type": "application/json",
      "X-Database-Key": accessKey(),
    },
    body: data ? JSON.stringify(data) : undefined,
  });
  const result = await res.json();
  if (!res.ok)
    throw new Error(
      typeof result.detail === "string"
        ? result.detail
        : Array.isArray(result.detail)
          ? result.detail
              .map((e) => e.msg.replace(/^Value error, /, ""))
              .join(" ")
          : "Database request failed.",
    );
  return result;
}

async function downloadSQLite(profile: string) {
  const picker = (
    window as Window & {
      showSaveFilePicker?: (options: { suggestedName: string }) => Promise<{
        createWritable: () => Promise<WritableStream<Uint8Array>>;
      }>;
    }
  ).showSaveFilePicker;
  const handle = picker
    ? await picker({ suggestedName: "results.sqlite" })
    : null;
  const response = await fetch(
    getBackendUrl() + "/database/sqlite?" + new URLSearchParams({ profile }),
    {
      headers: { "X-Database-Key": accessKey() },
      cache: "no-store",
    },
  );
  if (!response.ok) throw Error((await response.json()).detail);
  if (handle) {
    await response.body.pipeTo(await handle.createWritable());
  } else {
    if (Number(response.headers.get("content-length")) > 100000000) {
      await response.body.cancel();
      throw Error(
        "Use Chrome or Edge on localhost or HTTPS for streaming large SQLite downloads.",
      );
    }
    const link = document.createElement("a");
    link.href = URL.createObjectURL(await response.blob());
    link.download = "results.sqlite";
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 30000);
  }
}

function Select({
  label,
  value,
  options,
  change,
}: {
  label: string;
  value: string;
  options: string[];
  change: (v: string) => void;
}) {
  return (
    <label>
      {label}
      <select
        className={control}
        value={value}
        onChange={(e) => change(e.target.value)}
      >
        <option value="">Choose…</option>
        {options.map((x) => (
          <option key={x}>{x}</option>
        ))}
      </select>
    </label>
  );
}

function useMetadata<T = string[]>(profile: string, table?: string) {
  const [values, set] = useState<T | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let live = true;
    set(null);
    setError("");
    if (profile && table !== "")
      api("metadata?" + new URLSearchParams({ profile, table: table || "" }))
        .then((x) => {
          if (live) set(x);
        })
        .catch((e) => {
          if (live) setError(e.message);
        });
    return () => {
      live = false;
    };
  }, [profile, table]);
  return { values, error };
}

export function DatabaseWizard({
  namespace,
  close,
  select,
}: {
  namespace: string;
  close: () => void;
  select: (f: File) => void;
}) {
  const [profiles, setProfiles] = useState<string[]>([]);
  const [folder, setFolder] = useState("");
  const [step, move] = useState(0);
  const [source, S] = useState(blankSource);
  const [target, T] = useState(blankTarget);
  const [resources, setResources] = useState(defaults);
  const [engines, setEngines] = useState<Record<string, string>>({});
  const editor = React.useRef<HTMLTextAreaElement>(null);
  const [chunk, C] = useState(500);
  const [key, K] = useState("");
  const [sql, Q] = useState(false);
  const [csv, F] = useState(false);
  const [preview, P] = useState<Record<string, unknown>[]>([]);
  const [conn, A] = useState(blankConnection);
  const [editing, E] = useState(false);
  const [message, M] = useState("");
  const [busy, B] = useState(false);
  const tables = useMetadata(source.profile);
  const dest = useMetadata(target.profile);
  const cols = useMetadata<Record<string, string>>(
    source.profile,
    source.table,
  );
  const names = Object.keys(cols.values || {});
  async function act(fn: () => Promise<void>) {
    M("");
    B(true);
    try {
      await fn();
    } catch (e) {
      M(e.message);
    } finally {
      B(false);
    }
  }
  async function refresh() {
    const data = await api("profiles");
    setEngines(
      Object.fromEntries(data.profiles.map((p) => [p.name, p.engine])),
    );
    setProfiles(data.profiles.map((p) => p.name));
    setFolder(data.folder);
  }
  useEffect(() => {
    void act(refresh);
  }, []);
  useEffect(() => {
    P([]);
    K("");
  }, [source, sql]);
  const connection = (
    <>
      <Select
        label={step === 0 ? "Source connection" : "Destination connection"}
        options={profiles}
        value={step === 0 ? source.profile : target.profile}
        change={(profile) =>
          step === 0
            ? S({ ...blankSource, profile })
            : T({ ...target, profile, table: "" })
        }
      />
      <Button variant="outline" onClick={() => E(!editing)}>
        {editing ? "Cancel connection" : "+ New connection"}
      </Button>
      {editing && (
        <div className="space-y-3 rounded-lg border p-4">
          <div className={grid}>
            <Select
              label="Database type"
              value={conn.engine}
              options={["sqlite", "mssql", "clickhouse"]}
              change={(engine) => A({ ...blankConnection, engine })}
            />
            <label>
              Connection name
              <input
                className={control}
                value={conn.name}
                onChange={(e) => A({ ...conn, name: e.target.value })}
              />
            </label>
            <label>
              {conn.engine === "sqlite"
                ? "Filename (.db or .sqlite)"
                : "Database"}
              <input
                className={control}
                value={conn.database}
                onChange={(e) => A({ ...conn, database: e.target.value })}
              />
            </label>
            {conn.engine !== "sqlite" && (
              <>
                {["host", "port", "user", "password"].map((k) => (
                  <label key={k}>
                    {k}
                    <input
                      className={control}
                      type={
                        k === "password"
                          ? "password"
                          : k === "port"
                            ? "number"
                            : "text"
                      }
                      placeholder={k === "port" ? "Default" : ""}
                      value={conn[k] || ""}
                      onChange={(e) =>
                        A({
                          ...conn,
                          [k]:
                            k === "port"
                              ? Number(e.target.value)
                              : e.target.value,
                        })
                      }
                    />
                  </label>
                ))}
                <label>
                  <input
                    type="checkbox"
                    checked={conn.secure}
                    onChange={(e) => A({ ...conn, secure: e.target.checked })}
                  />{" "}
                  Require TLS
                </label>
              </>
            )}
          </div>
          {conn.engine === "sqlite" ? (
            <label className="block text-xs break-all">
              Upload a closed SQLite file, or enter a filename above to use or
              create a database in {folder}.
              <input
                className={control}
                type="file"
                accept=".db,.sqlite,.sqlite3"
                onChange={(e) => {
                  const file = e.target.files?.[0];
                  if (!file) return;
                  void act(async () => {
                    const form = new FormData();
                    form.append("file", file);
                    const res = await fetch(
                      getBackendUrl() + "/database/sqlite",
                      {
                        method: "POST",
                        headers: { "X-Database-Key": accessKey() },
                        body: form,
                      },
                    );
                    const result = await res.json();
                    if (!res.ok) throw Error(result.detail);
                    A({
                      ...conn,
                      database: result.database,
                      name: conn.name || result.database,
                    });
                    M("Uploaded. Save this connection to use it.");
                  });
                }}
              />
            </label>
          ) : (
            <p>
              Use a read-only account for sources. Use a separate writer for
              destinations.
            </p>
          )}
          <div className="flex gap-2">
            <Button
              variant="outline"
              onClick={() =>
                act(async () => {
                  await api("profiles", conn);
                  M("Connected");
                })
              }
            >
              Test connection
            </Button>
            <Button
              onClick={() =>
                act(async () => {
                  await api("profiles?save=true&create=true", conn);
                  await refresh();
                  if (step === 0) S({ ...blankSource, profile: conn.name });
                  else T({ ...target, profile: conn.name, table: "" });
                  E(false);
                  A(blankConnection);
                })
              }
            >
              Save connection
            </Button>
          </div>
        </div>
      )}
    </>
  );
  const query = sql
    ? {
        ...blankSource,
        profile: source.profile,
        sql: source.sql,
        partition: source.partition,
        limit: source.limit,
      }
    : { ...source, sql: "" };
  async function next() {
    if (step === 0) {
      move(1);
      return;
    }
    if (step === 1) {
      if (!preview.length) {
        if (query.partition?.kind === "keyset" && !query.partition.columns[0]) {
          throw Error("Choose a unique integer ID or switch to single query.");
        }
        P(
          await api("load", {
            source: query,
            namespace,
            mode: "preview",
            size: 10,
          }),
        );
        if (query.partition?.kind === "keyset") K(query.partition.columns[0]);
        return;
      }
      move(2);
      return;
    }
    if (
      !csv &&
      (!target.profile ||
        !target.table.trim() ||
        target.initial < 1 ||
        target.maximum < target.initial ||
        target.maximum > 100000 ||
        chunk < 1 ||
        chunk > 10000 ||
        target.wait < 1 ||
        target.wait > 3600)
    )
      throw Error("Check destination, batch sizes and wait time.");
    const result = await api("load", {
      source: query,
      namespace,
      mode: csv ? "csv" : "sample",
      size: 100,
    });
    const columns = Object.fromEntries(
      Object.entries(preview[0]).map(([k, v]) => [
        k,
        typeof v === "number"
          ? Number.isInteger(v)
            ? "integer"
            : "number"
          : typeof v === "boolean"
            ? "boolean"
            : "string",
      ]),
    );
    select({
      type: "json",
      parentFolder: "root",
      path: result.path,
      name:
        (query.table || source.profile) +
        " · " +
        (csv ? "CSV" : "Job") +
        " " +
        result.path.slice(-13, -5) +
        ".json",
      database: {
        source: query,
        target: csv ? null : target,
        chunk,
        resources,
        key,
        columns,
      },
    });
    close();
  }
  return (
    <Dialog open onOpenChange={close}>
      <DialogContent className="max-w-2xl max-h-[90vh] overflow-y-auto text-sm">
        <DialogTitle className="flex gap-2">
          <Database size={18} />
          Database pipeline
        </DialogTitle>
        <DialogDescription>
          {step + 1} / 3 ·{" "}
          {["Source connection", "Select data", "Output destination"][step]}
        </DialogDescription>
        <fieldset disabled={busy} className="space-y-4 min-w-0">
          {step === 0 && connection}
          {step === 1 && (
            <>
              <div className="flex gap-2">
                {["Visual builder", "SQL query"].map((x, i) => (
                  <Button
                    key={x}
                    variant={sql === !!i ? "default" : "outline"}
                    onClick={() => {
                      if (sql !== !!i) {
                        Q(!!i);
                        S({ ...source, partition: null });
                      }
                    }}
                  >
                    {x}
                  </Button>
                ))}
              </div>
              {sql ? (
                <textarea
                  ref={editor}
                  className={control + " font-mono"}
                  rows={6}
                  placeholder="SELECT …"
                  value={source.sql}
                  onChange={(e) => S({ ...source, sql: e.target.value })}
                />
              ) : (
                <>
                  <Select
                    label="Table"
                    options={tables.values || []}
                    value={source.table}
                    change={(table) =>
                      S({ ...blankSource, profile: source.profile, table })
                    }
                  />
                  {names.length > 0 && (
                    <>
                      <div className="flex justify-between">
                        Columns{" "}
                        <button
                          className="underline"
                          onClick={() =>
                            S({
                              ...source,
                              columns:
                                source.columns.length === names.length
                                  ? []
                                  : names,
                            })
                          }
                        >
                          Select all / clear
                        </button>
                      </div>
                      <div className="max-h-40 overflow-auto border rounded-md p-2">
                        {names.map((k) => (
                          <label key={k} className="flex gap-2 py-1">
                            <input
                              type="checkbox"
                              checked={source.columns.includes(k)}
                              onChange={(e) =>
                                S({
                                  ...source,
                                  columns: e.target.checked
                                    ? [...source.columns, k]
                                    : source.columns.filter((x) => x !== k),
                                })
                              }
                            />
                            {k}
                            <span className="ml-auto text-muted-foreground">
                              {cols.values[k]}
                            </span>
                          </label>
                        ))}
                      </div>
                      <Select
                        label="Date column (optional)"
                        options={names}
                        value={source.date}
                        change={(date) =>
                          S({ ...source, date, start: null, end: null })
                        }
                      />
                      {source.date && (
                        <div className={grid}>
                          {["start", "end"].map((k) => (
                            <label key={k}>
                              {k} (inclusive)
                              <input
                                className={control}
                                type="date"
                                value={source[k] || ""}
                                onChange={(e) =>
                                  S({ ...source, [k]: e.target.value || null })
                                }
                              />
                            </label>
                          ))}
                        </div>
                      )}
                    </>
                  )}
                </>
              )}
              <PartitionPanel
                source={source}
                names={names}
                engine={engines[source.profile]}
                sql={sql}
                change={(partition) => {
                  const id =
                    partition?.kind === "keyset" && partition.columns[0];
                  const columns =
                    !sql && id && !source.columns.includes(id)
                      ? [...source.columns, id]
                      : source.columns;
                  S({ ...source, columns, partition });
                  if (partition) F(false);
                }}
                insert={() => {
                  const box = editor.current;
                  if (!box) return;
                  const token = "{{partition_filter}}";
                  if (source.sql.includes(token)) {
                    box.focus();
                    return;
                  }
                  const pos = box.selectionStart;
                  S({
                    ...source,
                    sql:
                      source.sql.slice(0, pos) +
                      token +
                      source.sql.slice(box.selectionEnd),
                  });
                  box.focus();
                }}
              />
              <label className="block">
                Row limit
                <input
                  className={control}
                  placeholder="All matching rows"
                  type="number"
                  min={1}
                  value={source.limit ?? ""}
                  onChange={(e) =>
                    S({ ...source, limit: Number(e.target.value) || null })
                  }
                />
              </label>
              {preview.length > 0 && (
                <>
                  <pre className="max-h-40 overflow-auto bg-muted p-3 text-xs">
                    {JSON.stringify(preview, null, 2)}
                  </pre>
                  <Select
                    label="Source ID to include in output (optional)"
                    options={Object.keys(preview[0])}
                    value={key}
                    change={K}
                  />
                </>
              )}
            </>
          )}
          {step === 2 && (
            <>
              <div className="flex gap-2">
                <Button
                  variant={csv ? "default" : "outline"}
                  disabled={!!source.partition}
                  onClick={() => F(true)}
                >
                  CSV download
                </Button>
                <Button
                  variant={!csv ? "default" : "outline"}
                  onClick={() => F(false)}
                >
                  Database job
                </Button>
              </div>
              {csv ? (
                <p>
                  Load up to 50,000 rows and 100 MB. Use the usual output
                  download after Run.
                </p>
              ) : (
                <>
                  {connection}
                  <label className="flex gap-2">
                    <input
                      type="checkbox"
                      checked={target.create}
                      onChange={(e) =>
                        T({ ...target, create: e.target.checked, table: "" })
                      }
                    />
                    Create table from pipeline output
                  </label>
                  {target.create ? (
                    <label>
                      New table name
                      <input
                        value={target.table}
                        className={control}
                        onChange={(e) =>
                          T({ ...target, table: e.target.value })
                        }
                      />
                    </label>
                  ) : (
                    <Select
                      label="Existing table · exact schema required"
                      options={dest.values || []}
                      value={target.table}
                      change={(table) => T({ ...target, table })}
                    />
                  )}
                  <details className="space-y-2">
                    <summary className="cursor-pointer">
                      Resource limits
                    </summary>
                    <div className={grid}>
                      {(["buffer_mb", "reserve_mb", "cost_limit"] as const).map(
                        (k) => (
                          <label key={k}>
                            {
                              {
                                buffer_mb: "Input buffer (MiB)",
                                reserve_mb: "Free disk reserve (MiB)",
                                cost_limit: "Pause after cost (USD)",
                              }[k]
                            }
                            <input
                              className={control}
                              type="number"
                              step={k === "cost_limit" ? "any" : 1}
                              min={k === "reserve_mb" ? 0 : 0.01}
                              placeholder="Unlimited"
                              value={resources[k] ?? ""}
                              onChange={(e) =>
                                setResources({
                                  ...resources,
                                  [k]:
                                    k === "cost_limit" && !e.target.value
                                      ? null
                                      : +e.target.value,
                                })
                              }
                            />
                          </label>
                        ),
                      )}
                    </div>
                    <label className="block">
                      <input
                        type="checkbox"
                        checked={resources.prefetch}
                        onChange={(e) =>
                          setResources({
                            ...resources,
                            prefetch: e.target.checked,
                          })
                        }
                      />{" "}
                      Prefetch one partition when space allows
                    </label>
                    <p className="text-xs">
                      Spending is checked after each processing batch. An
                      in-flight batch can exceed the threshold.
                    </p>
                  </details>
                  <div className={grid}>
                    {Object.entries({
                      initial: "Initial upload rows",
                      maximum: "Maximum upload rows",
                      wait: "Flush interval (seconds)",
                      chunk: "Processing rows per batch",
                    }).map(([k, label]) => (
                      <label key={k}>
                        {label}
                        <input
                          type="number"
                          min={1}
                          className={control}
                          value={k === "chunk" ? chunk : target[k]}
                          onChange={(e) =>
                            k === "chunk"
                              ? C(+e.target.value)
                              : T({ ...target, [k]: +e.target.value })
                          }
                        />
                      </label>
                    ))}
                  </div>
                  <p className="text-muted-foreground">
                    Configure operations next. A numeric sample tests locally.
                    Clear Sample and choose Run to review the schema and start
                    writing.
                  </p>
                </>
              )}
            </>
          )}
          <div className="flex justify-between">
            <Button
              variant="outline"
              onClick={() => {
                E(false);
                M("");
                if (step) move(step - 1);
                else close();
              }}
            >
              {step ? "Back" : "Cancel"}
            </Button>
            <Button
              disabled={editing || (!step && !source.profile)}
              onClick={() => act(next)}
            >
              {busy
                ? "Working…"
                : step === 2
                  ? "Configure dataset"
                  : step === 1 && !preview.length
                    ? "Preview data"
                    : "Next"}
            </Button>
          </div>
        </fieldset>
        <p role="status" className="text-sm break-words">
          {message || tables.error || cols.error || dest.error}
        </p>
      </DialogContent>
    </Dialog>
  );
}
export async function databaseInput(
  file: File,
  namespace: string,
  sample: number | null,
) {
  if (!file?.database?.target || sample == null) return file?.path || "";
  return (
    await api("load", {
      source: file.database.source,
      namespace,
      mode: "sample",
      size: sample,
    })
  ).path;
}

export function prepareJob(
  db: DatabaseConfig,
  operations: Operation[],
  config: string,
  name: string,
) {
  const types = { ...db.columns };
  const fields: Record<string, string> = {};
  if (db.key) fields[db.key] = types[db.key];
  for (const op of operations.filter((o) => o.visibility !== false)) {
    if (["reduce", "code_reduce"].includes(op.type)) {
      Object.keys(fields).forEach((k) => delete fields[k]);
    }
    for (const f of op.output?.schema || []) {
      types[f.key] = fields[f.key] =
        { int: "integer", float: "number", boolean: "boolean" }[f.type] ||
        "string";
    }
    const drop = op.otherKwargs?.drop_keys;
    if (Array.isArray(drop)) for (const k of drop) delete fields[k];
  }
  return {
    request: {
      name,
      config,
      source: db.source,
      target: db.target,
      chunk: db.chunk,
      resources: db.resources || defaults,
      fields,
    },
    types,
  };
}

export function JobReview({
  initial,
  close,
}: {
  initial: ReturnType<typeof prepareJob>;
  close: (started: boolean) => void;
}) {
  const [fields, set] = useState(initial.request.fields);
  const [types, change] = useState(initial.types);
  const [extra, field] = useState("");
  const [checked, check] = useState<{
    plan: Plan;
    whole: boolean;
    columns: Record<string, string>;
  }>();
  const [message, M] = useState("");
  const [busy, B] = useState(false);
  const request = { ...initial.request, fields };
  async function submit() {
    B(true);
    M("");
    try {
      const data = await api("jobs" + (checked ? "" : "?check=true"), request);
      if (checked) close(true);
      else check(data);
    } catch (e) {
      M(e.message);
    } finally {
      B(false);
    }
  }
  return (
    <Dialog open onOpenChange={() => close(false)}>
      <DialogContent className="max-w-xl max-h-[85vh] overflow-auto text-sm">
        <DialogTitle>Review database run</DialogTitle>
        <DialogDescription>
          {request.source.profile} → {request.target.profile} /{" "}
          {request.target.table} ·{" "}
          {request.target.create ? "Create table" : "Append to existing table"}
        </DialogDescription>
        <p>
          Include fields present in the final output. Nested values are saved as
          JSON text. Each result also includes run_id and row_number_id.
        </p>
        <fieldset disabled={busy || !!checked} className="space-y-2">
          {Object.keys(types).map((k) => (
            <div key={k} className="flex items-center justify-between gap-2">
              <label className="break-all">
                <input
                  type="checkbox"
                  checked={!!fields[k]}
                  onChange={(e) => {
                    const next = { ...fields };
                    if (e.target.checked) next[k] = types[k];
                    else delete next[k];
                    set(next);
                  }}
                />{" "}
                {k}
              </label>
              <select
                className={control + " max-w-36"}
                value={types[k]}
                onChange={(e) => {
                  change({ ...types, [k]: e.target.value });
                  if (fields[k]) set({ ...fields, [k]: e.target.value });
                }}
              >
                {["string", "integer", "number", "boolean"].map((t) => (
                  <option key={t}>{t}</option>
                ))}
              </select>
            </div>
          ))}
          <div className="flex gap-2">
            <input
              className={control}
              placeholder="Additional output field"
              value={extra}
              onChange={(e) => field(e.target.value)}
            />
            <Button
              variant="outline"
              disabled={!extra.trim() || !!types[extra]}
              onClick={() => {
                change({ ...types, [extra]: "string" });
                set({ ...fields, [extra]: "string" });
                field("");
              }}
            >
              Add
            </Button>
          </div>
        </fieldset>
        {checked && (
          <>
            <pre className="bg-muted p-3 text-xs overflow-auto">
              {JSON.stringify(checked.columns, null, 2)}
            </pre>
            <p>
              {checked.plan.strategy} ·{" "}
              {checked.plan.estimated
                ? checked.plan.estimated + " initial partitions"
                : checked.plan.strategy === "single"
                  ? "one source read"
                  : "variable page count"}{" "}
              {checked.plan.first}{" "}
            </p>
            <p>
              Input buffer {request.resources.buffer_mb} MiB · Keep{" "}
              {request.resources.reserve_mb} MiB free. Allow additional
              temporary space for the current partition and pipeline output.{" "}
              {request.resources.cost_limit
                ? "Pause after $" + request.resources.cost_limit
                : "No spending threshold."}
            </p>
            <p>
              {checked.whole
                ? "Whole dataset execution. The pipeline may require enough RAM for the entire snapshot."
                : "Batch execution. Each partition is staged on disk before processing."}{" "}
              This run may incur LLM costs.
            </p>
          </>
        )}
        {message && (
          <p role="alert" className="text-destructive break-words">
            {message}
          </p>
        )}
        <div className="flex gap-2 justify-end">
          <Button
            variant="outline"
            onClick={() => (checked ? check(null) : close(false))}
            disabled={busy}
          >
            {checked ? "Edit" : "Cancel"}
          </Button>
          <Button
            disabled={busy || !Object.keys(fields).length}
            onClick={submit}
          >
            {checked ? "Confirm run" : "Check schema"}
          </Button>
        </div>
      </DialogContent>
    </Dialog>
  );
}

export function Jobs({
  open,
  toggle,
}: {
  open: boolean;
  toggle: (v: boolean) => void;
}) {
  const [detail, D] = useState<{
    id: string;
    source: string;
    destination: string;
    table: string;
    sqlite: boolean;
    events: { at: number; message: string }[];
    preview: Record<string, unknown>[];
  } | null>(null);
  const [jobs, set] = useState<
    {
      id: string;
      name: string;
      status: string;
      error: string;
      current: string;
      parts: number;
      buffer: number;
      fraction: number;
      retries: number;
      total: number;
      ready: number;
      seconds: number;
      cost: number;
      processed: number;
      produced: number;
      uploaded: number;
      batch: number;
    }[]
  >([]);
  const [error, E] = useState("");
  useEffect(() => {
    let live = true;
    async function refresh() {
      try {
        const data = await api("jobs");
        if (live) set(data);
      } catch (e) {
        if (live) E(e.message);
      }
    }
    if (open || localStorage.getItem("docwrangler-database-key"))
      void refresh();
    const timer = setInterval(
      () => {
        if (open || localStorage.getItem("docwrangler-database-key"))
          void refresh();
      },
      open ? 2500 : 15000,
    );
    return () => {
      live = false;
      clearInterval(timer);
    };
  }, [open]);
  async function action(id: string, a: string) {
    if (
      a === "stop" &&
      !window.confirm(
        "Stop permanently? Already committed results will remain.",
      )
    )
      return;
    try {
      E("");
      let suffix = "";
      if (
        a === "resume" &&
        jobs.find((j) => j.id === id)?.error?.includes("Cost threshold")
      ) {
        const amount = window.prompt("New total spending threshold in USD");
        if (!amount) return;
        suffix = "?cost_limit=" + encodeURIComponent(amount);
      }
      await api("jobs/" + id + "/" + a + suffix, {});
      set(await api("jobs"));
    } catch (e) {
      E(e.message);
    }
  }
  const active = jobs.filter((j) =>
    [
      "queued",
      "running",
      "pausing",
      "stopping",
      "retrying",
      "interrupted",
      "waiting",
    ].includes(j.status),
  ).length;
  return (
    <>
      <Button size="sm" variant="outline" onClick={() => toggle(true)}>
        <ListChecks size={15} className="mr-1" />
        Jobs {active || ""}
      </Button>
      <Dialog open={open} onOpenChange={toggle}>
        <DialogContent className="max-w-2xl max-h-[85vh] overflow-auto">
          <DialogTitle>Database jobs</DialogTitle>
          <DialogDescription>
            Jobs continue when this tab closes. Pause and stop take effect at
            safe checkpoints.
          </DialogDescription>
          {error && <p className="text-destructive">{error}</p>}
          {!jobs.length && !error && <p>No database runs yet.</p>}
          {jobs.map((j) => {
            const speed = j.seconds ? j.processed / j.seconds : 0;
            return (
              <section
                className="border rounded-lg p-4 space-y-2 text-sm"
                key={j.id}
              >
                <div className="flex justify-between">
                  <strong>{j.name}</strong>
                  <span className="capitalize">{j.status}</span>
                </div>
                <div className="text-xs text-muted-foreground">{j.id}</div>
                <progress
                  className="w-full"
                  max={1}
                  value={
                    j.ready
                      ? j.total
                        ? j.processed / j.total
                        : j.status === "completed"
                          ? 1
                          : 0
                      : j.fraction || undefined
                  }
                />
                <p>
                  {j.ready
                    ? j.processed + " / " + j.total + " processed"
                    : j.processed +
                      " processed / " +
                      j.total +
                      " extracted"}{" "}
                  · {j.uploaded} uploaded · {j.produced - j.uploaded} buffered
                </p>
                {j.current && (
                  <p className="text-xs text-muted-foreground">
                    {j.current} · {j.parts} reads completed · {j.retries}{" "}
                    retries · {(j.buffer / 1048576).toFixed(1)} MiB buffered
                  </p>
                )}
                <p>
                  {speed.toFixed(1)} rows/s · {"$"}
                  {j.cost.toFixed(4)} · Upload batch {j.batch}
                  {j.ready && speed > 0 && j.processed < j.total
                    ? " · ~" +
                      Math.ceil((j.total - j.processed) / speed / 60) +
                      " min remaining"
                    : ""}
                </p>
                <button
                  className="underline"
                  onClick={async () => {
                    if (detail?.id === j.id) {
                      D(null);
                      return;
                    }
                    try {
                      D({ id: j.id, ...(await api("jobs/" + j.id)) });
                    } catch (e) {
                      E(e.message);
                    }
                  }}
                >
                  {detail?.id === j.id ? "Hide details" : "View details"}
                </button>
                {detail?.id === j.id && (
                  <div>
                    {detail.source} → {detail.destination} / {detail.table}
                    <ol className="text-xs max-h-32 overflow-auto">
                      {detail.events?.map((e, i) => (
                        <li key={i}>
                          {new Date(e.at * 1000).toLocaleTimeString()}{" "}
                          {e.message}
                        </li>
                      ))}
                    </ol>
                    {detail.sqlite && (
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() =>
                          downloadSQLite(detail.destination).catch((e) => {
                            if (e.name !== "AbortError") E(e.message);
                          })
                        }
                      >
                        Download SQLite database
                      </Button>
                    )}
                    <pre className="max-h-48 max-w-full overflow-auto bg-muted text-xs p-2">
                      {JSON.stringify(detail.preview, null, 2)}
                    </pre>
                  </div>
                )}
                {j.error && (
                  <p className="break-words text-destructive">{j.error}</p>
                )}
                {[
                  "running",
                  "queued",
                  "paused",
                  "failed",
                  "waiting",
                  "retrying",
                  "interrupted",
                ].includes(j.status) && (
                  <div className="flex gap-2">
                    {j.status === "waiting" ? (
                      <span>Waiting for free disk space</span>
                    ) : ["paused", "failed"].includes(j.status) ? (
                      <Button size="sm" onClick={() => action(j.id, "resume")}>
                        {j.status === "failed"
                          ? "Retry from checkpoint"
                          : "Resume"}
                      </Button>
                    ) : (
                      <Button size="sm" onClick={() => action(j.id, "pause")}>
                        Pause
                      </Button>
                    )}
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={() => action(j.id, "stop")}
                    >
                      Stop
                    </Button>
                  </div>
                )}
              </section>
            );
          })}
        </DialogContent>
      </Dialog>
    </>
  );
}
