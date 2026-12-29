# Database pipelines in DocWrangler

Use a trusted local installation with one FastAPI server process and persistent server storage. Rebuild the Docker image with `docker compose up -d --build docetl` from the checkout. For a native installation, install `python -m pip install -r server/database-requirements.txt` in the existing DocWrangler backend environment, then restart the backend and rebuild the website. Install the same requirements when running the tests.

## Configure and run

1. Open **Files → Upload → Database Pipeline**. Add a named source connection for MSSQL, ClickHouse or SQLite. For SQLite, upload a standalone, closed database file including all committed changes or choose a filename in the displayed server folder. Upload creates a copy. Source changes after upload will not be synchronized.
2. Select a table, columns and optional inclusive date range, or enter one SELECT. Use a read-only database login. For reproducible row limits use SQL with an explicit order. Select **Preview data** and choose a source ID if you want to join results later.
3. For single queries select **CSV download** to materialize a small selection or **Database job** to write to another connection. CSV and sample data are limited to 50,000 rows and 100 MB of serialized input. The CSV download also checks the exported size. Operations that expand data can still consume memory in the output panel.
4. For jobs, choose a new table name or an existing table. Set the processing size and initial and maximum upload size. Select **Configure dataset**. This loads up to 100 preview rows. Add your operations as usual. In **Other Arguments** on Map or Parallel Map, use a positive integer for `max_concurrency` to limit parallel calls per operation. Leaving it blank by omitting the key retains DocETL defaults.
5. Enter a numeric Sample and press **Run** to test a job dataset without writing to the destination. Clear Sample to **All** and press **Run** to review output fields. Check the source ID and final fields, especially after aggregation or custom code. Add dynamic fields manually. Lists and objects are stored as JSON text. Select **Check schema**, then **Confirm run**.
6. In **Jobs**, monitor counts, cost, speed and estimated time. View details for up to five uploaded rows or a backup of the entire SQLite destination. The backup includes other tables in the same file. Large downloads require a browser with the File System Access API on localhost or HTTPS.

## Large sources

**Automatic extraction** runs a single query when you leave the ID blank. For larger database jobs, select a stable unique integer ID in the visual builder or enter its output column name in SQL mode. The visual builder includes it in your selection. Automatic paging reads up to 5,000 rows per page by default. Rows are processed in ID order, even if your SQL specifies a different order. Only use SQL that can run as a subquery.

Nullable integer columns such as ClickHouse `Nullable(Int64)` work when their non-null values are unique. Paging skips null IDs and stops if it encounters duplicate IDs. A customer ID often repeats across messages or conversations. Choose a unique result ID or use **Advanced settings** to keep a group together. For expensive aggregations, paging the final results can still require the database to compute the entire aggregation. Use the source filter below instead.

**Advanced settings** lets you change the page size or enter a fixed range of completed data. Start is inclusive and end is exclusive. For ID pages, leave either or both bounds blank to discover them from the filtered source. Preview does not require a separate bounds query. The job saves its bounds at launch and reuses them on resume. The database may still change between queries. Use a stable prepared table for an exact snapshot.

- **Date ranges** use whole minutes in database local time. For a day at a time use 1440. Choose a timestamp shared by every row in the same logical group.
- **Integer ranges** use widths in IDs. Empty intervals are valid.
- **Pages by unique integer ID** skip gaps automatically. The visual date filter applies to both range discovery and page reads.
- **ClickHouse hash buckets** keep identical key combinations together. Use the complete conversation key, such as customer ID and thread ID. Each bucket may scan the entire table. Bucket counts stay fixed throughout a job.

For SQL with date ranges, integer ranges or hash buckets, insert `{{partition_filter}}` once in the source WHERE or PREWHERE, before the expensive aggregation. Automatic ID paging uses no placeholder. For example, choose **Date ranges**, select `threadStartTime`, and use this query against your own conversation table.

```sql
SELECT customerId, threadId, threadStartTime, count(*) AS messageCount
FROM messages
WHERE customerId IS NOT NULL AND {{partition_filter}}
GROUP BY customerId, threadId, threadStartTime
```

DocWrangler executes your query independently for each range. A query with global ranking, a global LIMIT, or a group spanning partitions can produce different answers. Use an existing prepared table or a single query for such workloads. Check the partition and group columns using **Check source keys**. This optional diagnostic checks the specified table or view independently of SQL filters and may be expensive.

**Preview** and numeric **Sample** use the selected partition only. Pick a populated partition for setup. A full job starts at the beginning, including any earlier empty ranges. The wizard row limit applies across all partitions. Partitioned jobs write to a database. Choose SQLite for a downloadable local destination.

## Execution and recovery

- Ordinary independent Map, Parallel Map and Filter operations process chunks of one partition. The worker may prefetch one additional partition. Reduce, ranking, deduplication and other context-dependent operations stage all partitions and run once. Global jobs require sufficient RAM and staging capacity for the entire input.
- The initial input buffer is 2048 MiB with a free disk reserve of 5120 MiB. Allow additional space for SQLite overhead, journals, pending results, temporary files, backups and operation outputs. The buffer setting limits staged input and is not a hard cap on all process storage or RAM. Increase the buffer before launching a large single-query or global job. A low disk reserve suspends the job until space is available.
- Memory failures, including ClickHouse code 241, cause a smaller range or keyset page to be retried from the failed boundary. A partial read is discarded. If the minimum size fails, the job pauses. Use a different partitioning strategy if a single group exceeds the available memory.
- Upload batches grow after full writes. The worker checks the flush interval while processing and drains pending uploads at partition boundaries, on pause and on completion. Slow remote writes can delay further processing. Spending thresholds use reported cost at processing checkpoints, so one batch can exceed the threshold.
- Destination tables require matching names and database types including `run_id` and `row_number_id`. Each fresh run gets a new ID. Resume keeps the previous ID and reconciles committed rows before retrying inserts. ClickHouse does not enforce uniqueness here. Do not write into the same run from another client.
- **Jobs** shows the current interval, extracted and processed counts, buffered outputs, disk usage and recent events. Progress by source range is approximate. Processing speed and costs update at checkpoints. A crash during an LLM call can repeat the in-flight chunk. Committed pending results survive worker restarts.
- Pause and stop take effect at safe checkpoints. Stop discards the remaining spool and preserves committed destination rows. The supervisor checks for interrupted jobs every ten seconds. Legacy jobs interrupted before this upgrade require one manual resume. Repeated worker crashes and exhausted transient retries require intervention.

## Credentials and deployment

Run a single trusted backend with a persistent data volume. Keep browser site storage to access saved profiles and job history. Active jobs also have a server-encrypted recovery copy of the frozen configuration. On first use the backend generates a persistent secret under `.docwrangler-db/recovery.key`. For stronger separation supply a persistent Fernet key via `DOCWRANGLER_RECOVERY_KEY` before starting jobs. Keep it separate from the data volume and stable across restarts. Clearing browser data loses UI access even if a job keeps running. Recovery copies are cleared when jobs finish, pause or stop.

The spool contains plaintext records. Workspace files can include SQL, profile names and sample data. Protect the volume and the browser profile. Use separate read-only and destination accounts on a trusted network. SQL parsing and browser storage do not provide tenant isolation. Do not expose this service publicly.
