---
title: "Drills: PySpark in Fabric — Delta, Notebooks, Streaming"
type: drills
tags:
  - dp-700
  - drills
  - pyspark
  - delta
  - structured-streaming
  - notebookutils
---

# Drills: PySpark in Fabric — Delta, Notebooks, Streaming

## Overview

Twelve drills on the Fabric-specific PySpark that DP-700 actually tests: loading files into Delta tables, write modes, `MERGE`, incremental loads, time travel, table maintenance, JSON, notebook parameters, and Structured Streaming. Each one maps a T-SQL / warehouse habit you already have to its Lakehouse equivalent. Do [01-pyspark-fundamentals.md](./01-pyspark-fundamentals.md) first.

> [!abstract]
>
> - F01–F06: Delta tables (load, write modes, MERGE, watermark loads, time travel, OPTIMIZE / VACUUM / schema evolution)
> - F07–F08: JSON parsing and notebook orchestration (`notebookutils`, parameters, exit values)
> - F09–F12: Structured Streaming (windowed aggregates, `availableNow`, `foreachBatch` upserts, streaming dedup)
> - 4 exam-style questions at the end

> [!tip] What the Exam Tests
>
> - `append` vs `overwrite` vs `overwrite` + `replaceWhere` vs `MERGE`, and which are idempotent
> - Why a `MERGE` fails (duplicate source keys) and why streaming upserts need `foreachBatch`
> - Watermarks, output modes, triggers, and checkpoints in Structured Streaming
> - How a notebook receives pipeline parameters and hands a value back

---

## Setup for this file

Run the [dataset setup](./drills.md#sample-dataset-setup) once, then start each session with:

```python
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

orders = spark.read.table("drill_orders")
latest_first = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
```

## F01 · Load a CSV file into a Delta table

**You know (T-SQL):** `COPY INTO dbo.orders FROM '...csv' WITH (FILE_TYPE = 'CSV', FIRSTROW = 2)`.

**Task:** First create a CSV in the Lakehouse `Files` area with the snippet below. Then read it back **with an explicit schema** and save it as the Delta table `drill_orders_bronze`.

```python
orders.write.mode("overwrite").option("header", "true").csv("Files/drills/orders_csv")
```

Expected result: `drill_orders_bronze` has 8 rows, and `printSchema()` shows `order_id: integer`, not `string`.

> [!success]- Solution
>
> ```python
> schema = ("order_id int, customer_id string, order_ts timestamp, product string, "
>           "qty int, unit_price double, status string, ingested_at timestamp")
>
> raw = (spark.read.format("csv")
>     .option("header", "true")
>     .schema(schema)
>     .load("Files/drills/orders_csv"))
>
> raw.printSchema()
> raw.write.format("delta").mode("overwrite").saveAsTable("drill_orders_bronze")
> ```
>
> **Why it matters:** Without `.schema()` or `inferSchema`, every CSV column comes back as **string**. `inferSchema=true` fixes the types but costs an extra pass over the data. An explicit schema is the fast, safe answer. `saveAsTable` creates a managed table under `Tables/` (it shows up in the SQL analytics endpoint). `.save("Files/...")` just writes files and does **not** register a table.

## F02 · Write modes and replaceWhere

**You know (T-SQL):** `INSERT` (append), `TRUNCATE` + `INSERT` (full reload), `DELETE WHERE day = X` + `INSERT` (reload one day).

**Task:** Write `orders` with an `order_date` column into `drill_orders_by_day`, partitioned by `order_date`. Then reload **only 2026-11-03**, setting `status = 'Reviewed'` for that day, without touching other days.

Expected result: still 8 rows. Only `1004` and `1005` show `Reviewed`.

> [!success]- Solution
>
> ```python
> by_day = orders.withColumn("order_date", F.to_date("order_ts"))
> (by_day.write.format("delta").mode("overwrite")
>     .partitionBy("order_date")
>     .saveAsTable("drill_orders_by_day"))
>
> fix = (by_day.filter("order_date = '2026-11-03'")
>              .withColumn("status", F.lit("Reviewed")))
>
> (fix.write.format("delta").mode("overwrite")
>     .option("replaceWhere", "order_date = '2026-11-03'")
>     .saveAsTable("drill_orders_by_day"))
>
> spark.read.table("drill_orders_by_day").orderBy("order_id").show()
> ```
>
> **Why it matters:** Drop the `replaceWhere` and the table shrinks to **2 rows**, because plain `overwrite` replaces everything. Re-running `append` duplicates data (not idempotent). `overwrite` and `overwrite` + `replaceWhere` are idempotent. If `fix` contained a row outside the `replaceWhere` predicate, Delta would **fail the write** instead of silently writing it.

## F03 · MERGE upsert

**You know (T-SQL):** `MERGE target USING source ON ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`.

**Task:** Build `drill_orders_silver` from the deduplicated orders. Then upsert two changes: order `1007` now has `unit_price = 22.0`, and order `1008` is new. Do it once with the `DeltaTable` API and once in Spark SQL.

Expected result: 8 rows. `1007` has a price, and `1008` exists.

> [!success]- Solution
>
> ```python
> (orders.withColumn("rn", F.row_number().over(latest_first))
>     .filter("rn = 1").drop("rn")
>     .write.format("delta").mode("overwrite").saveAsTable("drill_orders_silver"))
>
> updates = spark.createDataFrame([
>     (1007, "C004", datetime(2026, 11, 5, 13, 10), "Mouse",  5, 22.0,   "Shipped", datetime(2026, 11, 6, 9, 0)),
>     (1008, "C003", datetime(2026, 11, 6, 10, 0),  "Laptop", 1, 1250.0, "Pending", datetime(2026, 11, 6, 10, 1)),
> ], orders.schema)
>
> # Option A: DeltaTable API
> (DeltaTable.forName(spark, "drill_orders_silver").alias("t")
>     .merge(updates.alias("s"), "t.order_id = s.order_id")
>     .whenMatchedUpdateAll(condition="s.ingested_at > t.ingested_at")
>     .whenNotMatchedInsertAll()
>     .execute())
>
> # Option B: Spark SQL (re-running it changes nothing, because MERGE is idempotent)
> updates.createOrReplaceTempView("v_updates")
> spark.sql("""
>     MERGE INTO drill_orders_silver AS t
>     USING v_updates AS s
>       ON t.order_id = s.order_id
>     WHEN MATCHED AND s.ingested_at > t.ingested_at THEN UPDATE SET *
>     WHEN NOT MATCHED THEN INSERT *
> """)
> ```
>
> **Why it matters:** Now try merging the **raw** `orders` as the source. It fails with *multiple source rows matched and attempted to modify the same target row*, because order `1003` appears twice. T-SQL `MERGE` raises a similar error, and the fix is the same: **dedup the source first**. `UPDATE SET *` / `INSERT *` are Delta shorthand with no T-SQL equivalent. Add `.whenNotMatchedBySourceDelete()` to make the target a full mirror of the source.

## F04 · Incremental (watermark) load

**You know (T-SQL):** `SELECT @wm = MAX(ingested_at) FROM target;` then load only `WHERE ingested_at > @wm`.

**Task:** Initial load: write the rows with `ingested_at < '2026-11-03'` into `drill_orders_incr`. Then write the incremental run: read the watermark from the target, select only newer source rows, dedup them, and `MERGE`.

Expected result: the initial load has 3 rows. The incremental run picks up **5** new rows, and the final table has 7 rows with `1003 = Shipped`.

> [!success]- Solution
>
> ```python
> # Initial load
> (orders.filter(F.col("ingested_at") < "2026-11-03")
>     .write.format("delta").mode("overwrite").saveAsTable("drill_orders_incr"))
>
> # Incremental run
> wm = spark.read.table("drill_orders_incr").agg(F.max("ingested_at")).collect()[0][0]
> new_rows = spark.read.table("drill_orders").filter(F.col("ingested_at") > F.lit(wm))
> print(new_rows.count())          # 5
>
> latest = new_rows.withColumn("rn", F.row_number().over(latest_first)).filter("rn = 1").drop("rn")
>
> (DeltaTable.forName(spark, "drill_orders_incr").alias("t")
>     .merge(latest.alias("s"), "t.order_id = s.order_id")
>     .whenMatchedUpdateAll()
>     .whenNotMatchedInsertAll()
>     .execute())
> ```
>
> **Why it matters:** This is "design and implement full and incremental loads" in code. In production the watermark usually lives in a **control table** and is passed in as a pipeline parameter. Use `MERGE` rather than `append`, because an incremental batch can contain **updates** to rows already loaded (here, `1003`). The Delta-native alternative is Change Data Feed (`delta.enableChangeDataFeed = true`, then read with `readChangeFeed`).

## F05 · Time travel and restore

**You know (T-SQL):** Fabric Warehouse's `OPTION (FOR TIMESTAMP AS OF '...')`, or restoring a database backup.

**Task:** Using `drill_orders_silver` from F03, list its history, query the version from **before** the MERGE, then roll the table back to it.

Expected result: history shows a write (version 0) followed by MERGE versions. Version 0 has 7 rows with `1007.unit_price = NULL`, and after the restore, the current table has 7 rows again.

> [!success]- Solution
>
> ```python
> spark.sql("DESCRIBE HISTORY drill_orders_silver").select("version", "operation").show()
>
> spark.sql("SELECT * FROM drill_orders_silver VERSION AS OF 0 WHERE order_id = 1007").show()
> spark.sql("SELECT COUNT(*) FROM drill_orders_silver TIMESTAMP AS OF '2026-12-01'")  # pattern only
>
> spark.sql("RESTORE TABLE drill_orders_silver TO VERSION AS OF 0")
> spark.read.table("drill_orders_silver").count()     # 7
> ```
>
> **Why it matters:** The `TIMESTAMP AS OF` line shows the syntax only. It errors on your table if the date is before the table existed. `RESTORE` is itself a new commit, so you can restore the restore. Time travel only reaches as far back as the data files still exist: `VACUUM` deletes files older than its retention (7 days by default), and versions that need them stop working.

## F06 · OPTIMIZE, VACUUM, schema evolution

**You know (T-SQL):** `ALTER INDEX ... REBUILD`, and `ALTER TABLE ... ADD column`.

**Task:**

1. Compact `drill_orders_by_day` with Z-ordering on `customer_id` and V-Order applied.
2. Vacuum it with the default retention.
3. Append a row that has an extra `channel` column. First run it without any option and read the error, then make it succeed.

Expected result: step 3 first fails with a schema-mismatch `AnalysisException`, then succeeds. The table gains a `channel` column that is NULL for the old rows.

> [!success]- Solution
>
> ```python
> spark.sql("OPTIMIZE drill_orders_by_day ZORDER BY (customer_id) VORDER")
> spark.sql("VACUUM drill_orders_by_day RETAIN 168 HOURS")
>
> extra = (spark.read.table("drill_orders_by_day").limit(1)
>     .withColumn("order_id", F.lit(1999))
>     .withColumn("channel", F.lit("web")))
>
> # extra.write.format("delta").mode("append").saveAsTable("drill_orders_by_day")  # fails
> (extra.write.format("delta").mode("append")
>     .option("mergeSchema", "true")
>     .saveAsTable("drill_orders_by_day"))
> ```
>
> **Why it matters:**
>
> - `OPTIMIZE` fixes the **small-file problem** (lots of tiny Parquet files from frequent writes). `ZORDER BY` co-locates the values you filter on. `VORDER` applies Fabric's read-optimized Parquet layout, which is **off by default in new workspaces**.
> - `VACUUM` below 168 hours is blocked unless you disable the retention safety check, and doing so breaks time travel.
> - Schema enforcement rejects unexpected columns. `mergeSchema` opts into **adding** columns, but it can't change a column's type.

## F07 · Parse JSON and flatten arrays

**You know (T-SQL):** `JSON_VALUE(payload, '$.customer.id')` and `CROSS APPLY OPENJSON(payload, '$.items')`.

**Task:** Turn this into one row per item: `order_id`, `customer_id`, `sku`, `qty`.

```python
raw_json = spark.createDataFrame([
    ('{"order_id": 2001, "customer": {"id": "C001", "tier": "Gold"}, "items": [{"sku": "A1", "qty": 2}, {"sku": "B7", "qty": 1}]}',),
    ('{"order_id": 2002, "customer": {"id": "C003", "tier": "Silver"}, "items": [{"sku": "A1", "qty": 5}]}',),
    ('{"order_id": 2003, "customer": {"id": "C002", "tier": "Gold"}, "items": []}',),
], "payload string")
```

Expected result: 3 rows with `explode`, 4 rows with `explode_outer` (order `2003` appears with NULL `sku`).

> [!success]- Solution
>
> ```python
> schema = "order_id int, customer struct<id: string, tier: string>, items array<struct<sku: string, qty: int>>"
>
> parsed = raw_json.withColumn("j", F.from_json("payload", schema))
>
> (parsed
>     .select("j.order_id",
>             F.col("j.customer.id").alias("customer_id"),
>             F.explode("j.items").alias("item"))        # CROSS APPLY
>     .select("order_id", "customer_id", "item.sku", "item.qty")
>     .show())
>
> # OUTER APPLY equivalent: keep orders with empty or NULL arrays
> parsed.select("j.order_id", F.explode_outer("j.items").alias("item")).show()
>
> # JSON_VALUE equivalent for a single field, no schema needed
> raw_json.select(F.get_json_object("payload", "$.customer.tier").alias("tier")).show()
> ```
>
> **Why it matters:** `explode` = `CROSS APPLY` (rows with empty arrays **disappear**). `explode_outer` = `OUTER APPLY`. Nested fields are reached with dot paths. Reading JSON **files** that span lines needs `spark.read.option("multiLine", "true").json(path)`, otherwise you get a `_corrupt_record` column.

## F08 · Notebook parameters and exit values

**You know (T-SQL):** stored-procedure parameters and `OUTPUT` parameters / return values.

**Task:** Make a notebook `nb_count_orders` that takes `run_date` as a parameter, counts `drill_orders` rows for that date, and returns the count to whatever called it. Then call it from another notebook with `run_date = "2026-11-03"`.

Expected result: the caller receives the string `"2"`.

> [!success]- Solution
>
> ```python
> # nb_count_orders, cell 1: mark it as the parameter cell
> # (cell "..." menu, then "Toggle parameter cell")
> run_date = "2026-11-01"      # default when run interactively
>
> # nb_count_orders, cell 2
> n = (spark.read.table("drill_orders")
>         .filter(F.to_date("order_ts") == run_date)
>         .count())
> notebookutils.notebook.exit(str(n))
> ```
>
> ```python
> # Caller notebook: run a child notebook, 90-second timeout, pass parameters
> result = notebookutils.notebook.run("nb_count_orders", 90, {"run_date": "2026-11-03"})
> print(result)    # "2"
> ```
>
> **Why it matters:**
>
> - A pipeline **Notebook activity** passes values through *Base parameters*. They land in a cell injected right after the parameter cell, overriding the defaults.
> - The pipeline reads the result with `@activity('<activity name>').output.result.exitValue`. It's always a **string**.
> - `notebookutils.notebook.exit()` ends the activity **successfully**, even when called from an error branch. To make the pipeline activity fail, `raise` an exception.
> - `notebookutils.notebook.runMultiple()` runs several notebooks in parallel or as a dependency DAG in one session.

## F09 · Streaming windowed aggregation with a watermark

**You know (T-SQL):** `GROUP BY DATEADD(second, DATEDIFF(second, 0, ts) / 10 * 10, 0)`, but run forever on a table that never stops growing.

**Task:** Use the built-in `rate` source (it emits `timestamp` and `value` rows, so no Event Hub is needed). Compute 10-second tumbling-window counts and average temperature per device with a 30-second watermark, and stream the result into the Delta table `drill_stream_agg`.

```python
events = (spark.readStream.format("rate").option("rowsPerSecond", 10).load()
    .withColumn("device_id", F.concat(F.lit("dev-"), (F.col("value") % 3).cast("string")))
    .withColumn("temperature", F.lit(20.0) + (F.col("value") % 17) * 0.5))
```

Expected result: after about a minute, the table has windows with roughly 33 readings per device. No rows appear for the first ~40 seconds.

> [!success]- Solution
>
> ```python
> agg = (events
>     .withWatermark("timestamp", "30 seconds")
>     .groupBy(F.window("timestamp", "10 seconds"), "device_id")
>     .agg(F.count("*").alias("readings"), F.avg("temperature").alias("avg_temp"))
>     .select(F.col("window.start").alias("window_start"),
>             F.col("window.end").alias("window_end"),
>             "device_id", "readings", "avg_temp"))
>
> q = (agg.writeStream
>     .format("delta")
>     .outputMode("append")
>     .option("checkpointLocation", "Files/checkpoints/drill_stream_agg")
>     .toTable("drill_stream_agg"))
>
> # ...wait ~60 seconds...
> spark.read.table("drill_stream_agg").orderBy("window_start").show()
> q.stop()
> ```
>
> **Why it matters:**
>
> - In **append** mode, a window is written only once the watermark passes its end, so it can never change again. That's the ~40-second delay.
> - Remove `withWatermark` and the query fails to start: append mode with a streaming aggregation **requires** a watermark.
> - Window spellings: tumbling = `F.window(ts, "10 seconds")`, hopping = `F.window(ts, "10 seconds", "5 seconds")`, session = `F.session_window(ts, "5 seconds")`.

## F10 · Incremental Delta-to-Delta stream with availableNow

**You know (T-SQL):** a scheduled job that loads only rows added since its last run, tracked in a control table.

**Task:** Copy `drill_orders` to a separate source table `drill_orders_src`, so this drill can append to it safely. Stream non-cancelled rows from it into `drill_orders_stream_copy` with `trigger(availableNow=True)`. Run it, append one new order to the source, then run the **same cell** again.

Expected result: the first run writes 7 rows. The second run processes **only** the new row, giving 8.

> [!success]- Solution
>
> ```python
> orders.write.format("delta").mode("overwrite").saveAsTable("drill_orders_src")
>
> def run_incremental():
>     q = (spark.readStream.table("drill_orders_src")
>         .filter(F.col("status") != "Cancelled")
>         .writeStream
>         .format("delta")
>         .option("checkpointLocation", "Files/checkpoints/drill_orders_stream_copy")
>         .trigger(availableNow=True)
>         .toTable("drill_orders_stream_copy"))
>     q.awaitTermination()
>
> run_incremental()
> spark.createDataFrame(
>     [(1009, "C002", datetime(2026, 11, 7, 9, 0), "Mouse", 2, 25.0, "Shipped", datetime(2026, 11, 7, 9, 1))],
>     orders.schema).write.mode("append").saveAsTable("drill_orders_src")
> run_incremental()
> spark.read.table("drill_orders_stream_copy").count()    # 8
> ```
>
> **Why it matters:**
>
> - The **checkpoint** replaces your watermark control table. It records which Delta versions were already processed, and deleting it reprocesses everything.
> - `availableNow` processes everything new and then **stops**, so a scheduled notebook can use streaming bookkeeping at batch cost.
> - A Delta streaming source expects **append-only** changes. An `UPDATE`, `DELETE`, or `overwrite` on the source breaks the stream unless you set `.option("skipChangeCommits", "true")`.

## F11 · Streaming upsert with foreachBatch

**You know (T-SQL):** `MERGE`. Streaming sinks can't `MERGE` directly.

**Task:** Stream `drill_orders_src` into `drill_orders_latest`, keeping **one row per order with the latest `ingested_at`**. Create the target empty first.

Expected result: one row per order (8, including `1009` from F10), with `1003 = Shipped`.

> [!success]- Solution
>
> ```python
> spark.read.table("drill_orders_src").limit(0) \
>     .write.format("delta").mode("overwrite").saveAsTable("drill_orders_latest")
>
> def upsert(batch_df, batch_id):
>     latest = (batch_df.withColumn("rn", F.row_number().over(latest_first))
>                       .filter("rn = 1").drop("rn"))           # dedup WITHIN the micro-batch
>     (DeltaTable.forName(spark, "drill_orders_latest").alias("t")
>         .merge(latest.alias("s"), "t.order_id = s.order_id")
>         .whenMatchedUpdateAll(condition="s.ingested_at > t.ingested_at")
>         .whenNotMatchedInsertAll()
>         .execute())
>
> (spark.readStream.table("drill_orders_src")
>     .writeStream
>     .foreachBatch(upsert)
>     .option("checkpointLocation", "Files/checkpoints/drill_orders_latest")
>     .trigger(availableNow=True)
>     .start()
>     .awaitTermination())
> ```
>
> **Why it matters:** `foreachBatch` gives you each micro-batch as a normal DataFrame, so any batch API works on it, including `MERGE`. The in-batch dedup matters: the first batch contains **both** `1003` rows, and without it the MERGE fails exactly like F03. The `ingested_at` condition stops an older, late-arriving event from overwriting a newer one.

## F12 · Streaming dedup with a watermark

**You know (T-SQL):** `SELECT DISTINCT`, on a stream that never ends.

**Task:** Stream `drill_orders_src` into `drill_orders_dedup_stream`, dropping duplicate orders. Keep state bounded with a 1-day watermark on `order_ts`.

Expected result: 8 rows. Order `1003` appears once, but its status may be **either** `Pending` or `Shipped`.

> [!success]- Solution
>
> ```python
> (spark.readStream.table("drill_orders_src")
>     .withWatermark("order_ts", "1 day")
>     .dropDuplicates(["order_id", "order_ts"])     # include the event-time column
>     .writeStream
>     .format("delta")
>     .option("checkpointLocation", "Files/checkpoints/drill_orders_dedup_stream")
>     .trigger(availableNow=True)
>     .toTable("drill_orders_dedup_stream")
>     .awaitTermination())
> ```
>
> **Why it matters:**
>
> - Without a watermark, streaming `dropDuplicates` keeps every key it has ever seen **in state forever**. Memory grows without bound.
> - Including the watermarked event-time column in the dedup keys is what lets Spark expire old state.
> - Streaming dedup keeps the **first row seen**, not the latest. When the requirement is "latest version wins," use F11's `foreachBatch` + MERGE instead.

---

## Exam-Style Questions

### Question 1: Upserting a Stream

**Question** *(Medium)*:

A Structured Streaming query reads change events from an Eventstream and must keep a Delta table holding only the latest version of each customer row. Which approach works?

A. `.writeStream.format("delta").outputMode("update").toTable("customers")`  
B. `.writeStream.foreachBatch(fn)`, where `fn` runs a Delta `MERGE` against each micro-batch  
C. `.writeStream.format("delta").outputMode("complete").toTable("customers")`  
D. `.writeStream.format("delta").option("replaceWhere", "1=1").toTable("customers")`  

> [!success]- Answer
> **B. `.writeStream.foreachBatch(fn)`, where `fn` runs a Delta `MERGE` against each micro-batch**
>
> Delta's streaming sink writes rows in append or complete mode; it never matches rows by key, so neither A nor C can upsert (`complete` rewrites the whole result of an aggregation). `replaceWhere` is a batch overwrite option. Only `foreachBatch` exposes each micro-batch to the batch `MERGE` API.

### Question 2: Reloading One Day

**Question** *(Medium)*:

A notebook reloads a complete day of sales into a Delta table partitioned by `sale_date`. Re-running it for the same day must not duplicate data or touch other days. What's the simplest correct write?

A. `df.write.mode("append").saveAsTable("sales")`  
B. `df.write.mode("overwrite").saveAsTable("sales")`  
C. `df.write.mode("overwrite").option("replaceWhere", "sale_date = '2026-11-03'").saveAsTable("sales")`  
D. `df.write.mode("ignore").saveAsTable("sales")`  

> [!success]- Answer
> **C. `df.write.mode("overwrite").option("replaceWhere", "sale_date = '2026-11-03'").saveAsTable("sales")`**
>
> `replaceWhere` scopes the overwrite to the matching partition, and it's idempotent. A appends duplicates on every re-run. B wipes every other day. D (`ignore`) does nothing at all when the table already exists.

### Question 3: MERGE Error

**Question** *(Hard)*:

A daily `MERGE INTO silver.orders USING staged ON t.order_id = s.order_id` started failing with "multiple source rows matched and attempted to modify the same target row." What should you change?

A. Switch the `MERGE` to `mode("append")`  
B. Deduplicate `staged` to one row per `order_id` (for example `row_number()` over `order_id` ordered by the change timestamp, keep 1) before the `MERGE`  
C. Run `OPTIMIZE silver.orders` before the `MERGE`  
D. Add `.option("mergeSchema", "true")` to the `MERGE`  

> [!success]- Answer
> **B. Deduplicate `staged` to one row per `order_id` before the `MERGE`**
>
> The error means the **source** has more than one row for a target key, so Delta can't decide which one wins. Deduping the source with a deterministic "latest wins" rule fixes it. Appending would load duplicates, `OPTIMIZE` only compacts files, and `mergeSchema` is about columns, not rows.

### Question 4: Reading a Notebook's Result in a Pipeline

**Question** *(Easy)*:

A notebook ends with `notebookutils.notebook.exit(str(row_count))`. A later pipeline activity needs that value. Which expression returns it?

A. `@activity('Load Orders').output.result.exitValue`  
B. `@pipeline().parameters.row_count`  
C. `@activity('Load Orders').output.firstRow.row_count`  
D. `@variables('exitValue')`  

> [!success]- Answer
> **A. `@activity('Load Orders').output.result.exitValue`**
>
> The Notebook activity surfaces the exit string under `output.result.exitValue`. B reads a pipeline parameter, not an activity output. C (`firstRow`) is the Lookup activity's output shape. D reads a pipeline variable that nothing has set.

---

## Exam Tips

> [!tip] Exam Tips
>
> - Idempotent: `overwrite`, `overwrite` + `replaceWhere`, `MERGE`. Not idempotent: `append`
> - "Upsert from a stream" → `foreachBatch` + `MERGE`, every time
> - Append output mode + aggregation → needs `withWatermark`
> - "Process only new data then stop" → `trigger(availableNow=True)` with a checkpoint
> - `notebookutils.notebook.exit()` = success with a string value; `raise` = failure

## Key Takeaways

- Delta gives Lakehouse tables warehouse-like operations: `MERGE`, time travel, `RESTORE`, schema enforcement, and opt-in evolution
- `MERGE` and `foreachBatch` both depend on a source deduplicated to one row per key
- Streaming state (windows, dedup) is bounded by watermarks, and progress is tracked by checkpoints
- Notebooks take parameters through a toggled parameter cell and hand values back through `exit()`

## Related Topics

- [05-Loading Patterns: Full and Incremental Loads](../../05-loading-patterns/01-full-incremental-loads.md)
- [08-Streaming Data: Spark Structured Streaming](../../08-streaming-data/03-spark-structured-streaming.md)
- [04-Orchestration: Orchestration Patterns](../../04-orchestration/03-orchestration-patterns.md)
- [11-Performance Optimization: Lakehouse Optimization](../../11-performance-optimization/01-lakehouse-optimization.md)

## Official Documentation

- [Lakehouse and Delta Lake tables](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-and-delta-tables)
- [NotebookUtils for Fabric](https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-utilities)
- [Structured Streaming Programming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Delta Lake: Table batch reads and writes](https://docs.delta.io/latest/delta-batch.html)

---

**[← Previous](./01-pyspark-fundamentals.md) | [↑ Back to Drills](./drills.md) | [Next →](./03-kql-fundamentals.md)**
