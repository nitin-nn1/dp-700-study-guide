---
title: "Drills: KQL for Real-Time Intelligence"
type: drills
tags:
  - dp-700
  - drills
  - kql
  - eventhouse
  - real-time-intelligence
  - windowing
---

# Drills: KQL for Real-Time Intelligence

## Overview

Twelve drills on the KQL that Real-Time Intelligence questions are built on: windowing (tumbling, hopping, session), time series, late data, table management commands, update policies, materialized views, retention and caching, OneLake shortcuts, alert-feeding queries, and query performance. Do [03-kql-fundamentals.md](./03-kql-fundamentals.md) first.

> [!abstract]
>
> - R01–R05: windows and time: `bin()`, hopping by composition, `row_window_session()`, `make-series`, late-arrival checks
> - R06–R10: Eventhouse management: `.create` / `.alter` commands, update policies, materialized views, retention and caching policies, shortcuts
> - R11–R12: an alert-feeding query and a performance rewrite
> - 4 exam-style questions at the end

> [!tip] What the Exam Tests
>
> - Mapping a requirement to a window type, and knowing KQL's spellings (`bin()` for tumbling, `row_window_session()` for session, no native hopping/sliding operator)
> - Choosing between an **update policy** (transform on ingest) and a **materialized view** (continuous aggregation / dedup), and knowing both need **native tables**
> - Retention vs caching policy, and native table vs OneLake shortcut vs accelerated shortcut

---

> [!info] Management commands
> Anything starting with `.` is a management command, roughly KQL's DDL. Run each one **on its own**, and you need **Edit** rights on the KQL database. Queries (no dot) can't create or alter anything.

## R01 · Tumbling window

**You know (T-SQL):** `GROUP BY DeviceId, DATE_BUCKET(minute, 15, Timestamp)`.

**Compute the reading count and average temperature per device in 15-minute tumbling windows, then chart it.** Expected result: 48 rows (16 windows × 3 devices), every window with `Readings = 5`.

> [!success]- Solution
>
> ```kusto
> DrillTelemetry
> | summarize Readings = count(), AvgTemp = avg(Temperature)
>     by DeviceId, Window = bin(Timestamp, 15m)
> | render timechart with (xcolumn = Window, ycolumns = AvgTemp, series = DeviceId)
> ```
>
> **Why it matters:** `bin(Timestamp, 15m)` **is** the tumbling window in KQL. `bin_at(Timestamp, 15m, datetime(2026-11-10 08:05))` aligns buckets to a custom start. Timespan literals: `30s`, `5m`, `1h`, `1d`. The Spark equivalent is `F.window(col, "15 minutes")`, and Eventstream's **Group by** operator has a Tumbling option.

## R02 · Hopping window (by composition)

**You know (T-SQL):** nothing built in, and neither does KQL.

**Task:** Compute 15-minute windows that advance every 5 minutes, so each reading lands in **3** overlapping windows.

Expected result: 150 rows (50 window starts × 3 devices). 138 of them are full windows with `Readings = 5`; the first and last windows per device are partial.

> [!success]- Solution
>
> ```kusto
> let WindowSize = 15m;
> let Hop = 5m;
> DrillTelemetry
> | extend WindowStart = range(bin(Timestamp - WindowSize + Hop, Hop), bin(Timestamp, Hop), Hop)
> | mv-expand WindowStart to typeof(datetime)
> | summarize Readings = count(), AvgTemp = avg(Temperature) by DeviceId, WindowStart
> | sort by DeviceId asc, WindowStart asc
> ```
>
> **Why it matters:** KQL has **no** `hopping()` or `sliding()` operator. An answer option that uses one is invented. The KQL approach is to compose it: compute every window a row belongs to, expand, then `summarize`. In Spark it's one call, `F.window(col, "15 minutes", "5 minutes")`. In Eventstream it's the **Hopping** option of the Group by operator, which is usually the expected answer when the scenario says "no code."

## R03 · Session window

**Task:** Group clicks into sessions that close after **10 minutes** of inactivity (with a 1-hour cap per session). Count the clicks per session.

```kusto
let Clicks = datatable(UserId: string, Ts: datetime, Page: string)
[
    "u1", datetime(2026-11-10 09:00), "/home",
    "u1", datetime(2026-11-10 09:04), "/pricing",
    "u1", datetime(2026-11-10 09:09), "/signup",
    "u1", datetime(2026-11-10 09:40), "/home",
    "u2", datetime(2026-11-10 09:02), "/home",
    "u2", datetime(2026-11-10 09:30), "/docs"
];
Clicks
```

Expected result: 4 sessions. u1 has 3 clicks starting at 09:00 and 1 click at 09:40; u2 has 2 single-click sessions.

> [!success]- Solution
>
> ```kusto
> let Clicks = datatable(UserId: string, Ts: datetime, Page: string)
> [
>     "u1", datetime(2026-11-10 09:00), "/home",
>     "u1", datetime(2026-11-10 09:04), "/pricing",
>     "u1", datetime(2026-11-10 09:09), "/signup",
>     "u1", datetime(2026-11-10 09:40), "/home",
>     "u2", datetime(2026-11-10 09:02), "/home",
>     "u2", datetime(2026-11-10 09:30), "/docs"
> ];
> Clicks
> | sort by UserId asc, Ts asc
> | extend SessionStart = row_window_session(Ts, 1h, 10m, UserId != prev(UserId))
> | summarize Clicks = count(), LastClick = max(Ts) by UserId, SessionStart
> ```
>
> **Why it matters:** `row_window_session(Time, MaxSessionLength, MaxGap, RestartCondition)` returns each row's session start. It needs **sorted** input, and the restart condition keeps users from sharing a session. The Spark equivalent is `F.session_window(col, "10 minutes")`.

## R04 · Time series with make-series

**You know (T-SQL):** a calendar table `LEFT JOIN`ed to your data so that empty buckets still show up.

**Task:** Build a 30-minute average-temperature series per device from 08:00 to 12:00 and chart it.

Expected result: 3 rows (one per device), each holding an 8-element array. The chart shows 3 lines.

> [!success]- Solution
>
> ```kusto
> DrillTelemetry
> | make-series AvgTemp = avg(Temperature) default = real(null)
>     on Timestamp from datetime(2026-11-10 08:00) to datetime(2026-11-10 12:00) step 30m
>     by DeviceId
> | render timechart
> ```
>
> **Why it matters:** `summarize ... by bin()` **skips** buckets that have no data, while `make-series` emits **every** bucket and fills the gaps with `default`. That's what you want for charts and for the `series_*` functions (`series_decompose_anomalies()`, `series_fir()`). The output is arrays, one row per series, which you can flatten with `mv-expand`.

## R05 · Late-arriving data

**Task:** Using `DrillOrders`, flag rows that arrived more than 1 hour after the business event (`IngestedAt - OrderTs`). Then show each row's actual ingestion time into Eventhouse.

Expected result: 1 late row, the `Shipped` version of `1003` (about 17.5 hours late).

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | extend Lateness = IngestedAt - OrderTs
> | where Lateness > 1h
> | project OrderId, Status, OrderTs, IngestedAt, Lateness
> ```
>
> ```kusto
> DrillOrders
> | extend LoadedIntoEventhouse = ingestion_time()
> | project OrderId, OrderTs, LoadedIntoEventhouse
> ```
>
> **Why it matters:** Event time and arrival time are different clocks. Window by **event time** (`OrderTs`) for business correctness. Filter by **ingestion time** (`ingestion_time() > ago(5m)`) for "process what arrived since my last check," so late rows aren't missed. `ingestion_time()` depends on the table's IngestionTime policy, which is on by default for new tables. Late data is also why a dedup should keep the latest *version* (`arg_max`) rather than the first one seen.

## R06 · Table management commands

**You know (T-SQL):** `CREATE TABLE`, `ALTER TABLE ADD`, `INSERT VALUES`, `sp_help`.

**Task:** Create `DrillOrdersArchive (OrderId: int, CustomerId: string, OrderTs: datetime, Amount: real)`, ingest two rows inline, add a `Channel` column, and show the schema.

Expected result: 2 rows. The schema lists 5 columns, and `Channel` is empty for the old rows.

> [!success]- Solution
>
> ```kusto
> .create table DrillOrdersArchive (OrderId: int, CustomerId: string, OrderTs: datetime, Amount: real)
> ```
>
> ```kusto
> .ingest inline into table DrillOrdersArchive <|
> 900,C001,2026-10-01T10:00:00Z,99.5
> 901,C002,2026-10-02T11:30:00Z,240.0
> ```
>
> ```kusto
> .alter-merge table DrillOrdersArchive (Channel: string)
> ```
>
> ```kusto
> DrillOrdersArchive | getschema
> ```
>
> **Why it matters:**
>
> | Command | Behavior |
> | :--- | :--- |
> | `.create table` | Creates the table; fails if it exists with a different schema |
> | `.create-merge table` | Creates it, or adds any missing columns |
> | `.alter-merge table` | Adds columns and never drops any (`.alter table` replaces the whole schema) |
> | `.set-or-append T <\| query` | Appends query results, creating the table if needed |
> | `.append T <\| query` | Appends; the table must already exist |
> | `.set-or-replace T <\| query` | Replaces the table's data |
> | `.ingest inline` | Small test data only; production uses Eventstream, pipelines, or queued ingestion |

## R07 · Update policy (transform on ingest)

**You know (T-SQL):** an `AFTER INSERT` trigger that writes a cleaned copy into another table.

**Task:** Raw JSON lands in `DrillRawEvents (Payload: dynamic)`. Create a typed table `DrillParsedEvents (DeviceId: string, Timestamp: datetime, Temperature: real)` and an **update policy** that fills it automatically on every ingest. Then ingest two events.

Expected result: `DrillParsedEvents` contains 2 typed rows, even though you only wrote to `DrillRawEvents`.

> [!success]- Solution
>
> ```kusto
> .create table DrillRawEvents (Payload: dynamic)
> ```
>
> ```kusto
> .create table DrillParsedEvents (DeviceId: string, Timestamp: datetime, Temperature: real)
> ```
>
> ```kusto
> .create-or-alter function ParseDrillEvents() {
>     DrillRawEvents
>     | project DeviceId    = tostring(Payload.device),
>               Timestamp   = todatetime(Payload.ts),
>               Temperature = toreal(Payload.temp)
> }
> ```
>
> ```kusto
> .alter table DrillParsedEvents policy update
> @'[{"IsEnabled": true, "Source": "DrillRawEvents", "Query": "ParseDrillEvents()", "IsTransactional": true}]'
> ```
>
> ```kusto
> .set-or-append DrillRawEvents <|
>     datatable(Payload: dynamic)
>     [
>         dynamic({"device": "dev-09", "ts": "2026-11-10T09:00:00Z", "temp": 21.5}),
>         dynamic({"device": "dev-09", "ts": "2026-11-10T09:01:00Z", "temp": 22.1})
>     ]
> ```
>
> ```kusto
> DrillParsedEvents
> ```
>
> **Why it matters:**
>
> - The policy lives on the **target** table and names the **source**. When it runs, `DrillRawEvents` inside the function refers only to the **newly ingested batch**, not the whole table.
> - `IsTransactional: true` means a failing transform also fails the source ingestion, so no data slips through untransformed.
> - Update policies are the KQL answer to "parse/clean/route events as they arrive." Like materialized views, they require a **native** source table, not a OneLake shortcut.

## R08 · Materialized view for continuous dedup

**You know (T-SQL):** an indexed view, if it could hold a `ROW_NUMBER` dedup.

**Task:** Create a materialized view `DrillOrdersLatest` that always holds the latest version of each order. Query it two ways. Then append a newer version of `1007` and check that the view picks it up.

Expected result: 7 rows. After the append, `1007` shows `UnitPrice = 22`, and the view still has 7 rows.

> [!success]- Solution
>
> ```kusto
> .create materialized-view with (backfill = true) DrillOrdersLatest on table DrillOrders
> {
>     DrillOrders
>     | summarize arg_max(IngestedAt, *) by OrderId
> }
> ```
>
> ```kusto
> DrillOrdersLatest | count                                  // materialized part + not-yet-processed delta: always fresh
> ```
>
> ```kusto
> materialized_view("DrillOrdersLatest") | count             // materialized part only: fastest, may lag slightly
> ```
>
> ```kusto
> .set-or-append DrillOrders <|
>     datatable(OrderId: int, CustomerId: string, OrderTs: datetime, Product: string,
>               Qty: int, UnitPrice: real, Status: string, IngestedAt: datetime)
>     [ 1007, "C004", datetime(2026-11-05 13:10), "Mouse", 5, 22.0, "Shipped", datetime(2026-11-06 09:00) ]
> ```
>
> ```kusto
> DrillOrdersLatest | where OrderId == 1007
> ```
>
> **Why it matters:** A materialized view continuously applies one `summarize` (`arg_max`, `arg_min`, `take_any`, `count`, `sum`, `avg`, `dcount`, ...) to a source table. `arg_max` dedup and rolling aggregates for dashboards are the two scenarios the exam uses. `backfill = true` processes rows that already exist. Note that this drill adds an 8th raw row to `DrillOrders`, so K04/K10 results change if you rerun them.

## R09 · Retention and caching policies

**You know (T-SQL):** a nightly job that deletes rows older than N days.

**Task:** Keep `DrillTelemetry` for **30 days** total, with the most recent **7 days** in hot cache. Then show both policies.

Expected result: the show commands return `SoftDeletePeriod` = 30 days and a hot `DataHotSpan` of 7 days.

> [!success]- Solution
>
> ```kusto
> .alter-merge table DrillTelemetry policy retention softdelete = 30d
> ```
>
> ```kusto
> .alter table DrillTelemetry policy caching hot = 7d
> ```
>
> ```kusto
> .show table DrillTelemetry policy retention
> ```
>
> ```kusto
> .show table DrillTelemetry policy caching
> ```
>
> **Why it matters:**
>
> - **Retention** decides when data is **deleted**.
> - **Caching** decides how much recent data sits on fast local SSD. Older data is still queryable, just slower. Caching can't exceed retention.
> - "Dashboards query the last week; keep a year for audits" → caching 7d, retention 365d.
> - Both policies can be set at the database level and overridden per table.

## R10 · OneLake shortcut as an external table

**Task:** In your KQL database, choose **New → OneLake shortcut** and point it at the Lakehouse table `drill_orders_silver` from [F03](./02-pyspark-fabric-delta-streaming.md#f03--merge-upsert). Then count its rows and join it to `DrillCustomers`.

Expected result: the count matches the Lakehouse table: 8 after F03, or 7 if you ran F05's `RESTORE`. Column names keep their Lakehouse snake_case.

> [!success]- Solution
>
> ```kusto
> external_table("drill_orders_silver")
> | count
> ```
>
> ```kusto
> external_table("drill_orders_silver")
> | lookup kind=leftouter (DrillCustomers | project customer_id = CustomerId, Name) on customer_id
> | project order_id, customer_id, Name, status
> ```
>
> **Why it matters:** A shortcut is read in place through `external_table()`, with no copy into Eventhouse.
>
> | | Native table | Shortcut | Accelerated shortcut |
> | :--- | :--- | :--- | :--- |
> | Query speed | Fastest | Slower (remote reads) | Near-native (cached and indexed) |
> | Update policy / materialized view | ==Yes== | No | ==No== |
> | Extra Eventhouse storage | Yes | No | Cache only |
>
> Acceleration fixes **speed only**. A scenario that needs a materialized view or update policy needs a native table. Full details are in [08-Streaming: KQL Real-Time](../../08-streaming-data/04-kql-realtime.md#native-tables-vs-onelake-shortcuts).

## R11 · Alert-feeding query

**Task:** Return devices whose average temperature over the **last 15 minutes** is above 26. Use `12:00` on 2026-11-10 as "now," since the sample data is historical. This is the shape of query an **Activator** alert or a real-time dashboard tile runs.

Expected result: 1 row, `dev-01`, with `AvgTemp = 28`.

> [!success]- Solution
>
> ```kusto
> let Now = datetime(2026-11-10 12:00);       // in production: now()
> let Threshold = 26.0;
> DrillTelemetry
> | where Timestamp >= Now - 15m
> | summarize AvgTemp = avg(Temperature), Readings = count() by DeviceId
> | where AvgTemp > Threshold
> ```
>
> **Why it matters:** Alert queries filter on a recent time range **first**, aggregate per entity, and return **only the rows that should fire**. From a KQL queryset or real-time dashboard you can **Set alert** to have Activator evaluate the query on a schedule. Activator can also watch an Eventstream directly, with no KQL needed.

## R12 · Performance rewrite (and a hidden bug)

**Task:** This query is slow **and** wrong. Run it and count the rows, then fix both problems.

```kusto
DrillTelemetry
| join (DrillTelemetry | summarize MaxTemp = max(Temperature) by DeviceId) on DeviceId
| where DeviceId contains "dev-01" and Timestamp > datetime(2026-11-10 10:00)
| project DeviceId, Timestamp, Temperature, MaxTemp
```

Expected result: the original returns **at most 1 row**. The fixed query returns **39 rows** with `MaxTemp = 31`.

> [!success]- Solution
>
> ```kusto
> DrillTelemetry
> | where Timestamp > datetime(2026-11-10 10:00)          // 1. time filter first
> | where DeviceId == "dev-01"                            // 2. exact match, not contains
> | project DeviceId, Timestamp, Temperature              // 3. drop unused columns early
> | lookup kind=inner (
>     DrillTelemetry
>     | summarize MaxTemp = max(Temperature) by DeviceId
>   ) on DeviceId                                         // 4. small dimension-like right side
> ```
>
> **Why it matters:** The bug is the default `innerunique` join from [K08](./03-kql-fundamentals.md#k08--joins-innerunique-the-1-kql-trap). The big telemetry table is on the left, so its `DeviceId` keys were deduplicated down to one row per device before the filter ran. Performance rules the exam tests:
>
> - Filter on the datetime column first.
> - Prefer `==` or `has` over `contains`.
> - `project` early.
> - Put the small side on the left of a `join`, or use `lookup` for small reference data.
> - Use `hint.strategy=shuffle` or `broadcast` only when the scenario calls for it.

---

## Exam-Style Questions

### Question 1: Continuous Dedup

**Question** *(Medium)*:

IoT events stream into a native Eventhouse table, and devices often resend the same event. A Power BI report must always show only the latest record per `EventId`, with minimal query-time cost. What should you create?

A. An update policy whose query uses `distinct *`  
B. A materialized view: `T | summarize arg_max(IngestedAt, *) by EventId`  
C. A scheduled `.set-or-replace` that rebuilds a deduped table every hour  
D. A query-accelerated OneLake shortcut over the table  

> [!success]- Answer
> **B. A materialized view: `T | summarize arg_max(IngestedAt, *) by EventId`**
>
> A materialized view with `arg_max` keeps the latest row per key continuously and cheaply. An update policy only sees each **new** batch, so it can't dedup against rows that are already stored, and `distinct *` wouldn't catch resends whose timestamps differ anyway. An hourly rebuild is stale and expensive. Acceleration only changes query speed and does no dedup at all.

### Question 2: Transform on Ingest

**Question** *(Medium)*:

Raw JSON events land in `RawEvents`. Analysts need a typed, flattened `Events` table filled automatically as data arrives, with no pipeline or notebook. What do you configure?

A. A materialized view on `RawEvents` that uses `mv-expand`  
B. An update policy on `Events` with `RawEvents` as the source and a function that parses and types the JSON  
C. An `external_table()` over `RawEvents`  
D. A retention policy on `RawEvents`  

> [!success]- Answer
> **B. An update policy on `Events` with `RawEvents` as the source**
>
> Update policies are Eventhouse's transform-on-ingest mechanism: on every ingestion into the source, the function runs over the new rows and writes the result into the target. Materialized views must be built around a `summarize` aggregation, so a row-level `mv-expand` flatten isn't a valid view. `external_table()` reads shortcuts, and retention controls deletion.

### Question 3: Missing Rows

**Question** *(Hard)*:

`Sales | join (Stores) on StoreId` returns one row per store instead of one row per sale. Every `StoreId` in `Sales` exists in `Stores`. What fixes it?

A. Replace `join` with `union`  
B. Add `kind=inner` to the join  
C. Add `| distinct *` after the join  
D. Swap to `join kind=leftanti`  

> [!success]- Answer
> **B. Add `kind=inner` to the join**
>
> The default join kind is `innerunique`, which keeps only one left-side row per join key. `kind=inner` behaves like a T-SQL inner join. Better still, `Sales | lookup Stores on StoreId` is designed exactly for this fact-plus-dimension shape.

### Question 4: Window Type

**Question** *(Easy)*:

A KQL query must compute average CPU per server in consecutive, non-overlapping 10-minute intervals. Which is correct?

A. `Telemetry | summarize avg(Cpu) by ServerId, bin(Timestamp, 10m)`  
B. `Telemetry | summarize avg(Cpu) by ServerId, window(Timestamp, 10m)`  
C. `Telemetry | hopping(Timestamp, 10m) | summarize avg(Cpu) by ServerId`  
D. `Telemetry | summarize avg(Cpu) by ServerId, session_window(Timestamp, 10m)`  

> [!success]- Answer
> **A. `Telemetry | summarize avg(Cpu) by ServerId, bin(Timestamp, 10m)`**
>
> Consecutive, non-overlapping intervals are a tumbling window, and in KQL that's `bin()`. `window()` and `session_window()` are Spark functions, and `hopping()` doesn't exist in any of the three languages.

---

## Exam Tips

> [!tip] Exam Tips
>
> - Tumbling = `bin()`; session = `row_window_session()`; KQL has no hopping or sliding operator, so Eventstream's Group by is the no-code answer for those
> - Transform each event as it arrives → **update policy**. Always-fresh dedup or aggregate → **materialized view**. Both need native tables
> - Retention = delete after N days; caching = keep N days on hot SSD
> - Shortcut → `external_table()`; acceleration fixes speed only

## Key Takeaways

- Windowing in KQL is `summarize ... by bin()` plus a few functions; Eventstream and Spark cover the window types KQL lacks
- Eventhouse automation runs through policies (update, retention, caching) and materialized views, configured with dot-commands
- Real-time queries start with a time filter, aggregate per entity, and return only what an alert or tile needs

## Related Topics

- [08-Streaming Data: KQL Real-Time](../../08-streaming-data/04-kql-realtime.md)
- [08-Streaming Data: Windowing Functions](../../08-streaming-data/05-windowing-functions.md)
- [09-Monitoring: Activator Alerts](../../09-monitoring-alerting/03-activator-alerts.md)
- [11-Performance Optimization: Real-Time Optimization](../../11-performance-optimization/04-realtime-optimization.md)
- [Code Examples: KQL Patterns](../code-examples/kql/kql-patterns.md)

## Official Documentation

- [Update policy overview](https://learn.microsoft.com/en-us/kusto/management/update-policy)
- [Materialized views](https://learn.microsoft.com/en-us/kusto/management/materialized-views/materialized-view-overview)
- [row_window_session()](https://learn.microsoft.com/en-us/kusto/query/row-window-session-function)
- [make-series operator](https://learn.microsoft.com/en-us/kusto/query/make-series-operator)
- [Eventhouse OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/onelake-shortcuts)

---

**[← Previous](./03-kql-fundamentals.md) | [↑ Back to Drills](./drills.md) | [Next →](./05-rosetta-and-spot-the-bug.md)**
