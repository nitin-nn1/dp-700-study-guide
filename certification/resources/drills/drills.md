---
title: T-SQL to PySpark and KQL Drills
type: category
tags:
  - dp-700
  - drills
  - pyspark
  - kql
  - t-sql
status: complete
---

# T-SQL to PySpark and KQL Drills

## Overview

Hands-on translation drills for engineers who already write T-SQL and need PySpark and KQL fast enough to pass DP-700. Every drill starts from T-SQL you already know, asks you to write the PySpark or KQL equivalent, and hides the solution in a foldable callout with the exam-relevant gotcha spelled out.

> [!abstract]
>
> - 5 files: PySpark fundamentals, PySpark in Fabric (Delta, notebooks, streaming), KQL fundamentals, KQL for Real-Time Intelligence, and a three-language rosetta with "spot the bug" questions
> - One small shared dataset with deliberate traps (a duplicate order, NULLs, an orphan customer key) so expected results are checkable by eye
> - Every drill lists an **expected result**, so you know immediately whether your answer is right

> [!tip] What the Exam Tests
>
> - DP-700 rarely asks you to write code from a blank page. It shows PySpark, T-SQL, or KQL and asks you to **pick the right snippet, complete a missing line, or spot why it fails**
> - Reading fluency is the goal. Writing each drill once is the fastest way to get there
> - The traps are almost always where PySpark or KQL behave **differently from T-SQL** (join defaults, NULL handling, argument order, case sensitivity). Each drill calls those out

---

## How to Use These Drills

1. Run the **setup** below once (PySpark in a notebook, KQL in a queryset).
2. For each drill, read the T-SQL, then write your version **before** opening the solution. Give yourself 3–5 minutes.
3. Run it and compare against the **Expected result** line.
4. Open the solution even if you got it right: the "Why it matters" note is the part the exam tests.
5. Tick the checkbox in the [progress tracker](#progress-tracker) below. Redo any drill you needed the solution for, two days later.

> [!note] Mental model — translation, not new learning
> You already know *what* you want (filter, join, dedup, window). PySpark and KQL are just two new spellings of the same relational ideas. PySpark reads **inside-out like method chaining on a DataFrame**; KQL reads **top-to-bottom like a Unix pipe** (`table | where | summarize`). Learn the spellings and the handful of places the semantics differ, and you're done.

## Where to Run

| Language | Best option | Free fallback |
| :--- | :--- | :--- |
| PySpark | Fabric notebook attached to a Lakehouse (Fabric trial capacity works) | Local `pip install pyspark delta-spark` handles [01-pyspark-fundamentals.md](./01-pyspark-fundamentals.md); the Fabric-specific drills in file 02 need a real Fabric notebook |
| KQL | KQL queryset attached to an Eventhouse KQL database (you need **Edit** rights for `.create`/`.alter` commands) | The free Azure Data Explorer personal cluster also runs every drill. The read-only `help` cluster's `Samples` database works for query-only drills, but you can't create tables there |

## Sample Dataset Setup

### PySpark (run once in a Fabric notebook)

```python
from datetime import datetime, date
from pyspark.sql import functions as F

customers = spark.createDataFrame([
    ("C001", "Ana",  "Seattle", "Retail",    date(2025, 1, 15)),
    ("C002", "Ben",  "Austin",  "Corporate", date(2025, 3, 2)),
    ("C003", "Chen", "Seattle", "Retail",    date(2025, 6, 20)),
    ("C004", "Dee",  None,      "SMB",       date(2025, 9, 11)),
], "customer_id string, name string, city string, segment string, signup_date date")

orders = spark.createDataFrame([
    (1001, "C001", datetime(2026, 11, 1, 9, 15),  "Laptop",   1,    1200.00, "Shipped",   datetime(2026, 11, 1, 9, 20)),
    (1002, "C002", datetime(2026, 11, 1, 10, 5),  "Mouse",    3,    25.00,   "Shipped",   datetime(2026, 11, 1, 10, 6)),
    (1003, "C001", datetime(2026, 11, 2, 14, 30), "Monitor",  2,    300.00,  "Pending",   datetime(2026, 11, 2, 14, 31)),
    (1003, "C001", datetime(2026, 11, 2, 14, 30), "Monitor",  2,    300.00,  "Shipped",   datetime(2026, 11, 3, 8, 0)),
    (1004, "C003", datetime(2026, 11, 3, 8, 0),   "Keyboard", None, 75.00,   "Shipped",   datetime(2026, 11, 3, 8, 2)),
    (1005, "C005", datetime(2026, 11, 3, 11, 45), "Laptop",   1,    1150.00, "Cancelled", datetime(2026, 11, 3, 11, 50)),
    (1006, "C002", datetime(2026, 11, 4, 16, 20), "Monitor",  1,    310.00,  "Shipped",   datetime(2026, 11, 4, 16, 25)),
    (1007, "C004", datetime(2026, 11, 5, 13, 10), "Mouse",    5,    None,    "Shipped",   datetime(2026, 11, 5, 13, 12)),
], "order_id int, customer_id string, order_ts timestamp, product string, qty int, "
   "unit_price double, status string, ingested_at timestamp")

customers.write.format("delta").mode("overwrite").saveAsTable("drill_customers")
orders.write.format("delta").mode("overwrite").saveAsTable("drill_orders")

# Expected: two Delta tables appear under Tables in the Lakehouse explorer.
```

### KQL (run each command block separately in a KQL queryset)

```kusto
.set-or-append DrillCustomers <|
    datatable(CustomerId: string, Name: string, City: string, Segment: string, SignupDate: datetime)
    [
        "C001", "Ana",  "Seattle", "Retail",    datetime(2025-01-15),
        "C002", "Ben",  "Austin",  "Corporate", datetime(2025-03-02),
        "C003", "Chen", "Seattle", "Retail",    datetime(2025-06-20),
        "C004", "Dee",  "",        "SMB",       datetime(2025-09-11)
    ]
```

```kusto
.set-or-append DrillOrders <|
    datatable(OrderId: int, CustomerId: string, OrderTs: datetime, Product: string,
              Qty: int, UnitPrice: real, Status: string, IngestedAt: datetime)
    [
        1001, "C001", datetime(2026-11-01 09:15), "Laptop",   1,         1200.0,     "Shipped",   datetime(2026-11-01 09:20),
        1002, "C002", datetime(2026-11-01 10:05), "Mouse",    3,         25.0,       "Shipped",   datetime(2026-11-01 10:06),
        1003, "C001", datetime(2026-11-02 14:30), "Monitor",  2,         300.0,      "Pending",   datetime(2026-11-02 14:31),
        1003, "C001", datetime(2026-11-02 14:30), "Monitor",  2,         300.0,      "Shipped",   datetime(2026-11-03 08:00),
        1004, "C003", datetime(2026-11-03 08:00), "Keyboard", int(null), 75.0,       "Shipped",   datetime(2026-11-03 08:02),
        1005, "C005", datetime(2026-11-03 11:45), "Laptop",   1,         1150.0,     "Cancelled", datetime(2026-11-03 11:50),
        1006, "C002", datetime(2026-11-04 16:20), "Monitor",  1,         310.0,      "Shipped",   datetime(2026-11-04 16:25),
        1007, "C004", datetime(2026-11-05 13:10), "Mouse",    5,         real(null), "Shipped",   datetime(2026-11-05 13:12)
    ]
```

```kusto
// Telemetry for the windowing drills: 3 devices, one reading per device every 3 minutes, 4 hours
.set-or-append DrillTelemetry <|
    range i from 0 to 239 step 1
    | extend DeviceId = strcat("dev-0", tostring(i % 3 + 1)),
             Timestamp = datetime(2026-11-10 08:00) + 1m * i,
             Temperature = 20.0 + (i % 17) * 0.5 + iff(i % 3 == 0, 3.0, 0.0)
    | project DeviceId, Timestamp, Temperature
```

> [!warning] Common Mistake
> Highlighting all three KQL blocks and running them together. Management commands (anything starting with `.`) run **one per execution**. Put the cursor inside one block, run it, then move to the next.

### The traps built into the data

| Row | Trap | Drills that hit it |
| :--- | :--- | :--- |
| Order `1003` appears **twice** (Pending, then Shipped later) | Duplicate / late update: naive aggregates double-count it | P04, P08, K04, K10, F03 |
| Order `1004` has `qty` = NULL | NULL arithmetic gives NULL, NULL lands in `ELSE`/`otherwise` | P02, P03, K03 |
| Order `1007` has `unit_price` = NULL | Same, on the other side of the multiplication | P03, K03 |
| Order `1005` references customer `C005`, which doesn't exist | Orphan / late-arriving dimension: inner joins silently drop it | P06, P07, K08, K09 |
| Customer `C004` has NULL city (empty string in KQL) | `CONCAT` vs `concat`, and KQL strings are never NULL | P12, K03 |

## Drill Files

| File | Language | Drills | Pairs with |
| :--- | :--- | :---: | :--- |
| [01-pyspark-fundamentals.md](./01-pyspark-fundamentals.md) | PySpark | 16 | [07-Batch Transformation: PySpark](../../07-batch-transformation/02-pyspark-transformations.md) |
| [02-pyspark-fabric-delta-streaming.md](./02-pyspark-fabric-delta-streaming.md) | PySpark + Spark SQL | 12 + 4 exam-style | [05-Loading Patterns](../../05-loading-patterns/loading-patterns.md), [08-Streaming: Structured Streaming](../../08-streaming-data/03-spark-structured-streaming.md) |
| [03-kql-fundamentals.md](./03-kql-fundamentals.md) | KQL | 16 | [07-Batch Transformation: KQL](../../07-batch-transformation/04-kql-transformations.md) |
| [04-kql-realtime-intelligence.md](./04-kql-realtime-intelligence.md) | KQL + management commands | 12 + 4 exam-style | [08-Streaming: KQL Real-Time](../../08-streaming-data/04-kql-realtime.md), [Windowing Functions](../../08-streaming-data/05-windowing-functions.md) |
| [05-rosetta-and-spot-the-bug.md](./05-rosetta-and-spot-the-bug.md) | All three | Rosetta table + 12 exam-style | The night before any mock exam |

## Suggested Order

| When | Do | Time |
| :--- | :--- | :---: |
| Day 1 | Setup + [01-pyspark-fundamentals.md](./01-pyspark-fundamentals.md) P01–P08 | 1.5 h |
| Day 2 | P09–P16 | 1.5 h |
| Day 3 | [03-kql-fundamentals.md](./03-kql-fundamentals.md) K01–K08 | 1.5 h |
| Day 4 | K09–K16 | 1.5 h |
| Day 5 | [02-pyspark-fabric-delta-streaming.md](./02-pyspark-fabric-delta-streaming.md) | 2 h |
| Day 6 | [04-kql-realtime-intelligence.md](./04-kql-realtime-intelligence.md) | 2 h |
| Day 7 | [05-rosetta-and-spot-the-bug.md](./05-rosetta-and-spot-the-bug.md), then redo every drill you missed | 1.5 h |

> [!tip] Exam Tips
>
> - If a question shows code and you can't tell the language: `|` pipes and `summarize` = KQL; `F.col`, `.withColumn`, `spark.` = PySpark; `SELECT ... FROM` with `VERSION AS OF`, `OPTIMIZE`, or `MERGE ... UPDATE SET *` = Spark SQL, not T-SQL
> - Most wrong answer choices are **valid syntax in the wrong language** (`window()` in KQL, `bin()` in PySpark). Ruling those out is often enough to get the question right

## Progress Tracker

### PySpark fundamentals

- [ ] P01 · P02 · P03 · P04 · P05 · P06 · P07 · P08
- [ ] P09 · P10 · P11 · P12 · P13 · P14 · P15 · P16

### PySpark in Fabric

- [ ] F01 · F02 · F03 · F04 · F05 · F06
- [ ] F07 · F08 · F09 · F10 · F11 · F12
- [ ] Exam-style questions 1–4

### KQL fundamentals

- [ ] K01 · K02 · K03 · K04 · K05 · K06 · K07 · K08
- [ ] K09 · K10 · K11 · K12 · K13 · K14 · K15 · K16

### KQL Real-Time Intelligence

- [ ] R01 · R02 · R03 · R04 · R05 · R06
- [ ] R07 · R08 · R09 · R10 · R11 · R12
- [ ] Exam-style questions 1–4

### Rosetta + spot the bug

- [ ] Questions 1–6
- [ ] Questions 7–12

## Related Resources

- [Code Examples](../code-examples/code-examples.md): complete end-to-end patterns once the drills feel easy
- [Hands-on Labs](../labs/labs.md): Lab 07 (PySpark) and Lab 09 (Eventstream + KQL) use the same skills in a full scenario
- [Cheat Sheet: Language Syntax Map](../cheat-sheets/language-syntax-map.md): the condensed version of the rosetta in file 05

---

**[↑ Back to Overview](../../dp-700-overview.md) | [Start: PySpark Fundamentals →](./01-pyspark-fundamentals.md)**
