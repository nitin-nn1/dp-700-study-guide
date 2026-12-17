---
title: "Drills: PySpark Fundamentals"
type: drills
tags:
  - dp-700
  - drills
  - pyspark
  - t-sql
---

# Drills: PySpark Fundamentals

## Overview

Sixteen T-SQL-to-PySpark translation drills covering the DataFrame operations DP-700 code questions are built from: filtering, computed columns, NULLs, aggregation, joins, window functions, dates, strings, pivots, and Spark SQL. Run the [dataset setup](./drills.md#sample-dataset-setup) first.

> [!abstract]
>
> - P01–P07: the core SELECT / WHERE / GROUP BY / JOIN spellings
> - P08–P10: window functions, including the dedup pattern the exam loves
> - P11–P16: dates, strings, pivot, union, Spark SQL, broadcast joins

> [!tip] What the Exam Tests
>
> - Recognizing the correct DataFrame chain among near-identical options (`&` vs `and`, `==` vs `=`, `how="left_anti"`)
> - Dedup with `row_number()` over a `Window` vs. `dropDuplicates()`, and when each is correct
> - Argument-order and NULL traps where PySpark differs from T-SQL (`datediff`, `date_trunc`, `concat`, `union`)

---

## The Spelling Table

Keep this open while you drill. Every PySpark cell starts with:

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

orders = spark.read.table("drill_orders")
customers = spark.read.table("drill_customers")
```

| T-SQL | PySpark DataFrame |
| :--- | :--- |
| `SELECT a, b` | `.select("a", "b")` |
| `SELECT *, expr AS x` | `.withColumn("x", expr)` |
| `WHERE` | `.filter(...)` or `.where(...)` (identical) |
| `AND` / `OR` / `NOT` | `&` / `\|` / `~`, with ==each condition in parentheses== |
| `ORDER BY a DESC` | `.orderBy(F.col("a").desc())` or `.orderBy(F.desc("a"))` |
| `TOP n` | `.limit(n)` |
| `GROUP BY ... HAVING` | `.groupBy(...).agg(...)` then `.filter(...)` |
| `CASE WHEN` | `F.when(...).when(...).otherwise(...)` |
| `ISNULL` / `COALESCE` | `F.coalesce(...)` |
| `IS NULL` | `.isNull()` (never `== None`) |
| `col AS alias` | `.alias("alias")` |
| Look at results | `.show()` or `display(df)` in a Fabric notebook |

---

## P01 · SELECT, WHERE, ORDER BY, TOP

**You know (T-SQL):**

```sql
SELECT TOP 5 order_id, customer_id, product, unit_price
FROM drill_orders
WHERE status = 'Shipped' AND unit_price >= 100
ORDER BY unit_price DESC;
```

**Write it in PySpark.** Expected result: 3 rows, `1001`, `1006`, `1003` in that order.

> [!success]- Solution
>
> ```python
> (orders
>     .filter((F.col("status") == "Shipped") & (F.col("unit_price") >= 100))
>     .select("order_id", "customer_id", "product", "unit_price")
>     .orderBy(F.col("unit_price").desc())
>     .limit(5)
>     .show())
> ```
>
> **Why it matters:** Python's `and` doesn't work on columns. You need `&`, and each comparison needs its own parentheses because `&` binds tighter than `==`. A missing pair of parentheses is a classic "which snippet is correct" distractor.

## P02 · Computed column + CASE

**You know (T-SQL):**

```sql
SELECT order_id,
       qty * unit_price AS amount,
       CASE WHEN qty * unit_price >= 1000 THEN 'Large'
            WHEN qty * unit_price >= 100  THEN 'Medium'
            ELSE 'Small' END AS size_band
FROM drill_orders;
```

**Write it in PySpark.** Expected result: 8 rows. `1001` = Large, `1003` = Medium (twice), and `1004` / `1007` get a NULL amount but land in **Small**.

> [!success]- Solution
>
> ```python
> (orders
>     .withColumn("amount", F.col("qty") * F.col("unit_price"))
>     .withColumn("size_band",
>         F.when(F.col("amount") >= 1000, "Large")
>          .when(F.col("amount") >= 100, "Medium")
>          .otherwise("Small"))
>     .select("order_id", "amount", "size_band")
>     .show())
> ```
>
> **Why it matters:** NULL behaves exactly as in T-SQL. `NULL >= 1000` is not true, so a NULL amount falls through to `otherwise`. That's a data-quality bug hiding in plain sight, so handle the NULL first (P03). Also note that `withColumn` can reference a column created by an earlier `withColumn` in the same chain, which T-SQL can't do in one `SELECT`.

## P03 · NULL handling

**You know (T-SQL):**

```sql
SELECT order_id, COALESCE(qty, 0) AS qty, unit_price
FROM drill_orders
WHERE unit_price IS NOT NULL;
```

**Write it in PySpark two ways:** once with `F.coalesce`, once with the `df.na` helpers. Expected result: 7 rows (`1007` dropped), `1004` shows `qty = 0`.

> [!success]- Solution
>
> ```python
> # Way 1: column functions (closest to T-SQL)
> (orders
>     .withColumn("qty", F.coalesce(F.col("qty"), F.lit(0)))
>     .filter(F.col("unit_price").isNotNull())
>     .select("order_id", "qty", "unit_price")
>     .show())
>
> # Way 2: DataFrame NA helpers
> (orders
>     .na.fill({"qty": 0})
>     .na.drop(subset=["unit_price"])
>     .select("order_id", "qty", "unit_price")
>     .show())
> ```
>
> **Why it matters:** `F.col("unit_price") == None` compiles but returns nothing, the same as `= NULL` in T-SQL. Use `.isNull()` / `.isNotNull()`. `F.lit(0)` is needed because `coalesce` takes columns, not raw Python values. `fillna` is an alias of `na.fill`, and `dropna` is an alias of `na.drop`; you'll see both on the exam.

## P04 · GROUP BY + HAVING

**You know (T-SQL):**

```sql
SELECT customer_id,
       COUNT(*)              AS order_rows,
       SUM(qty * unit_price) AS revenue,
       AVG(unit_price)       AS avg_price
FROM drill_orders
WHERE status <> 'Cancelled'
GROUP BY customer_id
HAVING SUM(qty * unit_price) > 500
ORDER BY revenue DESC;
```

**Write it in PySpark.** Expected result: 1 row, `C001` with `order_rows = 3` and `revenue = 2400`.

> [!success]- Solution
>
> ```python
> (orders
>     .filter(F.col("status") != "Cancelled")
>     .groupBy("customer_id")
>     .agg(
>         F.count("*").alias("order_rows"),
>         F.sum(F.col("qty") * F.col("unit_price")).alias("revenue"),
>         F.avg("unit_price").alias("avg_price"))
>     .filter(F.col("revenue") > 500)          # HAVING = filter after agg
>     .orderBy(F.desc("revenue"))
>     .show())
> ```
>
> **Why it matters:** C001's real revenue is 1,800, not 2,400. Order `1003` is counted twice because it was ingested twice. That's why dedup (P08) comes before aggregation in every silver-layer pattern. Also: `F.count("*")` counts rows, but `F.count("qty")` skips NULLs, exactly like `COUNT(*)` vs `COUNT(qty)`.

## P05 · COUNT DISTINCT

**You know (T-SQL):**

```sql
SELECT COUNT(DISTINCT customer_id) AS customers,
       COUNT(DISTINCT order_id)    AS orders,
       COUNT(*)                    AS rows
FROM drill_orders;
```

**Write it in PySpark.** Expected result: `5`, `7`, `8`.

> [!success]- Solution
>
> ```python
> orders.agg(
>     F.countDistinct("customer_id").alias("customers"),
>     F.countDistinct("order_id").alias("orders"),
>     F.count("*").alias("rows")
> ).show()
>
> # At scale, when an estimate is acceptable:
> orders.agg(F.approx_count_distinct("customer_id")).show()
> ```
>
> **Why it matters:** `countDistinct` is exact but expensive on billions of rows. `approx_count_distinct` (HyperLogLog) is the performance answer when the scenario says "approximate is fine." KQL's `dcount()` is approximate **by default**, which is the opposite default (see K05).

## P06 · INNER and LEFT JOIN

**You know (T-SQL):**

```sql
SELECT o.order_id, c.name, c.city, o.product
FROM drill_orders o
LEFT JOIN drill_customers c ON o.customer_id = c.customer_id;
```

**Write it in PySpark, then change it to an inner join.** Expected result: left = 8 rows (`1005` has NULL name), inner = 7 rows.

> [!success]- Solution
>
> ```python
> # Join on a column NAME: one customer_id column in the output
> (orders
>     .join(customers, on="customer_id", how="left")
>     .select("order_id", "name", "city", "product")
>     .show())
>
> # Join on an EXPRESSION: both customer_id columns survive, so alias them
> o, c = orders.alias("o"), customers.alias("c")
> (o.join(c, F.col("o.customer_id") == F.col("c.customer_id"), "inner")
>   .select("o.order_id", "c.name", "c.city", "o.product")
>   .show())
> ```
>
> **Why it matters:** `how=` accepts `inner` (the default), `left`, `right`, `full`, `left_semi`, `left_anti`, and `cross`. Joining on an expression keeps **both** key columns, and a later `select("customer_id")` fails with an *ambiguous reference* error. That error shows up in error-resolution questions.

## P07 · NOT EXISTS / EXISTS

**You know (T-SQL):**

```sql
-- Orphan orders: customer key not in the dimension
SELECT * FROM drill_orders o
WHERE NOT EXISTS (SELECT 1 FROM drill_customers c WHERE c.customer_id = o.customer_id);

-- Customers who have at least one order
SELECT * FROM drill_customers c
WHERE EXISTS (SELECT 1 FROM drill_orders o WHERE o.customer_id = c.customer_id);
```

**Write both in PySpark.** Expected result: 1 orphan (`1005` / `C005`), 4 customers.

> [!success]- Solution
>
> ```python
> orders.join(customers, "customer_id", "left_anti").show()     # NOT EXISTS
> customers.join(orders, "customer_id", "left_semi").show()     # EXISTS
> ```
>
> **Why it matters:** `left_anti` is how you detect **late-arriving dimension** keys before loading a fact table (then insert an inferred member). `left_semi` returns only left-side columns and never duplicates left rows, unlike an inner join, which would return C001 three times.

## P08 · ROW_NUMBER dedup (the most tested pattern)

**You know (T-SQL):**

```sql
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingested_at DESC) AS rn
    FROM drill_orders
)
SELECT * FROM ranked WHERE rn = 1;
```

**Write it in PySpark and save the result as `deduped` (later drills use it).** Expected result: 7 rows. Order `1003` shows `Shipped`.

> [!success]- Solution
>
> ```python
> w = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
>
> deduped = (orders
>     .withColumn("rn", F.row_number().over(w))
>     .filter(F.col("rn") == 1)
>     .drop("rn"))
> deduped.show()
> ```
>
> **Why it matters:** Compare the two shortcuts:
>
> - `orders.dropDuplicates(["order_id"])` keeps **an arbitrary** row per key. It might keep `Pending`, which is non-deterministic and wrong for "keep the latest."
> - `orders.dropDuplicates()` (no arguments) only removes rows identical in **every** column. Both `1003` rows survive because status differs.
>
> When an exam scenario says "keep the most recent version," the answer is `row_number()` over a window ordered by a timestamp.

## P09 · LAG and running totals

**You know (T-SQL):**

```sql
SELECT customer_id, order_id, order_ts,
       qty * unit_price AS amount,
       LAG(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts) AS prev_order_ts,
       SUM(qty * unit_price) OVER (PARTITION BY customer_id ORDER BY order_ts
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_revenue
FROM deduped;
```

**Write it in PySpark using `deduped` from P08.** Expected result: C001's `running_revenue` goes 1200 → 1800; C002's goes 75 → 385.

> [!success]- Solution
>
> ```python
> w = Window.partitionBy("customer_id").orderBy("order_ts")
> w_running = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
>
> (deduped
>     .withColumn("amount", F.col("qty") * F.col("unit_price"))
>     .withColumn("prev_order_ts", F.lag("order_ts").over(w))
>     .withColumn("running_revenue", F.sum("amount").over(w_running))
>     .select("customer_id", "order_id", "order_ts", "amount", "prev_order_ts", "running_revenue")
>     .orderBy("customer_id", "order_ts")
>     .show())
> ```
>
> **Why it matters:** `lag`/`lead` need an ordered window but no frame. Aggregates over a window take the frame from `rowsBetween` / `rangeBetween`. A 3-row moving average is `w.rowsBetween(-2, Window.currentRow)`. Same idea as T-SQL, different spelling.

## P10 · Top-N per group with RANK

**You know (T-SQL):**

```sql
WITH r AS (
    SELECT customer_id, order_id, qty * unit_price AS amount,
           DENSE_RANK() OVER (PARTITION BY customer_id ORDER BY qty * unit_price DESC) AS rnk
    FROM deduped
)
SELECT * FROM r WHERE rnk = 1;
```

**Write it in PySpark.** Expected result: one row per customer (5). C001 → `1001`, C002 → `1006`, C005 → `1005`. C003 and C004 each return their only order with a NULL amount.

> [!success]- Solution
>
> ```python
> w = Window.partitionBy("customer_id").orderBy(F.col("amount").desc())
>
> (deduped
>     .withColumn("amount", F.col("qty") * F.col("unit_price"))
>     .withColumn("rnk", F.dense_rank().over(w))
>     .filter("rnk = 1")                 # a SQL string also works inside filter
>     .show())
> ```
>
> **Why it matters:** `row_number` always gives exactly 1 row per group, `rank` leaves gaps after ties (1,1,3), and `dense_rank` doesn't (1,1,2). Spark sorts NULLs **last** for `desc()` and first for `asc()`. Use `desc_nulls_first()` / `asc_nulls_last()` to override.

## P11 · Dates (watch the argument order)

**You know (T-SQL):**

```sql
SELECT o.order_id,
       CAST(o.order_ts AS date)                     AS order_date,
       DATETRUNC(month, o.order_ts)                 AS order_month,
       DATEDIFF(day, c.signup_date, o.order_ts)     AS days_since_signup,
       FORMAT(o.order_ts, 'yyyy-MM')                AS year_month
FROM drill_orders o JOIN drill_customers c ON o.customer_id = c.customer_id;
```

**Write it in PySpark.** Expected result: order `1001` → `2026-11-01`, `2026-11-01 00:00:00`, `655`, `2026-11`.

> [!success]- Solution
>
> ```python
> (orders.join(customers, "customer_id")
>     .select(
>         "order_id",
>         F.to_date("order_ts").alias("order_date"),
>         F.date_trunc("month", "order_ts").alias("order_month"),   # unit FIRST
>         F.datediff("order_ts", "signup_date").alias("days_since_signup"),  # END first
>         F.date_format("order_ts", "yyyy-MM").alias("year_month"))
>     .show())
> ```
>
> **Why it matters:** Two argument-order traps:
>
> - T-SQL is `DATEDIFF(day, start, end)`. PySpark is `F.datediff(end, start)`. Swap them and every value goes negative.
> - `F.date_trunc("month", col)` takes the unit first, but `F.trunc(col, "month")` takes the column first and returns a **date** rather than a timestamp.
>
> Also useful: `F.current_date()`, `F.date_add(col, n)`, `F.year()`, `F.month()`, and `F.dayofweek()`, which returns **1 = Sunday**.

## P12 · Strings (CONCAT isn't concat)

**You know (T-SQL):**

```sql
SELECT customer_id,
       CONCAT(name, ' (', city, ')')        AS label,       -- Dee () for NULL city
       UPPER(LEFT(segment, 3))              AS seg_code,
       CASE WHEN name LIKE 'C%' THEN 1 ELSE 0 END AS starts_with_c
FROM drill_customers;
```

**Write it in PySpark.** Make `label` for C004 come out as `Dee ()`, the same as T-SQL. Expected result: `Ana (Seattle)`, `RET`, ... `Dee ()`, `SMB`.

> [!success]- Solution
>
> ```python
> (customers
>     .select(
>         "customer_id",
>         F.concat(F.col("name"), F.lit(" ("),
>                  F.coalesce(F.col("city"), F.lit("")), F.lit(")")).alias("label"),
>         F.upper(F.substring("segment", 1, 3)).alias("seg_code"),
>         F.when(F.col("name").like("C%"), 1).otherwise(0).alias("starts_with_c"))
>     .show())
> ```
>
> **Why it matters:** T-SQL `CONCAT` treats NULL as an empty string. **Spark `F.concat` returns NULL if any input is NULL**, so without the `coalesce`, Dee's label is NULL. `F.concat_ws(sep, ...)` skips NULLs instead. Other spellings: `F.substring` is 1-based like T-SQL, `F.trim`, `F.length`, `F.regexp_replace`, `F.regexp_extract`, and `F.split(col, ",").getItem(0)`.

## P13 · PIVOT and UNPIVOT

**You know (T-SQL):**

```sql
SELECT customer_id, [Laptop], [Mouse], [Monitor], [Keyboard]
FROM (SELECT customer_id, product, qty FROM deduped) s
PIVOT (SUM(qty) FOR product IN ([Laptop], [Mouse], [Monitor], [Keyboard])) p;
```

**Write it in PySpark.** Expected result: 5 rows. C001 has `Laptop = 1`, `Monitor = 2`, and the other columns NULL.

> [!success]- Solution
>
> ```python
> pivoted = (deduped
>     .groupBy("customer_id")
>     .pivot("product", ["Laptop", "Mouse", "Monitor", "Keyboard"])
>     .agg(F.sum("qty")))
> pivoted.show()
>
> # And back again (Spark 3.4+)
> pivoted.unpivot("customer_id", ["Laptop", "Mouse", "Monitor", "Keyboard"],
>                 "product", "qty").show()
> ```
>
> **Why it matters:** Passing the value list to `pivot()` is optional but avoids an extra job to discover the distinct values, which is a performance detail that shows up as a "most efficient" answer.

## P14 · UNION vs UNION ALL

**You know (T-SQL):**

```sql
SELECT order_id, customer_id FROM drill_orders WHERE customer_id = 'C001'
UNION
SELECT order_id, customer_id FROM drill_orders WHERE product = 'Monitor';
```

**Write it in PySpark.** Expected result: 3 rows (`1001`, `1003`, `1006`). `UNION` removes duplicates.

> [!success]- Solution
>
> ```python
> a = orders.filter(F.col("customer_id") == "C001").select("order_id", "customer_id")
> b = orders.filter(F.col("product") == "Monitor").select("order_id", "customer_id")
>
> a.unionByName(b).distinct().show()     # UNION
> a.unionByName(b).show()                # UNION ALL: 6 rows
> ```
>
> **Why it matters:** Two traps:
>
> - Spark's `union()` behaves like **`UNION ALL`** and does no dedup.
> - `union()` matches columns by **position**, not name. If two DataFrames have the same columns in a different order, values silently land in the wrong columns.
>
> `unionByName()` matches by name, and `allowMissingColumns=True` fills NULLs for columns only one side has.

## P15 · CTEs and Spark SQL

**You know (T-SQL):** the CTE from P08.

**Run that CTE as-is in a notebook, without rewriting it as DataFrame code.** Expected result: the same 7 rows as P08.

> [!success]- Solution
>
> ```python
> df = spark.sql("""
>     WITH ranked AS (
>         SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingested_at DESC) AS rn
>         FROM drill_orders
>     )
>     SELECT * FROM ranked WHERE rn = 1
> """)
> df.show()
>
> # A DataFrame that isn't a table yet? Register it first:
> deduped.createOrReplaceTempView("v_deduped")
> spark.sql("SELECT customer_id, COUNT(*) AS n FROM v_deduped GROUP BY customer_id").show()
> ```
>
> In a Fabric notebook you can also start a cell with `%%sql` and write Spark SQL directly.
>
> **Why it matters:** Your T-SQL skills transfer almost 1:1 to **Spark SQL**, which the exam treats as a valid notebook transformation option. Don't confuse the two engines on the same Lakehouse: the **notebook** runs Spark SQL (read/write), while the Lakehouse's **SQL analytics endpoint** runs T-SQL and is **read-only**.

## P16 · Broadcast join hint

**You know (T-SQL):** join hints like `INNER HASH JOIN`.

**Rewrite P06's inner join so Spark broadcasts the small `customers` table to every executor.** Expected result: same 7 rows. In `.explain()` output, look for `BroadcastHashJoin`.

> [!success]- Solution
>
> ```python
> joined = orders.join(F.broadcast(customers), "customer_id", "inner")
> joined.explain()     # look for BroadcastHashJoin in the physical plan
> joined.show()
> ```
>
> **Why it matters:** Broadcasting a small dimension avoids shuffling the large fact table, which is a top Spark optimization answer. Spark auto-broadcasts tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB by default). `F.broadcast()` forces it when statistics are missing or the table is slightly larger.

---

## Exam Tips

> [!tip] Exam Tips
>
> - Scan answer options for `and`/`or` on columns, `== None`, or a missing `.over(w)`. Those are the broken options
> - "Keep the latest record per key" → `row_number()` over `Window.partitionBy(key).orderBy(ts.desc())`, filter `== 1`
> - "Find fact rows with no matching dimension" → `left_anti`
> - `union()` = `UNION ALL` by position. `unionByName()` is the safe one
> - `F.datediff(end, start)`. The order is reversed from T-SQL

## Key Takeaways

- PySpark DataFrame code is the same relational algebra as T-SQL, written as a method chain
- NULL semantics match T-SQL everywhere **except** `F.concat`, which returns NULL instead of treating NULL as empty
- Window functions need a `Window` spec plus `.over()`; aggregates over windows also need a frame
- Spark SQL lets you reuse T-SQL habits inside notebooks, but it's a different engine from the read-only SQL analytics endpoint

## Related Topics

- [07-Batch Transformation: PySpark Transformations](../../07-batch-transformation/02-pyspark-transformations.md)
- [07-Batch Transformation: Data Quality Patterns](../../07-batch-transformation/05-data-quality-patterns.md)
- [Code Examples: PySpark Transformation Patterns](../code-examples/pyspark/transformation-patterns.md)
- [Cheat Sheet: Language Syntax Map](../cheat-sheets/language-syntax-map.md)

## Official Documentation

- [PySpark DataFrame API reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html)
- [PySpark functions reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [Develop, execute, and manage Microsoft Fabric notebooks](https://learn.microsoft.com/en-us/fabric/data-engineering/author-execute-notebook)

---

**[↑ Back to Drills](./drills.md) | [Next: PySpark in Fabric →](./02-pyspark-fabric-delta-streaming.md)**
