---
title: "Drills: Three-Language Rosetta and Spot the Bug"
type: drills
tags:
  - dp-700
  - drills
  - pyspark
  - kql
  - t-sql
  - practice-questions
---

# Drills: Three-Language Rosetta and Spot the Bug

## Overview

A one-page T-SQL / PySpark / KQL rosetta focused on the places where the three languages **disagree**, followed by 12 exam-style "spot the bug" and "which snippet is correct" questions. Use it as the last pass before a mock exam.

> [!abstract]
>
> - A side-by-side rosetta of 24 everyday operations
> - A trap table: defaults and argument orders that differ between the three languages
> - 12 exam-style questions where every wrong option is plausible code

> [!tip] What the Exam Tests
>
> - Recognizing which language a snippet is written in, and which Fabric surface runs it
> - Catching code that is valid syntax but returns the wrong rows
> - Choosing the most efficient correct option when several would work

---

## The Rosetta

| Operation | T-SQL | PySpark | KQL |
| :--- | :--- | :--- | :--- |
| Filter | `WHERE a = 1 AND b > 2` | `.filter((F.col("a") == 1) & (F.col("b") > 2))` | `\| where a == 1 and b > 2` |
| Pick columns | `SELECT a, b` | `.select("a", "b")` | `\| project a, b` |
| Drop a column | *(list the others)* | `.drop("a")` | `\| project-away a` |
| Add a column | `SELECT *, x * 2 AS y` | `.withColumn("y", F.col("x") * 2)` | `\| extend y = x * 2` |
| Rename | `a AS b` | `.withColumnRenamed("a", "b")` | `\| project-rename b = a` |
| CASE | `CASE WHEN ... END` | `F.when(...).otherwise(...)` | `case(...)` / `iff(...)` |
| NULL check | `IS NULL` | `.isNull()` | `isnull()` / ==`isempty()` for strings== |
| Replace NULL | `COALESCE(a, 0)` | `F.coalesce("a", F.lit(0))` | `coalesce(a, 0)` |
| Group | `GROUP BY k` | `.groupBy("k").agg(...)` | `\| summarize ... by k` |
| Having | `HAVING` | `.filter()` after `.agg()` | `\| where` after `summarize` |
| Conditional count | `SUM(CASE WHEN c THEN 1 ELSE 0 END)` | `F.sum(F.when(c, 1).otherwise(0))` | `countif(c)` |
| Distinct count | `COUNT(DISTINCT k)` (exact) | `F.countDistinct("k")` (exact) | `dcount(k)` (==approximate==) / `count_distinct(k)` |
| Sort | `ORDER BY a` (asc default) | `.orderBy("a")` (asc default) | `\| sort by a` (==desc default==) |
| Top N | `TOP 10 ... ORDER BY a DESC` | `.orderBy(F.desc("a")).limit(10)` | `\| top 10 by a desc` |
| Inner join | `INNER JOIN` | `.join(b, "k", "inner")` | `\| join kind=inner (b) on k` (==default is innerunique==) |
| Left join | `LEFT JOIN` | `.join(b, "k", "left")` | `\| join kind=leftouter` / `\| lookup` |
| NOT EXISTS | `WHERE NOT EXISTS (...)` | `.join(b, "k", "left_anti")` | `\| join kind=leftanti` |
| Latest row per key | `ROW_NUMBER() ... = 1` | `F.row_number().over(w)` then `== 1` | `\| summarize arg_max(ts, *) by k` |
| Previous row | `LAG(x) OVER (...)` | `F.lag("x").over(w)` | `prev(x)` on sorted rows |
| Union | `UNION ALL` | `.unionByName(b)` | `union T1, T2` |
| Time bucket | `DATE_BUCKET(minute, 5, ts)` | `F.window("ts", "5 minutes")` | `bin(ts, 5m)` |
| Date diff | `DATEDIFF(day, start, end)` | `F.datediff(end, start)` | `datetime_diff('day', end, start)` |
| Substring | `SUBSTRING(s, 1, 3)` (1-based) | `F.substring("s", 1, 3)` (1-based) | `substring(s, 0, 3)` (==0-based==) |
| JSON array to rows | `CROSS APPLY OPENJSON` | `F.explode(...)` | `\| mv-expand` |

## The Trap Table

| Trap | T-SQL | PySpark | KQL |
| :--- | :--- | :--- | :--- |
| String equality | Collation-dependent (usually case-insensitive) | Case-sensitive | `==` sensitive, `=~` insensitive |
| NULL in string concatenation | `CONCAT` treats NULL as `''` | `F.concat` returns NULL | Strings can't be NULL |
| Default join | Inner | Inner | ==**innerunique**== (dedups left keys) |
| `union` | `UNION` dedups, `UNION ALL` doesn't | `union()` = `UNION ALL` **by position** | `union` = `UNION ALL` |
| Default sort | Ascending | Ascending | **Descending** |
| `DATEDIFF` argument order | `(unit, start, end)` | `(end, start)` | `(unit, end, start)` |
| Boolean AND | `AND` | `&` with parentheses | `and` |
| Equality | `=` | `==` | `==` |

---

## Question 1: Broken Filter

**Question** *(Easy)*:

Which PySpark line returns shipped orders over 100?

A. `orders.filter(F.col("status") == "Shipped" and F.col("amount") > 100)`  
B. `orders.filter(F.col("status") == "Shipped" & F.col("amount") > 100)`  
C. `orders.filter((F.col("status") == "Shipped") & (F.col("amount") > 100))`  
D. `orders.filter(F.col("status") = "Shipped" & F.col("amount") > 100)`  

> [!success]- Answer
> **C. `orders.filter((F.col("status") == "Shipped") & (F.col("amount") > 100))`**
>
> A raises an error because Python's `and` can't combine Column objects. B fails because `&` binds tighter than `==`, so Spark evaluates `"Shipped" & F.col("amount")` first. D uses assignment `=`, which is a syntax error.

---

## Question 2: Oldest First

**Question** *(Easy)*:

An analyst writes `Events | sort by Timestamp | take 10` to get the 10 **oldest** events. What do they actually get?

A. The 10 oldest events  
B. The 10 newest events  
C. 10 arbitrary events, because `take` ignores the sort  
D. An error, because `sort` requires `asc` or `desc`  

> [!success]- Answer
> **B. The 10 newest events**
>
> KQL's `sort by` defaults to **descending**. `take` after a sort returns the first rows of the sorted set, so these are the newest. The fix is `sort by Timestamp asc`, or more simply `top 10 by Timestamp asc`.

---

## Question 3: Zero Rows

**Question** *(Easy)*:

`Products | where Category == "electronics"` returns 0 rows, but the table definitely contains `Electronics`. What fixes it with the least change?

A. `where Category has "electronics"`  
B. `where Category =~ "electronics"`  
C. `where tolower(Category) == "electronics"`  
D. `where Category contains_cs "electronics"`  

> [!success]- Answer
> **B. `where Category =~ "electronics"`**
>
> `==` is case-sensitive in KQL, and `=~` is the case-insensitive equality operator. A also matches values that merely *contain* the term (for example `Consumer Electronics`). C works but wraps the column in a function, which is slower. D is case-sensitive, so it still returns nothing.

---

## Question 4: Disappearing Labels

**Question** *(Medium)*:

`customers.withColumn("label", F.concat("name", F.lit(" - "), "city"))` produces NULL labels for some customers. Why, and what's the fix?

A. `F.concat` requires all arguments to be literals; wrap the columns in `F.lit()`  
B. `F.concat` returns NULL if any input is NULL; use `F.concat_ws(" - ", "name", "city")` or `F.coalesce` the nullable column  
C. The `city` column is the wrong type; cast it to string  
D. `withColumn` can't create string columns; use `select` instead  

> [!success]- Answer
> **B. `F.concat` returns NULL if any input is NULL**
>
> This is a T-SQL-habit trap: T-SQL `CONCAT` treats NULL as an empty string, but Spark's `concat` propagates NULL. `concat_ws` skips NULL inputs.

---

## Question 5: Negative Ages

**Question** *(Medium)*:

A PySpark column `F.datediff("signup_date", "order_date")` returns negative numbers for every row. What happened?

A. The dates are stored as strings  
B. The arguments are reversed: PySpark's `datediff` takes `(end, start)`  
C. `datediff` returns months, not days  
D. The Spark session timezone is wrong  

> [!success]- Answer
> **B. The arguments are reversed**
>
> T-SQL is `DATEDIFF(day, start, end)`. PySpark is `F.datediff(end, start)`, and KQL is `datetime_diff('day', end, start)`. Writing start first, as in T-SQL, gives negative results.

---

## Question 6: Wrong Columns

**Question** *(Medium)*:

`df_2025.union(df_2026)` runs without error, but `customer_id` values appear in the `region` column for the 2026 rows. Both DataFrames have the same columns, in a different order. What's the fix?

A. `df_2025.unionAll(df_2026)`  
B. `df_2025.unionByName(df_2026)`  
C. `df_2025.join(df_2026, how="full")`  
D. `df_2025.union(df_2026).distinct()`  

> [!success]- Answer
> **B. `df_2025.unionByName(df_2026)`**
>
> `union()` (and its alias `unionAll()`) matches columns **by position**. `unionByName()` matches them by name. `distinct()` only removes duplicates; it doesn't fix misaligned columns.

---

## Question 7: Too Few Rows

**Question** *(Hard)*:

```kusto
Telemetry
| join (Devices) on DeviceId
| summarize Readings = count() by Site
```

`Telemetry` has 2 million rows for 400 devices, all of which exist in `Devices`. `Readings` sums to 400. Why?

A. `summarize` drops NULL `Site` values  
B. The default join kind `innerunique` deduplicated `Telemetry` to one row per `DeviceId`  
C. `count()` counts distinct values  
D. The join timed out and returned partial results  

> [!success]- Answer
> **B. The default join kind `innerunique` deduplicated `Telemetry` to one row per `DeviceId`**
>
> Use `join kind=inner`, or better, `Telemetry | lookup Devices on DeviceId`, which is built for a large fact table on the left and a small dimension on the right.

---

## Question 8: Exact Distinct Count

**Question** *(Medium)*:

A billing report in KQL must show the **exact** number of distinct customers per month across ~50 million rows. Which aggregate should it use?

A. `dcount(CustomerId)`  
B. `count_distinct(CustomerId)`  
C. `count(CustomerId)`  
D. `dcountif(CustomerId, true)`  

> [!success]- Answer
> **B. `count_distinct(CustomerId)`**
>
> `dcount` and `dcountif` are HyperLogLog **estimates**, fine for dashboards but not for billing. `count()` counts rows. `count_distinct()` is exact, at a higher cost.

---

## Question 9: The Read-Only Endpoint

**Question** *(Medium)*:

An engineer connects to a Lakehouse's **SQL analytics endpoint** and runs `UPDATE dbo.orders SET status = 'Closed' WHERE order_id = 1003`. It fails. What's the right way to make this change?

A. Grant the engineer the Contributor role on the workspace  
B. Run the same `UPDATE` (or a `MERGE`) as **Spark SQL in a notebook**, which writes to Lakehouse Delta tables  
C. Enable V-Order on the table  
D. Recreate the table in the SQL analytics endpoint with `CREATE TABLE`  

> [!success]- Answer
> **B. Run it as Spark SQL in a notebook**
>
> The SQL analytics endpoint is a **read-only T-SQL** view of Lakehouse tables. Lakehouse data is written by Spark (notebooks, Spark job definitions), Dataflows Gen2, or pipelines. For T-SQL writes, the data would need to live in a **Warehouse** instead.

---

## Question 10: Which Surface?

**Question** *(Medium)*:

Where does this code run?

```sql
OPTIMIZE sales ZORDER BY (customer_id) VORDER;
SELECT * FROM sales VERSION AS OF 12;
```

A. A Fabric Warehouse SQL query editor  
B. A KQL queryset  
C. A Fabric notebook (Spark SQL) attached to the Lakehouse  
D. The Lakehouse SQL analytics endpoint  

> [!success]- Answer
> **C. A Fabric notebook (Spark SQL) attached to the Lakehouse**
>
> `OPTIMIZE ... ZORDER BY ... VORDER` and `VERSION AS OF` are Delta Lake commands in Spark SQL. They look like T-SQL, but neither a Warehouse nor the SQL analytics endpoint accepts them. Warehouse time travel uses `OPTION (FOR TIMESTAMP AS OF ...)`.

---

## Question 11: Fragment Match

**Question** *(Medium)*:

Log lines contain product codes like `KB-77` inside words such as `orderKB-77x`. A KQL query must find every line containing the fragment `KB-77`. Which filter is correct?

A. `where Line has "KB-77"`  
B. `where Line contains "KB-77"`  
C. `where Line == "KB-77"`  
D. `where Line startswith "KB-77"`  

> [!success]- Answer
> **B. `where Line contains "KB-77"`**
>
> `has` matches **whole terms** using the term index. It's faster, but it misses fragments embedded inside a longer token. When the requirement is "anywhere in the string," `contains` is the correct (slower) choice. `==` and `startswith` match the whole value or only its start.

---

## Question 12: Latest Version, Three Languages

**Question** *(Hard)*:

Which option correctly keeps only the latest version of each `order_id` / `OrderId` in all three languages?

A. T-SQL `SELECT DISTINCT *`; PySpark `.dropDuplicates()`; KQL `| distinct *`  
B. T-SQL `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ingested_at DESC) = 1`; PySpark `F.row_number().over(Window.partitionBy("order_id").orderBy(F.desc("ingested_at")))` then `== 1`; KQL `| summarize arg_max(IngestedAt, *) by OrderId`  
C. T-SQL `GROUP BY order_id`; PySpark `.dropDuplicates(["order_id"])`; KQL `| summarize take_any(*) by OrderId`  
D. T-SQL `MAX(ingested_at) GROUP BY order_id`; PySpark `.groupBy("order_id").max("ingested_at")`; KQL `| summarize max(IngestedAt) by OrderId`  

> [!success]- Answer
> **B**
>
> A only removes rows that are identical in every column, so two versions of the same order both survive. C keeps an **arbitrary** row per key. D returns only the key and the max timestamp, not the rest of the row. B is the deterministic "latest row wins" pattern in each language.

---

## Exam Tips

> [!tip] Exam Tips
>
> - First identify the language, then look for the trap from the trap table above
> - KQL's three silent traps: `innerunique` joins, descending sort, case-sensitive `==`
> - PySpark's three silent traps: positional `union`, NULL-propagating `concat`, reversed `datediff`
> - If T-SQL-looking code uses `VERSION AS OF`, `OPTIMIZE`, or `UPDATE SET *`, it's Spark SQL in a notebook

## Key Takeaways

- The three languages express the same relational ideas, and the exam tests the edges where their defaults differ
- When two options both look correct, the difference is usually a default (join kind, sort order, case) or an argument order

## Related Topics

- [Cheat Sheet: Language Syntax Map](../cheat-sheets/language-syntax-map.md)
- [Code Examples: KQL Patterns — T-SQL to KQL Rosetta](../code-examples/kql/kql-patterns.md)
- [07-Batch Transformation: Choosing a Transform Tool](../../07-batch-transformation/01-choosing-transform-tool.md)

## Official Documentation

- [SQL to Kusto query translation](https://learn.microsoft.com/en-us/kusto/query/sql-cheat-sheet)
- [PySpark functions reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [What is the SQL analytics endpoint for a lakehouse?](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-sql-analytics-endpoint)

---

**[← Previous](./04-kql-realtime-intelligence.md) | [↑ Back to Drills](./drills.md)**
