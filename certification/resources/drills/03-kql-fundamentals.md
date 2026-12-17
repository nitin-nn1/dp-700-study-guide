---
title: "Drills: KQL Fundamentals"
type: drills
tags:
  - dp-700
  - drills
  - kql
  - t-sql
  - eventhouse
---

# Drills: KQL Fundamentals

## Overview

Sixteen T-SQL-to-KQL translation drills covering the query language behind Eventhouse, KQL querysets, and Real-Time Intelligence: filtering, `extend`, NULLs vs empty strings, `summarize`, joins and `lookup`, `arg_max` dedup, serialized window functions, `let`, dynamic JSON, and log parsing. Run the [KQL dataset setup](./drills.md#kql-run-each-command-block-separately-in-a-kql-queryset) first.

> [!abstract]
>
> - K01–K07: the core pipe operators, plus the string and datetime functions that differ from T-SQL
> - K08–K11: joins (with the `innerunique` trap), `lookup`, and `arg_max` dedup / top-N per group
> - K12–K16: `prev()` / `row_cumsum`, `let` and stored functions, dynamic JSON, `parse`, and `pivot`

> [!tip] What the Exam Tests
>
> - Reading a KQL pipeline and predicting its output, or picking the right operator (`summarize` vs `extend`, `join` vs `lookup`, `arg_max` vs `distinct`)
> - KQL defaults that differ from T-SQL: `join` = `innerunique`, `sort` = descending, `==` is case-sensitive, `dcount` is approximate, `substring` is 0-based
> - The dedup idiom `summarize arg_max(Timestamp, *) by Key`

---

## The Spelling Table

| T-SQL | KQL |
| :--- | :--- |
| `FROM T` | `T` (the table name starts the query) |
| `WHERE` | `\| where` |
| `SELECT a, b` | `\| project a, b` |
| `SELECT *, expr AS x` | `\| extend x = expr` |
| `SELECT * EXCEPT (a)` *(no T-SQL equivalent)* | `\| project-away a` |
| Rename column | `\| project-rename New = Old` |
| `GROUP BY` + aggregates | `\| summarize agg() by col` |
| `HAVING` | `\| where` placed **after** `summarize` |
| `ORDER BY` | `\| sort by col asc` (`order by` is an alias; the default is ==desc==) |
| `TOP n ... ORDER BY` | `\| top n by col` |
| `TOP n` (any rows) | `\| take n` (`limit` is an alias) |
| `DISTINCT` | `\| distinct a, b` |
| `CASE WHEN` | `case(cond1, val1, cond2, val2, else)` / `iff(cond, a, b)` |
| `CTE` | `let name = ...;` |
| `COUNT(*)` | `count()` |

> [!warning] Common Mistake
> Table names, column names, and function names in KQL are **case-sensitive**. `drillorders | where status == "Shipped"` fails twice. It's `DrillOrders` and `Status`.

---

## K01 · where, project, top

**You know (T-SQL):**

```sql
SELECT TOP 5 OrderId, CustomerId, Product, UnitPrice
FROM DrillOrders
WHERE Status = 'Shipped' AND UnitPrice >= 100
ORDER BY UnitPrice DESC;
```

**Write it in KQL.** Expected result: `1001`, `1006`, `1003`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | where Status == "Shipped" and UnitPrice >= 100
> | project OrderId, CustomerId, Product, UnitPrice
> | top 5 by UnitPrice desc
> ```
>
> **Why it matters:** Comparison is `==`, not `=` (a single `=` only assigns names in `extend`/`project`). Put `where` as early as possible, because Eventhouse prunes data by time and column before it reads anything. `take 5` would return **any** 5 rows with no ordering. `sort by UnitPrice` with no direction sorts **descending**, the opposite of T-SQL.

## K02 · extend + CASE

**You know (T-SQL):**

```sql
SELECT OrderId, Qty * UnitPrice AS Amount,
       CASE WHEN Qty * UnitPrice >= 1000 THEN 'Large'
            WHEN Qty * UnitPrice >= 100  THEN 'Medium'
            ELSE 'Small' END AS SizeBand
FROM DrillOrders;
```

**Write it in KQL.** Expected result: 8 rows. `1004` and `1007` have an empty `Amount` and land in `Small`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | extend Amount = Qty * UnitPrice
> | extend SizeBand = case(Amount >= 1000, "Large",
>                          Amount >= 100,  "Medium",
>                          "Small")
> | project OrderId, Amount, SizeBand
> ```
>
> **Why it matters:** `case()` is a function with alternating condition/value pairs and a final else value. `iff(cond, a, b)` is the two-branch version (`iif` also works). As in T-SQL, a NULL comparison is not true, so NULL amounts fall to the else branch.

## K03 · NULLs vs empty strings

**You know (T-SQL):**

```sql
SELECT OrderId, COALESCE(Qty, 0) AS Qty FROM DrillOrders WHERE UnitPrice IS NOT NULL;
SELECT Name, COALESCE(City, 'Unknown') AS City FROM DrillCustomers;
```

**Write both in KQL.** Expected result: 7 orders with `1004` showing `Qty = 0`. Then 4 customers with Dee's city showing `Unknown`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | where isnotnull(UnitPrice)
> | project OrderId, Qty = coalesce(Qty, 0)
> ```
>
> ```kusto
> DrillCustomers
> | project Name, City = iff(isempty(City), "Unknown", City)
> ```
>
> **Why it matters:** **KQL strings are never NULL.** A missing string is an empty string `""`, so `isnull(City)` is always false and `coalesce(City, "Unknown")` does nothing. Use `isempty()` / `isnotempty()` for strings, and `isnull()` / `isnotnull()` for numbers, datetimes, and dynamic values.

## K04 · summarize + HAVING

**You know (T-SQL):**

```sql
SELECT CustomerId, COUNT(*) AS OrderRows, SUM(Qty * UnitPrice) AS Revenue,
       SUM(CASE WHEN Status = 'Shipped' THEN 1 ELSE 0 END) AS ShippedRows
FROM DrillOrders
WHERE Status <> 'Cancelled'
GROUP BY CustomerId
HAVING SUM(Qty * UnitPrice) > 500
ORDER BY Revenue DESC;
```

**Write it in KQL.** Expected result: 1 row, C001 with `OrderRows = 3`, `Revenue = 2400`, `ShippedRows = 2`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | where Status != "Cancelled"
> | summarize OrderRows = count(),
>             Revenue = sum(Qty * UnitPrice),
>             ShippedRows = countif(Status == "Shipped")
>             by CustomerId
> | where Revenue > 500
> | sort by Revenue desc
> ```
>
> **Why it matters:** `countif`, `sumif`, and `avgif` replace the `SUM(CASE ...)` trick. There's no `HAVING`, because a `where` after `summarize` does the same job. As with the PySpark drill, 2,400 is inflated by the duplicate `1003`, which K10 fixes.

## K05 · COUNT DISTINCT (approximate by default)

**You know (T-SQL):** `SELECT COUNT(DISTINCT CustomerId), COUNT(DISTINCT OrderId), COUNT(*) FROM DrillOrders;`

**Write it in KQL.** Expected result: `5`, `7`, `8`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | summarize Customers = dcount(CustomerId),
>             Orders = dcount(OrderId),
>             Rows = count(),
>             OrdersExact = count_distinct(OrderId)
> ```
>
> **Why it matters:** `dcount()` is an **estimate** (HyperLogLog). It's exact at tiny sizes like this one but can be slightly off on millions of values. When a scenario demands an exact figure (billing, finance), use `count_distinct()`, which costs more. PySpark is the opposite way round: `countDistinct` is exact and you opt in to `approx_count_distinct`.

## K06 · String comparison (case sensitivity, has vs contains)

**You know (T-SQL):** with a case-insensitive collation, `WHERE Product = 'monitor'` matches `Monitor`, and `WHERE Product LIKE '%board%'` matches `Keyboard`.

**Write both in KQL.** Expected result: 3 rows for monitor (`1003` twice, `1006`), and 1 row for board (`1004`). Then try `Product has "board"` and explain why it returns 0.

> [!success]- Solution
>
> ```kusto
> DrillOrders | where Product =~ "monitor"        // case-insensitive equals
> ```
>
> ```kusto
> DrillOrders | where Product contains "board"    // substring, case-insensitive
> ```
>
> **Why it matters:**
>
> | Operator | Meaning | Case |
> | :--- | :--- | :--- |
> | `==` / `!=` | Equals | **Sensitive** |
> | `=~` / `!~` | Equals | Insensitive |
> | `in` / `in~` | In a list | Sensitive / insensitive |
> | `has` | Contains a **whole term** (uses the term index, fast) | Insensitive |
> | `contains` | Contains a substring anywhere (scans, slower) | Insensitive |
> | `startswith` / `endswith` | Prefix / suffix | Insensitive |
>
> `has "board"` returns nothing because `Keyboard` is one term, and `board` is only part of it. On the exam, `has` is the **performance** answer when you're matching whole words, and `contains` is the correct answer when you need a fragment.

## K07 · Datetimes (and the argument-order trap)

**You know (T-SQL):**

```sql
SELECT OrderId,
       CAST(OrderTs AS date)          AS OrderDate,
       DATETRUNC(month, OrderTs)      AS OrderMonth,
       FORMAT(OrderTs, 'yyyy-MM')     AS YearMonth
FROM DrillOrders
WHERE OrderTs BETWEEN '2026-11-02' AND '2026-11-04';
```

**Write it in KQL. Then compute days from each customer's `SignupDate` to their first order.** Expected result: 4 rows (`1003` ×2, `1004`, `1005`). Order `1006` at 16:20 on Nov 4 is **outside** the range. C001's first order is **655** days after signup.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | where OrderTs between (datetime(2026-11-02) .. datetime(2026-11-04))
> | project OrderId,
>           OrderDate = startofday(OrderTs),
>           OrderMonth = startofmonth(OrderTs),
>           YearMonth = format_datetime(OrderTs, "yyyy-MM")
> ```
>
> ```kusto
> DrillOrders
> | summarize FirstOrder = min(OrderTs) by CustomerId
> | join kind=inner DrillCustomers on CustomerId
> | project CustomerId, DaysToFirstOrder = datetime_diff('day', FirstOrder, SignupDate)
> ```
>
> **Why it matters:**
>
> - `between` is inclusive, like T-SQL, so `datetime(2026-11-04)` means **midnight** on Nov 4.
> - `datetime_diff('day', later, earlier)` is positive. That's the **reverse** of T-SQL's `DATEDIFF(day, start, end)`, the same trap as PySpark's `datediff`.
> - Subtracting two datetimes gives a `timespan`, and `(a - b) / 1d` converts it to fractional days.
> - `ago(1h)` = `now() - 1h`, which is how nearly every real-time filter starts. It won't match this fixed 2026 sample data.

## K08 · Joins (innerunique: the #1 KQL trap)

**You know (T-SQL):** `SELECT o.OrderId, c.Name FROM DrillOrders o INNER JOIN DrillCustomers c ON o.CustomerId = c.CustomerId;` returns **7 rows**.

**Run this KQL first and count the rows. Then fix it to return 7, and also write the LEFT JOIN (8 rows) and the NOT EXISTS (1 row).**

```kusto
DrillOrders
| join DrillCustomers on CustomerId
| project OrderId, Name
```

> [!success]- Solution
>
> The query above returns **4 rows**, not 7. With no `kind`, KQL uses `innerunique`, which **deduplicates the left side's join keys** before joining and keeps an arbitrary row per key. That leaves one row each for C001, C002, C003, and C004.
>
> ```kusto
> DrillOrders
> | join kind=inner DrillCustomers on CustomerId              // 7 rows, like T-SQL
> | project OrderId, Name
> ```
>
> ```kusto
> DrillOrders
> | join kind=leftouter DrillCustomers on CustomerId          // 8 rows
> | project OrderId, Name
> ```
>
> ```kusto
> DrillOrders
> | join kind=leftanti DrillCustomers on CustomerId           // 1 row: 1005
> ```
>
> ```kusto
> // Different column names on each side
> DrillOrders
> | join kind=inner (DrillCustomers | project CustId = CustomerId, Name)
>     on $left.CustomerId == $right.CustId
> ```
>
> **Why it matters:** Always write `kind=` explicitly. The other kinds are `leftsemi`, `rightouter`, `fullouter`, `rightanti`, and `rightsemi`. The join output keeps both key columns (the right one is renamed `CustomerId1`), so clean up with `project-away`. Put the **smaller** table on the left for performance.

## K09 · lookup (the dimension join)

**You know (T-SQL):** enriching a fact table with a small dimension via `LEFT JOIN`.

**Rewrite the LEFT JOIN from K08 using `lookup`.** Expected result: 8 rows, a single `CustomerId` column, and an empty `Name` for `1005`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | lookup kind=leftouter DrillCustomers on CustomerId
> | project OrderId, CustomerId, Name, City
> ```
>
> **Why it matters:** `lookup` is designed for **fact (left, big) + dimension (right, small)**. Its default `kind` is `leftouter` (the other option is `inner`), it never repeats the key column, and it's optimized for a small right side. When a scenario says "enrich streaming events with a reference table," `lookup` is the answer.

## K10 · Dedup with arg_max (the most tested KQL pattern)

**You know (T-SQL):** the `ROW_NUMBER() OVER (PARTITION BY OrderId ORDER BY IngestedAt DESC) = 1` CTE.

**Write it in KQL in one line.** Expected result: 7 rows. `1003` shows `Shipped`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | summarize arg_max(IngestedAt, *) by OrderId
> ```
>
> **Why it matters:** `arg_max(ColumnToMaximize, ColumnsToReturn)` returns the whole row (`*`) that holds the max value per group. `arg_min` keeps the earliest, and `take_any(*)` keeps an arbitrary row. You'll see this exact line inside **materialized views** for continuous dedup ([R08](./04-kql-realtime-intelligence.md#r08--materialized-view-for-continuous-dedup)). `distinct` only removes rows that are identical in every column, so it keeps both `1003` rows.

## K11 · Top-N per group

**You know (T-SQL):** `DENSE_RANK() OVER (PARTITION BY CustomerId ORDER BY Amount DESC)`.

**Task:** After deduplicating (K10), return the single most expensive order per customer, ignoring NULL amounts. Then return the **top 2** orders per customer.

Expected result: top-1 gives C001 → `1001`, C002 → `1006`, C005 → `1005`. Top-2 gives 5 rows (C001 and C002 have two orders each, C005 has one).

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | summarize arg_max(IngestedAt, *) by OrderId
> | extend Amount = Qty * UnitPrice
> | where isnotnull(Amount)
> | summarize arg_max(Amount, OrderId, Product) by CustomerId
> ```
>
> ```kusto
> DrillOrders
> | summarize arg_max(IngestedAt, *) by OrderId
> | extend Amount = Qty * UnitPrice
> | where isnotnull(Amount)
> | partition hint.strategy=native by CustomerId (top 2 by Amount desc)
> ```
>
> **Why it matters:** Top-1 per group is just `arg_max`. For top-N, use the `partition` operator, `top-nested`, or the `row_number()` pattern in K12. There's no `OVER (PARTITION BY ...)` clause in KQL.

## K12 · LAG and running totals (serialized rows)

**You know (T-SQL):** `LAG(OrderTs) OVER (PARTITION BY CustomerId ORDER BY OrderTs)` and `SUM(Amount) OVER (... ROWS UNBOUNDED PRECEDING)`.

**Write both in KQL on deduplicated orders.** Expected result: C001's running revenue goes 1200 → 1800, and C002's goes 75 → 385.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | summarize arg_max(IngestedAt, *) by OrderId
> | extend Amount = Qty * UnitPrice
> | sort by CustomerId asc, OrderTs asc
> | extend PrevOrderTs    = iff(prev(CustomerId) == CustomerId, prev(OrderTs), datetime(null)),
>          RunningRevenue = row_cumsum(Amount, CustomerId != prev(CustomerId)),
>          OrderSeq       = row_number(1, CustomerId != prev(CustomerId))
> | project CustomerId, OrderId, OrderTs, Amount, PrevOrderTs, RunningRevenue, OrderSeq
> ```
>
> **Why it matters:** `prev()`, `next()`, `row_cumsum()`, and `row_number()` only work on a **serialized** row set. `sort by` produces one, and so does the `serialize` operator. There's no partition clause: you "restart per group" by passing a condition like `CustomerId != prev(CustomerId)`, and that only works if the rows are sorted by the group key first. Sort the wrong way and the numbers are silently wrong.

## K13 · let, stored functions, union

**You know (T-SQL):** CTEs, views, and `UNION ALL`.

**Task:**

1. Use `let` to define `Deduped` (K10) and a `MinAmount = 100` variable, then return the deduped orders with an amount of at least `MinAmount`.
2. Save the dedup as a stored function `DrillOrdersDeduped()`.
3. Union it with the raw table, tagging which source each row came from.

Expected result: step 1 returns 4 rows (`1001`, `1003`, `1005`, `1006`). Step 3 returns 15 rows.

> [!success]- Solution
>
> ```kusto
> let MinAmount = 100.0;
> let Deduped = DrillOrders | summarize arg_max(IngestedAt, *) by OrderId;
> Deduped
> | where Qty * UnitPrice >= MinAmount
> ```
>
> ```kusto
> .create-or-alter function with (folder = "drills") DrillOrdersDeduped() {
>     DrillOrders
>     | summarize arg_max(IngestedAt, *) by OrderId
> }
> ```
>
> ```kusto
> union withsource = SourceTable DrillOrders, DrillOrdersDeduped()
> | summarize Rows = count() by SourceTable
> ```
>
> **Why it matters:** Each `let` ends with `;`, and the final query has no `let`. In a queryset, **a blank line separates queries**, so a blank line between your `let`s and the query breaks it. Stored functions are KQL's views, and they're also what update policies call (R07). `union` behaves like `UNION ALL` and does no dedup.

## K14 · Dynamic JSON

**You know (T-SQL):** `JSON_VALUE` and `CROSS APPLY OPENJSON`.

**Task:** Return one row per item: `OrderId`, `CustomerId`, `Sku`, `Qty`.

```kusto
let Raw = datatable(Payload: string)
[
    '{"order_id": 2001, "customer": {"id": "C001", "tier": "Gold"}, "items": [{"sku": "A1", "qty": 2}, {"sku": "B7", "qty": 1}]}',
    '{"order_id": 2002, "customer": {"id": "C003", "tier": "Silver"}, "items": [{"sku": "A1", "qty": 5}]}'
];
Raw
```

Expected result: 3 rows.

> [!success]- Solution
>
> ```kusto
> let Raw = datatable(Payload: string)
> [
>     '{"order_id": 2001, "customer": {"id": "C001", "tier": "Gold"}, "items": [{"sku": "A1", "qty": 2}, {"sku": "B7", "qty": 1}]}',
>     '{"order_id": 2002, "customer": {"id": "C003", "tier": "Silver"}, "items": [{"sku": "A1", "qty": 5}]}'
> ];
> Raw
> | extend J = parse_json(Payload)
> | project OrderId = toint(J.order_id), CustomerId = tostring(J.customer.id), Items = J.items
> | mv-expand Item = Items
> | project OrderId, CustomerId, Sku = tostring(Item.sku), Qty = toint(Item.qty)
> ```
>
> **Why it matters:** `parse_json()` (alias `todynamic()`) turns a string into `dynamic`, and dot paths reach inside it. `mv-expand` is KQL's `CROSS APPLY OPENJSON` / PySpark's `explode`. Values pulled from `dynamic` are still `dynamic`, so **cast them** (`tostring`, `toint`, `todatetime`) before you `summarize by` or `join` on them. `evaluate bag_unpack(Col)` turns every property of a bag into its own column.

## K15 · Parse log lines

**You know (T-SQL):** `SUBSTRING` + `CHARINDEX` + `PATINDEX`.

**Task:** Extract `Ts`, `Level`, `Component`, `BatchId`, and `DurationMs` from these lines.

```kusto
let Logs = datatable(Line: string)
[
    "2026-11-10T08:00:01Z ERROR [ingest] Batch 4411 failed after 3 retries",
    "2026-11-10T08:00:05Z INFO [ingest] Batch 4412 completed in 820 ms",
    "2026-11-10T08:01:12Z WARN [merge] Batch 4413 completed in 4100 ms"
];
Logs
```

Expected result: 3 rows. `DurationMs` is empty, `820`, `4100`.

> [!success]- Solution
>
> ```kusto
> let Logs = datatable(Line: string)
> [
>     "2026-11-10T08:00:01Z ERROR [ingest] Batch 4411 failed after 3 retries",
>     "2026-11-10T08:00:05Z INFO [ingest] Batch 4412 completed in 820 ms",
>     "2026-11-10T08:01:12Z WARN [merge] Batch 4413 completed in 4100 ms"
> ];
> Logs
> | parse Line with Ts:datetime " " Level " [" Component "] Batch " BatchId:long " " Rest
> | extend DurationMs = toint(extract(@"in (\d+) ms", 1, Line))
> | project Ts, Level, Component, BatchId, DurationMs
> ```
>
> **Why it matters:** `parse` matches a pattern of literal text and typed columns in one pass. `extract(regex, group, text)` pulls a single regex capture, and `split(Line, " ")[1]` works for simple delimiters. Also note that `substring(text, start, length)` is **0-based** in KQL (`substring("Retail", 0, 3)` = `Ret`), whereas T-SQL and PySpark are 1-based.

## K16 · PIVOT

**You know (T-SQL):** `PIVOT (SUM(Qty) FOR Product IN (...))`.

**Pivot the deduplicated orders: one row per customer, one column per product, summing `Qty`.** Expected result: 5 rows. C001 shows `Laptop = 1` and `Monitor = 2`.

> [!success]- Solution
>
> ```kusto
> DrillOrders
> | summarize arg_max(IngestedAt, *) by OrderId
> | evaluate pivot(Product, sum(Qty), CustomerId)
> ```
>
> **Why it matters:** `evaluate` calls a **plugin**. `pivot`, `bag_unpack`, and `narrow` (for unpivoting) are all plugins rather than operators. The output columns come from the data, so their names aren't known until run time.

---

## Exam Tips

> [!tip] Exam Tips
>
> - A `join` with no `kind=` is `innerunique`: it silently dedups the left keys. Expect a question built on this
> - Latest row per key = `summarize arg_max(Timestamp, *) by Key`
> - `has` = whole-term and fast; `contains` = any substring and slower; `==` = case-sensitive
> - Strings use `isempty()`; numbers and datetimes use `isnull()`
> - `prev()` / `row_cumsum()` need a sorted (serialized) input

## Key Takeaways

- KQL reads top to bottom as a pipe; each operator transforms the previous result
- Most of the semantics match T-SQL; the differences cluster in joins, sort order, string case, empty strings, and 0-based substrings
- `summarize`, `arg_max`, `lookup`, `let`, and `mv-expand` cover most of what the exam shows

## Related Topics

- [07-Batch Transformation: KQL Transformations](../../07-batch-transformation/04-kql-transformations.md)
- [Code Examples: KQL Patterns](../code-examples/kql/kql-patterns.md)
- [Cheat Sheet: Language Syntax Map](../cheat-sheets/language-syntax-map.md)

## Official Documentation

- [Kusto Query Language overview](https://learn.microsoft.com/en-us/kusto/query/)
- [SQL to Kusto query translation](https://learn.microsoft.com/en-us/kusto/query/sql-cheat-sheet)
- [join operator](https://learn.microsoft.com/en-us/kusto/query/join-operator)
- [Query best practices](https://learn.microsoft.com/en-us/kusto/query/best-practices)

---

**[← Previous](./02-pyspark-fabric-delta-streaming.md) | [↑ Back to Drills](./drills.md) | [Next →](./04-kql-realtime-intelligence.md)**
