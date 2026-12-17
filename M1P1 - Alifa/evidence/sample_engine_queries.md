# Sample engine queries

Every answer reads local PostgreSQL Gold tables built by the Airflow DAG `omnichannel_retail_pipeline`.
Benchmark: `uv run python -m engine.benchmarks.run_benchmark` returns `Summary: 25/25 queries passed`.

## Q02. Which channels had the highest refund rate?

**Gold table:** `gold.order_360`  
**Logic:** Refund rate is refunded orders divided by paid (captured) orders, matching the executive KPI definition.

```sql
SELECT sales_channel, COUNT(*) FILTER (WHERE refunded_amount > 0)::NUMERIC / NULLIF(COUNT(*) FILTER (WHERE captured_payment_amount > 0), 0) AS refund_rate FROM gold.order_360 GROUP BY sales_channel ORDER BY refund_rate DESC NULLS LAST
```

**Result:** 4 rows in total.

| sales_channel | refund_rate |
|---|---|
| MOBILE_APP | 0.2035 |
| WEB | 0.2012 |
| MARKETPLACE | 0.1959 |
| STORE | 0.1911 |

## Q03. How many orders were placed each day?

**Gold table:** `gold.order_360`  
**Logic:** Orders are counted from the one-row-per-order Gold table.

```sql
SELECT order_date, COUNT(*) AS total_orders FROM gold.order_360 GROUP BY order_date ORDER BY order_date
```

**Result:** 90 rows in total; first 5 shown.

| order_date | total_orders |
|---|---|
| 2026-06-22 | 124 |
| 2026-06-23 | 106 |
| 2026-06-24 | 110 |
| 2026-06-25 | 96 |
| 2026-06-26 | 106 |

## Q07. How many customers were active each day?

**Gold table:** `gold.customer_daily`  
**Logic:** Active customers are customers with at least one order on the date.

```sql
SELECT metric_date, COUNT(DISTINCT customer_id) AS active_customers FROM gold.customer_daily WHERE order_count > 0 GROUP BY metric_date ORDER BY metric_date
```

**Result:** 90 rows in total; first 5 shown.

| metric_date | active_customers |
|---|---|
| 2026-06-22 | 121 |
| 2026-06-23 | 101 |
| 2026-06-24 | 108 |
| 2026-06-25 | 94 |
| 2026-06-26 | 104 |

## Q12. What was the daily refund rate?

**Gold table:** `gold.executive_kpis_daily`  
**Logic:** The executive KPI table provides the daily refund rate metric.

```sql
SELECT metric_date, refund_rate FROM gold.executive_kpis_daily ORDER BY metric_date
```

**Result:** 90 rows in total; first 5 shown.

| metric_date | refund_rate |
|---|---|
| 2026-06-22 | 0.1909 |
| 2026-06-23 | 0.2644 |
| 2026-06-24 | 0.2421 |
| 2026-06-25 | 0.2151 |
| 2026-06-26 | 0.2198 |

## Q15. Which orders were fully refunded?

**Gold table:** `gold.order_360`  
**Logic:** Fully refunded orders had a payment captured and got all of it back.

```sql
SELECT order_id, captured_payment_amount, refunded_amount FROM gold.order_360 WHERE captured_payment_amount > 0 AND refunded_amount = captured_payment_amount ORDER BY order_id
```

**Result:** 458 rows in total; first 5 shown.

| order_id | captured_payment_amount | refunded_amount |
|---|---|---|
| ORD-000018 | 1,063.59 | 1,063.59 |
| ORD-000058 | 3,203.06 | 3,203.06 |
| ORD-000077 | 4,028.54 | 4,028.54 |
| ORD-000085 | 880.66 | 880.66 |
| ORD-000091 | 3,095.43 | 3,095.43 |
