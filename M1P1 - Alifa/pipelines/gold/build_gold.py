"""Step 6: Silver -> Gold. Fills the five tables defined in database/schemas/gold.sql.

The rule that prevents fact multiplication: every source is aggregated to the
target grain in its own CTE first, and only then joined (always 1 : 1).
"""
from __future__ import annotations

from pipelines.common import get_connection, scalar, stage

ORDER_360 = """
INSERT INTO gold.order_360 (
    order_id, customer_id, order_date, sales_channel, store_id,
    gross_merchandise_value, discount_amount, shipping_revenue, captured_payment_amount,
    refunded_amount, net_revenue, item_count, unit_quantity, order_status, payment_status,
    return_status, promotion_count, first_order_flag, pipeline_run_id)
WITH items AS (            -- one row per order
    SELECT order_id, sum(quantity * unit_price) AS gmv, sum(item_discount_amount) AS item_discount,
           count(*) AS item_count, sum(quantity) AS units
    FROM silver.order_items GROUP BY order_id
),
promos AS (                -- one row per order
    SELECT order_id, sum(discount_amount) AS promo_discount, count(*) AS promotion_count
    FROM silver.order_promotions GROUP BY order_id
),
payments AS (              -- one row per order; split captures are summed here
    SELECT order_id,
           coalesce(sum(amount) FILTER (WHERE event_type = 'PAYMENT_CAPTURED'), 0) AS captured,
           bool_or(event_type = 'PAYMENT_CAPTURED') AS has_capture,
           bool_or(event_type = 'PAYMENT_FAILED') AS has_failure,
           bool_or(event_type = 'PAYMENT_AUTHORIZED') AS has_auth
    FROM silver.payment_events GROUP BY order_id
),
refunds AS (               -- only completed refunds count as money returned
    SELECT order_id, coalesce(sum(amount) FILTER (WHERE event_type = 'REFUND_COMPLETED'), 0) AS refunded
    FROM silver.refund_events GROUP BY order_id
),
returns AS (               -- latest return event per order
    SELECT DISTINCT ON (order_id) order_id, event_type
    FROM silver.return_events ORDER BY order_id, occurred_at_utc DESC, event_id
),
base AS (
    SELECT o.*,
           coalesce(i.gmv, 0) AS gmv,
           coalesce(i.item_discount, 0) + coalesce(p.promo_discount, 0) AS discount,
           coalesce(pay.captured, 0) AS captured,
           -- a refund can never exceed what was actually captured
           least(coalesce(r.refunded, 0), coalesce(pay.captured, 0)) AS refunded,
           coalesce(i.item_count, 0) AS item_count, coalesce(i.units, 0) AS units,
           coalesce(p.promotion_count, 0) AS promotion_count,
           coalesce(pay.has_capture, false) AS has_capture, coalesce(pay.has_failure, false) AS has_failure,
           coalesce(pay.has_auth, false) AS has_auth, ret.event_type AS return_event,
           row_number() OVER (PARTITION BY o.customer_id ORDER BY o.ordered_at_utc, o.order_id) AS order_seq
    FROM silver.orders o
    LEFT JOIN items i ON i.order_id = o.order_id
    LEFT JOIN promos p ON p.order_id = o.order_id
    LEFT JOIN payments pay ON pay.order_id = o.order_id
    LEFT JOIN refunds r ON r.order_id = o.order_id
    LEFT JOIN returns ret ON ret.order_id = o.order_id
)
SELECT order_id, customer_id, (ordered_at_utc AT TIME ZONE 'UTC')::date, sales_channel, store_id,
       gmv, discount, shipping_revenue, captured, refunded,
       gmv - discount + shipping_revenue - refunded AS net_revenue,
       item_count, units,
       CASE WHEN has_failure AND NOT has_capture THEN 'CANCELLED'  -- never paid
            WHEN return_event IS NOT NULL THEN 'RETURNED'          -- events beat the stale status field
            ELSE status END,
       CASE WHEN has_capture THEN 'CAPTURED' WHEN has_failure THEN 'FAILED'
            WHEN has_auth THEN 'AUTHORIZED' ELSE 'NONE' END,
       CASE return_event WHEN 'RETURN_CLOSED' THEN 'CLOSED' WHEN 'RETURN_RECEIVED' THEN 'RECEIVED'
            WHEN 'RETURN_REQUESTED' THEN 'REQUESTED' ELSE 'NONE' END,
       promotion_count, order_seq = 1, %s
FROM base
"""

CUSTOMER_DAILY = """
INSERT INTO gold.customer_daily (
    customer_id, metric_date, order_count, unit_quantity, gross_revenue, net_revenue, refund_amount,
    return_count, support_contacts, active_channel, new_customer_flag, repeat_customer_flag, pipeline_run_id)
WITH orders AS (           -- one row per customer per day
    SELECT customer_id, order_date AS metric_date, count(*) AS order_count, sum(unit_quantity) AS units,
           sum(gross_merchandise_value) AS gross, sum(net_revenue) AS net, sum(refunded_amount) AS refunds,
           count(*) FILTER (WHERE return_status <> 'NONE') AS returns,
           mode() WITHIN GROUP (ORDER BY sales_channel) AS channel,
           bool_or(first_order_flag) AS is_new
    FROM gold.order_360 GROUP BY customer_id, order_date
),
first_day AS (             -- repeat = the customer already bought on an earlier day
    SELECT customer_id, min(order_date) AS first_date FROM gold.order_360 GROUP BY 1
),
support AS (               -- one row per customer per day
    SELECT customer_id, (occurred_at_utc AT TIME ZONE 'UTC')::date AS metric_date, count(*) AS contacts
    FROM silver.support_events
    WHERE event_type = 'SUPPORT_TICKET_CREATED' AND customer_id IS NOT NULL
    GROUP BY 1, 2
)
SELECT coalesce(o.customer_id, s.customer_id), coalesce(o.metric_date, s.metric_date),
       coalesce(o.order_count, 0), coalesce(o.units, 0), coalesce(o.gross, 0), coalesce(o.net, 0),
       coalesce(o.refunds, 0), coalesce(o.returns, 0), coalesce(s.contacts, 0), o.channel,
       coalesce(o.is_new, false), coalesce(o.metric_date > fd.first_date, false), %s
FROM orders o
FULL OUTER JOIN support s ON s.customer_id = o.customer_id AND s.metric_date = o.metric_date
LEFT JOIN first_day fd ON fd.customer_id = o.customer_id
"""

PRODUCT_DAILY = """
INSERT INTO gold.product_daily (
    product_id, metric_date, active_category, units_sold, order_count, gross_revenue, net_revenue,
    refunded_units, available_inventory, reserved_inventory, stockout_flag, promotion_count, pipeline_run_id)
WITH line AS (             -- one row per order item, with its share of the order's net revenue
    SELECT i.order_id, i.product_id, o.order_date AS metric_date, i.quantity,
           i.quantity * i.unit_price AS gross, o.net_revenue AS order_net,
           i.quantity * i.unit_price - i.item_discount_amount AS basis,
           sum(i.quantity * i.unit_price - i.item_discount_amount) OVER (PARTITION BY i.order_id) AS basis_total,
           row_number() OVER (PARTITION BY i.order_id
                              ORDER BY i.quantity * i.unit_price - i.item_discount_amount DESC, i.order_item_id) AS rk,
           -- fully refunded = paid, and every paid cent came back
           o.captured_payment_amount > 0 AND o.refunded_amount = o.captured_payment_amount AS full_refund
    FROM silver.order_items i JOIN gold.order_360 o ON o.order_id = i.order_id
),
alloc AS (                 -- split order net by item weight, rounded to cents
    SELECT line.*, coalesce(round(order_net * basis / nullif(basis_total, 0), 2), 0) AS share FROM line
),
item AS (                  -- rounding remainder goes to the order's largest item, so items add up to the order
    SELECT alloc.*, share + CASE WHEN rk = 1 THEN order_net - sum(share) OVER (PARTITION BY order_id) ELSE 0 END AS net
    FROM alloc
),
sales AS (                 -- one row per product per day
    SELECT product_id, metric_date, sum(quantity) AS units,
           count(DISTINCT order_id) AS orders,
           sum(gross) AS gross, sum(net) AS net,
           sum(quantity) FILTER (WHERE full_refund) AS refunded_units
    FROM item GROUP BY 1, 2
),
promos AS (                -- distinct promotions on orders containing the product
    SELECT i.product_id, o.order_date AS metric_date, count(DISTINCT op.promotion_id) AS promotion_count
    FROM silver.order_items i
    JOIN gold.order_360 o ON o.order_id = i.order_id
    JOIN silver.order_promotions op ON op.order_id = i.order_id
    GROUP BY 1, 2
),
stock AS (                 -- all locations summed; stockout = no stock at any location
    SELECT product_id, snapshot_date AS metric_date, sum(available_quantity) AS available,
           sum(reserved_quantity) AS reserved, sum(available_quantity) = 0 AS stockout
    FROM silver.inventory_snapshots GROUP BY 1, 2
),
keys AS (SELECT product_id, metric_date FROM sales UNION SELECT product_id, metric_date FROM stock)
SELECT k.product_id, k.metric_date,
       (SELECT c.category_name FROM silver.product_categories c        -- version valid on that day
        WHERE c.product_id = k.product_id
          AND k.metric_date::timestamptz >= c.valid_from_utc AND k.metric_date::timestamptz < c.valid_to_utc
        ORDER BY c.valid_from_utc DESC LIMIT 1),
       coalesce(s.units, 0), coalesce(s.orders, 0), coalesce(s.gross, 0), coalesce(s.net, 0),
       coalesce(s.refunded_units, 0), st.available, st.reserved, st.stockout,
       coalesce(p.promotion_count, 0), %s
FROM keys k
LEFT JOIN sales s ON s.product_id = k.product_id AND s.metric_date = k.metric_date
LEFT JOIN stock st ON st.product_id = k.product_id AND st.metric_date = k.metric_date
LEFT JOIN promos p ON p.product_id = k.product_id AND p.metric_date = k.metric_date
"""

CHANNEL_CAMPAIGN_DAILY = """
INSERT INTO gold.channel_campaign_daily (
    metric_date, sales_channel, campaign_id, campaign_spend, attributed_orders, attributed_customers,
    gross_revenue, net_revenue, refunds, roas, conversion_rate, pipeline_run_id)
WITH attribution AS (      -- one campaign per order, from its PURCHASE event
    SELECT DISTINCT ON (order_id) order_id, campaign_id
    FROM silver.web_events
    WHERE event_type = 'PURCHASE' AND order_id IS NOT NULL AND campaign_id IS NOT NULL
    ORDER BY order_id, occurred_at_utc, event_id
),
orders AS (                -- only orders linked to a campaign; orders without one (all STORE) are left out
    SELECT o.order_date AS metric_date, o.sales_channel, a.campaign_id,
           count(*) AS orders, count(DISTINCT o.customer_id) AS customers,
           sum(o.gross_merchandise_value) AS gross, sum(o.net_revenue) AS net, sum(o.refunded_amount) AS refunds
    FROM gold.order_360 o JOIN attribution a ON a.order_id = o.order_id
    GROUP BY 1, 2, 3
),
spend AS (
    SELECT spend_date AS metric_date, channel AS sales_channel, campaign_id, sum(spend_amount) AS spend
    FROM silver.campaign_spend GROUP BY 1, 2, 3
),
sessions AS (
    SELECT (occurred_at_utc AT TIME ZONE 'UTC')::date AS metric_date, channel AS sales_channel, campaign_id,
           count(DISTINCT session_id) AS sessions
    FROM silver.web_events WHERE campaign_id IS NOT NULL GROUP BY 1, 2, 3
),
joined AS (
    SELECT coalesce(o.metric_date, s.metric_date) AS metric_date,
           coalesce(o.sales_channel, s.sales_channel) AS sales_channel,
           coalesce(o.campaign_id, s.campaign_id) AS campaign_id,
           coalesce(s.spend, 0) AS spend, coalesce(o.orders, 0) AS orders, coalesce(o.customers, 0) AS customers,
           coalesce(o.gross, 0) AS gross, coalesce(o.net, 0) AS net, coalesce(o.refunds, 0) AS refunds
    FROM orders o
    FULL OUTER JOIN spend s
      ON s.metric_date = o.metric_date AND s.sales_channel = o.sales_channel AND s.campaign_id = o.campaign_id
)
SELECT j.metric_date, j.sales_channel, j.campaign_id, j.spend, j.orders, j.customers, j.gross, j.net, j.refunds,
       round(j.net / nullif(j.spend, 0), 4),
       round(j.orders::numeric / nullif(se.sessions, 0), 4),
       %s
FROM joined j
LEFT JOIN sessions se
  ON se.metric_date = j.metric_date AND se.sales_channel = j.sales_channel AND se.campaign_id = j.campaign_id
"""

EXECUTIVE_KPIS_DAILY = """
INSERT INTO gold.executive_kpis_daily (
    metric_date, total_orders, gross_revenue, net_revenue, average_order_value, refund_rate, return_rate,
    repeat_customer_rate, stockout_rate, active_customers, support_contact_rate, data_freshness_utc,
    pipeline_run_id)
WITH daily AS (
    SELECT order_date AS metric_date, count(*) AS orders,
           sum(gross_merchandise_value) AS gross, sum(net_revenue) AS net,
           count(*) FILTER (WHERE refunded_amount > 0) AS refunded_orders,
           count(*) FILTER (WHERE payment_status = 'CAPTURED') AS captured_orders,
           count(*) FILTER (WHERE return_status <> 'NONE'
                 AND order_status IN ('FULFILLED', 'RETURNED')) AS returned_orders,
           -- resolved = delivered to the customer (our documented definition)
           count(*) FILTER (WHERE order_status IN ('FULFILLED', 'RETURNED')) AS resolved_orders,
           count(DISTINCT customer_id) AS customers,
           count(DISTINCT customer_id) FILTER (WHERE order_date > first_date) AS repeat_customers
    FROM gold.order_360
    JOIN (SELECT customer_id, min(order_date) AS first_date FROM gold.order_360 GROUP BY 1) fd USING (customer_id)
    GROUP BY order_date
),
stock AS (
    SELECT metric_date, avg(stockout_flag::int) AS stockout_rate
    FROM gold.product_daily WHERE stockout_flag IS NOT NULL GROUP BY metric_date
),
support AS (
    SELECT (occurred_at_utc AT TIME ZONE 'UTC')::date AS metric_date, count(*) AS tickets
    FROM silver.support_events WHERE event_type = 'SUPPORT_TICKET_CREATED' GROUP BY 1
),
freshness AS (
    SELECT max(ingested_at_utc) AS ts FROM (
        SELECT ingested_at_utc FROM silver.payment_events UNION ALL
        SELECT ingested_at_utc FROM silver.refund_events UNION ALL
        SELECT ingested_at_utc FROM silver.return_events UNION ALL
        SELECT ingested_at_utc FROM silver.support_events UNION ALL
        SELECT ingested_at_utc FROM silver.web_events) e
)
SELECT d.metric_date, d.orders, d.gross, d.net, round(d.net / d.orders, 2),
       coalesce(round(d.refunded_orders::numeric / nullif(d.captured_orders, 0), 4), 0),
       coalesce(round(d.returned_orders::numeric / nullif(d.resolved_orders, 0), 4), 0),
       round(d.repeat_customers::numeric / d.customers, 4),
       coalesce(round(st.stockout_rate, 4), 0),
       d.customers,
       round(coalesce(su.tickets, 0)::numeric / d.orders, 4),
       f.ts, %s
FROM daily d
LEFT JOIN stock st ON st.metric_date = d.metric_date
LEFT JOIN support su ON su.metric_date = d.metric_date
CROSS JOIN freshness f
"""

# Order matters: later tables read gold.order_360 and gold.product_daily.
STEPS = [("order_360", ORDER_360), ("customer_daily", CUSTOMER_DAILY), ("product_daily", PRODUCT_DAILY),
         ("channel_campaign_daily", CHANNEL_CAMPAIGN_DAILY), ("executive_kpis_daily", EXECUTIVE_KPIS_DAILY)]


def build_gold(run_id: str) -> None:
    with stage(run_id, "build_gold") as counts:
        with get_connection() as conn:  # one transaction: Gold is replaced whole, or not at all
            conn.execute("TRUNCATE " + ", ".join(f"gold.{name}" for name, _ in STEPS))
            for _, sql in STEPS:
                conn.execute(sql, (run_id,))
            counts["read"] = scalar(conn, "SELECT count(*) FROM silver.orders")
            counts["accepted"] = sum(scalar(conn, f"SELECT count(*) FROM gold.{name}") for name, _ in STEPS)
            counts["rejected"] = 0
