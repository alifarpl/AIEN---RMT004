"""Step 7: reconcile Gold with Silver, then record the run as finished.

Each check returns the number of mismatched rows (or 1 for a mismatched total).
"""
from __future__ import annotations

from pipelines.common import finish_run, stage
from pipelines.quality.quality_gate import run_checks

TOTAL_MISMATCH = "SELECT CASE WHEN abs(({a}) - ({b})) > 0.01 THEN 1 ELSE 0 END"

GOLD_CHECKS = {
    # Grain: one row per primary key in every Gold table.
    "grain__order_360": "SELECT count(*) - count(DISTINCT order_id) FROM gold.order_360",
    "grain__customer_daily": "SELECT count(*) - count(DISTINCT (customer_id, metric_date)) FROM gold.customer_daily",
    "grain__product_daily": "SELECT count(*) - count(DISTINCT (product_id, metric_date)) FROM gold.product_daily",
    "grain__channel_campaign_daily":
        "SELECT count(*) - count(DISTINCT (metric_date, sales_channel, campaign_id)) FROM gold.channel_campaign_daily",
    "grain__executive_kpis_daily": "SELECT count(*) - count(DISTINCT metric_date) FROM gold.executive_kpis_daily",
    # Gold vs Silver: nothing gained or lost.
    "orders_match_silver": TOTAL_MISMATCH.format(
        a="SELECT count(*) FROM gold.order_360", b="SELECT count(*) FROM silver.orders"),
    "gmv_matches_silver_items": TOTAL_MISMATCH.format(
        a="SELECT sum(gross_merchandise_value) FROM gold.order_360",
        b="SELECT sum(quantity * unit_price) FROM silver.order_items"),
    "captured_matches_silver_payments": TOTAL_MISMATCH.format(
        a="SELECT sum(captured_payment_amount) FROM gold.order_360",
        b="SELECT sum(amount) FROM silver.payment_events WHERE event_type = 'PAYMENT_CAPTURED'"),
    "units_match_product_daily": TOTAL_MISMATCH.format(
        a="SELECT sum(units_sold) FROM gold.product_daily", b="SELECT sum(quantity) FROM silver.order_items"),
    # Gold vs Gold: the summary tables add up to order_360.
    "exec_net_matches_order_360": TOTAL_MISMATCH.format(
        a="SELECT sum(net_revenue) FROM gold.executive_kpis_daily", b="SELECT sum(net_revenue) FROM gold.order_360"),
    "exec_orders_match_order_360": TOTAL_MISMATCH.format(
        a="SELECT sum(total_orders) FROM gold.executive_kpis_daily", b="SELECT count(*) FROM gold.order_360"),
    "customer_orders_match_order_360": TOTAL_MISMATCH.format(
        a="SELECT sum(order_count) FROM gold.customer_daily", b="SELECT count(*) FROM gold.order_360"),
    # channel_campaign_daily only holds orders linked to a campaign, so compare with those orders.
    "channel_orders_match_order_360": TOTAL_MISMATCH.format(
        a="SELECT sum(attributed_orders) FROM gold.channel_campaign_daily",
        b="SELECT count(*) FROM gold.order_360 o WHERE EXISTS (SELECT 1 FROM silver.web_events w WHERE w.order_id = o.order_id AND w.event_type = 'PURCHASE' AND w.campaign_id IS NOT NULL)"),
    "channel_net_matches_order_360": TOTAL_MISMATCH.format(
        a="SELECT sum(net_revenue) FROM gold.channel_campaign_daily",
        b="SELECT sum(net_revenue) FROM gold.order_360 o WHERE EXISTS (SELECT 1 FROM silver.web_events w WHERE w.order_id = o.order_id AND w.event_type = 'PURCHASE' AND w.campaign_id IS NOT NULL)"),
    # Business rules.
    "net_revenue_formula": """SELECT count(*) FROM gold.order_360
        WHERE net_revenue <> gross_merchandise_value - discount_amount + shipping_revenue - refunded_amount""",
    "refund_not_above_capture": "SELECT count(*) FROM gold.order_360 WHERE refunded_amount > captured_payment_amount",
}

# Known, explainable exceptions: recorded for the report, but they do not stop the run.
GOLD_WARNINGS = {
    # Paid orders whose value (items - discounts + shipping) differs from what was captured.
    "order_value_vs_captured": """SELECT count(*) FROM gold.order_360
        WHERE payment_status = 'CAPTURED'
          AND abs(gross_merchandise_value - discount_amount + shipping_revenue - captured_payment_amount) > 0.01""",
    # Completed refunds on orders that were never captured (capped to 0 in Gold).
    "refund_without_capture": """SELECT count(DISTINCT r.order_id) FROM silver.refund_events r
        JOIN gold.order_360 o USING (order_id)
        WHERE r.event_type = 'REFUND_COMPLETED' AND o.captured_payment_amount = 0""",
}


def validate_gold_and_record(run_id: str) -> None:
    with stage(run_id, "validate_gold_and_record") as counts:
        failed = run_checks(run_id, "gold", GOLD_CHECKS)
        run_checks(run_id, "gold", GOLD_WARNINGS, severity="warning")
        counts["read"], counts["accepted"], counts["rejected"] = (
            len(GOLD_CHECKS), len(GOLD_CHECKS) - len(failed), len(failed))
        if failed:
            raise ValueError("Gold reconciliation failed: " + ", ".join(failed))
    finish_run(run_id, "success")
