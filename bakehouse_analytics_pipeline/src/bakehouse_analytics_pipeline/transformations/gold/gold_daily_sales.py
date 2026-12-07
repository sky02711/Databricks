"""Gold layer: daily revenue trend across all franchises.

Feeds time-series dashboards (revenue per day, active franchises per day).
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import avg, countDistinct, round, sum as sum_


@dp.materialized_view(
    name="workspace.bakehouse_gold.gold_daily_sales",
    comment="Daily revenue, transaction, and basket trend across all franchises.",
    cluster_by=["transaction_date"],
)
def gold_daily_sales():
    return (
        spark.read.table("workspace.bakehouse_silver.silver_transactions")
        .groupBy("transaction_date")
        .agg(
            sum_("total_price").alias("daily_revenue"),
            countDistinct("transaction_id").alias("daily_transactions"),
            round(avg("total_price"), 2).alias("avg_basket_value"),
            countDistinct("franchise_id").alias("active_franchises"),
        )
    )
