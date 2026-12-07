"""Gold layer: per-franchise KPIs for executive reporting.

Joins cleansed transactions with the franchise dimension and aggregates revenue,
basket, and customer-engagement metrics per franchise.
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import avg, count, countDistinct, round, sum as sum_


@dp.materialized_view(
    name="workspace.bakehouse_gold.gold_franchise_performance",
    comment="Revenue, basket, and engagement KPIs per franchise (joins silver transactions + franchises).",
    cluster_by=["franchise_id"],
)
def gold_franchise_performance():
    tx = spark.read.table("workspace.bakehouse_silver.silver_transactions")
    fr = spark.read.table("workspace.bakehouse_silver.silver_franchises").select(
        "franchise_id", "franchise_name", "city", "district", "country"
    )
    return (
        tx.join(fr, "franchise_id")
        .groupBy("franchise_id", "franchise_name", "city", "district", "country")
        .agg(
            sum_("total_price").alias("total_revenue"),
            countDistinct("transaction_id").alias("transaction_count"),
            sum_("quantity").alias("total_units_sold"),
            round(avg("total_price"), 2).alias("avg_basket_value"),
            countDistinct("customer_id").alias("unique_customers"),
        )
    )
