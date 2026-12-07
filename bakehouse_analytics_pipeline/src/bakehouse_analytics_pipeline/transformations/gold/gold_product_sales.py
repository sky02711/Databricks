"""Gold layer: product revenue by country, with a revenue ranking per country.

Answers questions like "which product is the best seller in each country?".
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import col, dense_rank, sum as sum_


@dp.materialized_view(
    name="workspace.bakehouse_gold.gold_product_sales",
    comment="Product revenue and units per country, ranked by revenue within each country.",
    cluster_by=["country", "product"],
)
def gold_product_sales():
    tx = spark.read.table("workspace.bakehouse_silver.silver_transactions")
    fr = spark.read.table("workspace.bakehouse_silver.silver_franchises").select(
        "franchise_id", "country"
    )
    product_sales = (
        tx.join(fr, "franchise_id")
        .groupBy("country", "product")
        .agg(
            sum_("total_price").alias("product_revenue"),
            sum_("quantity").alias("units_sold"),
        )
    )
    rank_window = Window.partitionBy("country").orderBy(col("product_revenue").desc())
    return product_sales.withColumn("revenue_rank", dense_rank().over(rank_window))
