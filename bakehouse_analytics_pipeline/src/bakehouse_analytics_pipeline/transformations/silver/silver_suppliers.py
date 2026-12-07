"""Silver layer: deduplicated, standardized supplier reference data.

The approved flag ('Y'/'N') is normalized to a boolean for downstream consumers.
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim


@dp.expect_or_drop("valid_supplier_id", "supplier_id IS NOT NULL")
@dp.expect("approved_is_boolean", "approved IS NOT NULL")
@dp.materialized_view(
    name="workspace.bakehouse_silver.silver_suppliers",
    comment="Cleansed supplier dimension: deduplicated on supplier_id, approved flag normalized.",
)
def silver_suppliers():
    return (
        spark.read.table("workspace.bakehouse_bronze.bronze_suppliers")
        .dropDuplicates(["supplierID"])
        .select(
            col("supplierID").alias("supplier_id"),
            trim(col("name")).alias("supplier_name"),
            trim(col("ingredient")).alias("ingredient"),
            trim(col("continent")).alias("continent"),
            trim(col("city")).alias("city"),
            trim(col("district")).alias("district"),
            col("size").alias("supplier_size"),
            col("longitude"),
            col("latitude"),
            (col("approved") == "Y").alias("approved"),
        )
    )
