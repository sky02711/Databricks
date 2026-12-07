"""Silver layer: deduplicated, standardized franchise reference data."""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim


@dp.expect_or_drop("valid_franchise_id", "franchise_id IS NOT NULL")
@dp.expect("has_name", "franchise_name IS NOT NULL")
@dp.materialized_view(
    name="workspace.bakehouse_silver.silver_franchises",
    comment="Cleansed franchise dimension: deduplicated on franchise_id, snake_case schema.",
)
def silver_franchises():
    return (
        spark.read.table("workspace.bakehouse_bronze.bronze_franchises")
        .dropDuplicates(["franchiseID"])
        .select(
            col("franchiseID").alias("franchise_id"),
            trim(col("name")).alias("franchise_name"),
            trim(col("city")).alias("city"),
            trim(col("district")).alias("district"),
            col("zipcode").alias("postal_code"),
            trim(col("country")).alias("country"),
            col("size").alias("franchise_size"),
            col("longitude"),
            col("latitude"),
            col("supplierID").alias("supplier_id"),
        )
    )
