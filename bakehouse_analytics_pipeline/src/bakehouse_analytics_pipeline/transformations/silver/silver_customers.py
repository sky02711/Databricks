"""Silver layer: deduplicated, standardized customer master data.

Hard rule: customer_id must be present. Soft rule: email must be present
(so late-breaking data issues are visible without losing records).
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, lower, trim


@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect("has_email", "email_address IS NOT NULL")
@dp.materialized_view(
    name="workspace.bakehouse_silver.silver_customers",
    comment="Cleansed customer dimension: deduplicated on customer_id, standardized casing.",
)
def silver_customers():
    return (
        spark.read.table("workspace.bakehouse_bronze.bronze_customers")
        .dropDuplicates(["customerID"])
        .select(
            col("customerID").alias("customer_id"),
            trim(col("first_name")).alias("first_name"),
            trim(col("last_name")).alias("last_name"),
            lower(trim(col("email_address"))).alias("email_address"),
            trim(col("phone_number")).alias("phone_number"),
            trim(col("address")).alias("address"),
            trim(col("city")).alias("city"),
            trim(col("state")).alias("state"),
            trim(col("country")).alias("country"),
            trim(col("continent")).alias("continent"),
            col("postal_zip_code").alias("postal_code"),
            lower(trim(col("gender"))).alias("gender"),
        )
    )
