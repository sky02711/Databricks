"""Silver layer: deduplicated customer reviews with standardized columns."""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, to_date, trim


@dp.expect_or_drop("valid_review_id", "review_id IS NOT NULL")
@dp.expect_or_drop("valid_franchise", "franchise_id IS NOT NULL")
@dp.expect("has_text", "review IS NOT NULL AND length(review) > 0")
@dp.materialized_view(
    name="workspace.bakehouse_silver.silver_reviews",
    comment="Cleansed customer reviews: deduplicated on review_id, validated references.",
)
def silver_reviews():
    return (
        spark.read.table("workspace.bakehouse_bronze.bronze_reviews")
        .dropDuplicates(["new_id"])
        .select(
            col("new_id").alias("review_id"),
            col("franchiseID").alias("franchise_id"),
            to_date(col("review_date")).alias("review_date"),
            trim(col("review")).alias("review"),
        )
    )
