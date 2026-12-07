"""Bronze layer: raw customer reviews ingested incrementally from the source system."""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

SOURCE = "samples.bakehouse.media_customer_reviews"


@dp.expect("non_null_review_id", "new_id IS NOT NULL")
@dp.table(
    name="workspace.bakehouse_bronze.bronze_reviews",
    comment="Raw bakehouse customer reviews, ingested incrementally with audit metadata.",
)
def bronze_reviews():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(SOURCE))
    )
