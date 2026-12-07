"""Bronze layer: raw franchise reference data ingested incrementally from the source system."""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

SOURCE = "samples.bakehouse.sales_franchises"


@dp.expect("non_null_franchise_id", "franchiseID IS NOT NULL")
@dp.table(
    name="workspace.bakehouse_bronze.bronze_franchises",
    comment="Raw bakehouse franchise records, ingested incrementally with audit metadata.",
)
def bronze_franchises():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(SOURCE))
    )
