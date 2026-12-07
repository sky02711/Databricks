"""Bronze layer: raw customer master data ingested incrementally from the source system."""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

SOURCE = "samples.bakehouse.sales_customers"


@dp.expect("non_null_customer_id", "customerID IS NOT NULL")
@dp.table(
    name="workspace.bakehouse_bronze.bronze_customers",
    comment="Raw bakehouse customer records, ingested incrementally with audit metadata.",
)
def bronze_customers():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(SOURCE))
    )
