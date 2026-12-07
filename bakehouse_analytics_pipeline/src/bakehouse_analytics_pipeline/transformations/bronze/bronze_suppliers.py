"""Bronze layer: raw supplier reference data ingested incrementally from the source system."""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

SOURCE = "samples.bakehouse.sales_suppliers"


@dp.expect("non_null_supplier_id", "supplierID IS NOT NULL")
@dp.table(
    name="workspace.bakehouse_bronze.bronze_suppliers",
    comment="Raw bakehouse supplier records, ingested incrementally with audit metadata.",
)
def bronze_suppliers():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(SOURCE))
    )
