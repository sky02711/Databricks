"""Bronze layer: raw sales transactions ingested incrementally from the source system.

Landing-zone pattern: data is kept as-is (schema-on-read), with audit metadata
(_ingested_at, _source) added for lineage and replayability.
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

SOURCE = "samples.bakehouse.sales_transactions"


@dp.expect(
    "non_null_keys",
    "transactionID IS NOT NULL AND customerID IS NOT NULL AND franchiseID IS NOT NULL",
)
@dp.table(
    name="workspace.bakehouse_bronze.bronze_transactions",
    comment="Raw bakehouse sales transactions, ingested incrementally with audit metadata.",
)
def bronze_transactions():
    return (
        spark.readStream.table(SOURCE)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source", lit(SOURCE))
    )
