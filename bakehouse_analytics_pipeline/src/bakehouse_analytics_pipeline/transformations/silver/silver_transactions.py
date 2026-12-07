"""Silver layer: validated, deduplicated sales transactions with standardized columns.

Data-quality rules (hard = rows dropped, soft = rows kept but counted as violations):
  - hard: quantity > 0, unit_price > 0, total_price = quantity * unit_price
  - soft: payment_method is a supported value
Card numbers are intentionally excluded from silver (PCI-scope data stays in bronze only).
"""
from pyspark import pipelines as dp
from pyspark.sql.functions import col, lower, to_date, trim


@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_unit_price", "unit_price > 0")
@dp.expect_or_drop("consistent_total", "total_price = quantity * unit_price")
@dp.expect(
    "supported_payment_method",
    "payment_method IN ('amex', 'mastercard', 'visa')",
)
@dp.materialized_view(
    name="workspace.bakehouse_silver.silver_transactions",
    comment="Cleansed transactions: deduplicated on transaction_id, amounts validated, snake_case schema.",
)
def silver_transactions():
    return (
        spark.read.table("workspace.bakehouse_bronze.bronze_transactions")
        .dropDuplicates(["transactionID"])
        .select(
            col("transactionID").alias("transaction_id"),
            col("customerID").alias("customer_id"),
            col("franchiseID").alias("franchise_id"),
            col("dateTime").alias("transaction_ts"),
            to_date(col("dateTime")).alias("transaction_date"),
            trim(col("product")).alias("product"),
            col("quantity"),
            col("unitPrice").alias("unit_price"),
            col("totalPrice").alias("total_price"),
            lower(trim(col("paymentMethod"))).alias("payment_method"),
        )
    )
