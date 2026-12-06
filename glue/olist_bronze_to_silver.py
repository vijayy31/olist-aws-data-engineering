import sys
import json
import re
from decimal import Decimal

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
import boto3
from pyspark.sql.functions import *

BUCKET = "olist-commerce-project-31"

# Column order matches the original Olist CSV headers. Keep identifiers as strings.
SCHEMAS = {
    "orders": """
        order_id STRING, customer_id STRING, order_status STRING,
        order_purchase_timestamp TIMESTAMP, order_approved_at TIMESTAMP,
        order_delivered_carrier_date TIMESTAMP, order_delivered_customer_date TIMESTAMP,
        order_estimated_delivery_date TIMESTAMP
    """,
    "order_items": """
        order_id STRING, order_item_id INT, product_id STRING, seller_id STRING,
        shipping_limit_date TIMESTAMP, price DECIMAL(12,2), freight_value DECIMAL(12,2)
    """,
    "order_payments": """
        order_id STRING, payment_sequential INT, payment_type STRING,
        payment_installments INT, payment_value DECIMAL(12,2)
    """,
    "customers": """
        customer_id STRING, customer_unique_id STRING, customer_zip_code_prefix STRING,
        customer_city STRING, customer_state STRING
    """,
}

def main():
    ## @params: [JOB_NAME]
    args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BATCH_ID', 'ENTITY'])
    batch_id = args["BATCH_ID"]
    entity = args["ENTITY"]
    
    if entity not in SCHEMAS:
        raise ValueError(f"Unknown entity {entity!r}. Choose from {list(SCHEMAS)}.")
    if not re.fullmatch(r"batch_[0-9]{4}_(0[1-9]|1[0-2])", batch_id):
        raise ValueError(f"Expected batch_YYYY_MM, received {batch_id!r}")

    
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)
    logger = glueContext.get_logger()
    
    prefix = f"bronze/olist/{batch_id}"
    filename = f"{entity}.csv"
    
    manifest_key = f"{prefix}/manifest.json"
    response = boto3.client("s3").get_object(Bucket=BUCKET, Key=manifest_key)

    manifest = json.load(response["Body"])
    print(manifest)
    month = manifest["purchase_month"]
    
    if manifest["batch_id"] != batch_id or month != batch_id[6:].replace("_", "-"):
        raise ValueError(f"Manifest batch or purchase_month disagrees with {batch_id}")
    
    expected_rows = manifest["row_counts"][filename]
    
    logger.info(f"Reading the file {batch_id}/{filename}")
    source = f"s3://{BUCKET}/{prefix}/{filename}"
    rows = (
        spark.read.schema(SCHEMAS[entity])
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(source)
        .cache()
    )
    
    try:
        actual_rows = rows.count()
        logger.info(f"{batch_id}/{entity}: expected {expected_rows}, read {actual_rows}")
        if actual_rows != expected_rows:
            raise ValueError(f"{filename}: expected {expected_rows} rows, read {actual_rows}")

        if entity == "order_payments":
            actual_total = rows.agg(sum("payment_value")).first()[0] or Decimal("0")
            expected_total = Decimal(manifest["payment_total_brl"])
            if actual_total != expected_total:
                raise ValueError(f"{filename}: expected BRL {expected_total}, read {actual_total}")

        target = f"s3://{BUCKET}/silver/olist/{entity}/purchase_month={month}/"
        rows.write.mode("overwrite").parquet(target)
        logger.info(f"Wrote {actual_rows} rows to {target}")
    finally:
        rows.unpersist()
    
    job.commit()

if __name__ == "__main__":
    main()