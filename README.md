# Olist order analytics on AWS

An event-driven batch pipeline turns four Olist e-commerce CSVs into a monthly sales report by Brazilian state. It answers two related questions: how much merchandise customers ordered and how much they paid. January and February 2017 serve as separate deliveries so the pipeline can be exercised across batches.

## A result from the pipeline

In February 2017, São Paulo had **654 orders**. Recorded payments exceeded merchandise plus freight by **R$2,634.22**.

| Merchandise | Freight | Recorded payments |
|---:|---:|---:|
| R$78,687.08 | R$11,200.64 | R$92,521.94 |

Tracing the difference back to individual orders showed that 629 orders reconciled exactly. The 21 orders marked unavailable accounted for R$2,625.59 of the net difference. Three delivered orders and one shipped order accounted for the remaining R$8.63. The ten largest differences were unavailable orders with a recorded payment and no matching item rows. The mart preserves the two measures separately so this difference stays visible.

## How a batch moves through the pipeline

1. **Bronze · S3.** A Python script groups orders by purchase month, selects the related items, payments, and customers, and generates four CSVs and a manifest. The manifest records row counts and the batch payment total.
2. **Trigger · Lambda.** The manifest is uploaded last. Lambda validates the batch folder and starts a Standard Step Functions execution. The execution name includes the batch ID and S3 event sequencer to handle duplicate notifications for the same upload.
3. **Silver · Glue PySpark.** An Inline Map passes the batch ID and entity to one parameterized Glue job. It processes one entity at a time and waits for completion. The job applies the entity schema, checks the row count, reconciles the payment total for payments, and writes Parquet to the entity’s monthly partition.
4. **Discovery · Glue Data Catalog and Athena.** After the entity runs succeed, Step Functions starts the Silver crawler and polls its status. Athena reads the registered partitions. Reprocessing an entity overwrites only its selected monthly partition.
5. **Gold · dbt on Athena.** dbt builds order-level facts, customer attributes, and the monthly state report. The Gold build and tests have been exercised locally against Athena. The repository includes a CodeBuild buildspec and connection profile; verification of the cloud build and its workflow integration is pending.

## Data model

| Model | Grain | Purpose |
|---|---|---|
| `int_order_item_totals` | One row per order with items | Item count, merchandise value, and freight |
| `int_order_payment_totals` | One row per order with payments | Payment entry count and recorded payment total |
| `fct_orders` | One row per order | Joins item and payment totals to the order header |
| `dim_customers` | One row per customer_id | Supplies customer city and state |
| `mart_monthly_sales_by_state` | One row per purchase month and customer state | Reports order counts and monetary totals across all order statuses |

The two intermediate models aggregate independently. Joining two item lines directly to three payment entries would produce six rows for one order. Aggregating first keeps the fact table at one row per order.

## Repository guide

| Path | Contents |
|---|---|
| `split_batches.py` | Monthly batch preparation |
| `examples/batch_2017_01/manifest.json` | Example generated batch manifest |
| `lambda/start_batch/lambda_function.py` | Manifest-triggered workflow starter |
| `glue/olist_bronze_to_silver.py` | Parameterized PySpark transformation |
| `step_functions/bronze_to_silver.asl.json` | Entity loop and crawler status checks |
| `olist_analytics/models/` and `olist_analytics/tests/` | dbt models, schema tests, and reconciliation SQL |
| `olist_analytics/requirements.txt`, `ci/profiles.yml`, `buildspec.yml` | Pinned dbt packages, Athena settings, and cloud build commands |

## Reproduce a batch

1. Download and extract the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Place the original orders, order items, order payments, and customers CSVs beside `split_batches.py`.
2. Install pandas and run `python split_batches.py`. Inspect the output in `batches/batch_2017_01/` and `batches/batch_2017_02/`.
3. In your AWS account, configure the bucket, Glue job and crawler, state machine, Lambda trigger, and their IAM roles. Set the Lambda variable `STATE_MACHINE_ARN` and adapt the bucket, job and crawler names in the scripts and workflow to the deployed resources.
4. Upload the four CSVs to `bronze/olist/<batch_id>/`, then upload that batch’s `manifest.json` to the same prefix. Verify that all four Glue runs and the crawler succeed.
5. In Athena, check `olist_silver` for four tables and a `purchase_month` partition for the new month. Compare payment row count and payment total with the batch manifest.
6. From the repository root, install the pinned dbt packages. Configure AWS credentials in your local environment, set `AWS_DEFAULT_REGION`, and adapt `ci/profiles.yml` to your Athena workgroup and S3 paths. Run the following commands in that environment:

```sh
python -m pip install -r olist_analytics/requirements.txt
dbt debug --project-dir olist_analytics --profiles-dir ci
dbt build --project-dir olist_analytics --profiles-dir ci --select "+mart_monthly_sales_by_state"
```

The tests check for unique and non-null keys, matching Silver and Gold order IDs, and payment counts and amounts that reconcile per order. To inspect the report in Athena:

```sql
select purchase_month, customer_state, order_count,
       merchandise_total_brl, freight_total_brl, payment_total_brl
from olist_gold.mart_monthly_sales_by_state
where purchase_month = '2017-02'
order by merchandise_total_brl desc;
```
