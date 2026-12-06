# Olist order analytics on AWS

How many orders did customers place in each Brazilian state, how much did they pay, and how does that compare with the value of the items and freight? This project answers those questions with a monthly Athena report built from Olist’s orders, items, payments, and customers.

Uploading a batch manifest to S3 starts the pipeline. AWS Glue validates the files and writes partitioned Parquet. Step Functions waits for the Glue Data Catalog to refresh, then starts a CodeBuild job that builds and tests the dbt models on Athena. **For March 2017, the Gold report reconciled to the input manifest: 2,682 orders and R$449,863.60 in recorded payments.**

## March 2017 · source-to-report validation

The March delivery contained **2,682 order rows, 3,000 item rows, 2,837 payment rows, and 2,682 customer rows**. The final check sums the state-level report back to the month and compares it with the manifest produced before ingestion.

| Metric | Bronze manifest | Athena Gold report | Difference |
|---|---:|---:|---:|
| Orders | 2,682 | 2,682 | 0 |
| Recorded payments | R$449,863.60 | R$449,863.60 | R$0.00 |

```sql
SELECT
    SUM(order_count) AS march_orders,
    SUM(payment_total_brl) AS march_payments_brl
FROM olist_gold_db.mart_monthly_sales_by_state
WHERE purchase_month = '2017-03';
```

![Athena result for March 2017 showing 2,682 orders and 449,863.60 BRL in payments](docs/evidence/march-athena.webp)

## How a monthly batch runs

```mermaid
flowchart TD
    A["S3 Bronze · four CSVs, then manifest.json"] --> B["Lambda · verify batch files"]
    B --> C["Step Functions Map · run Glue once per entity"]
    C --> D["S3 Silver · Parquet by entity and purchase month"]
    D --> E["Start Glue crawler"]
    E --> W["Wait 30 seconds"]
    W --> F{"Crawler status"}
    F -->|Running or stopping| W
    F -->|Ready and last crawl succeeded| G["CodeBuild · dbt build on Athena"]
    F -->|Other result| X["Fail execution"]
    G --> H["Gold tables and monthly state view"]
```

1. **Prepare the batch.** The splitter derives the month from each order’s purchase timestamp, selects its items and payments by `order_id`, and selects customers by `customer_id`. The manifest records four row counts and a decimal payment total.
2. **Start one execution for the upload.** Lambda checks that the batch folder contains the expected CSV entities. It builds the execution name from the batch ID and the S3 event sequencer so a duplicate notification for the same upload uses the same name.
3. **Validate each entity before writing it.** The Inline Map runs one Glue job at a time with `--BATCH_ID` and `--ENTITY`. PySpark applies an explicit schema and checks the row count. For payments it also checks the BRL total. A failed check stops that job before its write. A successful rerun replaces the selected entity’s monthly partition.
4. **Publish and test Gold.** After the crawler registers the Silver partitions, Step Functions starts `olist-dbt-gold` and waits for CodeBuild to finish. CodeBuild runs `dbt build` for the monthly mart and its upstream models. Separately, GitHub Actions runs `dbt parse` on pushes and pull requests to check the project as code changes.

<details>
<summary>View the successful March Step Functions execution</summary>

![Successful execution through the entity loop, crawler status check, CodeBuild Gold build, and terminal success state](docs/evidence/march-step-functions.webp)

</details>

## How the model avoids double-counting

An order can have two items and three payment entries. Joining those rows directly on `order_id` produces six rows: each item appears three times and each payment twice. The two intermediate models aggregate independently **before** joining to the order header.

| dbt model | One row represents | Materialization |
|---|---|---|
| `int_order_item_totals` | An order with items, including item count, merchandise value, and freight | View |
| `int_order_payment_totals` | An order with payments, including entry count and payment value | View |
| `fct_orders` | An order header, including orders without matching item or payment rows | Parquet table |
| `dim_customers` | A customer ID referenced by an order, with city and state | Parquet table |
| `mart_monthly_sales_by_state` | A purchase month and customer state, across all order statuses | View |

dbt tests check that the fact and dimension keys are unique and populated. Two SQL tests compare Silver with Gold: one checks that both layers contain the same order IDs, and the other reconciles payment counts and amounts per order. [Models](olist_analytics_dbt/models/) · [Reconciliation tests](olist_analytics_dbt/tests/)

## What explains the February payment gap?

São Paulo (`SP`) recorded **654 orders** in February 2017. Merchandise totaled **R$78,687.08** and freight **R$11,200.64**. Recorded payments totaled **R$92,521.94**, leaving **R$2,634.22** above merchandise plus freight.

| Order status | Orders with a difference | Net payment difference |
|---|---:|---:|
| Unavailable | 21 | R$2,625.59 |
| Delivered | 3 | R$7.71 |
| Shipped | 1 | R$0.92 |
| **Total** | **25** | **R$2,634.22** |

The other 629 orders reconciled exactly. The ten largest differences were unavailable orders with a recorded payment and no matching item rows. Starting the fact table from order headers and using left joins keeps those orders visible. The report presents merchandise, freight, and recorded payments as separate measures.

## Run a batch

1. **Prepare the source.** Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). In the repository root, create `olist_ecommerce_dataset/` and place the four original CSVs there: `olist_orders_dataset.csv`, `olist_order_items_dataset.csv`, `olist_order_payments_dataset.csv`, and `olist_customers_dataset.csv`. With Python 3.12, run:

   ```sh
   python -m pip install pandas
   python split_batches.py
   ```

   The script writes January, February, and March 2017 under `olist_ecommerce_dataset/batches/`. Each monthly folder contains four CSVs and a manifest. [Batch preparation script](split_batches.py) · [Example manifest](examples/batch_2017_01/manifest.json)

2. **Configure the AWS resources once.** In your account, set up an S3 bucket, the Lambda trigger, a Glue Spark job, a Silver crawler, a Standard state machine, Athena, and a CodeBuild project connected to the repository. Point the crawler at `silver/olist/` and configure its output to match the four `silver_*` tables in `olist_silver_db`. Set the Lambda environment variable `STATE_MACHINE_ARN` and configure an S3 PUT notification for the `bronze/olist/` prefix and `manifest.json` suffix. Adapt bucket names, job names, crawler names, and Athena paths to your account.

   Lambda needs to list the batch and start the workflow. The Step Functions role starts and monitors Glue and CodeBuild. The Glue job reads Bronze and writes Silver, the crawler updates the catalog, and the CodeBuild role runs Athena queries with access to Silver data, Gold outputs, and query results. The buildspec uses Python 3.12, dbt Core 1.12.8, and dbt-athena 1.11.3. [Workflow definition](step_functions/OlistBronzeToSilverSF.asl.json) · [Buildspec](buildspec.yml) · [Athena profile](ci/profiles.yml)

3. **Trigger a run.** For March, upload the four generated CSVs to `s3://<bucket>/bronze/olist/batch_2017_03/`, then upload `manifest.json` to the same prefix. Watch the execution reach CodeBuild and the final success state. Query the Gold view with the March reconciliation SQL above.

### Run the Gold build locally

From the repository root, provide AWS credentials through your local environment, set `AWS_DEFAULT_REGION`, and update the S3 paths in `ci/profiles.yml` for your account. With the Silver tables registered, run:

```sh
python -m pip install -r olist_analytics_dbt/requirements.txt
dbt debug --project-dir olist_analytics_dbt --profiles-dir ci
dbt build --project-dir olist_analytics_dbt --profiles-dir ci --select "+mart_monthly_sales_by_state"
```

## Explore the implementation

| Component | Source |
|---|---|
| Manifest trigger and execution naming | [Lambda handler](lambda/start_batch/lambda_function.py) |
| CSV schemas, validation, and partition writes | [Glue PySpark job](glue/olist_bronze_to_silver.py) |
| Entity loop, crawler polling, and synchronous CodeBuild task | [Step Functions definition](step_functions/OlistBronzeToSilverSF.asl.json) |
| Fact, customer dimension, and state report | [Gold model SQL](olist_analytics_dbt/models/marts/) |
| dbt validation on push and pull request | [GitHub Actions workflow](.github/workflows/dbt-check.yml) |
