import json
import boto3
import os

BUCKET = "olist-commerce-project-31"
CHECK_ENTITIES = ["orders", "order_items", "order_payments", "customers"]


def custom_function(event):
    if not event or not event.get("Records"):
        raise ValueError("No S3 records found in the event")

    data = event["Records"][0]
    event_name = data["eventName"]
    bucket = data["s3"]["bucket"]["name"]
    key = data["s3"]["object"]["key"]

    print(f"Received: s3://{bucket}/{key}")

    batch_id = key.split("/")[-2]
    file_name = key.split("/")[-1]

    if bucket != BUCKET:
        raise ValueError(f"Expected bucket {BUCKET}, received {bucket}")

    if event_name != "ObjectCreated:Put":
        raise ValueError(f"Event name doesnot match. Expected: 'ObjectCreated:Put', Actual: {event_name}")

    parts = key.split("/")
    if len(parts) != 4 or parts[:2] != ["bronze", "olist"]:
        raise ValueError(f"Unexpected batch path: {key}")
    
    batch_id = parts[-2]
    file_name = parts[-1]

    if file_name != "manifest.json":
        raise ValueError(
            f"Filename doesnot match. Expected: 'manifest.json', "
            f"Actual: {file_name}"
        )
    

    s3 = boto3.client("s3")

    response = s3.list_objects_v2(
        Bucket=BUCKET,
        Prefix=f"bronze/olist/{batch_id}/",
        Delimiter="/",
    )

    entities = []
    for obj in response.get("Contents", []):
        file_name = obj["Key"].split("/")[-1]

        if file_name.endswith(".csv"):
            entities.append(file_name.removesuffix(".csv"))
    
    expected = set(CHECK_ENTITIES)
    actual = set(entities)

    if actual != expected:
        raise ValueError(
            f"{batch_id}: missing entities={sorted(expected - actual)}, "
            f"unexpected entities={sorted(actual - expected)}"
        )

    result = {
        "batch_id": batch_id,
        "entities": entities
    }

    print(result)
    return result


def lambda_handler(event, context):
    workflow_input = custom_function(event)

    sequencer = event["Records"][0]["s3"]["object"]["sequencer"]
    execution_name = f"{workflow_input['batch_id']}-{sequencer}"

    sfn = boto3.client("stepfunctions")

    try:
        response = sfn.start_execution(
            stateMachineArn=os.environ["STATE_MACHINE_ARN"],
            name=execution_name,
            input=json.dumps(workflow_input),
        )

    except sfn.exceptions.ExecutionAlreadyExists:
        print(f"Execution already exists: {execution_name}")
        return {"execution_name": execution_name, "status": "already_exists"}
    
    print(f"Started execution: {response['executionArn']}")
    return {"execution_arn": response["executionArn"]}