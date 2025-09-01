import json
import boto3
import os
import time
from botocore.exceptions import ClientError

firehose_client = boto3.client("firehose")
sqs_client = boto3.client("sqs")

FIREHOSE_DELIVERY_STREAM = os.environ["FIREHOSE_DELIVERY_STREAM"]
DLQ_URL = os.environ.get("DLQ_URL")  # DLQ URL for failed records

def send_to_dlq(record, error_message):
    """Send failed record to DLQ with error details for later replay"""
    if not DLQ_URL:
        print(f"No DLQ configured, dropping failed record: {error_message}")
        return
        
    try:
        # Create a message with the original record and error details
        message = {
            "original_record": record,
            "error": error_message,
            "timestamp": time.time(),
            "retry_count": 0
        }
        
        # Send to DLQ
        sqs_client.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps(message),
            MessageAttributes={
                "ErrorType": {
                    "DataType": "String",
                    "StringValue": "ProcessingError"
                }
            }
        )
        print(f"Sent failed record to DLQ: {error_message}")
    except Exception as e:
        print(f"Error sending to DLQ: {str(e)}")

def process_record(record):
    """Process a single DynamoDB stream record"""
    if record["eventName"] == "INSERT" or record["eventName"] == "MODIFY":
        try:
            # Get the new image of the item
            new_image = record["dynamodb"]["NewImage"]

            # Convert DynamoDB JSON to regular JSON
            item = {k: list(v.values())[0] for k, v in new_image.items()}

            # Add metadata for exactly-once processing
            item["_metadata"] = {
                "stream_sequence_number": record["dynamodb"].get("SequenceNumber", ""),
                "event_id": record.get("eventID", ""),
                "event_source": record.get("eventSource", ""),
                "event_name": record.get("eventName", ""),
                "processed_at": time.time()
            }

            # Send the item to Kinesis Firehose
            firehose_client.put_record(
                DeliveryStreamName=FIREHOSE_DELIVERY_STREAM,
                Record={"Data": json.dumps(item)}
            )
            return True
        except ClientError as e:
            error_message = f"Firehose client error: {str(e)}"
            send_to_dlq(record, error_message)
            return False
        except Exception as e:
            error_message = f"Unexpected error: {str(e)}"
            send_to_dlq(record, error_message)
            return False
    return True  # Skip DELETE events

def handler(event, context):
    """Main handler for DynamoDB stream events"""
    print(f"Received {len(event['Records'])} records")
    
    success_count = 0
    failure_count = 0
    
    for record in event["Records"]:
        if process_record(record):
            success_count += 1
        else:
            failure_count += 1
    
    print(f"Successfully processed {success_count} records, {failure_count} failures sent to DLQ")
    
    # If any records failed and we don't have a DLQ configured, raise an exception
    # to trigger the Lambda retry mechanism
    if failure_count > 0 and not DLQ_URL:
        raise Exception(f"Failed to process {failure_count} records")
        
    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Processed DynamoDB stream events",
            "success_count": success_count,
            "failure_count": failure_count
        }),
    }