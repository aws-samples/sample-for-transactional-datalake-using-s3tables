import json
import boto3
import os
import time
from botocore.exceptions import ClientError

# Initialize clients
firehose_client = boto3.client("firehose")
sqs_client = boto3.client("sqs")

# Get environment variables
FIREHOSE_DELIVERY_STREAM = os.environ["FIREHOSE_DELIVERY_STREAM"]
DLQ_URL = os.environ["DLQ_URL"]
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", "3"))

def process_record(record_data):
    """Process a record from the DLQ"""
    try:
        # Parse the message body
        message = json.loads(record_data["body"])
        original_record = message["original_record"]
        retry_count = message.get("retry_count", 0) + 1
        
        # Check if we've exceeded max retries
        if retry_count > MAX_RETRIES:
            print(f"Exceeded maximum retries ({MAX_RETRIES}) for record, dropping: {message.get('error')}")
            return True  # Remove from queue
            
        # Process the original DynamoDB record
        if original_record["eventName"] == "INSERT" or original_record["eventName"] == "MODIFY":
            # Get the new image of the item
            new_image = original_record["dynamodb"]["NewImage"]

            # Convert DynamoDB JSON to regular JSON
            item = {k: list(v.values())[0] for k, v in new_image.items()}

            # Add metadata for exactly-once processing
            item["_metadata"] = {
                "stream_sequence_number": original_record["dynamodb"].get("SequenceNumber", ""),
                "event_id": original_record.get("eventID", ""),
                "event_source": original_record.get("eventSource", ""),
                "event_name": original_record.get("eventName", ""),
                "processed_at": time.time(),
                "retry_count": retry_count,
                "original_error": message.get("error", "")
            }

            # Send the item to Kinesis Firehose
            firehose_client.put_record(
                DeliveryStreamName=FIREHOSE_DELIVERY_STREAM,
                Record={"Data": json.dumps(item)}
            )
            
            print(f"Successfully reprocessed record on retry {retry_count}")
            return True  # Success, remove from queue
            
    except ClientError as e:
        print(f"Firehose client error on retry: {str(e)}")
        # Update retry count and send back to DLQ
        message["retry_count"] = retry_count
        message["error"] = f"Retry {retry_count} failed: {str(e)}"
        message["timestamp"] = time.time()
        
        # Only re-queue if under max retries
        if retry_count <= MAX_RETRIES:
            sqs_client.send_message(
                QueueUrl=DLQ_URL,
                MessageBody=json.dumps(message),
                MessageAttributes={
                    "ErrorType": {
                        "DataType": "String",
                        "StringValue": "RetryError"
                    },
                    "RetryCount": {
                        "DataType": "Number",
                        "StringValue": str(retry_count)
                    }
                },
                DelaySeconds=min(300, 30 * retry_count)  # Exponential backoff, max 5 minutes
            )
        else:
            print(f"Max retries exceeded, dropping message: {message.get('error')}")
        return True  # Remove current message since we've re-queued it
        
    except Exception as e:
        print(f"Unexpected error on retry: {str(e)}")
        # Similar to above, update and re-queue
        message["retry_count"] = retry_count
        message["error"] = f"Retry {retry_count} failed with unexpected error: {str(e)}"
        message["timestamp"] = time.time()
        
        # Only re-queue if under max retries
        if retry_count <= MAX_RETRIES:
            sqs_client.send_message(
                QueueUrl=DLQ_URL,
                MessageBody=json.dumps(message),
                MessageAttributes={
                    "ErrorType": {
                        "DataType": "String",
                        "StringValue": "UnexpectedError"
                    },
                    "RetryCount": {
                        "DataType": "Number",
                        "StringValue": str(retry_count)
                    }
                },
                DelaySeconds=min(300, 30 * retry_count)  # Exponential backoff, max 5 minutes
            )
        else:
            print(f"Max retries exceeded, dropping message: {message.get('error')}")
        return True  # Remove current message since we've re-queued it
    
    return True  # Default case - remove from queue

def handler(event, context):
    """Handler for processing messages from the DLQ"""
    if not event.get("Records"):
        print("No records found in event")
        return {"statusCode": 200, "body": "No records to process"}
    
    print(f"Processing {len(event['Records'])} messages from DLQ")
    
    success_count = 0
    for record in event["Records"]:
        if process_record(record):
            success_count += 1
    
    print(f"Successfully processed {success_count} of {len(event['Records'])} DLQ messages")
    
    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Processed DLQ messages",
            "success_count": success_count,
            "total": len(event["Records"])
        })
    }