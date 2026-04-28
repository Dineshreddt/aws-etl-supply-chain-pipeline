"""
Loader Module - Supply Chain ETL Pipeline
Handles batch writes to DynamoDB and raw backups to S3.
"""

import json
import logging
import boto3
from typing import List, Dict, Any
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

BATCH_SIZE = 25  # DynamoDB batch_write_item limit


def load_to_dynamodb(records: List[Dict], table_name: str) -> Dict[str, int]:
    """
    Writes transformed records to DynamoDB using batch_write_item.

    Handles:
        - Chunking into batches of 25 (DynamoDB limit)
        - Retrying unprocessed items
        - Counting successes and failures

    Args:
        records:    List of transformed record dicts.
        table_name: Target DynamoDB table name.

    Returns:
        Dict with 'success_count' and 'fail_count'.
    """
    dynamodb     = boto3.resource("dynamodb")
    table        = dynamodb.Table(table_name)
    success_count = 0
    fail_count    = 0

    # Chunk records into batches of 25
    batches = [records[i:i + BATCH_SIZE] for i in range(0, len(records), BATCH_SIZE)]

    for batch_num, batch in enumerate(batches, start=1):
        logger.info("Writing batch %d / %d (%d records)...", batch_num, len(batches), len(batch))

        put_requests = [{"PutRequest": {"Item": record}} for record in batch]

        try:
            response = dynamodb.batch_write_item(
                RequestItems={table_name: put_requests}
            )

            # Retry unprocessed items
            unprocessed = response.get("UnprocessedItems", {}).get(table_name, [])
            retries = 0
            while unprocessed and retries < 3:
                logger.warning("Retrying %d unprocessed items (attempt %d)...", len(unprocessed), retries + 1)
                retry_response = dynamodb.batch_write_item(RequestItems={table_name: unprocessed})
                unprocessed = retry_response.get("UnprocessedItems", {}).get(table_name, [])
                retries += 1

            fail_count    += len(unprocessed)
            success_count += len(batch) - len(unprocessed)

        except ClientError as e:
            logger.error("DynamoDB batch write failed for batch %d: %s", batch_num, e)
            fail_count += len(batch)

    logger.info("DynamoDB load complete. Success: %d | Failed: %d", success_count, fail_count)
    return {"success_count": success_count, "fail_count": fail_count}


def load_to_s3(raw_records: List[Dict], bucket: str, key: str) -> None:
    """
    Uploads raw records as a JSON file to S3 for archival.

    Args:
        raw_records: Original records before transformation.
        bucket:      S3 bucket name.
        key:         S3 object key (path within the bucket).
    """
    s3 = boto3.client("s3")

    payload = json.dumps(raw_records, default=str, indent=2)

    try:
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/json",
        )
        logger.info("Raw data uploaded to s3://%s/%s (%d bytes)", bucket, key, len(payload))
    except ClientError as e:
        logger.error("Failed to upload raw data to S3: %s", e)
        raise
