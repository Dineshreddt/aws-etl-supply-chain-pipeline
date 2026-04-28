"""
AWS Lambda Handler - Supply Chain ETL Pipeline
Extracts data from REST API, transforms it, and loads into DynamoDB + S3.
"""

import json
import boto3
import logging
import os
import requests
from datetime import datetime
from extractor import fetch_supply_chain_data
from transformer import transform_records
from loader import load_to_dynamodb, load_to_s3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb", region_name=os.environ.get("AWS_REGION", "us-east-1"))
s3_client = boto3.client("s3")

TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "supply-chain-data")
S3_BUCKET  = os.environ.get("S3_BUCKET", "supply-chain-data-lake")


def lambda_handler(event, context):
    """
    Main Lambda entry point.
    Triggered by EventBridge (scheduled) or API Gateway.
    """
    logger.info("ETL Pipeline started at %s", datetime.utcnow().isoformat())

    try:
        # 1. EXTRACT
        logger.info("Step 1: Extracting data from supply chain API...")
        raw_records = fetch_supply_chain_data(event)
        logger.info("Extracted %d raw records.", len(raw_records))

        # 2. TRANSFORM
        logger.info("Step 2: Transforming records...")
        transformed = transform_records(raw_records)
        logger.info("Transformed %d records.", len(transformed))

        # 3. LOAD - DynamoDB
        logger.info("Step 3a: Loading to DynamoDB table '%s'...", TABLE_NAME)
        dynamo_result = load_to_dynamodb(transformed, TABLE_NAME)

        # 3. LOAD - S3 (raw JSON backup)
        logger.info("Step 3b: Backing up raw data to S3 bucket '%s'...", S3_BUCKET)
        s3_key = f"raw/{datetime.utcnow().strftime('%Y/%m/%d')}/records_{context.aws_request_id}.json"
        load_to_s3(raw_records, S3_BUCKET, s3_key)

        response = {
            "statusCode": 200,
            "body": json.dumps({
                "message": "ETL pipeline completed successfully.",
                "records_extracted": len(raw_records),
                "records_loaded": dynamo_result["success_count"],
                "failed_records": dynamo_result["fail_count"],
                "s3_key": s3_key,
                "timestamp": datetime.utcnow().isoformat()
            })
        }
        logger.info("Pipeline finished. Response: %s", response)
        return response

    except Exception as e:
        logger.exception("ETL pipeline failed: %s", str(e))
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)})
        }
