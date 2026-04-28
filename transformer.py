"""
Transformer Module - Supply Chain ETL Pipeline
Cleans, validates, and transforms raw API records into DynamoDB-ready format.
"""

import logging
import hashlib
from datetime import datetime
from typing import List, Dict, Any, Optional

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = ["product_id", "supplier_id", "quantity", "unit_price", "order_date"]


def transform_records(raw_records: List[Dict]) -> List[Dict]:
    """
    Transforms a list of raw API records into structured, validated records.

    Steps:
        1. Validate required fields
        2. Clean and normalize string fields
        3. Cast numeric fields to correct types
        4. Generate composite primary key for DynamoDB
        5. Add audit metadata (ingestion timestamp, record hash)

    Args:
        raw_records: List of raw dicts from the extractor.

    Returns:
        List of transformed, DynamoDB-ready dicts.
    """
    transformed = []
    skipped     = 0

    for i, record in enumerate(raw_records):
        try:
            # Validate required fields
            missing = [f for f in REQUIRED_FIELDS if not record.get(f)]
            if missing:
                logger.warning("Record %d skipped - missing fields: %s", i, missing)
                skipped += 1
                continue

            cleaned = _clean_record(record)
            transformed.append(cleaned)

        except Exception as e:
            logger.error("Error transforming record %d: %s | Record: %s", i, str(e), record)
            skipped += 1

    logger.info("Transformation complete. Success: %d | Skipped: %d", len(transformed), skipped)
    return transformed


def _clean_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """Applies cleaning, type casting, and enrichment to a single record."""

    product_id  = str(record["product_id"]).strip().upper()
    supplier_id = str(record["supplier_id"]).strip().upper()
    order_date  = _parse_date(record["order_date"])

    # Composite partition key: SUPPLIER#supplier_id
    # Sort key: ORDER_DATE#order_date#PRODUCT#product_id
    pk = f"SUPPLIER#{supplier_id}"
    sk = f"ORDER_DATE#{order_date}#PRODUCT#{product_id}"

    cleaned = {
        "PK":              pk,
        "SK":              sk,
        "product_id":      product_id,
        "supplier_id":     supplier_id,
        "product_name":    str(record.get("product_name", "")).strip().title(),
        "category":        str(record.get("category", "UNKNOWN")).strip().upper(),
        "quantity":        int(record["quantity"]),
        "unit_price":      round(float(record["unit_price"]), 4),
        "total_value":     round(int(record["quantity"]) * float(record["unit_price"]), 4),
        "currency":        str(record.get("currency", "USD")).strip().upper(),
        "order_date":      order_date,
        "status":          str(record.get("status", "PENDING")).strip().upper(),
        "warehouse_code":  str(record.get("warehouse_code", "")).strip().upper(),
        "ingested_at":     datetime.utcnow().isoformat(),
        "record_hash":     _compute_hash(record),
    }

    return cleaned


def _parse_date(date_str: str) -> str:
    """Normalizes various date formats to YYYY-MM-DD."""
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y%m%d"):
        try:
            return datetime.strptime(str(date_str).strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    raise ValueError(f"Unrecognized date format: {date_str}")


def _compute_hash(record: Dict[str, Any]) -> str:
    """Generates a SHA-256 fingerprint of the raw record for deduplication."""
    record_str = str(sorted(record.items()))
    return hashlib.sha256(record_str.encode()).hexdigest()
