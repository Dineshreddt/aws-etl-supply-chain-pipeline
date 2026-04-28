"""
Unit Tests - Supply Chain ETL Pipeline
Tests for transformer.py logic.
"""

import pytest
from transformer import transform_records, _clean_record, _parse_date, _compute_hash


SAMPLE_RECORD = {
    "product_id":     "P001",
    "supplier_id":    "S100",
    "product_name":   "industrial valve",
    "category":       "mechanical",
    "quantity":       "50",
    "unit_price":     "12.75",
    "currency":       "usd",
    "order_date":     "2024-06-15",
    "status":         "confirmed",
    "warehouse_code": "wh-hyd-01",
}


class TestTransformRecords:
    def test_valid_record_is_transformed(self):
        result = transform_records([SAMPLE_RECORD])
        assert len(result) == 1

    def test_missing_required_field_skips_record(self):
        bad_record = {**SAMPLE_RECORD, "product_id": ""}
        result = transform_records([bad_record])
        assert len(result) == 0

    def test_multiple_records_partially_valid(self):
        bad = {**SAMPLE_RECORD, "quantity": ""}
        result = transform_records([SAMPLE_RECORD, bad])
        assert len(result) == 1


class TestCleanRecord:
    def test_pk_sk_format(self):
        cleaned = _clean_record(SAMPLE_RECORD)
        assert cleaned["PK"] == "SUPPLIER#S100"
        assert cleaned["SK"].startswith("ORDER_DATE#2024-06-15#PRODUCT#P001")

    def test_numeric_casting(self):
        cleaned = _clean_record(SAMPLE_RECORD)
        assert isinstance(cleaned["quantity"],    int)
        assert isinstance(cleaned["unit_price"],  float)
        assert isinstance(cleaned["total_value"], float)

    def test_total_value_calculation(self):
        cleaned = _clean_record(SAMPLE_RECORD)
        assert cleaned["total_value"] == round(50 * 12.75, 4)

    def test_string_normalization(self):
        cleaned = _clean_record(SAMPLE_RECORD)
        assert cleaned["currency"]       == "USD"
        assert cleaned["category"]       == "MECHANICAL"
        assert cleaned["status"]         == "CONFIRMED"
        assert cleaned["product_name"]   == "Industrial Valve"

    def test_ingested_at_present(self):
        cleaned = _clean_record(SAMPLE_RECORD)
        assert "ingested_at" in cleaned
        assert "record_hash" in cleaned


class TestParseDate:
    def test_iso_format(self):
        assert _parse_date("2024-06-15") == "2024-06-15"

    def test_slash_format_dmy(self):
        assert _parse_date("15/06/2024") == "2024-06-15"

    def test_slash_format_mdy(self):
        assert _parse_date("06/15/2024") == "2024-06-15"

    def test_compact_format(self):
        assert _parse_date("20240615") == "2024-06-15"

    def test_invalid_date_raises(self):
        with pytest.raises(ValueError):
            _parse_date("not-a-date")


class TestComputeHash:
    def test_same_record_same_hash(self):
        h1 = _compute_hash(SAMPLE_RECORD)
        h2 = _compute_hash(SAMPLE_RECORD)
        assert h1 == h2

    def test_different_records_different_hash(self):
        other = {**SAMPLE_RECORD, "quantity": "99"}
        assert _compute_hash(SAMPLE_RECORD) != _compute_hash(other)

    def test_hash_is_64_chars(self):
        h = _compute_hash(SAMPLE_RECORD)
        assert len(h) == 64  # SHA-256 hex digest
