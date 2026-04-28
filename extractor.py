"""
Extractor Module - Supply Chain ETL Pipeline
Fetches raw supply chain data from a REST API with pagination support.
"""

import requests
import logging
import os
from typing import List, Dict, Any

logger = logging.getLogger(__name__)

API_BASE_URL = os.environ.get("SUPPLY_CHAIN_API_URL", "https://api.example.com/supply-chain")
API_KEY      = os.environ.get("SUPPLY_CHAIN_API_KEY", "")
PAGE_SIZE    = int(os.environ.get("PAGE_SIZE", "100"))


def fetch_supply_chain_data(event: Dict[str, Any]) -> List[Dict]:
    """
    Fetches all supply chain records from the API using pagination.

    Args:
        event: Lambda event dict. Can contain optional filters:
               - start_date (str): ISO date string
               - end_date   (str): ISO date string
               - category   (str): product category filter

    Returns:
        List of raw record dicts from the API.
    """
    headers = {"x-api-key": API_KEY, "Accept": "application/json"}
    params  = {
        "page_size":  PAGE_SIZE,
        "start_date": event.get("start_date", ""),
        "end_date":   event.get("end_date",   ""),
        "category":   event.get("category",   ""),
    }

    all_records: List[Dict] = []
    page = 1

    while True:
        params["page"] = page
        logger.info("Fetching page %d from API...", page)

        response = requests.get(API_BASE_URL, headers=headers, params=params, timeout=30)
        response.raise_for_status()

        data    = response.json()
        records = data.get("records", [])

        if not records:
            logger.info("No more records found. Total pages fetched: %d", page - 1)
            break

        all_records.extend(records)
        logger.info("Page %d: fetched %d records (running total: %d)", page, len(records), len(all_records))

        # Check if there are more pages
        if not data.get("has_next_page", False):
            break

        page += 1

    return all_records
