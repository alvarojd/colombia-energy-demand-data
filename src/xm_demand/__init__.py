"""XM SINERGOX hourly electricity demand ingestion and validation package."""

from xm_demand.client import XMClient, generate_date_windows, parse_hourly_items
from xm_demand.pipeline import update_repository
from xm_demand.validator import validate_demand_dataframe

__all__ = [
    "XMClient",
    "generate_date_windows",
    "parse_hourly_items",
    "update_repository",
    "validate_demand_dataframe",
]
