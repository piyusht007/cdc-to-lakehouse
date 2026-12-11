"""CDC to lakehouse: Debezium change events -> Delta Lake with LSN-guarded merges."""

from cdc_lakehouse.envelope import ChangeEvent, EnvelopeError, parse_envelope
from cdc_lakehouse.merge import MemoryTable, MergeStats
from cdc_lakehouse.ordering import Watermark, dedupe_latest

__all__ = [
    "ChangeEvent",
    "EnvelopeError",
    "MemoryTable",
    "MergeStats",
    "Watermark",
    "dedupe_latest",
    "parse_envelope",
]

__version__ = "0.1.0"
