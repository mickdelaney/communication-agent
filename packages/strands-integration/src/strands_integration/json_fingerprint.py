"""SHA-256 fingerprints for JSON-serializable values."""

import hashlib
import json
from typing import Any


def json_sha256(value: Any) -> str:
    """Return a SHA-256 hex digest of a compact, key-sorted JSON encoding."""
    serialized = json.dumps(value, sort_keys=True, separators=(',', ':'), default=str)
    return hashlib.sha256(serialized.encode()).hexdigest()
