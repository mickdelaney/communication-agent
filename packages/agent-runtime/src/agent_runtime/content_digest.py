"""Stable hashes for selecting immutable agent snapshots."""

import hashlib
import json
from typing import Any


def content_digest(value: Any) -> str:
    serialized = json.dumps(value, sort_keys=True, separators=(',', ':'), default=str)
    return hashlib.sha256(serialized.encode()).hexdigest()
