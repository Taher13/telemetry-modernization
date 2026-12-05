"""Python twin of the VIN pseudonymiser, for the harnesses only."""
import hashlib
import hmac
import os


def vin_id(vin: str, key: str | None = None) -> str:
    key = key if key is not None else os.environ["VIN_HMAC_KEY"]
    return hmac.new(key.encode(), vin.encode(), hashlib.sha256).hexdigest()[:32]
