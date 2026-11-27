"""Per-day "skip orders" control, shared with Quantile's admin UI
(Chartink_Momentum_AI_AWS: connectors/order_control_connector.py).

Two small JSON files per IST trading day in S3:

  trading-bot/order-control/<YYYY-MM-DD>/manual.json  — the admin toggles
      {"skip_quantile": bool, "skip_nifty": bool, "by": ..., "at": ...}
      (written by Quantile; one switch per order source)
  trading-bot/order-control/<YYYY-MM-DD>/auto.json    — the 1:2 rule
      {"skip": true, "symbol": ..., "rr": ..., "at": ...}  (written here)

The date is part of the key, so every new day starts with no files =
orders ON (the default) — no reset job needed. Separate files per writer
so the toggle and the 1:2 rule can never overwrite each other.

Sources: "quantile" = Quantile's pick (breakout race / pivot) intents,
"nifty" = this bot's own Nifty 15-min breakout.

Auto rule (both ways): once the day's first trade touches 2R (live price at entry ±
2 x risk), no further order is placed that day, from either source (the
Nifty breakout strategy or a Quantile intent).
"""

import datetime
import json
import logging

import boto3
from botocore.exceptions import ClientError
from pytz import timezone

AWS_REGION = "ap-south-1"
BUCKET = "new-dhan-trading-data"  # both apps' roles can read/write it
PREFIX = "trading-bot/order-control"
AUTO_SKIP_RR = 2.0

IST = timezone("Asia/Kolkata")
logger = logging.getLogger(__name__)
_s3 = boto3.client("s3", region_name=AWS_REGION)


def _today():
    return datetime.datetime.now(IST).strftime("%Y-%m-%d")


def _read(name, date_str):
    try:
        obj = _s3.get_object(Bucket=BUCKET, Key=f"{PREFIX}/{date_str}/{name}.json")
        return json.loads(obj["Body"].read())
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


SOURCE_LABELS = {"quantile": "Quantile pick", "nifty": "Nifty 15-min breakout"}


def _manual_skip(manual, source):
    if not manual:
        return False
    if f"skip_{source}" in manual:
        return bool(manual[f"skip_{source}"])
    return bool(manual.get("skip"))  # single-toggle files from before the split


def skip_reason(source, date_str=None):
    """(kind, text) if orders are skipped today — kind "manual" (the
    toggle; can be switched back off) or "auto" (1:2 reached; final for
    the day) — or None if orders go ahead.
    A read failure is logged and treated as "not skipped" — the default
    state — so an S3 hiccup can't silently block a real trade."""
    date_str = date_str or _today()
    try:
        manual = _read("manual", date_str)
        auto = _read("auto", date_str)
    except Exception as exc:
        logger.error(f"❌ order-control read failed, orders NOT skipped: {exc}")
        return None
    if _manual_skip(manual, source):
        return "manual", f"{SOURCE_LABELS[source]} skip toggle is ON (set by {manual.get('by') or 'admin'})"
    if auto and auto.get("skip"):
        return "auto", f"1st trade {auto.get('symbol')} already reached 1:{AUTO_SKIP_RR:g} — 2nd order not needed"
    return None


def mark_auto_skip(symbol, rr):
    """Record that today's trade touched 2R. Only the first trade to get
    there is recorded; returns True if this call wrote it."""
    date_str = _today()
    try:
        if _read("auto", date_str):
            return False
        body = {"skip": True, "symbol": symbol, "rr": round(float(rr), 2),
                "at": datetime.datetime.now(IST).strftime("%H:%M:%S")}
        _s3.put_object(Bucket=BUCKET, Key=f"{PREFIX}/{date_str}/auto.json",
                       Body=json.dumps(body).encode(), ContentType="application/json")
        logger.info(f"🎯 {symbol} reached {rr:.2f}R — further orders skipped today")
        return True
    except Exception as exc:
        logger.error(f"❌ couldn't record 1:2 auto-skip for {symbol}: {exc}")
        return False
