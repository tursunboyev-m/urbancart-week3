"""T3: parse the POS values. Every function raises ValueError for a value it can't accept."""
from __future__ import annotations

from datetime import datetime as dt, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
import re

TZ = ZoneInfo("Asia/Tashkent")
LOCAL_ISO = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", re.ASCII)
LOCAL_EU = re.compile(r"\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}", re.ASCII)
WITH_OFFSET = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})", re.ASCII)


def parse_sold_at(text: str) -> dt.datetime:
    """'2026-12-05 14:40:47', '05.12.2026 14:40:47' (Tashkent), '2026-12-05T09:40:47Z',
    '2026-12-05T14:40:47+05:00'  ->  timezone-aware datetime in Asia/Tashkent."""
    if not isinstance(text, str):
        raise ValueError("Timestamp matn bo'lishi kerak")
    text = text.strip()
    try:
        if LOCAL_ISO.fullmatch(text):
            return dt.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
        if LOCAL_EU.fullmatch(text):
            return dt.strptime(text, "%d.%m.%Y %H:%M:%S").replace(tzinfo=TZ)
        if WITH_OFFSET.fullmatch(text):
            return dt.fromisoformat(text.replace("Z", "+00:00")).astimezone(TZ)
    except (ValueError, OverflowError):
        pass
    raise ValueError(f"Noto'g'ri vaqt formati: {text}")


def business_date_of(ts: dt.datetime) -> dt.date:
    """The business day of a timestamp: it runs from 04:00 to 03:59:59 next day, Tashkent time."""
    if not isinstance(ts, dt):
        raise ValueError("Qiymat datetime bo'lishi kerak")
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=TZ)
    tashkent_time = ts.astimezone(TZ)
    business_time = tashkent_time - timedelta(hours=4)
    return business_time.date()


def parse_decimal(text: str) -> Decimal:
    """'12500' -> 12500, '0,848' -> 0.848, '-2' -> -2. Anything else -> ValueError."""
    if not isinstance(text, str):
        raise ValueError("Qiymat matn bo'lishi kerak")
    if not re.fullmatch(r"-?\d+([.,]\d+)?", text, re.ASCII):
        raise ValueError(f"Noto'g'ri son: {text}")
    text = text.replace(",", ".")
    try:
        return Decimal(text)
    except InvalidOperation:
        raise ValueError(f"Noto'g'ri son: {text}")


def parse_qty(text: str, unit: str) -> Decimal:
    """Not 0; a whole number when unit == 'pcs'. Negative = refund."""
    unit = unit.strip().lower()
    if unit not in ("pcs", "kg"):
        raise ValueError(f"Noto'g'ri birlik: {unit}")
    qty = parse_decimal(text)
    if qty == 0:
        raise ValueError("Miqdor 0 bo'lishi mumkin emas")
    if unit == "pcs" and qty != qty.to_integral_value():
        raise ValueError("Dona miqdori butun son bo'lishi kerak")
    return qty


def parse_price(text: str) -> Decimal:
    """Greater than 0."""
    price = parse_decimal(text)
    if price <= 0:
        raise ValueError("Narx 0 dan katta bo'lishi kerak")
    return price


def parse_discount(text: str) -> Decimal:
    """'' -> 0, '0.15' / '0,15' / '15%' -> 0.15. Must be >= 0 and < 1."""
    if not isinstance(text, str):
        raise ValueError("Chegirma matn bo'lishi kerak")
    if text == "":
        return Decimal("0")
    if text.endswith("%"):
        number = text[:-1]
        discount = parse_decimal(number) / Decimal("100")
    else:
        discount = parse_decimal(text)
    if discount < 0:
        raise ValueError("Chegirma manfiy bo'lishi mumkin emas")
    if discount >= 1:
        raise ValueError("Chegirma 1 dan kichik bo'lishi kerak")
    return discount
