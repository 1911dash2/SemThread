"""Deterministic relative time and T-1 partition watermark resolver."""

from __future__ import annotations

import calendar
import re
from datetime import date, timedelta

from semthread.domain.models import TimeRangeSpec

_MONTH_RE = re.compile(r"^(\d{4})-(\d{2})$")


def shift_calendar_months(dt_str: str, months: int, align_month_end: bool = False) -> str:
    """Shift a YYYY-MM-DD date by N calendar months, preserving month-end and leap year 2/29."""
    d = date.fromisoformat(dt_str)
    total_months = d.year * 12 + (d.month - 1) - months
    y, m_idx = divmod(total_months, 12)
    m = m_idx + 1
    last_day = calendar.monthrange(y, m)[1]
    is_src_end = d.day == calendar.monthrange(d.year, d.month)[1]
    target_day = last_day if (align_month_end and is_src_end) else min(d.day, last_day)
    return date(y, m, target_day).isoformat()


def resolve_time_range(
    explicit_range: TimeRangeSpec | None = None,
    relative_time: str | None = None,
    partition_watermark: str | None = None,
    today_override: date | None = None,
) -> TimeRangeSpec:
    """Resolve explicit/shorthand/relative time ranges anchored safely to the latest T-1 partition watermark."""
    if explicit_range is not None:
        start_s = _normalize_date_bound(explicit_range.start, is_end=False)
        end_s = _normalize_date_bound(explicit_range.end, is_end=True)
        if partition_watermark and end_s > partition_watermark and start_s <= partition_watermark:
            # Clamp open upper bound only when caller passed a month/current range beyond T-1 watermark
            if _MONTH_RE.match(explicit_range.end) or relative_time:
                end_s = partition_watermark
        return TimeRangeSpec(start=start_s, end=end_s)

    anchor = (
        date.fromisoformat(partition_watermark)
        if partition_watermark
        else (today_override or date.today()) - timedelta(days=1)
    )

    token = (relative_time or "last_7_days").strip().lower()
    if token in {"yesterday", "t-1", "latest_day", "昨天"}:
        iso = anchor.isoformat()
        return TimeRangeSpec(start=iso, end=iso)
    if token in {"last_7_days", "近7天", "最近7天"}:
        return TimeRangeSpec(start=(anchor - timedelta(days=6)).isoformat(), end=anchor.isoformat())
    if token in {"last_30_days", "近30天", "最近30天"}:
        return TimeRangeSpec(start=(anchor - timedelta(days=29)).isoformat(), end=anchor.isoformat())
    if token in {"this_month", "本月", "当月"}:
        start = anchor.replace(day=1)
        return TimeRangeSpec(start=start.isoformat(), end=anchor.isoformat())
    if token in {"last_month", "上月", "上个月"}:
        first_this = anchor.replace(day=1)
        last_prev = first_this - timedelta(days=1)
        first_prev = last_prev.replace(day=1)
        return TimeRangeSpec(start=first_prev.isoformat(), end=last_prev.isoformat())

    m_match = _MONTH_RE.match(token)
    if m_match:
        y, m = int(m_match.group(1)), int(m_match.group(2))
        last_d = calendar.monthrange(y, m)[1]
        return TimeRangeSpec(start=f"{y:04d}-{m:02d}-01", end=f"{y:04d}-{m:02d}-{last_d:02d}")

    return TimeRangeSpec(start=(anchor - timedelta(days=6)).isoformat(), end=anchor.isoformat())


def _normalize_date_bound(bound: str, is_end: bool) -> str:
    b = bound.strip()
    m = _MONTH_RE.match(b)
    if m:
        y, mo = int(m.group(1)), int(m.group(2))
        if is_end:
            last_d = calendar.monthrange(y, mo)[1]
            return f"{y:04d}-{mo:02d}-{last_d:02d}"
        return f"{y:04d}-{mo:02d}-01"
    date.fromisoformat(b)
    return b
