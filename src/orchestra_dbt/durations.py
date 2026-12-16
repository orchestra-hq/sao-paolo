"""Parsing dbt `lag_tolerance` durations."""

import re
from fractions import Fraction

# Seconds per unit, for the units dbt accepts. Case matters: "M" is months.
_SECONDS: dict[str, Fraction | int] = {
    "ns": Fraction(1, 10**9),
    "us": Fraction(1, 10**6),
    "ms": Fraction(1, 1000),
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
    "M": 2630016,
    "y": 31557600,
}
_ALIASES = {
    **dict.fromkeys(("nanos", "nsec"), "ns"),
    **dict.fromkeys(("usec", "µs"), "us"),
    **dict.fromkeys(("millis", "msec"), "ms"),
    **dict.fromkeys(("seconds", "second", "secs", "sec"), "s"),
    **dict.fromkeys(("minutes", "minute", "mins", "min"), "m"),
    **dict.fromkeys(("hours", "hour", "hrs", "hr"), "h"),
    **dict.fromkeys(("days", "day"), "d"),
    **dict.fromkeys(("weeks", "week", "wks", "wk"), "w"),
    **dict.fromkeys(("months", "month"), "M"),
    **dict.fromkeys(("years", "year", "yrs", "yr"), "y"),
}
# dbt-oss writes lag_tolerance to the manifest as {count, period}.
_PERIODS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
_PART = re.compile(r"\s*(\d+)\s*([a-zA-Zµ]+)\s*")


def parse_lag_tolerance_seconds(value: object) -> int:
    """Seconds from a dbt `lag_tolerance`: a duration such as "45m" or "1h30m"
    (dbt-core), or {count, period} (dbt-oss). Like dbt, it must be whole seconds."""
    if isinstance(value, dict):
        count, period = value.get("count"), value.get("period")
        if type(count) is int and count >= 0 and period in _PERIODS:
            return count * _PERIODS[period]
        raise ValueError(f"Invalid lag_tolerance: {value!r}")

    text = value.strip() if isinstance(value, str) else ""
    parts = _PART.findall(text)
    # Anything left after removing the parts means the text isn't a duration.
    if not parts or _PART.sub("", text):
        raise ValueError(f"Invalid lag_tolerance: {value!r}")
    total = Fraction(0)
    for count, unit in parts:
        unit = _ALIASES.get(unit, unit)
        if unit not in _SECONDS:
            raise ValueError(f"Invalid lag_tolerance: {value!r}")
        total += int(count) * _SECONDS[unit]
    if total.denominator != 1:
        raise ValueError(f"Invalid lag_tolerance: {value!r} is not whole seconds")
    return int(total)


def parse_lag_tolerance_minutes(value: object) -> int:
    """Whole minutes from a dbt `lag_tolerance`, rounding sub-minute values up."""
    return -(-parse_lag_tolerance_seconds(value) // 60)  # integer ceil
