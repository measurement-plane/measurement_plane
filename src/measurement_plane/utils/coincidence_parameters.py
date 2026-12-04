"""Timing contract shared by coincidence measurements and their callers."""

import math


def _finite_number(value, name):
    try:
        number = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} must be a finite number") from error
    if isinstance(value, bool) or not math.isfinite(number):
        raise ValueError(f"{name} must be a finite number")
    return number


def normalize_coincidence_timing(parameters, *, integration_time_s=1.0, repetitions=1):
    """Read old saved timing names, but always produce the new timing contract.

    Legacy aggregation is migrated to repetitions of complete integrations.
    It no longer means sampling only part of several PPS seconds.
    """
    result = dict(parameters)
    for canonical, legacy, scale, default in (
        ("integration_time_s", "time_integration_ms", .001, integration_time_s),
        ("repetitions", "aggregation_period_s", 1, repetitions),
    ):
        current, previous = result.get(canonical), result.pop(legacy, None)
        if previous is not None:
            previous = _finite_number(previous, legacy) * scale
            if current is not None and not math.isclose(
                _finite_number(current, canonical), previous, rel_tol=1e-12, abs_tol=1e-12
            ):
                raise ValueError(f"Conflicting {canonical} and legacy {legacy}")
        value = _finite_number(current if current is not None else previous if previous is not None else default,
                               canonical)
        if value <= 0:
            raise ValueError(f"{canonical} must be positive")
        if canonical == "repetitions":
            if value != int(value):
                raise ValueError("repetitions must be a positive integer")
            value = int(value)
        result[canonical] = value
    history = result.get("peak_tracking_history_count")
    history = _finite_number(300 if history is None else history, "peak_tracking_history_count")
    if history < 1 or history != int(history):
        raise ValueError("peak_tracking_history_count must be a positive integer")
    result["peak_tracking_history_count"] = int(history)
    return result


def coincidence_measurement_timeout_s(parameters, margin_s=90):
    """Allow the complete requested repetitions plus setup/transport overhead."""
    timing = normalize_coincidence_timing(parameters)
    return timing["integration_time_s"] * timing["repetitions"] + margin_s


def coincidence_timing_properties(*, integration_time_s=1, repetitions=1):
    """JSON-schema fields used by analyzers that delegate to coincidences."""
    return {
        "integration_time_s": {"type": "number", "exclusiveMinimum": 0, "default": integration_time_s,
                               "description": "Consecutive acquired duration of each histogram, in seconds; e.g. 0.5, 5, or 900"},
        "repetitions": {"type": "integer", "minimum": 1, "default": repetitions,
                        "description": "Complete integrations per result; report their mean and sample standard deviation"},
        "peak_tracking_history_count": {"type": "integer", "minimum": 1, "default": 300,
                                        "description": "Number of valid absolute fitted peak positions averaged for tracking; 1 follows immediately, larger histories follow more slowly"},
    }
