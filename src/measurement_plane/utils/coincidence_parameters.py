"""Timing contract shared by coincidence measurements and their callers."""

import math

DEFAULT_PEAK_TRACKING_HISTORY_S = 300.0
MIN_PEAK_TRACKING_HISTORY_COUNT = 3
FWHM_PER_SIGMA = 2 * math.sqrt(2 * math.log(2))
DEFAULT_SIGMA_GUESS_NS = 1.0
AUTOMATIC_SEARCH_EXPOSURE_S = 10
AUTOMATIC_MAX_INTEGRATION_TIME_S = 900


def default_peak_tracking_history_count(integration_time_s):
    """Five acquired minutes of positions, with at least three valid fits."""
    duration = _finite_number(integration_time_s, "integration_time_s")
    if duration <= 0:
        raise ValueError("integration_time_s must be positive")
    return max(MIN_PEAK_TRACKING_HISTORY_COUNT,
               math.ceil(DEFAULT_PEAK_TRACKING_HISTORY_S / duration))


def _finite_number(value, name):
    try:
        number = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} must be a finite number") from error
    if isinstance(value, bool) or not math.isfinite(number):
        raise ValueError(f"{name} must be a finite number")
    return number


def _normalize_aliases(result, canonical, aliases, default):
    values = []
    if canonical in result:
        values.append((canonical, _finite_number(result[canonical], canonical)))
    for name, scale in aliases:
        if name in result:
            values.append((name, _finite_number(result.pop(name), name) * scale))
    if values and any(not math.isclose(value, values[0][1], rel_tol=1e-12, abs_tol=1e-12)
                      for _, value in values[1:]):
        raise ValueError(f"Conflicting {canonical} and legacy values")
    result[canonical] = values[0][1] if values else default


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
    # Older saved requests remain readable, but following is automatic now.
    result.pop("peak_tracking_history_count", None)
    _normalize_aliases(result, "initial_delay_ps", (("peak0_ps", 1), ("initial_peak0_ps", 1), ("peak0", 1)), 0.)
    _normalize_aliases(result, "sigma_guess_ns", (("p0_sigma_ns", 1), ("expected_peak_fwhm_ns", 1/FWHM_PER_SIGMA)), DEFAULT_SIGMA_GUESS_NS)
    if result["sigma_guess_ns"] <= 0:
        raise ValueError("sigma_guess_ns must be positive")
    return result


def coincidence_measurement_timeout_s(parameters, margin_s=90):
    """Allow the complete requested repetitions plus setup/transport overhead."""
    if parameters.get("peak_mode") == "automatic":
        return AUTOMATIC_SEARCH_EXPOSURE_S + AUTOMATIC_MAX_INTEGRATION_TIME_S + margin_s
    timing = normalize_coincidence_timing(parameters)
    return timing["integration_time_s"] * timing["repetitions"] + margin_s


def coincidence_timing_properties(*, integration_time_s=1, repetitions=1):
    """JSON-schema fields used by analyzers that delegate to coincidences."""
    return {
        "sigma_guess_ns": {"type": "number", "exclusiveMinimum": 0, "default": DEFAULT_SIGMA_GUESS_NS,
                        "description": "Approximate peak standard deviation."},
        "integration_time_s": {"type": "number", "exclusiveMinimum": 0, "default": integration_time_s,
                               "description": "Data duration per histogram."},
        "repetitions": {"type": "integer", "minimum": 1, "default": repetitions,
                        "description": "Histograms per rate average."},
    }


def coincidence_mode_properties():
    return {
        "peak_mode": {"type": "string", "default": "automatic", "title": "Automatic",
            "oneOf": [{"enum": ["automatic", "manual"]},
                      {"enum": ["follow_peak", "fixed_peak"], "deprecated": True}],
            "x-ui-control": {"widget": "switch", "activeValue": "automatic", "inactiveValue": "manual"},
            "description": "Find and track measurement settings."},
        "follow_peak": {"type": "boolean", "default": False, "title": "Follow peak",
            "x-ui-control": {"widget": "switch"}, "description": "Recenter and recover a lost peak.",
            "x-visible-when": {"peak_mode": ["manual", "follow_peak", "fixed_peak"]}},
        "max_path_difference_km": {"type": "number", "exclusiveMinimum": 0, "default": 100,
            "description": "Maximum difference between fiber lengths."},
    }


def coincidence_request_parameters(parameters, default_mode="automatic"):
    """Construct a downstream request using the mode's supported controls."""
    mode = parameters.get("peak_mode", default_mode)
    if mode not in {"automatic", "manual", "follow_peak", "fixed_peak"}:
        raise ValueError("peak_mode must be automatic or manual")
    if mode == "automatic":
        # Manual settings in saved forms must not constrain automatic acquisition.
        seed = {key: parameters[key] for key in
                ("sigma_guess_ns", "p0_sigma_ns", "expected_peak_fwhm_ns") if key in parameters}
        timing = normalize_coincidence_timing(seed)
        output = {"channels": parameters["channels"], "peak_mode": "automatic",
                  "sigma_guess_ns": timing["sigma_guess_ns"]}
    else:
        timing = normalize_coincidence_timing(parameters, repetitions=5)
        if "time_bin_ns" in timing and "time_bin" in timing and float(timing["time_bin_ns"]) != float(timing["time_bin"]):
            raise ValueError("Conflicting time_bin_ns and legacy time_bin")
        follow = mode == "follow_peak" or (mode == "manual" and bool(timing.get("follow_peak", False)))
        output = {"channels": timing["channels"], "peak_mode": "manual", "follow_peak": follow,
                  **{key: timing[key] for key in ("integration_time_s", "repetitions", "sigma_guess_ns", "initial_delay_ps")},
                  "range_ns": timing.get("range_ns", 10),
                  "time_bin_ns": timing.get("time_bin_ns", timing.get("time_bin", .1)),
                  "coincidence_window_ns": timing.get("coincidence_window_ns", 1)}
    if mode == "automatic" or output.get("follow_peak"):
        distance = _finite_number(parameters.get("max_path_difference_km", 100), "max_path_difference_km")
        if distance <= 0:
            raise ValueError("max_path_difference_km must be positive")
        output["max_path_difference_km"] = distance
    return output
