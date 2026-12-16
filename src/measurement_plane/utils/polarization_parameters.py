"""Polarization projections: cos(theta) H + exp(i phase) sin(theta) V."""
import cmath
import math

OZ_PROJECTIONS = {
    "H": (0.0, 0.0), "V": (90.0, 0.0),
    "D": (45.0, 0.0), "A": (135.0, 0.0),
    "R": (45.0, -90.0), "L": (45.0, 90.0),
}


def polarization_parameters(theta_deg, phase_deg=0):
    result = {}
    for name, value, period in (("theta_deg", theta_deg, 180), ("phase_deg", phase_deg, 360)):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"{name} must be a finite number")
        result[name] = float(value) % period
    if result["phase_deg"] >= 180:
        result["phase_deg"] -= 360
    return result


def projection_parameters(projection):
    name = str(projection).strip().upper()
    if name not in OZ_PROJECTIONS:
        raise ValueError("Projection must be H, V, D, A, R, or L")
    theta, phase = OZ_PROJECTIONS[name]
    return {"theta_deg": theta, "phase_deg": phase}


def jones_state(theta_deg, phase_deg=0):
    values = polarization_parameters(theta_deg, phase_deg)
    theta, phase = math.radians(values["theta_deg"]), math.radians(values["phase_deg"])
    return math.cos(theta), cmath.exp(1j * phase) * math.sin(theta)


def polarization_properties():
    return {
        "theta_deg": {"type": "number", "default": 0, "description": "Polarization angle; linear when phase is zero."},
        "phase_deg": {"type": "number", "default": 0, "description": "Relative H/V phase; R is -90°, L is +90° at theta 45°."},
    }
