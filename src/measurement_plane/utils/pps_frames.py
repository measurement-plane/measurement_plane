"""Integer PPS frame identities; the suffix is an index, never a decimal time."""
import math

PPS_PS = 1_000_000_000_000


class PPSFrameLayout:
    def __init__(self, integration_time_s=1):
        value = float(integration_time_s)
        if not math.isfinite(value) or value <= 0 or value * PPS_PS < 1:
            raise ValueError("integration_time_s must be finite and at least one picosecond")
        self.duration_ps = min(PPS_PS, round(value * PPS_PS))
        self.slots = (PPS_PS + self.duration_ps - 1) // self.duration_ps
        if self.slots > 10_000:
            raise ValueError("Detector integration_time_s must be at least 0.0001 s (10,000 frames/s maximum)")

    @property
    def duration_s(self):
        return self.duration_ps / PPS_PS

    def ordinal(self, second, index=0):
        if not 0 <= index < self.slots:
            raise ValueError("PPS subframe index outside acquisition layout")
        return int(second) * self.slots + index

    def parse(self, label):
        parts = str(label).split(".")
        if len(parts) not in (1, 2) or any(not p.isdigit() for p in parts):
            raise ValueError("Invalid PPS frame label: %s" % label)
        if len(parts) == 1 and self.slots != 1:
            raise ValueError("Expected a PPS subframe index: %s" % label)
        return self.ordinal(int(parts[0]), int(parts[1]) if len(parts) == 2 else 0)

    def label(self, ordinal):
        second, index = divmod(int(ordinal), self.slots)
        return str(second) if self.slots == 1 else "%d.%d" % (second, index)

    def bounds(self, ordinal):
        second, index = divmod(int(ordinal), self.slots)
        low = index * self.duration_ps
        return second, low, min(PPS_PS, low + self.duration_ps)

    def start_ps(self, ordinal):
        second, low, _ = self.bounds(ordinal)
        return second * PPS_PS + low

    def at_time_ps(self, absolute_ps):
        second, offset = divmod(int(absolute_ps), PPS_PS)
        return self.ordinal(second, offset // self.duration_ps)

    def next_boundary(self, second, offset_ps):
        index = (int(offset_ps) + self.duration_ps - 1) // self.duration_ps
        return (int(second) + index // self.slots) * self.slots + index % self.slots
