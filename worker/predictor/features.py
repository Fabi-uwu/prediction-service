"""Feature contract shared by training, the worker, and the API.

A prediction request describes one parcel delivery; the model returns the
probability that it arrives late. The gateway validates the same ranges (see
PredictionRequest.java), and the worker validates them again because the
database row is an external input to it.
"""
from dataclasses import dataclass

import numpy as np

WEATHER_CODES = {"clear": 0, "rain": 1, "storm": 2}

# name -> (min, max), inclusive
NUMERIC_RANGES = {
    "distance_km": (0.1, 500.0),
    "weight_kg": (0.01, 70.0),
    "hour": (0, 23),
    "day_of_week": (0, 6),
    "carrier_load": (0.0, 1.0),
}

FEATURE_ORDER = [*NUMERIC_RANGES, "weather"]


class InvalidFeatures(ValueError):
    pass


@dataclass(frozen=True)
class Delivery:
    distance_km: float
    weight_kg: float
    hour: int
    day_of_week: int
    carrier_load: float
    weather: str

    @staticmethod
    def from_dict(raw: dict) -> "Delivery":
        missing = [f for f in FEATURE_ORDER if f not in raw]
        if missing:
            raise InvalidFeatures(f"missing features: {missing}")
        for name, (lo, hi) in NUMERIC_RANGES.items():
            value = raw[name]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not lo <= value <= hi:
                raise InvalidFeatures(f"{name} must be a number in [{lo}, {hi}]")
        if raw["weather"] not in WEATHER_CODES:
            raise InvalidFeatures(f"weather must be one of {sorted(WEATHER_CODES)}")
        return Delivery(
            distance_km=float(raw["distance_km"]),
            weight_kg=float(raw["weight_kg"]),
            hour=int(raw["hour"]),
            day_of_week=int(raw["day_of_week"]),
            carrier_load=float(raw["carrier_load"]),
            weather=raw["weather"],
        )

    def vector(self) -> list[float]:
        return [
            self.distance_km,
            self.weight_kg,
            float(self.hour),
            float(self.day_of_week),
            self.carrier_load,
            float(WEATHER_CODES[self.weather]),
        ]


def to_matrix(deliveries: list[Delivery]) -> np.ndarray:
    return np.array([d.vector() for d in deliveries], dtype=np.float64)
