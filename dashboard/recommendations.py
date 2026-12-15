"""Fuzzy station recommendation engine and live station state."""

from __future__ import annotations

import math
import os
import threading
import time
from datetime import datetime, timezone
from typing import Iterable, Mapping

import requests
from kafka import KafkaConsumer

DEFAULT_GEOCODER_URL = "https://nominatim.openstreetmap.org/search"
_geocoder_lock = threading.Lock()
_last_geocoder_request = 0.0


PROFILES = {
    "balanced": {"distance": 1.0, "availability": 1.0, "type": 0.8, "freshness": 0.7},
    "proximity": {"distance": 1.8, "availability": 0.5, "type": 0.5, "freshness": 0.5},
    "availability": {"distance": 0.5, "availability": 1.8, "type": 0.7, "freshness": 0.7},
    "speed": {"distance": 1.6, "availability": 0.8, "type": 0.6, "freshness": 0.6},
    "electric": {"distance": 0.8, "availability": 1.0, "type": 1.8, "freshness": 0.7},
}


def clamp(value: float, minimum: float = 0.0, maximum: float = 100.0) -> float:
    return max(minimum, min(maximum, value))


def triangular(value: float, left: float, center: float, right: float) -> float:
    if value <= left or value >= right:
        return 0.0
    if value == center:
        return 1.0
    if value < center:
        return (value - left) / (center - left) if center != left else 0.0
    return (right - value) / (right - center) if right != center else 0.0


def trapezoidal(value: float, left: float, a: float, b: float, right: float) -> float:
    if value <= left or value >= right:
        return 0.0
    if a <= value <= b:
        return 1.0
    if value < a:
        return (value - left) / (a - left) if a != left else 0.0
    return (right - value) / (right - b) if right != b else 0.0


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius = 6371000.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    a = (
        math.sin(delta_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2) ** 2
    )
    return radius * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


class Geocoder:
    """Resolve addresses through Nominatim, with an optional configured endpoint."""

    def __init__(self, base_url: str | None = None, timeout: float = 8.0):
        self.base_url = base_url or os.getenv("NOMINATIM_URL") or DEFAULT_GEOCODER_URL
        self.timeout = timeout

    def geocode(self, address: str) -> dict:
        address = address.strip()
        if not address:
            raise ValueError("L'adresse ne peut pas être vide.")
        if len(address) > 300:
            raise ValueError("L'adresse est trop longue.")
        global _last_geocoder_request
        with _geocoder_lock:
            wait = 1.0 - (time.monotonic() - _last_geocoder_request)
            if wait > 0:
                time.sleep(wait)
            response = requests.get(
                self.base_url,
                params={"format": "json", "limit": 1, "addressdetails": 0, "q": address},
                headers={"User-Agent": "CESI-Velib-Recommendations/1.0"},
                timeout=self.timeout,
            )
            _last_geocoder_request = time.monotonic()
        response.raise_for_status()
        results = response.json()
        if not isinstance(results, list) or not results:
            raise LookupError("Adresse introuvable.")
        return {
            "lat": float(results[0]["lat"]),
            "lon": float(results[0]["lon"]),
            "display_name": results[0].get("display_name"),
        }


class FuzzyRecommendationEngine:
    """Compact Mamdani engine with configurable memberships and weighted profiles."""

    OUTPUT_MEMBERSHIP = {
        "very_low": (0, 0, 20),
        "low": (10, 25, 40),
        "medium": (30, 50, 70),
        "good": (60, 75, 90),
        "excellent": (80, 100, 100),
    }

    def __init__(self, profiles: Mapping[str, Mapping[str, float]] | None = None):
        self.profiles = dict(PROFILES if profiles is None else profiles)

    def _distance_memberships(self, meters: float) -> dict[str, float]:
        return {
            "very_close": trapezoidal(meters, -1, 0, 400, 800),
            "close": triangular(meters, 300, 800, 1500),
            "medium": triangular(meters, 1000, 1800, 3000),
            "far": trapezoidal(meters, 2500, 3500, 5000, 5001),
        }

    def _availability_memberships(self, bikes: int) -> dict[str, float]:
        return {
            "low": trapezoidal(bikes, -1, 0, 2, 6),
            "medium": triangular(bikes, 3, 8, 15),
            "high": trapezoidal(bikes, 10, 18, 100, 101),
        }

    def _freshness_memberships(self, age_minutes: float) -> dict[str, float]:
        return {
            "recent": trapezoidal(age_minutes, -1, 0, 5, 12),
            "acceptable": triangular(age_minutes, 8, 20, 35),
            "obsolete": trapezoidal(age_minutes, 30, 45, 1440, 1441),
        }

    def _type_membership(self, station: Mapping, bike_type: str) -> float:
        if bike_type == "mechanical":
            available = station.get("mechanical") or 0
        elif bike_type == "electric":
            available = station.get("electric") or 0
        else:
            available = station.get("bikes") or 0
        return trapezoidal(float(available), -1, 1, 20, 21)

    def _rules(self, distance: dict, availability: dict, freshness: dict, bike_match: float):
        return [
            (min(distance["very_close"], availability["high"], bike_match), "excellent"),
            (min(distance["close"], availability["high"]), "excellent"),
            (min(distance["medium"], availability["high"]), "good"),
            (min(distance["far"], availability["high"]), "medium"),
            (min(distance["very_close"], availability["low"]), "medium"),
            (distance["far"], "low"),
            (availability["low"], "low"),
            (freshness["obsolete"], "very_low"),
            (freshness["acceptable"], "medium"),
            (bike_match, "good"),
        ]

    def recommend(
        self,
        station: Mapping,
        distance_meters: float,
        bike_type: str = "indifferent",
        profile: str = "balanced",
        custom_weights: Mapping[str, float] | None = None,
    ) -> dict:
        if station.get("is_renting") not in (None, 1):
            raise ValueError("Station fermée.")
        bikes = station.get("bikes") or 0
        if bike_type == "mechanical" and (station.get("mechanical") or 0) <= 0:
            raise ValueError("Aucun vélo mécanique disponible.")
        if bike_type == "electric" and (station.get("electric") or 0) <= 0:
            raise ValueError("Aucun vélo électrique disponible.")
        if bike_type == "indifferent" and bikes <= 0:
            raise ValueError("Aucun vélo disponible.")

        weights = dict(self.profiles.get(profile, self.profiles["balanced"]))
        if custom_weights:
            for key in ("distance", "availability", "type", "freshness"):
                if key in custom_weights:
                    weights[key] = clamp(float(custom_weights[key]), 0.0, 2.0)

        distance = self._distance_memberships(distance_meters)
        availability = self._availability_memberships(bikes)
        age_minutes = self._data_age_minutes(station)
        freshness = self._freshness_memberships(age_minutes)
        bike_match = self._type_membership(station, bike_type)

        aggregated = {name: 0.0 for name in self.OUTPUT_MEMBERSHIP}
        activated_rules = []
        for activation, output in self._rules(distance, availability, freshness, bike_match):
            profile_weight = (
                weights["distance"] * distance["very_close"]
                + weights["availability"] * availability["high"]
                + weights["type"] * bike_match
                + weights["freshness"] * (1 - freshness["obsolete"])
            )
            profile_factor = clamp(profile_weight / 3.0, 0.25, 1.0)
            activation = clamp(activation * profile_factor, 0.0, 1.0)
            aggregated[output] = max(aggregated[output], activation)
            if activation > 0:
                activated_rules.append({"output": output, "activation": round(activation, 3)})

        score = self._centroid(aggregated)
        explanations = self._explanation(
            station, distance_meters, bike_type, bikes, age_minutes, profile
        )
        return {
            "score": round(score),
            "explanation": explanations,
            "criteria": {
                "distance_meters": round(distance_meters),
                "walking_minutes": round(distance_meters / 75),
                "available_bikes": bikes,
                "bike_match": round(bike_match, 3),
                "data_age_minutes": round(age_minutes),
            },
            "activated_rules": activated_rules[:8],
        }

    def _centroid(self, memberships: Mapping[str, float]) -> float:
        numerator = 0.0
        denominator = 0.0
        for point in range(101):
            membership = 0.0
            for name, bounds in self.OUTPUT_MEMBERSHIP.items():
                if name == "very_low":
                    output_membership = trapezoidal(point, -1, 0, 10, 20)
                elif name == "excellent":
                    output_membership = trapezoidal(point, 80, 90, 100, 101)
                else:
                    output_membership = triangular(point, *bounds)
                membership = max(
                    membership,
                    min(memberships[name], output_membership),
                )
            numerator += point * membership
            denominator += membership
        return numerator / denominator if denominator else 0.0

    @staticmethod
    def _data_age_minutes(station: Mapping) -> float:
        value = station.get("collected_at")
        if isinstance(value, datetime):
            timestamp = value
        elif isinstance(value, str):
            try:
                timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                timestamp = datetime.now(timezone.utc)
        else:
            timestamp = datetime.now(timezone.utc)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - timestamp.astimezone(timezone.utc)).total_seconds() / 60
        return max(0.0, age)

    @staticmethod
    def _explanation(
        station: Mapping,
        distance_meters: float,
        bike_type: str,
        bikes: int,
        age_minutes: float,
        profile: str,
    ) -> str:
        parts = []
        if distance_meters <= 800:
            parts.append(f"station à seulement {round(distance_meters)} m")
        elif distance_meters <= 1800:
            parts.append(f"station à {round(distance_meters)} m")
        else:
            parts.append(f"station relativement éloignée ({round(distance_meters)} m)")
        if bike_type == "electric":
            parts.append(f"{station.get('electric') or 0} vélos électriques disponibles")
        elif bike_type == "mechanical":
            parts.append(f"{station.get('mechanical') or 0} vélos mécaniques disponibles")
        else:
            parts.append(f"{bikes} vélos disponibles")
        if age_minutes <= 5:
            parts.append("données très récentes")
        elif age_minutes <= 30:
            parts.append("données actualisées récemment")
        else:
            parts.append("données potentiellement anciennes")
        return "Recommandée : " + ", ".join(parts) + f"; profil {profile}."


class KafkaStationState:
    """Maintain a deduplicated station snapshot state fed by Kafka or MongoDB."""

    def __init__(self, bootstrap: str | None = None, topic: str = "velib-stations"):
        self.bootstrap = bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.topic = topic
        self._stations: dict[str, dict] = {}
        self._lock = threading.RLock()
        self.running = False

    def update(self, station: Mapping) -> bool:
        station_id = str(station.get("station_id", "")).strip()
        if not station_id:
            return False

        incoming = dict(station)
        collected_at = incoming.get("collected_at")
        if isinstance(collected_at, str):
            try:
                incoming["collected_at"] = datetime.fromisoformat(
                    collected_at.replace("Z", "+00:00")
                )
            except ValueError:
                incoming["collected_at"] = datetime.now(timezone.utc)

        normalized = self._normalize(incoming)
        with self._lock:
            previous = self._stations.get(station_id)
            if previous:
                previous_collected = previous.get("collected_at")
                incoming_collected = normalized.get("collected_at")
                if (
                    isinstance(previous_collected, datetime)
                    and isinstance(incoming_collected, datetime)
                    and incoming_collected < previous_collected
                ):
                    return False
            self._stations[station_id] = normalized
        return True

    def update_many(self, stations: Iterable[Mapping]) -> int:
        changed = 0
        for station in stations:
            changed += 1 if self.update(station) else 0
        return changed

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [dict(station) for station in self._stations.values()]

    def count(self) -> int:
        with self._lock:
            return len(self._stations)

    def fallback_from_mongo(self, database) -> int:
        documents = list(
            database.station_snapshots.find(
                {},
                {"_id": 0},
            )
            .sort("collected_at", -1)
            .limit(5000)
        )
        latest_by_station = {}
        for document in documents:
            station_id = str(document.get("station_id", "")).strip()
            if station_id and station_id not in latest_by_station:
                latest_by_station[station_id] = document
        return self.update_many(latest_by_station.values())

    def start(self) -> None:
        if self.running:
            return
        self.running = True
        thread = threading.Thread(
            target=self._consume,
            name="velib-kafka-state",
            daemon=True,
        )
        thread.start()

    def _consume(self) -> None:
        while self.running:
            consumer = None
            try:
                consumer = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=self.bootstrap,
                    group_id=None,
                    enable_auto_commit=False,
                    auto_offset_reset="latest",
                    value_deserializer=lambda value: __import__("json").loads(
                        value.decode("utf-8")
                    ),
                    consumer_timeout_ms=1000,
                )
                for message in consumer:
                    if not isinstance(message.value, dict):
                        continue
                    self.update(message.value)
            except Exception:
                time.sleep(5)
            finally:
                if consumer is not None:
                    consumer.close()

    def stop(self) -> None:
        self.running = False

    @staticmethod
    def _normalize(station: Mapping) -> dict:
        def integer(value):
            try:
                return int(value)
            except (TypeError, ValueError):
                return None

        mechanical = electric = 0
        bike_types = station.get("num_bikes_available_types") or []
        if isinstance(bike_types, list):
            for item in bike_types:
                if isinstance(item, dict):
                    mechanical += integer(item.get("mechanical")) or 0
                    electric += integer(item.get("ebike")) or 0

        return {
            "station_id": str(station.get("station_id")),
            "name": station.get("name"),
            "lat": station.get("lat"),
            "lon": station.get("lon"),
            "capacity": integer(station.get("capacity")),
            "bikes": integer(station.get("num_bikes_available")),
            "docks": integer(station.get("num_docks_available")),
            "mechanical": mechanical,
            "electric": electric,
            "is_installed": integer(station.get("is_installed")),
            "is_renting": integer(station.get("is_renting")),
            "is_returning": integer(station.get("is_returning")),
            "collected_at": station.get("collected_at"),
        }
