#!/usr/bin/env python3
"""Tableau de bord Vélib' alimenté par les collections MongoDB du pipeline."""

import logging
import os
from datetime import datetime, timedelta, timezone

import requests
from flask import Flask, jsonify, render_template, request
from pymongo import MongoClient, DESCENDING
from pymongo.errors import PyMongoError

from dashboard.recommendations import (
    FuzzyRecommendationEngine,
    Geocoder,
    KafkaStationState,
    haversine_meters,
)

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)

mongo = MongoClient(
    os.getenv("MONGO_URI", "mongodb://localhost:27017"),
    serverSelectionTimeoutMS=3000,
)
database = mongo[os.getenv("MONGO_DATABASE", "velib")]
indexes_ready = False
geocoder = Geocoder()
station_state = KafkaStationState()
fuzzy_engine = FuzzyRecommendationEngine()

if os.getenv("ENABLE_KAFKA_RECOMMENDER", "1") == "1":
    station_state.start()


def json_time(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="seconds")
    return value


def bike_type_totals(station):
    mechanical = 0
    electric = 0
    for item in station.get("num_bikes_available_types") or []:
        if not isinstance(item, dict):
            continue
        mechanical += item.get("mechanical") or 0
        electric += item.get("ebike") or 0
    return mechanical, electric


def station_status(station):
    bikes = station.get("num_bikes_available")
    docks = station.get("num_docks_available")
    capacity = station.get("capacity")

    if bikes is None and docks is None:
        return "unknown"
    if bikes is not None and bikes <= 0:
        return "empty"
    if docks is not None and docks <= 0:
        return "full"
    if capacity and bikes is not None and bikes / capacity >= 0.9:
        return "near_full"
    if bikes is not None and bikes <= 2:
        return "low_bikes"
    return "available"


def station_for_json(station):
    mechanical, electric = bike_type_totals(station)
    return {
        "station_id": station.get("station_id"),
        "name": station.get("name") or f"Station {station.get('station_id', '')}",
        "lat": station.get("lat"),
        "lon": station.get("lon"),
        "capacity": station.get("capacity"),
        "bikes": station.get("num_bikes_available"),
        "docks": station.get("num_docks_available"),
        "mechanical": mechanical,
        "electric": electric,
        "status": station_status(station),
        "is_installed": station.get("is_installed"),
        "is_renting": station.get("is_renting"),
    }


def dashboard_payload():
    global indexes_ready
    if not indexes_ready:
        database.station_snapshots.create_index([("collected_at", DESCENDING)])
        database.availability_5m.create_index([("window_end", DESCENDING)])
        indexes_ready = True

    recent_stations = list(
        database.station_snapshots.find(
            {},
            {
                "_id": 0,
                "collected_at": 1,
                "station_id": 1,
                "name": 1,
                "lat": 1,
                "lon": 1,
                "capacity": 1,
                "num_bikes_available": 1,
                "num_docks_available": 1,
                "num_bikes_available_types": 1,
                "is_installed": 1,
                "is_renting": 1,
            },
        )
        .sort("collected_at", DESCENDING)
        .limit(5000)
    )
    if not recent_stations:
        return {
            "ready": False,
            "message": "En attente des premières données enregistrées dans MongoDB.",
            "stations": [],
            "metrics": [],
        }

    snapshot_sizes = {}
    for station in recent_stations:
        collected_at = station.get("collected_at")
        if collected_at is not None:
            snapshot_sizes[collected_at] = snapshot_sizes.get(collected_at, 0) + 1
    latest_time = max(
        snapshot_sizes,
        key=lambda timestamp: (snapshot_sizes[timestamp], timestamp),
    )
    stations = [
        station_for_json(station)
        for station in recent_stations
        if station.get("collected_at") == latest_time
    ]

    recent_metrics = database.availability_5m.find(
        {"window_end": {"$gte": datetime.now(timezone.utc) - timedelta(hours=6)}},
        {
            "_id": 0,
            "window_start": 1,
            "window_end": 1,
            "station_observations": 1,
            "total_bikes_available": 1,
            "total_docks_available": 1,
            "empty_station_observations": 1,
            "full_station_observations": 1,
            "near_full_station_observations": 1,
            "installed_station_observations": 1,
        },
    )
    metrics = list(
        recent_metrics
        .sort("window_end", DESCENDING)
        .limit(24)
    )
    metrics.reverse()
    for metric in metrics:
        metric["window_start"] = json_time(metric.get("window_start"))
        metric["window_end"] = json_time(metric.get("window_end"))

    totals = {
        "stations": len(stations),
        "bikes": sum(station["bikes"] or 0 for station in stations),
        "docks": sum(station["docks"] or 0 for station in stations),
        "mechanical": sum(station["mechanical"] for station in stations),
        "electric": sum(station["electric"] for station in stations),
        "empty": sum(station["status"] == "empty" for station in stations),
        "low_bikes": sum(station["status"] == "low_bikes" for station in stations),
        "full": sum(station["status"] == "full" for station in stations),
        "near_full": sum(station["status"] == "near_full" for station in stations),
        "operational": sum(station["is_renting"] == 1 for station in stations),
    }
    capacity = sum(station["capacity"] or 0 for station in stations)
    totals["occupancy_percent"] = (
        round(100 * totals["bikes"] / capacity) if capacity else None
    )

    stations.sort(key=lambda station: (station["bikes"] is None, station["bikes"] or 0))
    return {
        "ready": True,
        "last_updated": json_time(latest_time),
        "totals": totals,
        "stations": stations,
        "metrics": metrics,
    }


def recommendation_input(payload):
    if not isinstance(payload, dict):
        raise ValueError("Le corps JSON doit être un objet.")

    lat = payload.get("lat")
    lon = payload.get("lon")
    address = payload.get("address")

    if lat is None or lon is None:
        if not isinstance(address, str) or not address.strip():
            raise ValueError("Fournissez une adresse ou des coordonnées lat/lon.")
        try:
            geocoded = geocoder.geocode(address)
            lat = geocoded["lat"]
            lon = geocoded["lon"]
            geocoded_address = geocoded.get("display_name")
        except LookupError as exc:
            raise LookupError(str(exc)) from exc
        except RuntimeError as exc:
            raise RuntimeError(str(exc)) from exc
        except (requests.RequestException, KeyError, ValueError, TypeError) as exc:
            raise RuntimeError("Le service de géocodage est indisponible.") from exc
    else:
        geocoded_address = address if isinstance(address, str) else None

    try:
        lat = float(lat)
        lon = float(lon)
    except (TypeError, ValueError) as exc:
        raise ValueError("Les coordonnées doivent être numériques.") from exc
    if not -90 <= lat <= 90 or not -180 <= lon <= 180:
        raise ValueError("Les coordonnées sont hors limites.")

    radius = payload.get("radius_m", 1500)
    limit = payload.get("limit", 10)
    try:
        radius = float(radius)
        limit = int(limit)
    except (TypeError, ValueError) as exc:
        raise ValueError("Le rayon et la limite doivent être numériques.") from exc
    if not 100 <= radius <= 5000:
        raise ValueError("Le rayon doit être compris entre 100 et 5000 mètres.")
    if not 1 <= limit <= 20:
        raise ValueError("La limite doit être comprise entre 1 et 20.")

    bike_type = payload.get("bike_type", "indifferent")
    if bike_type not in ("indifferent", "mechanical", "electric"):
        raise ValueError("bike_type doit être indifferent, mechanical ou electric.")

    profile = payload.get("profile", "balanced")
    if profile not in fuzzy_engine.profiles:
        raise ValueError(
            "profile doit être balanced, proximity, availability, speed ou electric."
        )

    custom_weights = payload.get("custom_weights")
    if custom_weights is not None:
        if not isinstance(custom_weights, dict):
            raise ValueError("custom_weights doit être un objet.")
        for key, value in custom_weights.items():
            if key not in ("distance", "availability", "type", "freshness"):
                raise ValueError("Une clé de custom_weights est invalide.")
            try:
                number = float(value)
            except (TypeError, ValueError) as exc:
                raise ValueError("Les poids personnalisés doivent être numériques.") from exc
            if not 0 <= number <= 2:
                raise ValueError("Les poids doivent être compris entre 0 et 2.")

    return {
        "lat": lat,
        "lon": lon,
        "address": geocoded_address,
        "radius": radius,
        "limit": limit,
        "bike_type": bike_type,
        "profile": profile,
        "custom_weights": custom_weights,
    }


def station_age_minutes(station):
    collected_at = station.get("collected_at")
    if isinstance(collected_at, datetime):
        timestamp = collected_at
    elif isinstance(collected_at, str):
        try:
            timestamp = datetime.fromisoformat(collected_at.replace("Z", "+00:00"))
        except ValueError:
            return 1440.0
    else:
        return 1440.0
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    return max(
        0.0,
        (datetime.now(timezone.utc) - timestamp.astimezone(timezone.utc)).total_seconds()
        / 60,
    )


def classic_score(station, distance_meters, bike_type, radius):
    bikes = station.get("bikes") or 0
    type_count = station.get("mechanical") or 0 if bike_type == "mechanical" else station.get("electric") or 0 if bike_type == "electric" else bikes
    distance_score = max(0.0, 1 - distance_meters / radius)
    availability_score = min(1.0, bikes / 20)
    type_score = min(1.0, type_count / 10)
    freshness_score = max(0.0, 1 - station_age_minutes(station) / 60)
    return round(100 * (0.35 * distance_score + 0.35 * availability_score + 0.15 * type_score + 0.15 * freshness_score))


def build_recommendations(parameters, compare=False):
    if station_state.count() == 0:
        station_state.fallback_from_mongo(database)

    candidates = []
    for station in station_state.snapshot():
        lat = station.get("lat")
        lon = station.get("lon")
        if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
            continue
        distance = haversine_meters(parameters["lat"], parameters["lon"], float(lat), float(lon))
        if distance > parameters["radius"]:
            continue

        if station.get("is_renting") not in (None, 1):
            continue
        bikes = station.get("bikes") or 0
        if parameters["bike_type"] == "mechanical" and (station.get("mechanical") or 0) <= 0:
            continue
        if parameters["bike_type"] == "electric" and (station.get("electric") or 0) <= 0:
            continue
        if parameters["bike_type"] == "indifferent" and bikes <= 0:
            continue

        try:
            fuzzy = fuzzy_engine.recommend(
                station,
                distance,
                parameters["bike_type"],
                parameters["profile"],
                parameters["custom_weights"],
            )
        except ValueError:
            continue

        age_minutes = station_age_minutes(station)
        result = {
            "station_id": station.get("station_id"),
            "name": station.get("name") or f"Station {station.get('station_id', '')}",
            "address": station.get("name"),
            "lat": lat,
            "lon": lon,
            "distance_meters": round(distance),
            "walking_minutes": round(distance / 75),
            "bikes": bikes,
            "mechanical": station.get("mechanical") or 0,
            "electric": station.get("electric") or 0,
            "docks": station.get("docks"),
            "capacity": station.get("capacity"),
            "data_age_minutes": round(age_minutes),
            "is_installed": station.get("is_installed"),
            "is_renting": station.get("is_renting"),
            "score": fuzzy["score"],
            "explanation": fuzzy["explanation"],
            "activated_rules": fuzzy["activated_rules"],
        }
        if compare:
            result["proximity_score"] = round(
                100 * max(0.0, 1 - distance / parameters["radius"])
            )
            result["weighted_score"] = classic_score(
                station,
                distance,
                parameters["bike_type"],
                parameters["radius"],
            )
        candidates.append(result)

    candidates.sort(key=lambda item: (-item["score"], item["distance_meters"]))
    for rank, item in enumerate(candidates[: parameters["limit"]], start=1):
        item["rank"] = rank
    recommendations = candidates[: parameters["limit"]]

    if compare:
        proximity = sorted(
            candidates,
            key=lambda item: item["distance_meters"],
        )[: parameters["limit"]]
        weighted = sorted(
            candidates,
            key=lambda item: (-item["weighted_score"], item["distance_meters"]),
        )[: parameters["limit"]]

        def comparison_items(items, score_key):
            return [
                {
                    "rank": rank,
                    "station_id": item["station_id"],
                    "name": item["name"],
                    "distance_meters": item["distance_meters"],
                    "bikes": item["bikes"],
                    "score": item[score_key],
                }
                for rank, item in enumerate(items, start=1)
            ]

        return {
            "recommendations": recommendations,
            "comparison": {
                "proximity": comparison_items(proximity, "proximity_score"),
                "weighted": comparison_items(weighted, "weighted_score"),
                "fuzzy": comparison_items(recommendations, "score"),
            },
        }
    return {"recommendations": recommendations}


@app.get("/")
def home():
    return render_template("index.html")


@app.get("/api/dashboard")
def api_dashboard():
    try:
        return jsonify(dashboard_payload())
    except PyMongoError:
        app.logger.exception("Échec de lecture des collections MongoDB")
        return jsonify({"error": "MongoDB est indisponible. Vérifiez le service."}), 503


@app.get("/api/health")
def api_health():
    try:
        mongo.admin.command("ping")
        return jsonify({"status": "ok"})
    except PyMongoError:
        app.logger.exception("Échec de connexion MongoDB")
        return jsonify({"status": "error", "message": "MongoDB indisponible"}), 503


@app.get("/api/recommendations/status")
def recommendation_status():
    return jsonify(
        {
            "kafka_state_stations": station_state.count(),
            "geocoding_enabled": bool(geocoder.base_url),
            "profiles": sorted(fuzzy_engine.profiles),
        }
    )


@app.post("/api/recommendations/stations")
def recommendation_api():
    payload = request.get_json(silent=True)
    try:
        parameters = recommendation_input(payload)
        result = build_recommendations(parameters)
        return jsonify(
            {
                "ready": True,
                "search": {
                    "lat": parameters["lat"],
                    "lon": parameters["lon"],
                    "address": parameters["address"],
                    "radius_m": parameters["radius"],
                    "bike_type": parameters["bike_type"],
                    "profile": parameters["profile"],
                },
                **result,
                "disclaimer": "Le score exprime une pertinence relative, pas une garantie de disponibilité.",
            }
        )
    except LookupError as exc:
        return jsonify({"error": str(exc), "code": "ADDRESS_NOT_FOUND"}), 422
    except RuntimeError as exc:
        return jsonify({"error": str(exc), "code": "GEOCODER_UNAVAILABLE"}), 503
    except ValueError as exc:
        return jsonify({"error": str(exc), "code": "INVALID_INPUT"}), 400
    except PyMongoError:
        app.logger.exception("Échec de lecture des données de recommandation")
        return jsonify({"error": "MongoDB indisponible.", "code": "MONGO_UNAVAILABLE"}), 503


@app.post("/api/recommendations/compare")
def recommendation_compare_api():
    payload = request.get_json(silent=True)
    try:
        parameters = recommendation_input(payload)
        result = build_recommendations(parameters, compare=True)
        return jsonify(
            {
                "ready": True,
                "search": {
                    "lat": parameters["lat"],
                    "lon": parameters["lon"],
                    "address": parameters["address"],
                    "radius_m": parameters["radius"],
                    "bike_type": parameters["bike_type"],
                    "profile": parameters["profile"],
                },
                **result,
                "disclaimer": "Comparaison reproductible entre trois approches.",
            }
        )
    except LookupError as exc:
        return jsonify({"error": str(exc), "code": "ADDRESS_NOT_FOUND"}), 422
    except RuntimeError as exc:
        return jsonify({"error": str(exc), "code": "GEOCODER_UNAVAILABLE"}), 503
    except ValueError as exc:
        return jsonify({"error": str(exc), "code": "INVALID_INPUT"}), 400
    except PyMongoError:
        app.logger.exception("Échec de lecture des données de comparaison")
        return jsonify({"error": "MongoDB indisponible.", "code": "MONGO_UNAVAILABLE"}), 503


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8501, debug=False)
