#!/usr/bin/env python3
"""Collecte les stations Vélib' et publie un message par station dans Kafka."""

import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

STATUS_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/"
    "opendata/Velib_Metropole/station_status.json"
)
INFO_URL = (
    "https://velib-metropole-opendata.smovengo.cloud/"
    "opendata/Velib_Metropole/station_information.json"
)
DEFAULT_TOPIC = "velib-stations"
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_INTERVAL = 60
TIMEOUT_SECONDS = 20

running = True


def stop_collection(_signum, _frame):
    global running
    running = False


def fetch_status(session, timeout):
    response = session.get(STATUS_URL, timeout=timeout)
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict):
        raise ValueError("La réponse JSON racine doit être un objet")

    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list):
        raise ValueError("Le champ data.stations doit être une liste")
    return stations


def integer_or_none(value):
    try:
        if value is None:
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def fetch_station_information(session, timeout):
    response = session.get(INFO_URL, timeout=timeout)
    response.raise_for_status()
    payload = response.json()

    if not isinstance(payload, dict):
        raise ValueError("La réponse JSON des informations doit être un objet")

    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list):
        raise ValueError("Le champ data.stations des informations doit être une liste")

    return {
        str(station["station_id"]): station
        for station in stations
        if isinstance(station, dict) and station.get("station_id") is not None
    }


def prepare_station(station, collected_at, information=None):
    if not isinstance(station, dict):
        raise ValueError("Un élément de data.stations n'est pas un objet")

    station_id = station.get("station_id")
    if station_id is None:
        return None

    prepared = {
        "station_id": str(station_id),
        "num_bikes_available": integer_or_none(
            station.get("num_bikes_available", station.get("numBikesAvailable"))
        ),
        "num_docks_available": integer_or_none(
            station.get("num_docks_available", station.get("numDocksAvailable"))
        ),
        "num_bikes_available_types": station.get("num_bikes_available_types", []),
        "is_installed": integer_or_none(station.get("is_installed")),
        "is_renting": integer_or_none(station.get("is_renting")),
        "is_returning": integer_or_none(station.get("is_returning")),
        "last_reported": integer_or_none(station.get("last_reported")),
        "collected_at": collected_at,
    }
    info = (information or {}).get(str(station_id), {})
    prepared.update(
        {
            "name": info.get("name"),
            "lat": info.get("lat"),
            "lon": info.get("lon"),
            "capacity": integer_or_none(info.get("capacity")),
        }
    )
    return prepared


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL)
    parser.add_argument("--timeout", type=int, default=TIMEOUT_SECONDS)
    parser.add_argument("--once", action="store_true", help="Publier un seul instantané")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.interval < 1:
        print("L'intervalle doit être supérieur ou égal à 1 seconde.", file=sys.stderr)
        return 2

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
    )
    session = requests.Session()
    try:
        station_information = fetch_station_information(session, args.timeout)
        print(f"Informations descriptives chargées : {len(station_information)} stations")
    except (requests.RequestException, json.JSONDecodeError, TypeError, ValueError) as exc:
        print(
            f"Impossible de charger les informations descriptives : {exc}. "
            "La collecte continue sans enrichissement.",
            file=sys.stderr,
        )
        station_information = {}

    signal.signal(signal.SIGINT, stop_collection)
    signal.signal(signal.SIGTERM, stop_collection)

    print(
        f"Collecte Vélib' démarrée : topic={args.topic}, "
        f"broker={args.bootstrap}, intervalle={args.interval}s"
    )

    while running:
        try:
            stations = fetch_status(session, args.timeout)
            collected_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            published = 0

            for station in stations:
                prepared = prepare_station(station, collected_at, station_information)
                if prepared is None:
                    continue
                producer.send(
                    args.topic,
                    key=prepared["station_id"],
                    value=prepared,
                )
                published += 1

            producer.flush()
            print(
                f"{collected_at} - {published} messages publiés "
                f"sur {len(stations)} stations reçues"
            )
        except requests.RequestException as exc:
            print(f"Erreur HTTP/réseau : {exc}", file=sys.stderr)
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            print(f"Erreur de validation JSON : {exc}", file=sys.stderr)

        if args.once:
            break
        time.sleep(args.interval)

    producer.close()
    print("Arrêt du producteur.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
