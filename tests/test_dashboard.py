import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from dashboard.app import bike_type_totals, json_time, station_status
from dashboard.app import build_recommendations
from dashboard.recommendations import (
    FuzzyRecommendationEngine,
    Geocoder,
    haversine_meters,
)


class DashboardHelpersTests(unittest.TestCase):
    def test_station_alert_thresholds_and_missing_fields(self):
        self.assertEqual(station_status({"num_bikes_available": 0}), "empty")
        self.assertEqual(
            station_status(
                {"num_bikes_available": 1, "num_docks_available": 0}
            ),
            "full",
        )
        self.assertEqual(
            station_status(
                {
                    "num_bikes_available": 9,
                    "num_docks_available": 5,
                    "capacity": 10,
                }
            ),
            "near_full",
        )
        self.assertEqual(station_status({}), "unknown")
        self.assertEqual(
            station_status(
                {"num_bikes_available": None, "num_docks_available": None}
            ),
            "unknown",
        )

    def test_bike_types_tolerate_missing_values(self):
        self.assertEqual(
            bike_type_totals(
                {
                    "num_bikes_available_types": [
                        {"mechanical": 3},
                        {"ebike": 7},
                        None,
                    ]
                }
            ),
            (3, 7),
        )

    def test_database_timestamps_are_serialized_as_utc(self):
        self.assertEqual(
            json_time(datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)),
            "2026-12-15T09:00:00+00:00",
        )
        self.assertEqual(
            json_time(datetime(2026, 12, 15, 9, 0)),
            "2026-12-15T09:00:00+00:00",
        )


class RecommendationEngineTests(unittest.TestCase):
    def setUp(self):
        self.engine = FuzzyRecommendationEngine()

    def station(self, **changes):
        station = {
            "station_id": "1",
            "name": "Station test",
            "lat": 48.8566,
            "lon": 2.3522,
            "capacity": 30,
            "bikes": 14,
            "mechanical": 5,
            "electric": 9,
            "docks": 16,
            "is_renting": 1,
            "collected_at": datetime.now(timezone.utc),
        }
        station.update(changes)
        return station

    def test_close_station_with_many_bikes_scores_high(self):
        result = self.engine.recommend(
            self.station(), 300, "electric", "electric"
        )
        self.assertGreaterEqual(result["score"], 60)
        self.assertLessEqual(result["score"], 100)

    def test_closed_station_is_excluded(self):
        with self.assertRaises(ValueError):
            self.engine.recommend(
                self.station(is_renting=0), 300, "indifferent", "balanced"
            )

    def test_missing_requested_bike_type_is_excluded(self):
        with self.assertRaises(ValueError):
            self.engine.recommend(
                self.station(electric=0), 300, "electric", "balanced"
            )

    def test_stale_data_reduces_recommendation(self):
        from datetime import timedelta

        recent = self.engine.recommend(
            self.station(collected_at=datetime.now(timezone.utc)),
            600,
            "indifferent",
            "balanced",
        )
        stale = self.engine.recommend(
            self.station(
                collected_at=datetime.now(timezone.utc) - timedelta(hours=2)
            ),
            600,
            "indifferent",
            "balanced",
        )
        self.assertLess(stale["score"], recent["score"])

    def test_haversine_same_point_is_zero(self):
        self.assertAlmostEqual(
            haversine_meters(48.8566, 2.3522, 48.8566, 2.3522),
            0.0,
        )

    @patch("dashboard.recommendations.requests.get")
    def test_default_geocoder_resolves_address_with_nominatim(self, get):
        response = Mock()
        response.json.return_value = [
            {"lat": "48.8566", "lon": "2.3522", "display_name": "Paris, France"}
        ]
        get.return_value = response
        geocoder = Geocoder(base_url="https://nominatim.example/search")

        result = geocoder.geocode("Paris")

        self.assertEqual(result["lat"], 48.8566)
        self.assertEqual(result["lon"], 2.3522)
        get.assert_called_once()
        response.raise_for_status.assert_called_once()


class RecommendationApiTests(unittest.TestCase):
    def setUp(self):
        from dashboard.app import app

        app.config["TESTING"] = True
        self.client = app.test_client()

    def test_invalid_coordinates_are_rejected(self):
        response = self.client.post(
            "/api/recommendations/stations",
            json={"lat": 91, "lon": 2.3522},
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.get_json()["code"], "INVALID_INPUT")

    @patch("dashboard.app.geocoder.geocode", side_effect=LookupError("Adresse introuvable."))
    def test_unknown_address_has_explicit_error(self, geocode):
        response = self.client.post(
            "/api/recommendations/stations",
            json={"address": "Une adresse de test"},
        )
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.get_json()["code"], "ADDRESS_NOT_FOUND")
        geocode.assert_called_once_with("Une adresse de test")

    @patch("dashboard.app.station_state")
    def test_comparison_returns_station_names_and_explained_scores(self, state):
        state.count.return_value = 1
        state.snapshot.return_value = [
            {
                "station_id": "42",
                "name": "Station test",
                "lat": 48.8566,
                "lon": 2.3522,
                "bikes": 8,
                "mechanical": 4,
                "electric": 4,
                "docks": 12,
                "is_renting": 1,
                "collected_at": datetime.now(timezone.utc),
            }
        ]
        result = build_recommendations(
            {
                "lat": 48.8566,
                "lon": 2.3522,
                "radius": 1000,
                "limit": 5,
                "bike_type": "indifferent",
                "profile": "balanced",
                "custom_weights": None,
            },
            compare=True,
        )

        self.assertEqual(result["comparison"]["proximity"][0]["name"], "Station test")
        self.assertIn("score", result["comparison"]["weighted"][0])
        self.assertEqual(result["comparison"]["fuzzy"][0]["station_id"], "42")


if __name__ == "__main__":
    unittest.main()
