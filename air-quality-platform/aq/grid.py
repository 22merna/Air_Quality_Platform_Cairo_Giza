
import json
import math
from pathlib import Path


EXPECTED_POINT_COUNT = 9


def load_grid_config():
    config_path = (
        Path(__file__).resolve().parents[1]
        / "config"
        / "cams_grid.json"
    )

    if not config_path.is_file():
        raise FileNotFoundError(
            f"CAMS grid configuration not found: {config_path}"
        )

    with config_path.open(encoding="utf-8") as f:
        config = json.load(f)

    required_fields = [
        "grid_name",
        "grid_version",
        "data_source",
        "model",
        "measurement_type",
        "dataset_kind",
        "native_resolution",
        "api_resolution",
    ]

    for field in required_fields:
        if not config.get(field):
            raise ValueError(
                f"Missing CAMS grid configuration field: {field}"
            )

    expected_version = f"{config['grid_name']}_v1"

    if config["grid_version"] != expected_version:
        raise ValueError(
            "Invalid CAMS grid version: "
            f"expected {expected_version}, "
            f"found {config['grid_version']}"
        )

    if config["measurement_type"] != "model":
        raise ValueError(
            "CAMS grid measurement_type must be 'model'"
        )

    if config["dataset_kind"] != "historical_model":
        raise ValueError(
            "CAMS grid dataset_kind must be 'historical_model'"
        )

    points = config.get("points")

    if not isinstance(points, list):
        raise ValueError("CAMS grid points must be a list")

    if len(points) != EXPECTED_POINT_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_POINT_COUNT} CAMS grid points, "
            f"found {len(points)}"
        )

    ids = []
    coordinates = set()

    for point in points:
        point_id = point.get("grid_point_id")

        if not point_id:
            raise ValueError(
                "CAMS grid point is missing grid_point_id"
            )

        point_id = str(point_id)

        if point_id in ids:
            raise ValueError(
                f"Duplicate CAMS grid point ID: {point_id}"
            )

        ids.append(point_id)

        try:
            latitude = float(point["latitude"])
            longitude = float(point["longitude"])
        except (KeyError, TypeError, ValueError):
            raise ValueError(
                f"Invalid coordinates for grid point {point_id}"
            )

        if (
            not math.isfinite(latitude)
            or not -90 <= latitude <= 90
        ):
            raise ValueError(
                f"Invalid latitude for grid point {point_id}"
            )

        if (
            not math.isfinite(longitude)
            or not -180 <= longitude <= 180
        ):
            raise ValueError(
                f"Invalid longitude for grid point {point_id}"
            )

        coordinate = (latitude, longitude)

        if coordinate in coordinates:
            raise ValueError(
                f"Duplicate coordinates in CAMS grid: {coordinate}"
            )

        coordinates.add(coordinate)

        # Normalize IDs and coordinates for downstream consumers.
        point["grid_point_id"] = point_id
        point["latitude"] = latitude
        point["longitude"] = longitude

    return config


def grid_point_map():
    """Return approved grid points indexed by their IDs."""
    config = load_grid_config()

    return {
        point["grid_point_id"]: {
            "latitude": point["latitude"],
            "longitude": point["longitude"],
        }
        for point in config["points"]
    }
