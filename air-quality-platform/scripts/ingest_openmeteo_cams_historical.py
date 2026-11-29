import argparse
import calendar
import json
import math
import time
from datetime import date, timedelta
from pathlib import Path

from aq.core import now
from aq.infra import get, log, mark, put_envelope, session


API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
CONFIG_PATH = (
    Path(__file__).resolve().parents[1]
    / "config"
    / "cams_grid.json"
)

with CONFIG_PATH.open(encoding="utf-8") as config_file:
    GRID_CONFIG = json.load(config_file)

# Keep the Bronze source prefix unchanged so existing objects and checkpoints
# remain under the same source namespace.
SOURCE = "meteo_aq_historical"
SOURCE_FAMILY = "meteo_aq"
DATA_SOURCE = GRID_CONFIG["data_source"]
MEASUREMENT_TYPE = GRID_CONFIG["measurement_type"]
MODEL = GRID_CONFIG["model"]
DATASET_KIND = GRID_CONFIG["dataset_kind"]
GRID_NAME = GRID_CONFIG["grid_name"]

# This must remain unchanged while reusing the existing 171 point-month
# checkpoints created for cairo_giza_3x3.
GRID_VERSION = f"{GRID_NAME}_v1"
EXPECTED_GRID_VERSION = "cairo_giza_3x3_v1"

VARIABLES = ["pm2_5", "pm10"]
EXPECTED_POINT_COUNT = 9
COORDINATE_TOLERANCE = 0.02

if GRID_VERSION != EXPECTED_GRID_VERSION:
    raise ValueError(
        f"Grid version changed from {EXPECTED_GRID_VERSION} to {GRID_VERSION}. "
        "Review checkpoint compatibility before running ingestion."
    )

if MEASUREMENT_TYPE != "model":
    raise ValueError("CAMS grid configuration must use measurement_type='model'")

if DATASET_KIND != "historical_model":
    raise ValueError("CAMS grid configuration must use dataset_kind='historical_model'")

if MODEL != "cams_global":
    raise ValueError("This ingestion script expects model='cams_global'")

POINTS = [
    {
        "id": point["grid_point_id"],
        "latitude": float(point["latitude"]),
        "longitude": float(point["longitude"]),
    }
    for point in GRID_CONFIG["points"]
]

if len(POINTS) != EXPECTED_POINT_COUNT:
    raise ValueError(
        f"Expected exactly {EXPECTED_POINT_COUNT} CAMS grid points; "
        f"found {len(POINTS)}"
    )

if len({point["id"] for point in POINTS}) != EXPECTED_POINT_COUNT:
    raise ValueError("Duplicate grid_point_id detected in cams_grid.json")

if len({(point["latitude"], point["longitude"]) for point in POINTS}) != EXPECTED_POINT_COUNT:
    raise ValueError("Duplicate requested coordinates detected in cams_grid.json")


# ---------------------------------------------------------------------------
# Batch and checkpoint helpers
# ---------------------------------------------------------------------------
def month_chunks(start, end):
    """Split an inclusive date range into calendar-month batches."""
    current = start

    while current <= end:
        last_day = calendar.monthrange(current.year, current.month)[1]
        batch_end = min(end, date(current.year, current.month, last_day))
        yield current, batch_end
        current = batch_end + timedelta(days=1)


def checkpoint_key(point_id, start, end):
    """Keep the exact checkpoint key format used by the first ingestion run."""
    return f"{SOURCE}:{GRID_VERSION}:{point_id}:{start}:{end}"


# ---------------------------------------------------------------------------
# API response validation
# ---------------------------------------------------------------------------
def validate_response(locations, start, end):
    if not isinstance(locations, list):
        raise ValueError("Expected a list of location responses from Open-Meteo")

    if len(locations) != len(POINTS):
        raise ValueError(
            f"Expected {len(POINTS)} locations, received {len(locations)}"
        )

    expected_rows = ((end - start).days + 1) * 24
    returned_coordinates = set()

    for index, (point, location) in enumerate(zip(POINTS, locations), start=1):
        if not isinstance(location, dict):
            raise ValueError(f"Point {index}: response item is not an object")

        if "latitude" not in location or "longitude" not in location:
            raise ValueError(f"Point {index}: response is missing coordinates")

        returned_latitude = float(location["latitude"])
        returned_longitude = float(location["longitude"])

        # Open-Meteo may snap requested coordinates to the model grid.
        # The tolerance allows small rounding/snapping differences while
        # ensuring the response still corresponds to the requested point.
        if abs(returned_latitude - point["latitude"]) > COORDINATE_TOLERANCE:
            raise ValueError(
                f"Point {index}: returned latitude {returned_latitude} "
                f"does not match requested latitude {point['latitude']}"
            )

        if abs(returned_longitude - point["longitude"]) > COORDINATE_TOLERANCE:
            raise ValueError(
                f"Point {index}: returned longitude {returned_longitude} "
                f"does not match requested longitude {point['longitude']}"
            )

        hourly = location.get("hourly") or {}
        hourly_units = location.get("hourly_units") or {}
        times = hourly.get("time") or []

        if len(times) != expected_rows:
            raise ValueError(
                f"Point {index}: expected {expected_rows} timestamps, "
                f"received {len(times)}"
            )

        if not times or times[0] != f"{start}T00:00":
            raise ValueError(f"Point {index}: incorrect first timestamp")

        if times[-1] != f"{end}T23:00":
            raise ValueError(f"Point {index}: incorrect last timestamp")

        if len(set(times)) != expected_rows:
            raise ValueError(f"Point {index}: duplicate timestamps detected")

        for variable in VARIABLES:
            values = hourly.get(variable)
            unit_value = hourly_units.get(variable)

            if not isinstance(values, list) or len(values) != expected_rows:
                raise ValueError(
                    f"Point {index}: invalid length or missing array for {variable}"
                )

            if not unit_value:
                raise ValueError(f"Point {index}: missing unit for {variable}")

            valid_values = [value for value in values if value is not None]
            if not valid_values:
                raise ValueError(
                    f"Point {index}: no valid values returned for {variable}"
                )

            for value in valid_values:
                if isinstance(value, bool) or not isinstance(value, (int, float)):
                    raise ValueError(
                        f"Point {index}: non-numeric value in {variable}"
                    )
                if not math.isfinite(float(value)):
                    raise ValueError(
                        f"Point {index}: non-finite value in {variable}"
                    )

        returned_coordinates.add(
            (round(returned_latitude, 5), round(returned_longitude, 5))
        )

    if len(returned_coordinates) != len(POINTS):
        raise ValueError("Returned locations are not nine unique grid points")

    return expected_rows


# ---------------------------------------------------------------------------
# Monthly ingestion
# ---------------------------------------------------------------------------
def process_batch(client, start, end):
    checkpoints = {
        point["id"]: checkpoint_key(point["id"], start, end)
        for point in POINTS
    }

    completed = {
        point_id: get(key)
        for point_id, key in checkpoints.items()
    }

    if all(completed.values()):
        print(f"SKIP {start} to {end}: all {len(POINTS)} points already stored")
        return 0

    params = {
        "latitude": ",".join(str(point["latitude"]) for point in POINTS),
        "longitude": ",".join(str(point["longitude"]) for point in POINTS),
        "hourly": ",".join(VARIABLES),
        "start_date": str(start),
        "end_date": str(end),
        "timezone": "GMT",
        "domains": MODEL,
    }

    print(f"REQUEST {start} to {end}: {len(POINTS)} grid points")

    response = client.get(API_URL, params=params, timeout=(15, 180))
    response.raise_for_status()
    locations = response.json()

    expected_rows = validate_response(locations, start, end)
    saved = 0

    # Open-Meteo returns multi-location results in the request order.
    for point, location in zip(POINTS, locations):
        point_id = point["id"]
        cp_key = checkpoints[point_id]

        if completed[point_id]:
            print(f"SKIP POINT {point_id}: already checkpointed")
            continue

        hourly = location["hourly"]
        units = location["hourly_units"]

        valid_counts = {
            variable: sum(value is not None for value in hourly[variable])
            for variable in VARIABLES
        }
        null_counts = {
            variable: expected_rows - valid_counts[variable]
            for variable in VARIABLES
        }

        envelope = {
            # Keep source stable for Bronze prefix and existing source handling.
            "source": SOURCE,
            "source_family": SOURCE_FAMILY,
            "data_source": DATA_SOURCE,
            "measurement_type": MEASUREMENT_TYPE,
            "dataset": "CAMS Global via Open-Meteo Air Quality API",
            "requested_model": MODEL,
            "dataset_kind": DATASET_KIND,
            "grid_name": GRID_NAME,
            "grid_version": GRID_VERSION,
            "grid_point_id": point_id,
            "requested_coordinates": {
                "latitude": point["latitude"],
                "longitude": point["longitude"],
            },
            "returned_coordinates": {
                "latitude": location["latitude"],
                "longitude": location["longitude"],
            },
            "variables": VARIABLES,
            "units": {
                variable: units[variable]
                for variable in VARIABLES
            },
            "time_resolution_returned": GRID_CONFIG["api_resolution"],
            "native_model_resolution": GRID_CONFIG["native_resolution"],
            "temporal_resolution_note": (
                "The API returns hourly timestamps. CAMS Global native model "
                "resolution is 3-hourly; hourly API values must not be treated "
                "as independent native hourly model analyses."
            ),
            "historical_access_note": (
                "Historical start_date/end_date access was tested for the "
                "requested period. Confirm current provider terms and limits "
                "before scheduling future backfills."
            ),
            "request": params,
            "period": {
                "start_date": str(start),
                "end_date": str(end),
            },
            "quality": {
                "expected_rows": expected_rows,
                "valid_counts": valid_counts,
                "null_counts": null_counts,
            },
            "retrieved_at_utc": now(),
            # Preserve the original per-location response in Bronze.
            "payload": location,
        }

        bronze_key = put_envelope(envelope)

        # Mark complete only after the Bronze object was successfully written.
        mark(
            cp_key,
            {
                "bronze_key": bronze_key,
                "rows": expected_rows,
                "start_date": str(start),
                "end_date": str(end),
            },
        )

        saved += 1

        print(json.dumps({
            "event": "point_saved",
            "point": point_id,
            "bronze_key": bronze_key,
            "rows": expected_rows,
            "valid_counts": valid_counts,
            "null_counts": null_counts,
        }))

    log(
        "meteo_aq_historical_batch_complete",
        start_date=str(start),
        end_date=str(end),
        points_saved=saved,
        expected_rows_per_point=expected_rows,
    )

    return saved


# ---------------------------------------------------------------------------
# Command-line entry point
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(
        description=(
            "Collect historical CAMS Global data for the Cairo-Giza 3x3 grid"
        )
    )
    parser.add_argument("--start-date", default="2023-09-25")
    parser.add_argument("--end-date", default="2025-03-04")
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Limit the number of monthly batches (for testing)",
    )

    args = parser.parse_args()

    try:
        start = date.fromisoformat(args.start_date)
        end = date.fromisoformat(args.end_date)
    except ValueError as exc:
        parser.error(f"Invalid date: {exc}")

    if end < start:
        parser.error("end-date must not be earlier than start-date")

    if args.max_batches is not None and args.max_batches < 1:
        parser.error("max-batches must be at least 1")

    batches = list(month_chunks(start, end))
    if args.max_batches is not None:
        batches = batches[:args.max_batches]

    client = session()
    total_saved = 0

    print("Source:", SOURCE)
    print("Data source:", DATA_SOURCE)
    print("Measurement type:", MEASUREMENT_TYPE)
    print("Dataset kind:", DATASET_KIND)
    print("Model:", MODEL)
    print("Grid:", GRID_NAME)
    print("Grid version:", GRID_VERSION)
    print("Grid points:", len(POINTS))
    print("Variables:", VARIABLES)
    print("Monthly batches:", len(batches))

    for index, (batch_start, batch_end) in enumerate(batches, start=1):
        print(
            f"\nBATCH {index}/{len(batches)}: "
            f"{batch_start} to {batch_end}"
        )

        total_saved += process_batch(client, batch_start, batch_end)

        if index < len(batches):
            time.sleep(2)

    print("\nHistorical CAMS ingestion finished.")
    print("New Bronze envelopes:", total_saved)
    print("Source prefix:", SOURCE + "/")


if __name__ == "__main__":
    main()
