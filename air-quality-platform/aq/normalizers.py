
import csv
import gzip
import io

from .core import PARAMS, finalize, unit, utc


class ContractError(ValueError):
    pass



def source_metadata(env):
    source = str(env.get("source", ""))

    if source.startswith("openaq"):
        return {
            "data_source": env.get("data_source") or "openaq",
            "measurement_type": env.get("measurement_type") or "sensor",
            "source_family": "openaq",
        }

    if source.startswith("meteo"):
        source_family = env.get("source_family")

        # Historical CAMS envelopes use a different Bronze prefix.
        if not source_family and source == "meteo_aq_historical":
            source_family = "meteo_aq"

        return {
            "data_source": env.get("data_source") or "open_meteo",
            "measurement_type": env.get("measurement_type") or "model",
            "source_family": source_family or source,
        }

    raise ContractError("Unsupported data source: " + source)


    raise ContractError("Unsupported data source: " + source)


def normalized_dataset_kind(env):
    kind = env.get("dataset_kind", "observed")

    # Normalize the original Bronze CAMS envelope label for Silver.
    if kind == "historical_model_output":
        return "historical_model"

    return kind


def base(
    env,
    station,
    sensor,
    parameter,
    value,
    timestamp,
    units,
    seconds=0,
    extra=None,
):
    try:
        if value is None or value == "" or isinstance(value, bool):
            value = None
        else:
            value = float(value)
    except (ValueError, TypeError):
        value = None

    metadata = source_metadata(env)

    row = {
        "station_id": (
            str(station) if station not in (None, "") else None
        ),
        "sensor_id": (
            str(sensor) if sensor not in (None, "") else None
        ),
        "parameter": PARAMS.get(
            str(parameter).lower(),
            str(parameter).lower(),
        ),
        "value": value,
        "unit": unit(units),
        "timestamp_utc": utc(timestamp),
        "interval_seconds": int(seconds or 0),

        "source_family": metadata["source_family"],
        "data_source": metadata["data_source"],
        "measurement_type": metadata["measurement_type"],

        "source": env["source"],
        "dataset_kind": normalized_dataset_kind(env),
        "snapshot_id": env.get("snapshot_id", ""),
        "retrieved_at_utc": env["retrieved_at_utc"],
        "bronze_key": env["bronze_key"],
        "contract_version": 1,
        "requested_model": env.get(
            "requested_model",
            "provider_measurement",
        ),

        "grid_point_id": None,
        "grid_version": None,
        "latitude": None,
        "longitude": None,
    }

    if extra:
        row.update(extra)

    return finalize(row)


def interval_seconds(period):
    if not period:
        return 0

    start = (period.get("datetimeFrom") or {}).get("utc")
    end = (period.get("datetimeTo") or {}).get("utc")

    if start and end:
        from datetime import datetime

        return int(
            (
                datetime.fromisoformat(utc(end))
                - datetime.fromisoformat(utc(start))
            ).total_seconds()
        )

    interval = period.get("interval", "")

    if isinstance(interval, str) and interval.count(":") == 2:
        h, m, s = map(float, interval.split(":"))
        return int(h * 3600 + m * 60 + s)

    return 0


def openaq(env):
    payload = env["payload"]

    if "results" not in payload:
        raise ContractError("OpenAQ missing results")

    for result in payload["results"]:
        period = result.get("period") or {}

        timestamp = (
            period.get("datetimeTo")
            or result.get("datetime")
            or {}
        ).get("utc")

        if not timestamp:
            raise ContractError(
                "OpenAQ measurement missing UTC period end"
            )

        parameter = result.get("parameter") or env.get("parameter")

        if not parameter:
            raise ContractError("OpenAQ missing parameter metadata")

        row = base(
            env,
            env["station_id"],
            env["sensor_id"],
            parameter["name"],
            result.get("value"),
            timestamp,
            parameter.get("units"),
            interval_seconds(period),
        )

        row["provider_flagged"] = bool(
            (result.get("flagInfo") or {}).get("hasFlags", False)
        )

        yield row


def archive(env, data):
    text = gzip.decompress(data).decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    fields = set(reader.fieldnames or [])

    if not {
        "location_id",
        "datetime",
        "parameter",
        "value",
    }.issubset(fields):
        raise ContractError("Archive required columns missing")

    if not fields.intersection({"sensor_id", "sensors_id"}):
        raise ContractError("Archive sensor field missing")

    if not fields.intersection({"unit", "units"}):
        raise ContractError("Archive unit field missing")

    for result in reader:
        yield base(
            env,
            result["location_id"],
            result.get("sensor_id") or result.get("sensors_id"),
            result["parameter"],
            result["value"],
            result["datetime"],
            result.get("unit") or result.get("units"),
            0,
        )


def meteo(env):
    """
    Existing station-associated Open-Meteo normalization.
    Kept compatible with the existing Real-Time and weather flows.
    """

    payload = env["payload"]
    hourly = payload.get("hourly")
    units = payload.get("hourly_units", {})

    if not hourly or "time" not in hourly:
        raise ContractError("Meteo missing hourly/time")

    if payload.get("utc_offset_seconds", 0) != 0:
        raise ContractError("Expected UTC response")

    for variable in env["variables"]:
        if variable not in hourly or variable not in units:
            raise ContractError(
                "Meteo missing required variable/units: " + variable
            )

        if len(hourly[variable]) != len(hourly["time"]):
            raise ContractError("Meteo unequal hourly arrays")

        for index, timestamp in enumerate(hourly["time"]):
            timestamp = (
                timestamp
                if timestamp.endswith("Z") or "+" in timestamp[10:]
                else timestamp + "Z"
            )

            yield base(
                env,
                env["station_id"],
                "model",
                variable,
                hourly[variable][index],
                timestamp,
                units[variable],
                0,
            )


def meteo_grid(env):
    """
    Normalize one historical CAMS grid-point Bronze envelope.

    Each variable/timestamp becomes an independent Silver row.
    Grid estimates are not represented as physical stations or sensors.
    """

    if not env.get("grid_point_id"):
        raise ContractError("CAMS grid missing grid_point_id")

    if env.get("measurement_type", "model") != "model":
        raise ContractError("CAMS grid must be a model measurement")

    payload = env.get("payload") or {}
    hourly = payload.get("hourly")
    units = payload.get("hourly_units", {})

    if not hourly or not hourly.get("time"):
        raise ContractError("CAMS grid missing hourly/time")

    if payload.get("utc_offset_seconds", 0) != 0:
        raise ContractError("Expected UTC CAMS response")

    coordinates = env.get("returned_coordinates") or {}

    try:
        latitude = float(coordinates["latitude"])
        longitude = float(coordinates["longitude"])
    except (KeyError, TypeError, ValueError):
        raise ContractError("CAMS grid missing returned coordinates")

    variables = env.get("variables") or []

    if not variables:
        raise ContractError("CAMS grid missing variable list")

    grid_metadata = {
        "grid_point_id": str(env["grid_point_id"]),
        "grid_version": env.get("grid_version"),
        "latitude": latitude,
        "longitude": longitude,
    }

    for variable in variables:
        if variable not in hourly:
            raise ContractError(
                "CAMS grid missing variable: " + variable
            )

        if variable not in units:
            raise ContractError(
                "CAMS grid missing unit: " + variable
            )

        if len(hourly[variable]) != len(hourly["time"]):
            raise ContractError(
                "CAMS grid unequal hourly arrays: " + variable
            )

        for index, timestamp in enumerate(hourly["time"]):
            timestamp = (
                timestamp
                if timestamp.endswith("Z") or "+" in timestamp[10:]
                else timestamp + "Z"
            )

            yield base(
                env,
                None,
                None,
                variable,
                hourly[variable][index],
                timestamp,
                units[variable],
                3600,
                extra=grid_metadata,
            )
