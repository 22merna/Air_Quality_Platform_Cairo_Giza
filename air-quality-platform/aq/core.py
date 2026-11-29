
import hashlib
import json
import math
from datetime import datetime, timezone


PARAMS = {
    'pm25': 'pm2_5',
    'pm2.5': 'pm2_5',
    'pm2_5': 'pm2_5',
    'pm10': 'pm10',
    'no2': 'nitrogen_dioxide',
    'so2': 'sulphur_dioxide',
    'o3': 'ozone',
    'co': 'carbon_monoxide',
    'nitrogen_dioxide': 'nitrogen_dioxide',
    'sulphur_dioxide': 'sulphur_dioxide',
    'ozone': 'ozone',
    'carbon_monoxide': 'carbon_monoxide',
    'us_aqi': 'us_aqi',
    'temperature_2m': 'temperature_2m',
    'relative_humidity_2m': 'relative_humidity_2m',
    'wind_speed_10m': 'wind_speed_10m',
    'wind_direction_10m': 'wind_direction_10m',
    'surface_pressure': 'surface_pressure'
}

POLLUTANTS = {
    'pm2_5',
    'pm10',
    'nitrogen_dioxide',
    'sulphur_dioxide',
    'ozone',
    'carbon_monoxide'
}


def now():
    return datetime.now(timezone.utc).isoformat()


def utc(value):
    if not isinstance(value, str):
        raise ValueError('timestamp_missing')

    d = datetime.fromisoformat(
        value.replace('Z', '+00:00')
    )

    if d.tzinfo is None:
        raise ValueError('timestamp_timezone_missing')

    return d.astimezone(timezone.utc).isoformat()


def unit(value):
    """Normalize common unit spellings without changing their meaning."""
    text = str(value or '').strip()

    if text in {'°', 'deg', 'degrees'}:
        return 'degree'

    # Normalize both Greek mu and the micro sign.
    text = text.replace('μ', 'u').replace('µ', 'u')

    # Normalize superscript digits.
    text = text.replace('³', '3').replace('²', '2')

    # Preserve compatibility with values previously affected by
    # text-encoding issues in configuration or API responses.
    text = (
        text.replace('خ¼', 'u')
        .replace('آµ', 'u')
        .replace('آ³', '3')
        .replace('آ°', '')
    )

    return ''.join(text.split())


def digest(value):
    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            ensure_ascii=False
        ).encode('utf-8')
    ).hexdigest()


def finalize(row):
    """
    Generate stable record identity.

    Existing station-based records keep the previous key definition,
    so OpenAQ archive/API deduplication and existing warehouse keys
    remain compatible.

    Grid-based model records additionally include their grid identity,
    data source, model and grid version. This prevents them from
    colliding with sensor measurements at the same timestamp.
    """

    keys = [
        'source_family',
        'station_id',
        'sensor_id',
        'parameter',
        'unit',
        'timestamp_utc',
        'interval_seconds',
        'dataset_kind',
        'snapshot_id'
    ]

    if (
        row.get('measurement_type') == 'model'
        and row.get('grid_point_id')
    ):
        keys.extend([
            'data_source',
            'measurement_type',
            'grid_point_id',
            'grid_version',
            'requested_model'
        ])

    row['record_key'] = digest({
        key: row.get(key, '')
        for key in keys
    })

    row['event_date'] = row['timestamp_utc'][:10]

    return row



def validate(
    row,
    known_stations,
    known_grid_points=None,
    grid_point_config=None,
    expected_grid_version=None,
):
    """
    Validate physical sensor measurements and model grid estimates.

    Sensor:
      Requires a registered station and sensor.

    Model:
      Can be station-associated (legacy Open-Meteo flow), or
      grid-associated (historical CAMS flow).
    """

    reasons = []

    measurement_type = row.get('measurement_type')
    grid_point_id = row.get('grid_point_id')
    grid_version = row.get('grid_version')
    station_id = row.get('station_id')
    sensor_id = row.get('sensor_id')

    has_grid_id = grid_point_id not in (None, '')
    has_grid_version = grid_version not in (None, '')

    # Common required fields.
    for field in [
        'data_source',
        'measurement_type',
        'parameter',
        'timestamp_utc',
        'source_family',
        'dataset_kind',
        'unit',
        'record_key'
    ]:
        if row.get(field) is None or row.get(field) == '':
            reasons.append('missing_' + field)

    if measurement_type not in {'sensor', 'model'}:
        reasons.append('invalid_measurement_type')

    # Validate location identity according to measurement type.
    if measurement_type == 'sensor':
        if station_id is None or station_id == '':
            reasons.append('missing_station_id')
        elif str(station_id) not in known_stations:
            reasons.append('unknown_station')

        if sensor_id is None or sensor_id == '':
            reasons.append('missing_sensor_id')

        if has_grid_id:
            reasons.append('sensor_record_has_grid_point')

        if has_grid_version:
            reasons.append('sensor_record_has_grid_version')

    elif measurement_type == 'model':
        # A record with either grid field must provide both.
        if has_grid_id or has_grid_version:

            if not has_grid_id:
                reasons.append('missing_grid_point_id')

            if not has_grid_version:
                reasons.append('missing_grid_version')

            # Historical model grid point.
            if station_id not in (None, ''):
                reasons.append('grid_record_has_station_id')

            if sensor_id not in (None, ''):
                reasons.append('grid_record_has_sensor_id')

            if has_grid_id and (
                known_grid_points is not None
                and str(grid_point_id) not in known_grid_points
            ):
                reasons.append('unknown_grid_point')

            if (
                expected_grid_version is not None
                and has_grid_version
                and str(grid_version) != str(expected_grid_version)
            ):
                reasons.append('invalid_grid_version')

            latitude = row.get('latitude')
            longitude = row.get('longitude')

            valid_latitude = (
                not isinstance(latitude, bool)
                and isinstance(latitude, (float, int))
                and math.isfinite(latitude)
                and -90 <= latitude <= 90
            )

            valid_longitude = (
                not isinstance(longitude, bool)
                and isinstance(longitude, (float, int))
                and math.isfinite(longitude)
                and -180 <= longitude <= 180
            )

            if not valid_latitude:
                reasons.append('invalid_grid_latitude')

            if not valid_longitude:
                reasons.append('invalid_grid_longitude')

            # Check that coordinates match the approved grid point.
            if (
                has_grid_id
                and grid_point_config is not None
                and str(grid_point_id) in grid_point_config
                and valid_latitude
                and valid_longitude
            ):
                expected_point = grid_point_config[str(grid_point_id)]

                tolerance = 0.02

                if (
                    abs(latitude - expected_point['latitude']) > tolerance
                    or abs(longitude - expected_point['longitude']) > tolerance
                ):
                    reasons.append('grid_coordinates_mismatch')

        else:
            # Backward compatibility for existing model data attached
            # to a known station, such as the current meteo() flow.
            if station_id is None or station_id == '':
                reasons.append('missing_model_location')
            elif str(station_id) not in known_stations:
                reasons.append('unknown_station')

            if sensor_id is None or sensor_id == '':
                reasons.append('missing_model_sensor_identity')

    # Parameter validation.
    parameter = row.get('parameter')

    if parameter not in PARAMS.values():
        reasons.append('unknown_parameter')

    # Timestamp validation.
    try:
        utc(row.get('timestamp_utc'))
    except (ValueError, TypeError, OverflowError):
        reasons.append('invalid_timestamp')

    # Numeric value validation.
    value = row.get('value')

    if (
        isinstance(value, bool)
        or not isinstance(value, (float, int))
        or not math.isfinite(value)
    ):
        reasons.append('missing_or_nonfinite_value')

    else:
        if (
            parameter in POLLUTANTS
            | {'us_aqi', 'wind_speed_10m', 'surface_pressure'}
            and value < 0
        ):
            reasons.append('negative_value')

        if (
            parameter == 'relative_humidity_2m'
            and not 0 <= value <= 100
        ):
            reasons.append('humidity_range')

        if (
            parameter == 'wind_direction_10m'
            and not 0 <= value <= 360
        ):
            reasons.append('wind_direction_range')

        if (
            parameter == 'temperature_2m'
            and not -100 <= value <= 70
        ):
            reasons.append('temperature_range')

        if (
            parameter == 'surface_pressure'
            and not 100 <= value <= 1200
        ):
            reasons.append('pressure_range')

    # Unit validation.
    normalized_unit = unit(row.get('unit'))

    if (
        parameter in POLLUTANTS
        and normalized_unit not in {
            'ug/m3',
            'ppm',
            'ppb',
            'mg/m3'
        }
    ):
        reasons.append('unsupported_concentration_unit')

    # Interval validation.
    try:
        interval = int(row.get('interval_seconds', 0) or 0)

        if interval < 0:
            reasons.append('negative_interval')

    except (ValueError, TypeError):
        reasons.append('invalid_interval')

    if row.get('provider_flagged'):
        reasons.append('provider_flagged')

    return reasons
