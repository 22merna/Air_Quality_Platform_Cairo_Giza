import csv
import io
import json
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .core import now, digest
from .infra import (
    session,
    stations,
    paris_stations,
    get,
    mark,
    log,
    put_envelope,
    put_bytes,
    s3,
    alert,
)


BASE = 'https://api.openaq.org/v3'

AQ = [
    'pm2_5',
    'pm10',
    'nitrogen_dioxide',
    'sulphur_dioxide',
    'ozone',
    'carbon_monoxide',
    'us_aqi',
]

WEATHER = [
    'temperature_2m',
    'relative_humidity_2m',
    'wind_speed_10m',
    'wind_direction_10m',
    'surface_pressure',
]


def api():
    key = os.getenv('OPENAQ_API_KEY', '').strip()

    if not key:
        raise ValueError('OPENAQ_API_KEY is required')

    return session(key)


def pages(s, url, params=None):
    page = 1

    while True:
        r = s.get(
            url,
            params={
                **(params or {}),
                'limit': 1000,
                'page': page,
            },
            timeout=90,
        )

        r.raise_for_status()
        payload = r.json()

        if 'results' not in payload:
            raise ValueError('API schema: results missing')

        yield payload

        if len(payload['results']) < 1000:
            break

        page += 1

        if page > 10000:
            raise ValueError('Pagination safeguard exceeded')

        time.sleep(1)


def discover():
    # Discovery is evidence gathering;
    # it does not auto-approve unverified stations.

    s = api()
    results = []

    for page in pages(
        s,
        BASE + '/locations',
        {'bbox': '30.9,29.7,31.7,30.4'},
    ):
        for loc in page['results']:
            r = s.get(
                f"{BASE}/locations/{loc['id']}/sensors",
                timeout=60,
            )

            r.raise_for_status()
            loc['sensor_details'] = r.json()['results']

            results.append(loc)

    report = {
        'retrieved_at_utc': now(),
        'bbox': [30.9, 29.7, 31.7, 30.4],
        'locations': results,
    }

    Path('/data').mkdir(exist_ok=True)

    Path('/data/discovery.json').write_text(
        json.dumps(report, indent=2)
    )

    put_envelope({
        'source': 'metadata',
        'retrieved_at_utc': now(),
        'payload': report,
    })

    log(
        'discovery_complete',
        locations=len(results),
        path='/data/discovery.json',
    )

    return report


def refresh_metadata():
    s = api()
    result = []

    for st in stations():
        lid = st['location_id']

        r = s.get(
            f'{BASE}/locations/{lid}',
            timeout=60,
        )

        r.raise_for_status()

        loc = r.json()['results'][0]

        sensors = [
            x
            for page in pages(
                s,
                f'{BASE}/locations/{lid}/sensors',
            )
            for x in page['results']
        ]

        selected = st.get('sensor_ids') or [
            x['id'] for x in sensors
        ]

        if not set(selected).issubset({
            x['id'] for x in sensors
        }):
            raise ValueError(
                'Selected sensor does not belong to configured location'
            )

        sensors = [
            x for x in sensors
            if x['id'] in selected
        ]

        if not sensors:
            raise ValueError(
                'No configured sensors returned for ' + str(lid)
            )

        result.append({
            **st,
            'name': loc['name'],
            'latitude': loc['coordinates']['latitude'],
            'longitude': loc['coordinates']['longitude'],
            'timezone': loc.get(
                'timezone',
                'Africa/Cairo',
            ),
            'sensors': sensors,
            'licenses': loc.get('licenses', []),
            'provider': loc.get('provider', {}),
        })

    put_envelope({
        'source': 'metadata',
        'retrieved_at_utc': now(),
        'payload': result,
    })

    mark('metadata', result)

    from .warehouse import sync_stations

    sync_stations(result)

    return result


def refresh_paris_metadata():
    s = api()
    result = []

    for st in paris_stations():
        lid = st['location_id']

        r = s.get(
            f'{BASE}/locations/{lid}',
            timeout=60,
        )
        r.raise_for_status()
        loc = r.json()['results'][0]

        sensors = [
            x
            for page in pages(
                s,
                f'{BASE}/locations/{lid}/sensors',
            )
            for x in page['results']
        ]

        selected = st['sensor_ids']

        if not set(selected).issubset({
            x['id'] for x in sensors
        }):
            raise ValueError(
                'Selected Paris sensor does not belong to location '
                + str(lid)
            )

        sensors = [
            x for x in sensors
            if x['id'] in selected
        ]

        if not sensors:
            raise ValueError(
                'No configured Paris sensors for ' + str(lid)
            )

        result.append({
            **st,
            'name': loc['name'],
            'latitude': loc['coordinates']['latitude'],
            'longitude': loc['coordinates']['longitude'],
            'timezone': loc.get('timezone') or 'Europe/Paris',
            'sensors': sensors,
            'licenses': loc.get('licenses', []),
            'provider': loc.get('provider', {}),
        })

    put_envelope({
        'source': 'metadata',
        'city': 'Paris',
        'retrieved_at_utc': now(),
        'payload': result,
    })

    mark('paris_metadata', result)

    from .warehouse import sync_stations
    sync_stations(result)

    return result

def metadata():
    return get('metadata') or refresh_metadata()


def bounds():
    start = date.fromisoformat(
        os.getenv('BACKFILL_START', '2024-01-01')
    )

    end = min(
        date.fromisoformat(
            os.getenv('BACKFILL_END', '2026-11-17')
        ),
        datetime.now(timezone.utc).date() - timedelta(days=1),
    )

    if end < start:
        raise ValueError('Empty backfill range')

    return start, end


def month_chunks(start, end):
    import calendar

    while start <= end:
        last = min(
            end,
            date(
                start.year,
                start.month,
                calendar.monthrange(
                    start.year,
                    start.month,
                )[1],
            ),
        )

        yield start, last

        start = last + timedelta(days=1)


def archive_backfill():
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    remote = boto3.client(
        's3',
        config=Config(signature_version=UNSIGNED),
        region_name='us-east-1',
    )

    start, end = bounds()

    downloaded = 0
    listed = 0

    # Existing ETags are skipped.
    # Changed files get re-ingested.
    cap = int(os.getenv('MAX_CHUNKS_PER_RUN', '4'))

    for st in metadata():

        # Historical archive is restricted
        # to stations configured as historical.
        if (
            st.get('role') != 'historical'
            or not st.get('archive', True)
        ):
            continue

        for a, b in month_chunks(start, end):

            prefix = (
                f"records/csv.gz/"
                f"locationid={st['location_id']}/"
                f"year={a.year}/"
                f"month={a.month:02d}/"
            )

            for page in remote.get_paginator(
                'list_objects_v2'
            ).paginate(
                Bucket='openaq-data-archive',
                Prefix=prefix,
            ):

                for item in page.get('Contents', []):

                    match = re.search(
                        r'(\d{8})\.csv\.gz$',
                        item['Key'],
                    )

                    if not match:
                        continue

                    day = datetime.strptime(
                        match[1],
                        '%Y%m%d',
                    ).date()

                    if not a <= day <= b:
                        continue

                    listed += 1

                    checkpoint = 'archive:' + item['Key']

                    if get(checkpoint) == item['ETag']:
                        continue

                    body = remote.get_object(
                        Bucket='openaq-data-archive',
                        Key=item['Key'],
                    )['Body'].read()

                    raw_key = (
                        'archive_files/'
                        + item['Key']
                        + '/'
                        + digest(item['ETag'])
                        + '.gz'
                    )

                    put_bytes(
                        'bronze',
                        raw_key,
                        body,
                    )

                    put_envelope({
                        'source': 'openaq_archive',
                        'retrieved_at_utc': now(),
                        'station_id': str(st['location_id']),
                        'raw_key': raw_key,
                        'etag': item['ETag'],
                        'remote_key': item['Key'],
                        'dataset_kind': 'observed',
                        'snapshot_id': '',
                    })

                    mark(checkpoint, item['ETag'])

                    downloaded += 1

                    if downloaded >= cap:
                        log(
                            'archive_run_capped',
                            files_downloaded=downloaded,
                            objects_listed=listed,
                        )

                        return

    mark('archive:last_scan', now())

    log(
        'archive_scan_complete',
        files_downloaded=downloaded,
        objects_listed=listed,
    )

    if not listed:
        alert(
            'No archive files found for configured stations/dates. '
            'Check discovery coverage; do not invent history.'
        )


def api_history():
    s = api()

    start, end = bounds()

    chunks = 0

    for st in metadata():

        for sensor in st['sensors']:

            for a, b in month_chunks(start, end):

                checkpoint = (
                    f"api_history:{sensor['id']}:{a}:{b}"
                )

                if get(checkpoint):
                    continue

                for payload in pages(
                    s,
                    f"{BASE}/sensors/{sensor['id']}/measurements",
                    {
                        'datetime_from': str(a) + 'T00:00:00Z',
                        'datetime_to': str(b) + 'T23:59:59Z',
                    },
                ):

                    put_envelope({
                        'source': 'openaq_api',
                        'station_id': str(st['location_id']),
                        'sensor_id': str(sensor['id']),
                        'parameter': sensor['parameter'],
                        'payload': payload,
                        'retrieved_at_utc': now(),
                        'dataset_kind': 'observed',
                        'snapshot_id': '',
                    })

                mark(
                    checkpoint,
                    {'done_at': now()},
                )

                chunks += 1

                if chunks >= int(
                    os.getenv('MAX_CHUNKS_PER_RUN', '4')
                ):
                    return


def api_history_paris():
    s = api()

    paris = get('paris_metadata')

    if not paris:
        raise ValueError(
            'Paris metadata missing; run paris-metadata first'
        )

    sensor_starts = {}

    for st in paris:
        for sensor in st['sensors']:
            sensor_id = int(sensor['id'])
            first_utc = sensor.get('datetimeFirst', {}).get('utc')

            if not first_utc:
                raise ValueError(
                    'Missing datetimeFirst.utc for Paris sensor '
                    + str(sensor_id)
                )

            sensor_starts[sensor_id] = (
                datetime.fromisoformat(
                    first_utc.replace('Z', '+00:00')
                ).date()
            )

    earliest_start = min(sensor_starts.values())
    end = datetime.now(timezone.utc).date() - timedelta(days=1)

    cap = int(os.getenv('PARIS_MAX_CHUNKS_PER_RUN', '4'))

    if cap < 1:
        raise ValueError('PARIS_MAX_CHUNKS_PER_RUN must be positive')

    chunks = 0
    saved_pages = 0

        # Build batches of four calendar months.
    batch_start = earliest_start

    while batch_start <= end and chunks < cap:
        first_month = date(
            batch_start.year,
            batch_start.month,
            1,
        )

        month_index = first_month.month - 1 + 4
        next_batch_start = date(
            first_month.year + month_index // 12,
            month_index % 12 + 1,
            1,
        )

        batch_end = min(
            end,
            next_batch_start - timedelta(days=1),
        )

        print({
            'city': 'Paris',
            'batch_start': str(batch_start),
            'batch_end': str(batch_end),
        })

        for st in paris:
            for sensor in st['sensors']:
                sensor_id = int(sensor['id'])
                start = max(batch_start, sensor_starts[sensor_id])

                if start > batch_end:
                    continue

                for a, b in month_chunks(start, batch_end):
                    checkpoint = (
                        f'api_history:paris:{sensor_id}:{a}:{b}'
                    )

                    if get(checkpoint):
                        print({
                            'status': 'already_completed',
                            'sensor_id': sensor_id,
                            'start': str(a),
                            'end': str(b),
                        })
                        continue

                    pages_saved = 0

                    for payload in pages(
                        s,
                        f'{BASE}/sensors/{sensor_id}/measurements',
                        {
                            'datetime_from': str(a) + 'T00:00:00Z',
                            'datetime_to': str(b) + 'T23:59:59Z',
                        },
                    ):
                        put_envelope({
                            'source': 'openaq_api',
                            'station_id': str(st['location_id']),
                            'sensor_id': str(sensor_id),
                            'parameter': sensor['parameter'],
                            'payload': payload,
                            'retrieved_at_utc': now(),
                            'dataset_kind': 'observed',
                            'snapshot_id': '',
                        })

                        pages_saved += 1
                        saved_pages += 1

                    mark(
                        checkpoint,
                        {
                            'done_at': now(),
                            'station_id': str(st['location_id']),
                            'sensor_id': str(sensor_id),
                            'start_date': str(a),
                            'end_date': str(b),
                            'pages': pages_saved,
                        },
                    )

                    print({
                        'station': st['name'],
                        'sensor_id': sensor_id,
                        'start': str(a),
                        'end': str(b),
                        'pages': pages_saved,
                    })

        chunks += 1
        batch_start = batch_end + timedelta(days=1)

    return {
        'city': 'Paris',
        'completed_chunks': chunks,
        'saved_pages': saved_pages,
        'status': 'partial' if batch_start <= end else 'completed',
        'next_batch_start': (
            str(batch_start) if batch_start <= end else None
        ),
    }





def poll(batch_id):
    from kafka import KafkaProducer

    s = api()

    producer = KafkaProducer(
        bootstrap_servers=os.getenv(
            'KAFKA_BOOTSTRAP',
            'kafka:9092',
        ),
        acks='all',
        retries=5,
        value_serializer=lambda x: json.dumps(x).encode(),
        max_request_size=10485760,
    )

    try:

        for st in metadata():

            if st.get('role') != 'live':
                continue

            for sensor in st['sensors']:

                key = 'poll:' + str(sensor['id'])

                last = get(key)

                # Bounded overlap handles late arrivals.
                # Archive scans handle older revisions.

                begin = (
                    datetime.fromisoformat(last)
                    if last
                    else datetime.now(timezone.utc)
                    - timedelta(days=3)
                )

                begin = max(
                    begin - timedelta(hours=48),
                    datetime.now(timezone.utc)
                    - timedelta(days=7),
                )

                finish = now()

                for payload in pages(
                    s,
                    f"{BASE}/sensors/{sensor['id']}/measurements",
                    {
                        'datetime_from': begin.isoformat(),
                        'datetime_to': finish,
                    },
                ):

                    fresh_results = []
                    pending_seen = []
                    page_seen = set()

                    for result in payload.get('results', []):

                        period = result.get('period') or {}
                        dt = result.get('datetime') or {}

                        dt_from = period.get('datetimeFrom') or {}
                        dt_to = period.get('datetimeTo') or {}

                        if isinstance(dt_from, dict):
                            dt_from = dt_from.get('utc')

                        if isinstance(dt_to, dict):
                            dt_to = dt_to.get('utc')

                        timestamp = dt_to or dt.get('utc')

                        parameter = (
                            result.get('parameter')
                            or sensor.get('parameter')
                            or {}
                        )

                        parameter_name = (
                            parameter.get('name', '')
                            if isinstance(parameter, dict)
                            else str(parameter)
                        )

                        identity = {
                            'sensor_id': str(sensor['id']),
                            'parameter': parameter_name,
                            'datetime_from': dt_from,
                            'datetime_to': timestamp,
                            'interval': period.get('interval'),
                        }

                        if not timestamp:
                            identity['result'] = result

                        seen_key = (
                            'openaq_seen:'
                            + str(sensor['id'])
                            + ':'
                            + digest(identity)
                        )

                        if seen_key in page_seen:
                            continue

                        page_seen.add(seen_key)

                        fingerprint = digest(result)

                        if get(seen_key) == fingerprint:
                            continue

                        fresh_results.append(result)
                        pending_seen.append((seen_key, fingerprint))

                    if not fresh_results:
                        continue

                    env = {
                        'source': 'openaq_api',
                        'station_id': str(st['location_id']),
                        'sensor_id': str(sensor['id']),
                        'parameter': sensor['parameter'],
                        'payload': {
                            **payload,
                            'results': fresh_results,
                        },
                        'retrieved_at_utc': now(),
                        'dataset_kind': 'observed',
                        'snapshot_id': '',
                    }

                    producer.send(
                        'air-quality.raw',
                        value=env,
                    ).get(timeout=90)

                    for seen_key, fingerprint in pending_seen:
                        mark(seen_key, fingerprint)

                producer.flush()

                mark(key, finish)

    finally:
        producer.close()


def meteo_collect(batch_id, historical=False):

    s = session()

    start, end = bounds()

    count = 0

    for st in metadata():

        # Historical weather must use
        # historical stations only.
        # Do not collect historical data for the live station.

        if historical and st.get('role') != 'historical':
            continue

        periods = (
            list(month_chunks(start, end))
            if historical
            else [(None, None)]
        )

        # Historical mode collects ERA5 only.
        # CAMS is kept separate from ERA5.

        for source, variables, url in [
            (
                'meteo_aq',
                AQ,
                'https://air-quality-api.open-meteo.com/v1/air-quality',
            ),
            (
                'meteo_weather',
                WEATHER,
                (
                    'https://archive-api.open-meteo.com/v1/archive'
                    if historical
                    else 'https://api.open-meteo.com/v1/forecast'
                ),
            ),
        ]:

            # Do not request CAMS through the
            # historical ERA5 collection job.
            if historical and source != 'meteo_weather':
                continue

            for a, b in periods:

                checkpoint = (
                    f'meteo:{source}:{st["location_id"]}:{a}:{b}'
                    if historical
                    else None
                )

                if checkpoint and get(checkpoint):
                    continue

                params = {
                    'latitude': st['latitude'],
                    'longitude': st['longitude'],
                    'hourly': ','.join(variables),
                    'timezone': 'GMT',
                }

                model = (
                    'cams_global'
                    if source == 'meteo_aq'
                    else (
                        'era5'
                        if historical
                        else 'best_match'
                    )
                )

                if source == 'meteo_aq':

                    params['domains'] = model

                else:

                    params.update(
                        wind_speed_unit='kmh',
                        temperature_unit='celsius',
                    )

                    if historical:
                        params['models'] = 'era5'

                if historical:

                    params.update(
                        start_date=str(a),
                        end_date=str(b),
                    )

                else:

                    params.update(
                        forecast_days=3,
                    )

                r = s.get(
                    url,
                    params=params,
                    timeout=120,
                )

                r.raise_for_status()

                payload = r.json()

                # Save the raw response in Bronze.
                # The source name remains explicit.

                put_envelope({
                    'source': source,
                    'station_id': str(st['location_id']),
                    'variables': variables,
                    'payload': payload,
                    'request': params,
                    'requested_model': model,
                    'retrieved_at_utc': now(),
                    'dataset_kind': (
                        'historical_model'
                        if historical
                        else 'forecast'
                    ),
                    'snapshot_id': (
                        ''
                        if historical
                        else batch_id
                    ),
                })

                # Validate the response before
                # marking the checkpoint as complete.

                hourly = payload.get('hourly', {})

                if (
                    not hourly.get('time')
                    or any(
                        not any(
                            v is not None
                            for v in hourly.get(x, [])
                        )
                        for x in variables
                    )
                ):
                    raise ValueError(
                        f'Empty/all-null response for {source}; '
                        'inspect Bronze'
                    )

                if checkpoint:
                    mark(
                        checkpoint,
                        {'downloaded_at': now()},
                    )

                count += 1

                time.sleep(2)

                # Limit historical processing per run.
                # Existing checkpoints are skipped on reruns.

                if (
                    historical
                    and count >= int(
                        os.getenv('MAX_CHUNKS_PER_RUN', '4')
                    )
                ):
                    return
def meteo_live_history(batch_id):
    """
    Collect ERA5 historical weather for the Walkthru live station.
    This is intentionally separate from the existing Cairo backfill.
    """

    station_id = '6528506'
    start = date(2026, 9, 7)
    end = date(2026, 11, 22)

    st = next(
        (
            item for item in metadata()
            if str(item.get('location_id')) == station_id
        ),
        None,
    )

    if st is None:
        raise ValueError(
            f'Walkthru station {station_id} not found in metadata'
        )

    if (
        abs(st['latitude'] - 30.099407670574287) > 0.000001
        or abs(st['longitude'] - 31.63850168272893) > 0.000001
    ):
        raise ValueError(
            'Walkthru coordinates do not match the approved station'
        )

    s = session()
    downloaded = 0

    for a, b in month_chunks(start, end):
        checkpoint = (
            f'meteo:meteo_weather:{station_id}:{a}:{b}'
        )

        if get(checkpoint):
            log(
                f'Skipping completed Walkthru weather chunk {a} to {b}'
            )
            continue

        params = {
            'latitude': st['latitude'],
            'longitude': st['longitude'],
            'hourly': ','.join(WEATHER),
            'timezone': 'GMT',
            'wind_speed_unit': 'kmh',
            'temperature_unit': 'celsius',
            'models': 'era5',
            'start_date': str(a),
            'end_date': str(b),
        }

        response = s.get(
            'https://archive-api.open-meteo.com/v1/archive',
            params=params,
            timeout=120,
        )
        response.raise_for_status()
        payload = response.json()

        hourly = payload.get('hourly', {})

        expected_hours = (b - a).days * 24 + 24

        if (
            len(hourly.get('time', [])) != expected_hours
            or any(
                len(hourly.get(variable, [])) != expected_hours
                or any(value is None for value in hourly.get(variable, []))
                for variable in WEATHER
            )
            or payload.get('utc_offset_seconds') != 0
        ):
            raise ValueError(
                f'Invalid or incomplete ERA5 response for {a} to {b}'
            )

        put_envelope({
            'source': 'meteo_weather',
            'station_id': station_id,
            'variables': WEATHER,
            'payload': payload,
            'request': params,
            'requested_model': 'era5',
            'retrieved_at_utc': now(),
            'dataset_kind': 'historical_model',
            'snapshot_id': '',
        })

        mark(
            checkpoint,
            {
                'downloaded_at': now(),
                'rows': len(hourly['time']),
                'start_date': str(a),
                'end_date': str(b),
                'station_id': station_id,
                'model': 'era5',
            },
        )

        downloaded += 1
        log(
            f'Walkthru ERA5 weather downloaded: {a} to {b}'
        )
        time.sleep(2)

    return {
        'station_id': station_id,
        'model': 'era5',
        'chunks_downloaded': downloaded,
        'period_start': str(start),
        'period_end': str(end),
    }
