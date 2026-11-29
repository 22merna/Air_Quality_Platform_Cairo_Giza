
import json
import os

from .core import validate, digest, now
from .infra import s3, get, mark, put_bytes, log
from .grid import load_grid_config
from .normalizers import (
    openaq,
    meteo,
    meteo_grid,
    archive,
    ContractError,
)


COLS = [
    "station_id",
    "sensor_id",
    "grid_point_id",
    "grid_version",
    "latitude",
    "longitude",
    "parameter",
    "value",
    "unit",
    "timestamp_utc",
    "interval_seconds",
    "source_family",
    "data_source",
    "measurement_type",
    "source",
    "dataset_kind",
    "snapshot_id",
    "retrieved_at_utc",
    "bronze_key",
    "contract_version",
    "requested_model",
    "record_key",
    "event_date",
]


def grid_point_ids():
    """Read approved model grid identities from project configuration."""
    config = load_grid_config()

    return {
        str(point["grid_point_id"])
        for point in config["points"]
    }


def schema():
    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
        DoubleType,
        LongType,
    )

    double_columns = {
        "value",
        "latitude",
        "longitude",
    }

    long_columns = {
        "interval_seconds",
        "contract_version",
    }

    fields = []

    for column in COLS:
        if column in double_columns:
            data_type = DoubleType()
        elif column in long_columns:
            data_type = LongType()
        else:
            data_type = StringType()

        fields.append(
            StructField(column, data_type, True)
        )

    return StructType(fields)


def ensure_delta_schema(spark, path):
    """
    Add new source/grid identity columns to an existing Silver Delta table.
    Existing columns and records are preserved.
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        return

    existing = set(
        DeltaTable.forPath(spark, path).toDF().columns
    )

    additions = {
        "data_source": "STRING",
        "measurement_type": "STRING",
        "grid_point_id": "STRING",
        "grid_version": "STRING",
        "latitude": "DOUBLE",
        "longitude": "DOUBLE",
    }

    missing = {
        column: data_type
        for column, data_type in additions.items()
        if column not in existing
    }

    if not missing:
        return

    definitions = ", ".join(
        f"`{column}` {data_type}"
        for column, data_type in missing.items()
    )

    spark.sql(
        f"ALTER TABLE delta.`{path}` ADD COLUMNS ({definitions})"
    )

    log(
        "silver_schema_extended",
        path=path,
        added_columns=list(missing),
    )


def spark_session():
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder
        .master("local[2]")
        .appName("AirQualitySilver")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["MINIO_ROOT_USER"],
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["MINIO_ROOT_PASSWORD"],
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true",
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false",
        )
    )

    return configure_spark_with_delta_pip(
        builder,
        extra_packages=[
            "org.apache.hadoop:hadoop-aws:3.3.4"
        ],
    ).getOrCreate()


def collect_cams_month(
    entries,
    expected_grid_points,
    grid_points_config,
    expected_grid_version,
    expected_model,
):
    """
    Normalize and validate all nine CAMS point envelopes
    for one month. This function does not write any data.
    """
    expected_points = set(expected_grid_points)

    if len(entries) != len(expected_points):
        raise ContractError(
            f"Expected {len(expected_points)} CAMS files, "
            f"received {len(entries)}"
        )

    point_ids = [
        str(entry["env"].get("grid_point_id", ""))
        for entry in entries
    ]

    if len(set(point_ids)) != len(point_ids):
        raise ContractError(
            "Duplicate CAMS grid-point envelopes"
        )

    if set(point_ids) != expected_points:
        missing = sorted(expected_points - set(point_ids))
        unexpected = sorted(set(point_ids) - expected_points)

        raise ContractError(
            f"Invalid monthly grid points. "
            f"Missing={missing}, unexpected={unexpected}"
        )

    first_env = entries[0]["env"]
    period = first_env.get("period") or {}

    start_date = period.get("start_date")
    end_date = period.get("end_date")

    if not start_date or not end_date:
        raise ContractError("Monthly CAMS period is incomplete")

    variables = first_env.get("variables") or []

    if not variables:
        raise ContractError("Monthly CAMS variables are missing")

    if first_env.get("requested_model") != expected_model:
        raise ContractError("Unexpected CAMS model")

    valid = {}
    rejects = []
    rows_read = 0
    duplicates = 0
    point_row_counts = {}
    point_timestamps = {}

    for entry in entries:
        env = entry["env"]
        key = entry["item"]["Key"]
        point_id = str(env.get("grid_point_id", ""))

        env["bronze_key"] = key

        if env.get("source") != "meteo_aq_historical":
            raise ContractError(
                f"Unexpected CAMS source in {key}"
            )

        if env.get("source_family") != "meteo_aq":
            raise ContractError(
                f"Unexpected source family in {key}"
            )

        if env.get("data_source") != "open_meteo":
            raise ContractError(
                f"Unexpected data source in {key}"
            )

        if env.get("measurement_type") != "model":
            raise ContractError(
                f"Unexpected measurement type in {key}"
            )

        if env.get("requested_model") != expected_model:
            raise ContractError(
                f"Unexpected requested model in {key}"
            )

        if env.get("grid_version") != expected_grid_version:
            raise ContractError(
                f"Invalid grid version in {key}"
            )

        if env.get("period") != period:
            raise ContractError(
                f"Monthly period mismatch in {key}"
            )

        if env.get("variables") != variables:
            raise ContractError(
                f"Variable list mismatch in {key}"
            )

        requested = env.get("requested_coordinates") or {}
        approved = grid_points_config[point_id]

        try:
            requested_lat = float(requested["latitude"])
            requested_lon = float(requested["longitude"])
        except (KeyError, TypeError, ValueError):
            raise ContractError(
                f"Invalid requested coordinates in {key}"
            )

        if (
            abs(requested_lat - approved["latitude"]) > 0.02
            or abs(requested_lon - approved["longitude"]) > 0.02
        ):
            raise ContractError(
                f"Requested coordinates mismatch in {key}"
            )

        hourly = (env.get("payload") or {}).get("hourly") or {}
        times = hourly.get("time") or []

        if not times:
            raise ContractError(
                f"Missing hourly timestamps in {key}"
            )

        records = list(meteo_grid(env))
        expected_rows = len(times) * len(variables)

        if len(records) != expected_rows:
            raise ContractError(
                f"Unexpected row count for {point_id}: "
                f"expected {expected_rows}, got {len(records)}"
            )

        point_row_counts[point_id] = len(records)
        point_timestamps[point_id] = {
            row["timestamp_utc"] for row in records
        }

        for row in records:
            rows_read += 1

            reasons = validate(
                row,
                set(),
                expected_points,
                grid_point_config=grid_points_config,
                expected_grid_version=expected_grid_version,
            )

            if reasons:
                rejects.append({
                    "bronze_key": key,
                    "grid_point_id": point_id,
                    "row": row,
                    "reasons": reasons,
                })
                continue

            record_key = row["record_key"]

            if record_key in valid:
                duplicates += 1
                rejects.append({
                    "bronze_key": key,
                    "grid_point_id": point_id,
                    "record_key": record_key,
                    "reasons": ["duplicate_record_key"],
                })
                continue

            valid[record_key] = row

    reference_timestamps = point_timestamps[point_ids[0]]

    for point_id, timestamps in point_timestamps.items():
        if timestamps != reference_timestamps:
            raise ContractError(
                f"Timestamp coverage mismatch for {point_id}"
            )

    quality = {
        "source": "meteo_aq_historical",
        "grid_version": expected_grid_version,
        "start_date": start_date,
        "end_date": end_date,
        "grid_points_expected": len(expected_points),
        "grid_points_received": len(point_ids),
        "point_row_counts": point_row_counts,
        "rows_read": rows_read,
        "rows_valid": len(valid),
        "rows_rejected": len(rejects),
        "duplicates_removed": duplicates,
        "contract_error": False,
        "checked_at": now(),
    }

    return list(valid.values()), quality, rejects


def process(limit=20):
    from delta.tables import DeltaTable

    from .ingest import metadata
    from .warehouse import load_rows, save_quality
    from .quality import check

    grid_config = load_grid_config()

    known_grid_points = {
        str(point["grid_point_id"])
        for point in grid_config["points"]
    }

    grid_points_config = {
        str(point["grid_point_id"]): {
            "latitude": float(point["latitude"]),
            "longitude": float(point["longitude"]),
        }
        for point in grid_config["points"]
    }

    expected_grid_version = grid_config["grid_version"]
    expected_model = grid_config["model"]

    station_metadata = None
    known_stations = set()
    sensors = {}

    def ensure_station_metadata():
        nonlocal station_metadata
        nonlocal known_stations
        nonlocal sensors

        if station_metadata is not None:
            return

        station_metadata = metadata()

        known_stations = {
            str(item["location_id"])
            for item in station_metadata
        }

        sensors = {
            str(station["location_id"]): {
                str(sensor["id"])
                for sensor in station.get("sensors", [])
            }
            for station in station_metadata
        }

    client = s3()
    spark = None
    processed = 0
    work_units_attempted = 0
    failed_work_units = 0
    silver_path = "s3a://silver/measurements"

    def write_batch(rows, quality, rejects, quality_key):
        """
        Persist quality artifacts, validate the accepted batch,
        merge into Silver Delta, then load the shared SQL Warehouse.
        """
        nonlocal spark

        if rejects:
            put_bytes(
                "quarantine",
                digest(quality_key) + ".json",
                json.dumps(
                    rejects,
                    ensure_ascii=False,
                    default=str,
                ).encode("utf-8"),
                "application/json",
            )

        put_bytes(
            "quality",
            digest(quality_key) + ".json",
            json.dumps(
                quality,
                ensure_ascii=False,
                default=str,
            ).encode("utf-8"),
            "application/json",
        )

        save_quality(quality)

        if not rows:
            raise ValueError(
                "No valid rows available for warehouse loading"
            )

        suite = check(
            rows,
            known_stations,
            known_grid_points,
        )

        put_bytes(
            "quality",
            "gx/" + digest(quality_key) + ".json",
            json.dumps(
                suite,
                ensure_ascii=False,
                default=str,
            ).encode("utf-8"),
            "application/json",
        )

        if not suite["success"]:
            raise ValueError(
                "Great Expectations accepted-batch check failed"
            )

        if spark is None:
            spark = spark_session()

        df = spark.createDataFrame(
            rows,
            schema=schema(),
        )

        ensure_delta_schema(spark, silver_path)

        if DeltaTable.isDeltaTable(spark, silver_path):
            (
                DeltaTable.forPath(spark, silver_path)
                .alias("t")
                .merge(
                    df.alias("s"),
                    "t.record_key = s.record_key",
                )
                .whenMatchedUpdateAll(
                    condition=(
                        "s.retrieved_at_utc >= t.retrieved_at_utc"
                    )
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            (
                df.write
                .format("delta")
                .partitionBy("event_date")
                .mode("errorifexists")
                .save(silver_path)
            )

        # SQL MERGE is executed after the Silver Delta write.
        # A retry is safe because the warehouse loader is idempotent.
        load_rows(rows)

    try:
        # -----------------------------------------------------
        # 1. Read Bronze inventory and group historical CAMS files.
        # -----------------------------------------------------
        regular_entries = []
        cams_groups = {}

        for page in client.get_paginator(
            "list_objects_v2"
        ).paginate(Bucket="bronze"):

            for item in page.get("Contents", []):
                key = item["Key"]

                if not key.endswith(".json"):
                    continue

                if key.startswith("metadata/"):
                    continue

                env = json.loads(
                    client.get_object(
                        Bucket="bronze",
                        Key=key,
                    )["Body"].read()
                )

                source = env.get("source")

                if source == "meteo_aq_historical":
                    period = env.get("period") or {}

                    group_key = (
                        env.get("grid_version"),
                        period.get("start_date"),
                        period.get("end_date"),
                    )

                    cams_groups.setdefault(
                        group_key,
                        [],
                    ).append({
                        "item": item,
                        "env": env,
                    })

                else:
                    regular_entries.append({
                        "item": item,
                        "env": env,
                    })

        # -----------------------------------------------------
        # 2. Build work units.
        # CAMS months receive priority over regular envelopes.
        # -----------------------------------------------------
        work_units = []

        for entry in regular_entries:
            item = entry["item"]
            key = item["Key"]

            checkpoint = (
                "processed:"
                + key
                + ":"
                + item["ETag"]
            )

            if get(checkpoint):
                continue

            work_units.append({
                "type": "regular",
                "sort_key": (1, key),
                "entry": entry,
                "checkpoint": checkpoint,
            })

        for group_key, entries in cams_groups.items():
            version, start_date, end_date = group_key

            manifest = sorted(
                [
                    {
                        "key": entry["item"]["Key"],
                        "etag": entry["item"]["ETag"],
                    }
                    for entry in entries
                ],
                key=lambda item: item["key"],
            )

            month_checkpoint = (
                "lake_monthly:meteo_aq_historical:"
                + str(version)
                + ":"
                + str(start_date)
                + ":"
                + str(end_date)
                + ":"
                + digest(manifest)
            )

            if get(month_checkpoint):
                continue

            work_units.append({
                "type": "cams_month",
                "sort_key": (0, str(start_date)),
                "group_key": group_key,
                "entries": entries,
                "checkpoint": month_checkpoint,
                "manifest": manifest,
            })

        work_units.sort(
            key=lambda unit: unit["sort_key"]
        )

        # -----------------------------------------------------
        # 3. Process work units.
        # -----------------------------------------------------
        for unit in work_units:
            if processed >= limit:
                break

            work_units_attempted += 1

            # -------------------------------------------------
            # CAMS: all nine grid points as one monthly batch.
            # -------------------------------------------------
            if unit["type"] == "cams_month":
                group_key = unit["group_key"]
                entries = unit["entries"]
                month_checkpoint = unit["checkpoint"]

                version, start_date, end_date = group_key

                quality_key = (
                    "cams_month:"
                    + str(version)
                    + ":"
                    + str(start_date)
                    + ":"
                    + str(end_date)
                )

                try:
                    rows, quality, rejects = collect_cams_month(
                        entries,
                        known_grid_points,
                        grid_points_config,
                        expected_grid_version,
                        expected_model,
                    )

                    quality["bronze_keys"] = [
                        entry["item"]["Key"]
                        for entry in entries
                    ]

                    quality["manifest"] = unit["manifest"]

                    # save_quality() requires bronze_key.
                    # Use one stable identifier for the whole month.
                    quality["bronze_key"] = quality_key

                    quality["error_rate"] = (
                        quality["rows_rejected"]
                        / max(quality["rows_read"], 1)
                    )

                    write_batch(
                        rows,
                        quality,
                        rejects,
                        quality_key,
                    )

                    # Mark complete only after both Delta and SQL succeed.
                    mark(
                        month_checkpoint,
                        {
                            "status": "completed",
                            "quality": quality,
                            "completed_at": now(),
                        },
                    )

                    processed += 1

                    log(
                        "cams_month_processed",
                        **quality,
                    )

                except (
                    ContractError,
                    ValueError,
                    TypeError,
                    KeyError,
                ) as exc:
                    failed_work_units += 1
                    failure_quality = {
                        "source": "meteo_aq_historical",
                        "grid_version": version,
                        "start_date": start_date,
                        "end_date": end_date,
                        "bronze_keys": [
                            entry["item"]["Key"]
                            for entry in entries
                        ],
                        "rows_read": 0,
                        "rows_valid": 0,
                        "rows_rejected": 0,
                        "contract_error": True,
                        "error": str(exc),
                        "checked_at": now(),
                    }

                    put_bytes(
                        "quality",
                        digest(quality_key) + ".json",
                        json.dumps(
                            failure_quality,
                            ensure_ascii=False,
                            default=str,
                        ).encode("utf-8"),
                        "application/json",
                    )

                    log(
                        "cams_month_failed",
                        **failure_quality,
                    )

                    from .infra import alert

                    alert(
                        "CAMS monthly batch failed: "
                        + str(start_date)
                        + " to "
                        + str(end_date)
                        + ". "
                        + str(exc)
                    )

                    # No monthly completion checkpoint.
                    # This month can be retried on the next run.
                    continue

                continue

            # -------------------------------------------------
            # Regular sources: preserve existing envelope flow.
            # -------------------------------------------------
            entry = unit["entry"]
            item = entry["item"]
            env = entry["env"]
            key = item["Key"]
            checkpoint = unit["checkpoint"]
            source = env.get("source")

            if source == "cams_eac4":
                continue

            valid = {}
            rejects = []
            seen = 0
            duplicates = 0
            contract_error = False

            try:
                if source == "openaq_archive":
                    ensure_station_metadata()

                    data = client.get_object(
                        Bucket="bronze",
                        Key=env["raw_key"],
                    )["Body"].read()

                    records = archive(env, data)

                elif source == "openaq_api":
                    ensure_station_metadata()
                    records = openaq(env)

                elif source in {
                    "meteo_aq",
                    "meteo_weather",
                }:
                    ensure_station_metadata()
                    records = meteo(env)

                else:
                    log(
                        "bronze_source_not_supported_yet",
                        bronze_key=key,
                        source=source,
                    )
                    continue

                for row in records:
                    seen += 1

                    reasons = validate(
                        row,
                        known_stations,
                        known_grid_points,
                        grid_point_config=grid_points_config,
                        expected_grid_version=expected_grid_version,
                    )

                    if (
                        row.get("measurement_type") == "sensor"
                        and row.get("source_family") == "openaq"
                        and row.get("sensor_id")
                        not in sensors.get(
                            str(row.get("station_id")),
                            set(),
                        )
                    ):
                        reasons.append(
                            "unknown_or_unselected_sensor"
                        )

                    if reasons:
                        rejects.append({
                            "row": row,
                            "reasons": reasons,
                        })
                    else:
                        record_key = row["record_key"]

                        if record_key in valid:
                            duplicates += 1

                        valid[record_key] = row

            except (
                ContractError,
                ValueError,
                TypeError,
                KeyError,
            ) as exc:
                valid = {}
                contract_error = True

                rejects.append({
                    "bronze_key": key,
                    "reasons": ["contract_error"],
                    "detail": str(exc),
                })

            quality = {
                "bronze_key": key,
                "rows_read": seen,
                "rows_valid": len(valid),
                "rows_rejected": len(rejects),
                "duplicates_removed": duplicates,
                "error_rate": (
                    len(rejects) / max(seen, 1)
                ),
                "contract_error": contract_error,
                "checked_at": now(),
            }

            if contract_error:
                if rejects:
                    put_bytes(
                        "quarantine",
                        digest(key) + ".json",
                        json.dumps(
                            rejects,
                            ensure_ascii=False,
                            default=str,
                        ).encode("utf-8"),
                        "application/json",
                    )

                put_bytes(
                    "quality",
                    digest(key) + ".json",
                    json.dumps(
                        quality,
                        ensure_ascii=False,
                        default=str,
                    ).encode("utf-8"),
                    "application/json",
                )

                save_quality(quality)

                from .infra import alert

                alert(
                    "Source contract failed; "
                    "quarantined Bronze envelope " + key
                )

                continue

            try:
                if valid:
                    rows = list(valid.values())

                    write_batch(
                        rows,
                        quality,
                        rejects,
                        key,
                    )

                else:
                    # Preserve previous behavior for envelopes
                    # with no accepted rows.
                    if rejects:
                        put_bytes(
                            "quarantine",
                            digest(key) + ".json",
                            json.dumps(
                                rejects,
                                ensure_ascii=False,
                                default=str,
                            ).encode("utf-8"),
                            "application/json",
                        )

                    put_bytes(
                        "quality",
                        digest(key) + ".json",
                        json.dumps(
                            quality,
                            ensure_ascii=False,
                            default=str,
                        ).encode("utf-8"),
                        "application/json",
                    )

                    save_quality(quality)

                mark(checkpoint, quality)
                processed += 1

                log(
                    "bronze_processed",
                    **quality,
                )

            except (
                ValueError,
                TypeError,
                KeyError,
            ) as exc:
                failed_work_units += 1
                log(
                    "bronze_processing_failed",
                    bronze_key=key,
                    error=str(exc),
                )
                continue

        pending_work_units = max(
            0, len(work_units) - work_units_attempted
        )

        return {
            "work_units_processed": processed,
            "work_units_attempted": work_units_attempted,
            "failed_work_units": failed_work_units,
            "pending_work_units": pending_work_units,
            "limit_reached": pending_work_units > 0,
            "cams_months_discovered": len(cams_groups),
            "regular_objects_discovered": len(regular_entries),
        }

    finally:
        if spark is not None:
            spark.stop()

def integrity_scan_silver():
    """
    Read-only semantic duplicate scan for Silver Delta.
    Does not modify or delete any records.
    """
    from pyspark.sql import functions as F

    silver_path = "s3a://silver/measurements"
    spark = None

    semantic_columns = [
        "source_family",
        "dataset_kind",
        "requested_model",
        "measurement_type",
        "station_id",
        "sensor_id",
        "grid_point_id",
        "grid_version",
        "parameter",
        "timestamp_utc",
        "value",
        "unit",
        "interval_seconds",
        "snapshot_id",
    ]

    try:
        spark = spark_session()

        df = spark.read.format("delta").load(silver_path)

        missing = [
            column
            for column in semantic_columns
            if column not in df.columns
        ]

        if missing:
            return {
                "status": "schema_error",
                "source": "silver",
                "missing_columns": missing,
            }

        total_rows = df.count()

        duplicate_groups = (
            df.groupBy(*semantic_columns)
              .count()
              .filter(F.col("count") > 1)
        )

        summary = duplicate_groups.agg(
            F.count("*").alias("duplicate_groups"),
            F.coalesce(
                F.sum(F.col("count") - 1),
                F.lit(0),
            ).alias("extra_duplicate_rows"),
        ).first()

        preview = [
            row.asDict(recursive=True)
            for row in (
                duplicate_groups
                .orderBy(F.desc("count"))
                .limit(20)
                .collect()
            )
        ]

        return {
            "status": "success",
            "source": "silver",
            "total_rows": total_rows,
            "duplicate_groups": int(summary["duplicate_groups"]),
            "extra_duplicate_rows": int(
                summary["extra_duplicate_rows"]
            ),
            "preview": preview,
        }

    finally:
        if spark is not None:
            spark.stop()
