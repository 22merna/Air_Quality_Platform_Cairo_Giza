
"""Great Expectations checks for sensor and model records."""

def check(rows, known_stations, known_grid_points=None):
    import pandas as pd
    import great_expectations as gx

    if not rows:
        return {"success": True, "checks": 0, "results": []}

    frame = pd.DataFrame(rows)
    results = []

    def add(expectation):
        results.append(expectation)

    # Common contract: applies to sensor and model records.
    common = gx.from_pandas(frame)

    for column in [
        "record_key",
        "timestamp_utc",
        "parameter",
        "value",
        "unit",
        "source_family",
        "data_source",
        "measurement_type",
        "dataset_kind",
    ]:
        add(common.expect_column_values_to_not_be_null(column))

    add(common.expect_column_values_to_be_unique("record_key"))

    add(
        common.expect_column_values_to_be_in_set(
            "measurement_type",
            ["sensor", "model"],
        )
    )

    add(
        common.expect_column_values_to_be_between(
            "interval_seconds",
            min_value=0,
        )
    )

    # Physical sensor measurements.
    sensor_rows = frame[
        frame["measurement_type"] == "sensor"
    ]

    if not sensor_rows.empty:
        sensor_suite = gx.from_pandas(sensor_rows)

        add(
            sensor_suite.expect_column_values_to_not_be_null(
                "station_id"
            )
        )

        add(
            sensor_suite.expect_column_values_to_not_be_null(
                "sensor_id"
            )
        )

        add(
            sensor_suite.expect_column_values_to_be_in_set(
                "station_id",
                [str(x) for x in known_stations],
            )
        )

    # Model records associated with an existing station.
    # This preserves compatibility with the existing Open-Meteo flow.
    model_rows = frame[
        frame["measurement_type"] == "model"
    ]

    if not model_rows.empty:
        legacy_models = model_rows[
            model_rows["grid_point_id"].isna()
        ]

        if not legacy_models.empty:
            legacy_suite = gx.from_pandas(legacy_models)

            add(
                legacy_suite.expect_column_values_to_not_be_null(
                    "station_id"
                )
            )

            add(
                legacy_suite.expect_column_values_to_not_be_null(
                    "sensor_id"
                )
            )

            add(
                legacy_suite.expect_column_values_to_be_in_set(
                    "station_id",
                    [str(x) for x in known_stations],
                )
            )

        # Historical CAMS grid estimates.
        grid_rows = model_rows[
            model_rows["grid_point_id"].notna()
        ]

        if not grid_rows.empty:
            grid_suite = gx.from_pandas(grid_rows)

            add(
                grid_suite.expect_column_values_to_not_be_null(
                    "latitude"
                )
            )

            add(
                grid_suite.expect_column_values_to_not_be_null(
                    "longitude"
                )
            )

            add(
                grid_suite.expect_column_values_to_be_between(
                    "latitude",
                    min_value=-90,
                    max_value=90,
                )
            )

            add(
                grid_suite.expect_column_values_to_be_between(
                    "longitude",
                    min_value=-180,
                    max_value=180,
                )
            )

            if known_grid_points is not None:
                add(
                    grid_suite.expect_column_values_to_be_in_set(
                        "grid_point_id",
                        list(known_grid_points),
                    )
                )

            # Grid records must not masquerade as physical stations
            # or physical sensors.
            add(
                grid_suite.expect_column_values_to_be_null(
                    "station_id"
                )
            )

            add(
                grid_suite.expect_column_values_to_be_null(
                    "sensor_id"
                )
            )

    success = all(result.success for result in results)

    return {
        "success": success,
        "checks": len(results),
        "results": [
            result.to_json_dict()
            for result in results
        ],
    }
