"""Event times over the synthetic release (see `conftest.py`)."""

from datetime import datetime, timedelta

import polars as pl

from conftest import CASES, DATA_FLOAT_H


def test_survival_observation_window_is_not_before_the_death(events: pl.DataFrame):
    """`SURVIVAL_OBSERVATION_WINDOW//…` exists only on cases with a death within the window, so it is
    placed at that death, never at the admission where it would reveal the outcome (#27)."""
    window = events.filter(
        pl.col("code").str.starts_with("SURVIVAL_OBSERVATION_WINDOW//")
    )
    death = events.filter(pl.col("code") == "MEDS_DEATH").select(
        "subject_id", pl.col("time").alias("death_time")
    )
    assert window.height > 0, "the synthetic release has a case with a survival window"
    assert window["time"].null_count() == 0
    joined = window.join(death, on="subject_id", how="left")
    assert joined["death_time"].null_count() == 0
    assert (joined["time"] == joined["death_time"]).all()


def test_hourly_vital_is_at_the_end_of_its_hour(events: pl.DataFrame):
    """A `data_float_h` row aggregates the hour that starts at its `Offset` (its `rawdata` minute i is
    at `Offset + i*60`), so `VITAL//<DataID>` is known only when that hour ends: it is stamped at
    `Offset + 1 h`, never at `Offset`, where it would show up to 59 minutes of the future."""
    admission = {
        case["CaseID"]: case.get("OffsetAfterFirstAdmission", 0) for case in CASES
    }
    origin = datetime(2017, 7, 2)
    expected = pl.DataFrame(
        [
            (
                case_id,
                f"VITAL//{data_id}",
                val,
                cnt,
                origin + timedelta(seconds=admission[case_id] + offset + 3600),
            )
            for _, case_id, data_id, offset, val, cnt in DATA_FLOAT_H
        ],
        schema=["icustay_id", "code", "numeric_value", "n_samples", "time"],
        orient="row",
    )
    keys = ["icustay_id", "code", "numeric_value", "n_samples", "time"]
    vital = (
        events.filter(pl.col("code").str.starts_with("VITAL//"))
        .select(keys)
        .with_columns(
            pl.col("icustay_id").cast(pl.Int64),
            pl.col("numeric_value").cast(pl.Float64),
            pl.col("n_samples").cast(pl.Int64),
            pl.col("time").cast(pl.Datetime("us")),
        )
    )
    expected = expected.with_columns(pl.col("time").cast(pl.Datetime("us")))
    assert vital.sort(keys).to_dicts() == expected.sort(keys).to_dicts()
