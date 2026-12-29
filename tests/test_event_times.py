"""Event times over the synthetic release (see `conftest.py`)."""

from datetime import datetime, timedelta

import polars as pl

from conftest import CASES, DATA_FLOAT_H

SOFA = 3139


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


def test_administered_amount_is_on_the_end(events: pl.DataFrame):
    """`medication.Amount` is the amount of the whole entry: for a continuous entry its rate times its
    length, known only at `OffsetDrugEnd`. It is the END's value; the START has none, as MIMIC_IV_MEDS
    puts `inputevents.amount` on `INFUSION//END`. Both ends carry the entry's `IsSingleDose` and its
    `EventID`, which pairs them."""
    administrations = events.filter(
        pl.col("code").str.starts_with("MEDICATION_ADMINISTRATION//")
    )
    start = administrations.filter(pl.col("code").str.contains("//START//"))
    end = administrations.filter(pl.col("code").str.contains("//END//"))
    # Four synthetic administrations have an Amount; the one with Amount 0 emits nothing.
    assert start.height == end.height == 4
    assert start["numeric_value"].null_count() == start.height
    assert end["numeric_value"].null_count() == 0, "an END without its amount"
    assert sorted(end["numeric_value"].to_list()) == [5.0, 30.0, 250.0, 500.0]
    for side in (start, end):
        assert side["IsSingleDose"].null_count() == 0, (
            "an administration without IsSingleDose"
        )
        assert sorted(side["IsSingleDose"].to_list()) == [0, 0, 0, 1]
        assert side["EventID"].null_count() == 0, (
            "an administration without its EventID"
        )
        assert side["EventID"].is_unique().all()
    # The EventID pairs each START with its END: same subject, stay and mode, the code with START
    # swapped for END, and the amount after the start of its own administration.
    cols = ["subject_id", "icustay_id", "IsSingleDose", "EventID", "code", "time"]
    pairs = start.select(cols).join(end.select(cols), on="EventID", suffix="_end")
    assert pairs.height == 4
    for col in ("subject_id", "icustay_id", "IsSingleDose"):
        assert (pairs[col] == pairs[f"{col}_end"]).all()
    assert (
        pairs["code"].str.replace("//START//", "//END//") == pairs["code_end"]
    ).all()
    assert (pairs["time_end"] > pairs["time"]).all()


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
            if data_id != SOFA
        ],
        schema=["icustay_id", "code", "numeric_value", "n_samples", "time"],
        orient="row",
    )
    keys = ["icustay_id", "code", "numeric_value", "n_samples", "time"]
    vital = (
        events.filter(
            pl.col("code").str.starts_with("VITAL//")
            & (pl.col("code") != f"VITAL//{SOFA}")
        )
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


def test_daily_sofa_is_at_the_end_of_its_day(events: pl.DataFrame):
    """A SOFA row sums up the 24 hours that start at its `Offset`, so it is stamped at `Offset + 24 h`,
    not at the end of its first hour, where it would show the worst values of the day to come."""
    origin = datetime(2017, 7, 2)
    sofa = events.filter(pl.col("code") == f"VITAL//{SOFA}").sort("time")
    assert sofa.select("time", "numeric_value").rows() == [
        (origin + timedelta(seconds=3600, hours=24), 7.0),
        (origin + timedelta(seconds=90000, hours=24), 4.0),
    ]
    # The first day's score comes a day after the ICU admission that opens it.
    case = events.filter(pl.col("icustay_id") == 101)
    icu_admission = case.filter(pl.col("code") == "ICU_ADMISSION")["time"].item()
    assert sofa["time"][0] - icu_admission == timedelta(hours=24)


def test_aki_stage_is_at_the_end_of_its_168_hours(events: pl.DataFrame):
    """The KDIGO stage covers the first 168 hours after the case admission, also those after the case has
    closed, so it is stamped at their end: after the close of a shorter case and before that of a longer
    one. The other derived fields stay at the case close."""
    origin = datetime(2017, 7, 2)
    attrs = events.filter(pl.col("code").str.starts_with("CASE_ATTR//"))
    times = {(r["icustay_id"], r["code"]): r["time"] for r in attrs.to_dicts()}
    window_end = origin + timedelta(hours=168)
    assert times[101, "CASE_ATTR//3113//2"] == window_end
    assert times[101, "CASE_ATTR//3114//1"] == window_end
    assert times[301, "CASE_ATTR//3113//0"] == window_end
    close = dict(
        events.filter(pl.col("code").str.starts_with("DISCHARGE//"))
        .select("icustay_id", "time")
        .iter_rows()
    )
    assert close[101] < window_end < close[301]
    assert times[102, "CASE_ATTR//3120//1"] == close[102]
