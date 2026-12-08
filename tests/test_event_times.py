"""Event times over the synthetic release (see `conftest.py`)."""

import polars as pl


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
