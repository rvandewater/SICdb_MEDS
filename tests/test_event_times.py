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
    length, known only at `OffsetDrugEnd`. It is the END's value, with the entry's `IsSingleDose`; the
    START has none, as MIMIC_IV_MEDS puts `inputevents.amount` on `INFUSION//END`."""
    administrations = events.filter(
        pl.col("code").str.starts_with("MEDICATION_ADMINISTRATION//")
    )
    start = administrations.filter(pl.col("code").str.contains("//START//"))
    end = administrations.filter(pl.col("code").str.contains("//END//"))
    # Three synthetic administrations have an Amount; the one with Amount 0 emits nothing.
    assert start.height == end.height == 3
    assert start["numeric_value"].null_count() == start.height
    assert end["numeric_value"].null_count() == 0, "an END without its amount"
    assert sorted(end["numeric_value"].to_list()) == [5.0, 250.0, 500.0]
    assert end["IsSingleDose"].null_count() == 0, "an END without its IsSingleDose"
    assert sorted(end["IsSingleDose"].to_list()) == [0, 0, 1]
    # Each amount comes after the start of its own administration.
    drug = pl.col("code").str.split("//").list.last().alias("drug")
    keys = ["subject_id", "icustay_id", "drug"]
    pairs = start.select(*keys[:2], drug, pl.col("time").alias("start")).join(
        end.select(*keys[:2], drug, pl.col("time").alias("end")), on=keys
    )
    assert pairs.height == 3
    assert (pairs["end"] > pairs["start"]).all()
