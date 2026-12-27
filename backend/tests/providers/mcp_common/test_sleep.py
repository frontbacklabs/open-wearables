from datetime import UTC, datetime, timedelta

from app.services.providers.mcp_common.sleep import Session


def test_durations_round_to_the_nearest_minute() -> None:
    start = datetime(2026, 3, 7, 23, tzinfo=UTC)
    edges = [start + timedelta(seconds=seconds) for seconds in (0, 3630, 18060, 23490, 24720)]
    session = Session("night", start, edges[-1])
    for stage, stage_start, stage_end in zip(("deep", "light", "rem", "awake"), edges, edges[1:]):
        session.add_stage(stage, stage_start, stage_end)

    _, detail = session.records("test", "eight_sleep", "Eight Sleep")

    assert (detail.sleep_deep_minutes, detail.sleep_light_minutes, detail.sleep_rem_minutes) == (61, 241, 91)
    assert detail.sleep_awake_minutes == 21
    # 23490 seconds asleep, rounded once.
    assert detail.sleep_total_duration_minutes == 392
    assert detail.sleep_time_in_bed_minutes == 412


def test_time_in_bed_rounds_half_a_minute_up() -> None:
    start = datetime(2026, 3, 7, 23, tzinfo=UTC)
    session = Session("night", start, start + timedelta(seconds=24030))

    _, detail = session.records("test", "eight_sleep", "Eight Sleep")

    assert detail.sleep_time_in_bed_minutes == 401
    assert detail.sleep_total_duration_minutes is None


def test_a_complete_timeline_keeps_its_fraction_of_a_second() -> None:
    start = datetime(2026, 3, 7, 23, tzinfo=UTC)
    asleep_until, end = start + timedelta(seconds=24030.4), start + timedelta(seconds=24630.9)
    session = Session("night", start, end)
    session.add_stage("light", start, asleep_until)
    session.add_stage("awake", asleep_until, end)

    record, detail = session.records("test", "eight_sleep", "Eight Sleep")

    # 24630.9 - 600.5 seconds; cutting the night to whole seconds first gives 24029.5.
    assert detail.sleep_total_duration_minutes == 401
    assert detail.sleep_time_in_bed_minutes == 411
    assert record.duration_seconds == 24630
