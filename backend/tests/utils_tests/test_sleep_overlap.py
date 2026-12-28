"""Which part of overlapping sleeps counts, and which delivery of a night stands. Times are invented."""

from datetime import datetime, timedelta, timezone
from fractions import Fraction
from uuid import UUID, uuid4

import pytest

from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordCreate
from app.utils.sleep_overlap import (
    SleepDelivery,
    SleepSpan,
    counted_shares,
    sleep_state_rank,
    standing_deliveries,
    weighted_total,
)

T0 = datetime(2025, 3, 10, 22, tzinfo=timezone.utc)
FULL, NOTHING = Fraction(1), Fraction(0)


def span(number: int, start: float, end: float, asleep_hours: float | None = None, created: int = 0) -> SleepSpan:
    asleep = end - start if asleep_hours is None else asleep_hours
    return SleepSpan(
        UUID(int=number),
        T0 + timedelta(hours=start),
        T0 + timedelta(hours=end),
        int(asleep * 3600),
        T0 + timedelta(minutes=created),
    )


def shares(*spans: SleepSpan) -> list[Fraction]:
    counted = counted_shares(spans)
    return [counted[s.id] for s in spans]


class TestCountedShares:
    def test_separate_and_touching_sessions_count_in_full(self) -> None:
        assert shares(span(1, 0, 3), span(2, 3, 5), span(3, 6, 8)) == [FULL, FULL, FULL]

    def test_a_copy_inside_a_longer_session_counts_for_nothing(self) -> None:
        assert shares(span(1, 1, 7), span(2, 0, 8)) == [NOTHING, FULL]

    def test_a_partial_overlap_loses_only_the_shared_part(self) -> None:
        assert shares(span(1, 0, 6), span(2, 5.5, 7.5)) == [FULL, Fraction(3, 4)]

    def test_three_mutually_overlapping_sessions(self) -> None:
        # 0-4 first, then 3-6 of which 4-6 is left, then 2-5, all covered by the two before it
        assert shares(span(1, 0, 4), span(2, 3, 6, 2.5), span(3, 2, 5, 2)) == [FULL, Fraction(2, 3), NOTHING]

    def test_a_session_joining_two_counted_ones_keeps_the_gap(self) -> None:
        assert shares(span(1, 0, 4), span(2, 5, 9), span(3, 3, 6, 1), span(4, 4, 5, 0.5)) == [
            FULL,
            FULL,
            Fraction(1, 3),
            NOTHING,
        ]

    def test_longest_asleep_goes_first_not_the_longest_window(self) -> None:
        assert shares(span(1, 0, 10, 5), span(2, 0, 5, 5.0 + 1 / 3600)) == [Fraction(1, 2), FULL]

    def test_a_tie_goes_to_the_most_recently_created_then_the_lowest_id(self) -> None:
        assert shares(span(1, 0, 8), span(2, 0, 8, created=1)) == [NOTHING, FULL]
        assert shares(span(2, 0, 8), span(1, 0, 8)) == [NOTHING, FULL]

    @pytest.mark.parametrize(("at", "share"), [(2, NOTHING), (0, FULL), (4, FULL), (9, FULL)])
    def test_a_session_without_length(self, at: float, share: Fraction) -> None:
        assert shares(span(1, 0, 4), span(2, at, at)) == [FULL, share]


def test_weighted_total_rounds_half_up_once_and_keeps_unreported_values() -> None:
    half = Fraction(1, 2)
    assert weighted_total([(1, half)]) == 1
    assert weighted_total([(1, half), (1, half), (1, half)]) == 2
    assert weighted_total([(None, FULL), (90, NOTHING)]) is None
    assert weighted_total([(None, FULL), (0, FULL)]) == 0
    assert weighted_total([]) is None


@pytest.mark.parametrize(
    ("state", "rank"),
    [
        ("AUTO_TENTATIVE", 0),
        ("ENHANCED_TENTATIVE", 1),
        ("OTHER_TENTATIVE", 1),
        ("AUTO_FINAL", 2),
        ("ENHANCED_FINAL", 2),
        ("MANUAL", 2),
        ("DEVICE", 2),
        (None, 2),
    ],
)
def test_sleep_state_rank(state: str | None, rank: int) -> None:
    assert sleep_state_rank(state) == rank


def delivery(
    start: float, end: float, rank: int = 2, external_id: str | None = None, is_nap: bool = False
) -> SleepDelivery:
    record = EventRecordCreate(
        id=uuid4(),
        category=EventCategory.SLEEP,
        source_name="Test",
        user_id="invented-user",
        external_id=external_id,
        start_datetime=T0 + timedelta(hours=start),
        end_datetime=T0 + timedelta(hours=end),
    )
    return SleepDelivery(record, is_nap, ("AUTO_TENTATIVE", "ENHANCED_TENTATIVE", "AUTO_FINAL")[rank])


class TestStandingDeliveries:
    def test_the_last_of_equal_rank_stands(self) -> None:
        first, last = delivery(0, 8), delivery(0, 7)
        assert standing_deliveries([first, last]) == [last]

    def test_the_highest_rank_stands_wherever_it_is(self) -> None:
        final, tentative = delivery(0, 8, 2), delivery(0, 7, 0)
        assert standing_deliveries([final, tentative]) == standing_deliveries([tentative, final]) == [final]

    def test_naps_touching_sleeps_and_separate_ones_all_stand_in_order(self) -> None:
        sleeps = [delivery(0, 8), delivery(8, 9), delivery(1, 2, is_nap=True), delivery(12, 13)]
        assert standing_deliveries(sleeps) == sleeps

    def test_one_id_is_one_sleep_even_when_it_moved(self) -> None:
        before, after = delivery(0, 4, external_id="same"), delivery(5, 9, external_id="same")
        assert standing_deliveries([before, after]) == [after]
