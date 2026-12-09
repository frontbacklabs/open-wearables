from app.schemas.enums import ProviderName, SeriesType
from app.services.providers.factory import ProviderFactory
from app.services.providers.throne.strategy import ThroneStrategy


def test_factory_returns_throne_strategy() -> None:
    strategy = ProviderFactory().get_provider(ProviderName.THRONE.value)
    assert isinstance(strategy, ThroneStrategy)
    assert strategy.capabilities.api_key_connect is True
    assert strategy.capabilities.rest_pull is True
    assert strategy.capabilities.max_historical_days == 365


def test_coverage_declares_exactly_six_fork_series() -> None:
    assert ThroneStrategy().coverage.timeseries == frozenset(
        {
            SeriesType.throne_gut_health_score,
            SeriesType.throne_hydration_score,
            SeriesType.throne_bathroom_habits_score,
            SeriesType.throne_bristol_stool_type,
            SeriesType.throne_bowel_movement,
            SeriesType.throne_urination,
        }
    )
