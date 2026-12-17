from sqlalchemy.orm import Session

from app.schemas.enums import ProviderName
from app.services.priority_service import priority_service


def test_seeded_priorities_after_manual_maximum(db: Session) -> None:
    repo = priority_service.priority_repo
    repo.upsert(db, ProviderName.APPLE, 100)
    repo.seed_missing_providers(db, [ProviderName.ORION_SLEEP, ProviderName.EIGHT_SLEEP])
    assert [item.priority for item in priority_service.get_provider_priorities(db).items][-2:] == [101, 102]
