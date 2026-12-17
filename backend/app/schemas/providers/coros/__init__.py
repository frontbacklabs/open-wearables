"""Minimum identity fields. Optional metrics are validated independently."""

from pydantic import BaseModel, ConfigDict, Field


class Activity(BaseModel):
    model_config = ConfigDict(coerce_numbers_to_str=True)
    label_id: str = Field(alias="labelId", min_length=1, max_length=100)
    sport_type: int = Field(alias="sportType", ge=0, le=2**31 - 1)
