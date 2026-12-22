from typing import Any
from pydantic import BaseModel, Field, ConfigDict


class SourceCreate(BaseModel):
    name: str = Field(min_length=2, max_length=120)
    source_type: str = Field(pattern="^(csv|rest)$")
    schema_version: int = Field(default=1, ge=1)


class CsvRecordRow(BaseModel):
    model_config = ConfigDict(extra="allow")

    external_key: str = Field(min_length=1, max_length=255)