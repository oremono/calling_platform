"""Pydantic request/response models."""
from typing import Any

from pydantic import BaseModel, Field


class CreateCallRequest(BaseModel):
    from_: str = Field(alias="from", min_length=1, max_length=32)
    to: str = Field(min_length=1, max_length=32)
    metadata: dict[str, Any] | None = None

    model_config = {"populate_by_name": True}


class CreateCallResponse(BaseModel):
    call_id: str
    state: str
    websocket_url: str


class CallStateResponse(BaseModel):
    call_id: str
    from_: str = Field(alias="from")
    to: str
    metadata: dict[str, Any] | None
    state: str
    events: list[dict[str, Any]]
    recording_url: str | None
    created_at: str

    model_config = {"populate_by_name": True}


class MetricsResponse(BaseModel):
    total_calls: int
    active_calls: int
    calls_per_second: int
    completed_uploads: int
