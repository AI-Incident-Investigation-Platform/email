from typing import Annotated, Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, EmailStr, Field

from src.worker.letters.enums import LetterTemplate


class LetterTask(BaseModel):
    message_id: Annotated[str, Field(min_length=1, max_length=64)]
    template: LetterTemplate
    to: EmailStr
    locale: Annotated[str, Field(pattern=r"^[a-z]{2}$")] = "ru"
    params: dict[str, str | int] = Field(default_factory=dict)
    expires_at: AwareDatetime
    collapse_key: Annotated[str, Field(min_length=1, max_length=320)] | None = None
    created_at: AwareDatetime | None = None


class NotificationLetterData(BaseModel):
    user_id: UUID
    kind: str
    title: Annotated[str, Field(min_length=1)]
    body: str
    target: dict[str, Any]
