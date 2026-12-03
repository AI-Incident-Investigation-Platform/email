from dataclasses import dataclass
from datetime import datetime

from src.core.resend.enums import EmailPriority


@dataclass(frozen=True)
class OutgoingEmail:
    to: str
    subject: str
    text: str
    html: str
    idempotency_key: str
    priority: EmailPriority = EmailPriority.TRANSACTIONAL
    expires_at: datetime | None = None
