from enum import IntEnum, StrEnum


class EmailPriority(IntEnum):
    CODE = 0
    TRANSACTIONAL = 1
    BULK = 2


class QuotaPeriod(StrEnum):
    DAILY = "daily"
    MONTHLY = "monthly"
