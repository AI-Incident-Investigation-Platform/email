from src.core.errors import IntegrationUnavailableError


class RecipientUnavailableError(IntegrationUnavailableError):
    code = "users.recipient_unavailable"
    message = "Адрес получателя временно недоступен"
