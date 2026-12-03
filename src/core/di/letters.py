from dishka import Provider, Scope, provide

from src.core.resend.service import ResendService
from src.core.users.client import UsersEmailClient
from src.worker.letters.latest import LatestLetters
from src.worker.letters.service import LettersService


class LettersProvider(Provider):
    latest_letters = provide(LatestLetters, scope=Scope.APP)

    @provide(scope=Scope.REQUEST)
    def get_letters_service(
        self, resend: ResendService, latest: LatestLetters, recipients: UsersEmailClient
    ) -> LettersService:
        return LettersService(resend, latest, recipients)
