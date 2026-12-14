import heapq
from datetime import UTC, datetime

from src.worker.letters.dto import Letter, SeenLetter


class LatestLetters:
    """Самое новое письмо по каждому ключу вытеснения, которое видел под.

    Отправитель ставит одинаковый `collapse_key` письмам, из которых нужно только последнее
    (новый код входа делает старый бесполезным). Пока письма ждут квоту, старое письмо
    узнаёт о новом и снимается. Память пода: после перезапуска старое письмо может уйти,
    если новое ещё не попалось воркеру.
    """

    def __init__(self) -> None:
        self._seen: dict[str, SeenLetter] = {}
        self._expirations: list[tuple[datetime, str]] = []

    def is_superseded(self, letter: Letter) -> bool:
        """Запоминает письмо и отвечает, есть ли с тем же ключом более новое."""
        if letter.collapse_key is None or letter.created_at is None:
            return False
        now = datetime.now(UTC)
        while self._expirations and self._expirations[0][0] <= now:
            expires_at, key = heapq.heappop(self._expirations)
            current = self._seen.get(key)
            if current is not None and current.expires_at == expires_at:
                del self._seen[key]
        latest = self._seen.get(letter.collapse_key)
        if latest is not None and latest.created_at > letter.created_at:
            return True
        if latest is None or latest.expires_at != letter.expires_at:
            heapq.heappush(self._expirations, (letter.expires_at, letter.collapse_key))
        elif latest.created_at == letter.created_at:
            return False
        self._seen[letter.collapse_key] = SeenLetter(letter.created_at, letter.expires_at)
        # Ограничиваем число устаревших сроков при частой замене одного кода.
        if len(self._expirations) > 2 * len(self._seen):
            self._expirations = [(seen.expires_at, key) for key, seen in self._seen.items()]
            heapq.heapify(self._expirations)
        return False
