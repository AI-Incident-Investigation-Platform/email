import tomllib
from pathlib import Path

import pytest
from fastapi import FastAPI

from src.core.config import cfg
from src.core.config.config import Letters
from src.core.config.exc import ConfigIncompleteError
from src.main import lifespan


@pytest.mark.case(id="CONFIG-001")
async def test_app_does_not_start_without_required_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.rabbitmq, "url", "")
    monkeypatch.setattr(cfg.resend, "api_key", "")

    with pytest.raises(ConfigIncompleteError) as error:
        async with lifespan(FastAPI()):
            pass

    missing = error.value.context["missing_settings"]
    assert isinstance(missing, list)
    assert set(missing) >= {"rabbitmq.url", "resend.api_key"}


@pytest.mark.case(id="CONFIG-002")
def test_example_retry_settings_are_in_letters_section() -> None:
    example = Path(__file__).resolve().parents[3] / "config.toml.example"
    settings = tomllib.loads(example.read_text())["letters"]
    assert "max_attempts" in settings and "retry_delay_seconds" in settings
    settings["max_attempts"] = 3
    settings["retry_delay_seconds"] = 17
    letters = Letters.model_validate(settings)
    assert letters.max_attempts == 3
    assert letters.retry_delay_seconds == 17
