import json
import logging
import tomllib
from pathlib import Path

import httpx
import pytest

from src.core.config import cfg
from src.core.logging import StructuredJsonFormatter
from src.main import app


@pytest.mark.case(id="RELEASE-001")
def test_release_version() -> None:
    root = Path(__file__).resolve().parents[3]
    with (root / "pyproject.toml").open("rb") as source:
        version = tomllib.load(source)["project"]["version"]
    assert cfg.service.version == version
    assert app.openapi()["info"]["version"] == version
    record = logging.LogRecord("test", logging.INFO, __file__, 1, "test", (), None)
    assert json.loads(StructuredJsonFormatter().format(record))["service_version"] == version


@pytest.mark.case(id="RELEASE-002")
async def test_local_routes() -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://email.test"
    ) as client:
        for _ in range(2):
            health = await client.get("/health")
            assert health.status_code == 200 and health.json() == {"status": "ok"}
            metrics = await client.get("/metrics")
            assert metrics.status_code == 200 and metrics.headers["content-type"].startswith(
                "text/plain"
            )
            assert "# TYPE email_letters_total counter" in metrics.text
            assert "# TYPE email_delivery_duration_seconds histogram" in metrics.text
            for path in ("/docs", "/docs/oauth2-redirect", "/redoc"):
                page = await client.get(path)
                assert page.status_code == 200 and "text/html" in page.headers["content-type"]
            schema = await client.get("/openapi.json")
            assert schema.status_code == 200 and set(schema.json()["paths"]) == {
                "/health",
                "/ready",
            }
