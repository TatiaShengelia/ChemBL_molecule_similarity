"""Tests for Teams failure notifications (no network).

The requirement is "be aware of pipeline failures", so the load-bearing
behaviour here is that the *right payload shape* reaches the *right kind of
webhook* -- posting a legacy MessageCard to a Power Automate Workflows URL
returns 2xx and silently posts nothing to the channel.
"""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests

import src.notifications.teams as teams
from src.notifications.teams import (
    airflow_failure_callback,
    is_workflows_url,
    send_teams_message,
)

WORKFLOWS_URL = (
    "https://prod-12.westeurope.logic.azure.com/workflows/abc123/triggers/"
    "manual/paths/invoke?api-version=2016-06-01&sp=%2Ftriggers%2Fmanual%2Frun&sig=x"
)
WORKFLOWS_URL_ENCODED = (
    "https://example.com/workflows/abc/x?sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0"
)
LEGACY_URL = "https://outlook.office.com/webhook/abc/IncomingWebhook/def"


@pytest.fixture
def posted(monkeypatch):
    """Capture what would be POSTed instead of sending it.

    Also clears the card-appearance variables. Without this the tests inherit
    whatever is in the ambient environment -- they pass on a bare checkout but
    fail inside the container, where docker-compose loads the real .env and the
    card gains a name and an image block. Tests that want those set them.
    """
    for var in ("NOTIFY_AUTHOR_NAME", "NOTIFY_AUTHOR_IMAGE_URL",
                "NOTIFY_AUTHOR_IMAGE_SIZE", "TEAMS_WEBHOOK_URL"):
        monkeypatch.delenv(var, raising=False)

    calls = []

    class _Response:
        status_code = 200

        def raise_for_status(self):
            return None

    def _fake_post(url, json=None, timeout=None):
        calls.append({"url": url, "payload": json, "timeout": timeout})
        return _Response()

    monkeypatch.setattr(teams.requests, "post", _fake_post)
    return calls


# --- webhook-type detection ----------------------------------------------
def test_detects_power_automate_workflows_urls():
    assert is_workflows_url(WORKFLOWS_URL) is True
    assert is_workflows_url(WORKFLOWS_URL_ENCODED) is True


def test_detects_legacy_connector_urls():
    assert is_workflows_url(LEGACY_URL) is False


# --- payload shape --------------------------------------------------------
def _card_body(posted):
    return posted[0]["payload"]["attachments"][0]["content"]["body"]


def test_workflows_url_gets_adaptive_card(posted):
    assert send_teams_message("T", "body", webhook_url=WORKFLOWS_URL) is True

    payload = posted[0]["payload"]
    assert payload["type"] == "message"
    attachment = payload["attachments"][0]
    assert attachment["contentType"] == "application/vnd.microsoft.card.adaptive"
    assert attachment["content"]["type"] == "AdaptiveCard"

    title, body = _card_body(posted)
    assert title["text"] == "T"
    assert body["text"] == "body"


def test_legacy_url_gets_message_card(posted):
    assert send_teams_message("T", "body", webhook_url=LEGACY_URL) is True

    payload = posted[0]["payload"]
    assert payload["@type"] == "MessageCard"
    assert payload["title"] == "T"
    assert payload["sections"][0]["text"] == "body"


def test_markdown_line_breaks_converted_for_adaptive_cards(posted):
    """Trailing-two-space breaks render in MessageCard but not Adaptive Cards."""
    send_teams_message("T", "a  \nb", webhook_url=WORKFLOWS_URL)

    assert _card_body(posted)[1]["text"] == "a\n\nb"


# --- author name and avatar ----------------------------------------------
def test_author_name_appears_on_adaptive_card(posted, monkeypatch):
    monkeypatch.setenv("NOTIFY_AUTHOR_NAME", "Ada Lovelace")
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    body = _card_body(posted)
    assert [b["text"] for b in body[:2]] == ["T", "Ada Lovelace"]


def test_author_name_appears_on_message_card(posted, monkeypatch):
    monkeypatch.setenv("NOTIFY_AUTHOR_NAME", "Ada Lovelace")
    send_teams_message("T", "body", webhook_url=LEGACY_URL)

    section = posted[0]["payload"]["sections"][0]
    assert section["activityTitle"] == "T"
    assert section["activitySubtitle"] == "Ada Lovelace"


def test_author_line_omitted_when_name_not_configured(posted, monkeypatch):
    """An empty TextBlock renders as a stray gap, so drop it entirely."""
    monkeypatch.delenv("NOTIFY_AUTHOR_NAME", raising=False)
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    body = _card_body(posted)
    assert [b["text"] for b in body] == ["T", "body"]


def test_author_subtitle_omitted_from_message_card_when_unset(posted, monkeypatch):
    monkeypatch.delenv("NOTIFY_AUTHOR_NAME", raising=False)
    send_teams_message("T", "body", webhook_url=LEGACY_URL)

    assert "activitySubtitle" not in posted[0]["payload"]["sections"][0]


def test_image_sits_below_title_and_name(posted, monkeypatch):
    """Not an avatar: the image is its own block under the header."""
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_URL", "https://example.com/me.png")
    monkeypatch.setenv("NOTIFY_AUTHOR_NAME", "Ada Lovelace")
    monkeypatch.delenv("NOTIFY_AUTHOR_IMAGE_SIZE", raising=False)
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    body = _card_body(posted)
    assert [b["type"] for b in body] == [
        "TextBlock", "TextBlock", "Image", "TextBlock",
    ]
    image = body[2]
    assert image["url"] == "https://example.com/me.png"
    assert image["altText"] == "Ada Lovelace"
    assert image["size"] == "Medium"
    # style=Person would crop it to a circle, which is avatar behaviour.
    assert "style" not in image


def test_image_size_is_configurable(posted, monkeypatch):
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_URL", "https://example.com/me.png")
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_SIZE", "Large")
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    assert _card_body(posted)[-2]["size"] == "Large"


def test_pixel_size_goes_in_width_not_size(posted, monkeypatch):
    """`size` only accepts the named buckets; pixels belong in `width`."""
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_URL", "https://example.com/me.png")
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_SIZE", "120px")
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    image = _card_body(posted)[-2]
    assert image["width"] == "120px"
    assert "size" not in image


def test_image_omitted_when_url_blank(posted, monkeypatch):
    """An empty src would render as a broken image, so drop the element."""
    monkeypatch.delenv("NOTIFY_AUTHOR_IMAGE_URL", raising=False)
    send_teams_message("T", "body", webhook_url=WORKFLOWS_URL)

    assert all(b["type"] == "TextBlock" for b in _card_body(posted))


def test_message_card_puts_image_below_not_in_avatar_slot(posted, monkeypatch):
    monkeypatch.setenv("NOTIFY_AUTHOR_IMAGE_URL", "https://example.com/me.png")
    send_teams_message("T", "body", webhook_url=LEGACY_URL)

    section = posted[0]["payload"]["sections"][0]
    assert section["images"] == [{"image": "https://example.com/me.png"}]
    assert "activityImage" not in section


def test_image_omitted_from_message_card_when_url_blank(posted, monkeypatch):
    monkeypatch.delenv("NOTIFY_AUTHOR_IMAGE_URL", raising=False)
    send_teams_message("T", "body", webhook_url=LEGACY_URL)

    assert "images" not in posted[0]["payload"]["sections"][0]


# --- behaviour ------------------------------------------------------------
def test_no_webhook_configured_sends_nothing(posted, monkeypatch):
    monkeypatch.delenv("TEAMS_WEBHOOK_URL", raising=False)
    assert send_teams_message("T", "body") is False
    assert posted == []


def test_falls_back_to_environment_variable(posted, monkeypatch):
    monkeypatch.setenv("TEAMS_WEBHOOK_URL", LEGACY_URL)
    assert send_teams_message("T", "body") is True
    assert posted[0]["url"] == LEGACY_URL


def test_network_failure_is_swallowed(monkeypatch):
    """Alerting must never turn one failed task into two."""
    def _boom(url, json=None, timeout=None):
        raise requests.RequestException("503")

    monkeypatch.setattr(teams.requests, "post", _boom)
    assert send_teams_message("T", "body", webhook_url=LEGACY_URL) is False


def test_request_has_a_timeout(posted):
    # A hung webhook must not hang the task slot.
    send_teams_message("T", "body", webhook_url=LEGACY_URL)
    assert posted[0]["timeout"] == teams.TIMEOUT_SECONDS


# --- the Airflow callback -------------------------------------------------
def test_failure_callback_includes_task_context(posted, monkeypatch):
    monkeypatch.setenv("TEAMS_WEBHOOK_URL", LEGACY_URL)
    airflow_failure_callback(
        {
            "task_instance": SimpleNamespace(
                dag_id="chembl_molecule_similarity",
                task_id="check_s3_access",
                log_url="http://localhost:8080/log?x=1",
            ),
            "logical_date": datetime(2026, 7, 29, tzinfo=timezone.utc),
            "exception": ValueError("boom"),
        }
    )

    payload = posted[0]["payload"]
    assert "chembl_molecule_similarity.check_s3_access" in payload["title"]
    body = payload["sections"][0]["text"]
    for expected in ("check_s3_access", "boom", "http://localhost:8080/log?x=1"):
        assert expected in body


def test_failure_callback_survives_missing_context(posted, monkeypatch):
    """A malformed context must not raise inside Airflow's callback handling."""
    monkeypatch.setenv("TEAMS_WEBHOOK_URL", LEGACY_URL)
    airflow_failure_callback({})
    assert "unknown_dag.unknown_task" in posted[0]["payload"]["title"]
