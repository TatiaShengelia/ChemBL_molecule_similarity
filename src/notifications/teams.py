"""Microsoft Teams failure notifications for Airflow.

The webhook URL is read from the ``TEAMS_WEBHOOK_URL`` environment variable
(set in your local ``.env`` -- never committed). If it is empty, notifications
are skipped so the pipeline still runs in dev without a webhook.

Two payload formats
-------------------
Teams accepts incoming webhooks in two mutually incompatible shapes, and
posting the wrong one fails *silently*: the endpoint returns 2xx and no message
ever appears in the channel.

* **Power Automate Workflows** -- URLs containing ``/workflows/`` and
  ``triggers/manual``. The current mechanism, and what Microsoft is migrating
  everyone to. Expects an Adaptive Card wrapped in ``attachments``.
* **Legacy O365 connector** -- ``outlook.office.com/webhook/...``. The
  deprecated mechanism. Expects a ``MessageCard``.

The format is chosen from the URL shape, so either kind of webhook works with
no extra configuration.
"""
from __future__ import annotations

import logging
import os
from typing import Any, Dict

import requests

log = logging.getLogger(__name__)

TIMEOUT_SECONDS = 10


def _author_name() -> str:
    return os.getenv("NOTIFY_AUTHOR_NAME", "").strip()


def _author_image_url() -> str:
    """Public https URL of the image shown on the card, or '' to omit it.

    Teams fetches this itself, so it must be reachable from the internet -- a
    local file path or a localhost URL will not render. When unset the image
    element is left out entirely rather than emitted with an empty src, which
    would show a broken-image placeholder in the channel.
    """
    return os.getenv("NOTIFY_AUTHOR_IMAGE_URL", "").strip()


def _author_image_size() -> str:
    """Adaptive Card image size: Auto / Stretch / Small / Medium / Large, or a
    pixel width such as ``120px``."""
    return os.getenv("NOTIFY_AUTHOR_IMAGE_SIZE", "").strip() or "Medium"


def _image_element(url: str, alt_text: str) -> Dict[str, Any]:
    """Image placed below the header.

    No ``style: Person`` here: that crops to a circle, which suits an avatar
    beside a title but mangles a normal picture shown on its own. A pixel value
    goes in ``width`` (``size`` only accepts the named buckets).
    """
    element: Dict[str, Any] = {"type": "Image", "url": url, "altText": alt_text}
    size = _author_image_size()
    if size.lower().endswith("px"):
        element["width"] = size
    else:
        element["size"] = size.capitalize()
    return element


def is_workflows_url(url: str) -> bool:
    """True for a Power Automate Workflows webhook, False for a legacy connector."""
    lowered = url.lower()
    return "/workflows/" in lowered and (
        "triggers/manual" in lowered or "%2ftriggers%2fmanual" in lowered
    )


def _header_blocks(title: str) -> list[Dict[str, Any]]:
    """Title, then the author line, then the image -- stacked, in that order.

    The name and the image are each omitted when unconfigured rather than
    emitted empty: a blank Image renders as a broken-image icon and a blank
    TextBlock as a stray gap.
    """
    name = _author_name()
    blocks: list[Dict[str, Any]] = [
        {
            "type": "TextBlock",
            "text": title,
            "weight": "Bolder",
            "size": "Medium",
            "wrap": True,
            "color": "Attention",
        }
    ]
    if name:
        blocks.append(
            {
                "type": "TextBlock",
                "text": name,
                "isSubtle": True,
                "spacing": "None",
                "size": "Small",
                "wrap": True,
            }
        )

    image_url = _author_image_url()
    if image_url:
        blocks.append(_image_element(image_url, name or "Pipeline owner"))

    return blocks


def _adaptive_card_payload(title: str, text: str) -> Dict[str, Any]:
    """Adaptive Card wrapped for the Workflows 'Post card' action."""
    return {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "contentUrl": None,
                "content": {
                    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                    "type": "AdaptiveCard",
                    "version": "1.4",
                    "body": [
                        *_header_blocks(title),
                        {
                            # Adaptive Cards need a blank line for a break; the
                            # callback formats with markdown's trailing-space form.
                            "type": "TextBlock",
                            "text": text.replace("  \n", "\n\n"),
                            "wrap": True,
                            "separator": True,
                        },
                    ],
                },
            }
        ],
    }


def _message_card_payload(title: str, text: str) -> Dict[str, Any]:
    """Legacy O365 connector MessageCard.

    The equivalent of the Adaptive Card header is a section's activity block:
    activityImage is the avatar, activitySubtitle the author line.
    """
    section: Dict[str, Any] = {"activityTitle": title, "text": text}
    name = _author_name()
    if name:
        section["activitySubtitle"] = name
    image_url = _author_image_url()
    if image_url:
        # `images` renders below the activity block; `activityImage` would put
        # it in the avatar slot beside the title.
        section["images"] = [{"image": image_url}]

    return {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": "D7263D",
        "summary": title,
        "title": title,
        "sections": [section],
    }


def send_teams_message(title: str, text: str, webhook_url: str | None = None) -> bool:
    """Post a failure card to Teams. Returns True on success, False otherwise."""
    url = webhook_url or os.getenv("TEAMS_WEBHOOK_URL", "")
    if not url:
        log.warning("TEAMS_WEBHOOK_URL not set; skipping Teams notification.")
        return False

    workflows = is_workflows_url(url)
    payload = (
        _adaptive_card_payload(title, text)
        if workflows
        else _message_card_payload(title, text)
    )
    kind = "Workflows adaptive card" if workflows else "legacy MessageCard"

    try:
        resp = requests.post(url, json=payload, timeout=TIMEOUT_SECONDS)
        resp.raise_for_status()
    except requests.RequestException as exc:  # pragma: no cover - network path
        log.error("Failed to send Teams notification (%s): %s", kind, exc)
        return False

    # Logged on success too: a silent success is indistinguishable from the
    # callback never running, which makes a misconfigured webhook very hard to
    # diagnose from the task log.
    log.info("Teams notification sent as %s (HTTP %s)", kind, resp.status_code)
    return True


def airflow_failure_callback(context: dict) -> None:
    """Airflow ``on_failure_callback`` -> Teams alert with task/run details."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    exec_date = context.get("logical_date") or context.get("execution_date")
    log_url = getattr(ti, "log_url", "")
    exc = context.get("exception")

    text = (
        f"**DAG:** {dag_id}  \n"
        f"**Task:** {task_id}  \n"
        f"**Run:** {exec_date}  \n"
        f"**Error:** {exc}  \n"
        f"[View log]({log_url})"
    )
    send_teams_message(title=f"Airflow task failed: {dag_id}.{task_id}", text=text)
