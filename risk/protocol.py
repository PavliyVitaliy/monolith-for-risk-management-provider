"""Decode and validate incoming recommendation, ACK, and ERROR frames."""

import json
from uuid import UUID


class InvalidMessage(ValueError):
    pass


def parse_message(raw):
    """Return the message kind, ticket UUID, and validated kind-specific data."""
    if not isinstance(raw, str):
        raise InvalidMessage("Expected a text WebSocket frame.")
    try:
        message = json.loads(raw)
        kind = message["type"]
        ticket_id = UUID(message["ticket_id"])
        if kind == "RECOMMENDATION":
            value = message["recommendation"]
            if value not in ("ACCEPT", "DECLINE"):
                raise InvalidMessage("Unknown recommendation.")
            return kind, ticket_id, value
        if kind == "ACK":
            return kind, ticket_id, UUID(message["command_id"])
        if kind == "ERROR":
            command_id = UUID(message["command_id"])
            retryable = message["retryable"]
            if not isinstance(retryable, bool):
                raise InvalidMessage("Invalid retryable flag.")
            return kind, ticket_id, (command_id, retryable)
    except InvalidMessage:
        raise
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError) as exc:
        raise InvalidMessage("Invalid provider message fields.") from exc
    raise InvalidMessage("Unknown provider message type.")
