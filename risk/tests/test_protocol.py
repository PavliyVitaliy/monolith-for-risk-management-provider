"""Verify decoding and validation of messages received from the provider."""

import json
from unittest.mock import patch
from uuid import uuid4

from django.test import SimpleTestCase

from risk.protocol import InvalidMessage, parse_message


class MessageTests(SimpleTestCase):
    def setUp(self):
        self.ticket_id = uuid4()
        self.command_id = uuid4()

    def frame(self, kind, **fields):
        return json.dumps({"type": kind, "ticket_id": str(self.ticket_id), **fields})

    def test_decodes_all_provider_message_types(self):
        """Parse recommendations, ACKs, and both kinds of errors with their correlation IDs."""
        cases = [
            (self.frame("RECOMMENDATION", recommendation="ACCEPT"), ("RECOMMENDATION", "ACCEPT")),
            (self.frame("RECOMMENDATION", recommendation="DECLINE"), ("RECOMMENDATION", "DECLINE")),
            (
                self.frame("ACK", command_id=str(self.command_id)),
                ("ACK", self.command_id),
            ),
            (
                self.frame("ERROR", command_id=str(self.command_id), retryable=True),
                ("ERROR", (self.command_id, True)),
            ),
            (
                self.frame("ERROR", command_id=str(self.command_id), retryable=False),
                ("ERROR", (self.command_id, False)),
            ),
        ]
        for frame, (kind, data) in cases:
            with self.subTest(kind=kind, data=data):
                self.assertEqual(parse_message(frame), (kind, self.ticket_id, data))

    def test_rejects_malformed_frames(self):
        """Classify invalid provider payloads as recoverable input errors."""
        frames = [
            b"binary frame",
            "{",
            "null",
            "[]",
            "{}",
            self.frame("RECOMMENDATION", ticket_id="invalid", recommendation="ACCEPT"),
            self.frame("RECOMMENDATION", recommendation="UNKNOWN"),
            self.frame("ACK"),
            self.frame("ACK", command_id=123),
            self.frame("ERROR", command_id=str(self.command_id), retryable=1),
            self.frame("UNKNOWN"),
        ]
        for frame in frames:
            with self.subTest(frame=frame):
                with self.assertRaises(InvalidMessage):
                    parse_message(frame)

    def test_wraps_decoder_recursion_failure_as_an_invalid_message(self):
        """Normalize decoder recursion failures to the same error used for invalid frames."""
        with patch("risk.protocol.json.loads", side_effect=RecursionError("decoder depth")):
            with self.assertRaises(InvalidMessage):
                parse_message("provider frame")
