"""Verify the WebSocket emulator contract for replay, ACKs, cancellation, and validation.

These tests exercise the emulator directly and run without the Django ORM.
"""

import asyncio
import json
import os
import signal
import socket
import sys
import unittest
from http import HTTPStatus
from unittest.mock import AsyncMock
from uuid import uuid4

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosedError, InvalidStatus

from provider_demo import CANCEL, CONFIRM, DECLINE, TICKET, DemoProvider, parse_command


def command(command_type, ticket_id, **fields):
    return {
        "type": command_type,
        "command_id": str(uuid4()),
        "ticket_id": ticket_id,
        **fields,
    }


async def receive(connection):
    return json.loads(await asyncio.wait_for(connection.recv(), timeout=2))


def provider_server(provider):
    return serve(provider.handle, "127.0.0.1", 0, process_request=provider.authorize)


def server_url(server):
    return f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


def reply_for(kind, message, **fields):
    return {
        "type": kind,
        "command_id": message["command_id"],
        "ticket_id": message["ticket_id"],
        **fields,
    }


class ProviderDemoTest(unittest.IsolatedAsyncioTestCase):
    async def test_cli_runs_provider_with_configured_authentication_and_stops_cleanly(self):
        """Start the emulator as a process, authenticate over WebSocket, and stop it cleanly."""
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
        token = "local-test-token"
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "provider_demo",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            env=os.environ | {"PROVIDER_TOKEN": token},
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(5):
                line = await process.stderr.readline()
                while line and b"Demo provider listening" not in line:
                    line = await process.stderr.readline()
                self.assertIn(b"Demo provider listening", line)
                async with connect(
                    f"ws://127.0.0.1:{port}",
                    additional_headers={"Authorization": f"Bearer {token}"},
                ) as ws:
                    cancellation = command(CANCEL, str(uuid4()))
                    await ws.send(json.dumps(cancellation))
                    self.assertEqual(await receive(ws), reply_for("ACK", cancellation))
                process.send_signal(signal.SIGINT)
                self.assertEqual(await process.wait(), 0)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()

    async def test_authorization_requires_a_single_valid_bearer_header(self):
        """Handle commands only after the handshake presents one valid Bearer credential."""
        provider = DemoProvider(token="test-token")
        cancellation = command(CANCEL, str(uuid4()))
        async with provider_server(provider) as server:
            url = server_url(server)
            for name, headers in (
                ("missing", []),
                ("wrong", [("Authorization", "Bearer other-token")]),
                ("duplicate", [("Authorization", "Bearer test-token")] * 2),
            ):
                with self.subTest(name=name):
                    with self.assertRaises(InvalidStatus) as rejected:
                        async with connect(url, additional_headers=headers):
                            self.fail("An unauthorized WebSocket was established")
                    self.assertEqual(
                        rejected.exception.response.status_code, HTTPStatus.UNAUTHORIZED
                    )

            async with connect(
                url, additional_headers={"Authorization": "Bearer test-token"}
            ) as ws:
                await ws.send(json.dumps(cancellation))
                self.assertEqual(await receive(ws), reply_for("ACK", cancellation))
        self.assertEqual(provider.received, [cancellation])

    async def test_confirmation_is_applied_once_when_first_ack_is_lost(self):
        """Replay the ACK for an applied confirmation after reconnecting with the same command."""
        provider = DemoProvider(drop_ack_once_for={CONFIRM})
        ticket_id = str(uuid4())
        ticket = command(TICKET, ticket_id, amount_minor=100, selection="home")
        confirm = command(CONFIRM, ticket_id)

        async with provider_server(provider) as server:
            url = server_url(server)
            async with connect(url) as connection:
                await connection.send(json.dumps(ticket))
                self.assertEqual((await receive(connection))["command_id"], ticket["command_id"])
                self.assertEqual((await receive(connection))["recommendation"], "ACCEPT")
                await connection.send(json.dumps(confirm))
                with self.assertRaises(ConnectionClosedError):
                    await receive(connection)
                self.assertEqual(provider.decisions[ticket_id], CONFIRM)

            async with connect(url) as connection:
                await connection.send(json.dumps(confirm))
                self.assertEqual(
                    await receive(connection),
                    reply_for("ACK", confirm),
                )

        self.assertEqual(provider.received, [ticket, confirm, confirm])
        self.assertEqual(provider.applied, {item["command_id"]: item for item in (ticket, confirm)})

    async def test_cancellation_of_unknown_ticket_suppresses_late_recommendation(self):
        """Keep a cancellation in effect when the original ticket arrives late."""
        provider = DemoProvider()
        ticket_id = str(uuid4())
        cancel = command(CANCEL, ticket_id)
        ticket = command(TICKET, ticket_id, amount_minor=100, selection="home")

        async with provider_server(provider) as server:
            url = server_url(server)
            async with connect(url) as connection:
                for message in (cancel, ticket):
                    await connection.send(json.dumps(message))
                    self.assertEqual(
                        (await receive(connection))["command_id"], message["command_id"]
                    )
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(connection.recv(), timeout=0.1)

        self.assertIn(ticket_id, provider.cancelled)
        self.assertNotIn(ticket_id, provider.recommendations)

    async def test_replay_with_changed_payload_is_rejected_without_overwriting_ticket(self):
        """Reject a reused command ID with a changed payload and preserve the original ticket."""
        provider = DemoProvider()
        ticket_id = str(uuid4())
        ticket = command(TICKET, ticket_id, amount_minor=100, selection="home")
        conflicting_replay = ticket | {"selection": "reject"}
        confirm = command(CONFIRM, ticket_id)

        async with provider_server(provider) as server, connect(server_url(server)) as ws:
            await ws.send(json.dumps(ticket))
            self.assertEqual(await receive(ws), reply_for("ACK", ticket))
            self.assertEqual((await receive(ws))["recommendation"], "ACCEPT")
            await ws.send(json.dumps(conflicting_replay))
            self.assertEqual(await receive(ws), reply_for("ERROR", ticket, retryable=False))
            await ws.send(json.dumps(confirm))
            self.assertEqual(await receive(ws), reply_for("ACK", confirm))

        self.assertEqual(provider.applied[ticket["command_id"]], ticket)
        self.assertEqual(provider.recommendations, {ticket_id: "ACCEPT"})
        self.assertEqual(provider.decisions, {ticket_id: CONFIRM})

    async def test_unknown_and_conflicting_decisions_do_not_change_provider_state(self):
        """Preserve the provider state when a decision names an unknown ticket or conflicts."""
        provider = DemoProvider()
        unknown = command(DECLINE, str(uuid4()))
        rejected = command(TICKET, str(uuid4()), amount_minor=100, selection="reject")
        wrong_confirmation = command(CONFIRM, rejected["ticket_id"])
        accepted = command(TICKET, str(uuid4()), amount_minor=100, selection="home")
        confirm = command(CONFIRM, accepted["ticket_id"])
        wrong_decline = command(DECLINE, accepted["ticket_id"])

        async with provider_server(provider) as server, connect(server_url(server)) as ws:
            await ws.send(json.dumps(unknown))
            self.assertEqual(await receive(ws), reply_for("ERROR", unknown, retryable=False))

            await ws.send(json.dumps(rejected))
            self.assertEqual(await receive(ws), reply_for("ACK", rejected))
            self.assertEqual((await receive(ws))["recommendation"], "DECLINE")
            await ws.send(json.dumps(wrong_confirmation))
            self.assertEqual(
                await receive(ws), reply_for("ERROR", wrong_confirmation, retryable=False)
            )

            await ws.send(json.dumps(accepted))
            self.assertEqual(await receive(ws), reply_for("ACK", accepted))
            self.assertEqual((await receive(ws))["recommendation"], "ACCEPT")
            await ws.send(json.dumps(confirm))
            self.assertEqual(await receive(ws), reply_for("ACK", confirm))
            await ws.send(json.dumps(wrong_decline))
            self.assertEqual(await receive(ws), reply_for("ERROR", wrong_decline, retryable=False))

        self.assertEqual(provider.decisions, {accepted["ticket_id"]: CONFIRM})
        self.assertEqual(
            provider.applied, {item["command_id"]: item for item in (rejected, accepted, confirm)}
        )

    async def test_ticket_replay_after_reconnect_recovers_recommendation(self):
        """Recover the recommendation by replaying the original ticket on a new socket."""
        provider = DemoProvider(recommendation_delay=0.01)
        ticket_id = str(uuid4())
        ticket = command(TICKET, ticket_id, amount_minor=100, selection="home")
        recommendation = {
            "type": "RECOMMENDATION",
            "ticket_id": ticket_id,
            "recommendation": "ACCEPT",
        }

        async with provider_server(provider) as server:
            url = server_url(server)
            async with connect(url) as first:
                await first.send(json.dumps(ticket))
                self.assertEqual(await receive(first), reply_for("ACK", ticket))
                await first.close(code=1011)
            async with connect(url) as second:
                await second.send(json.dumps(ticket))
                self.assertEqual(await receive(second), reply_for("ACK", ticket))
                self.assertEqual(await receive(second), recommendation)

        self.assertEqual(provider.applied, {ticket["command_id"]: ticket})
        self.assertEqual(provider.received, [ticket, ticket])

    async def test_recommendation_task_tolerates_socket_closing_before_send(self):
        """Retain the recommendation if the socket closes while the emulator sends it."""
        provider = DemoProvider()
        ticket = command(TICKET, str(uuid4()), amount_minor=100, selection="home")
        provider.apply(ticket)
        socket = AsyncMock()
        socket.send.side_effect = ConnectionClosedError(None, None)

        await provider.send_recommendation(socket, ticket["ticket_id"])

        socket.send.assert_awaited_once()
        self.assertEqual(provider.recommendations[ticket["ticket_id"]], "ACCEPT")

    async def test_invalid_frame_closes_connection_without_applying_command(self):
        """Close the session after a malformed frame and preserve the command state."""
        provider = DemoProvider()
        async with provider_server(provider) as server:
            url = server_url(server)
            for frame in (b"{}", "{invalid"):
                with self.subTest(frame=frame):
                    async with connect(url) as ws:
                        await ws.send(frame)
                        with self.assertRaises(ConnectionClosedError) as closed:
                            await receive(ws)
                        self.assertIsNotNone(closed.exception.rcvd)
                        self.assertEqual(closed.exception.rcvd.code, 1008)
        self.assertEqual(provider.received, [])
        self.assertEqual(provider.applied, {})


class ParseCommandTest(unittest.TestCase):
    def test_decodes_all_command_types_and_positive_amount_boundaries(self):
        """Accept all command kinds and the supported minimum and maximum ticket amounts."""
        ticket_id = str(uuid4())
        samples = [command(kind, ticket_id) for kind in (CONFIRM, DECLINE, CANCEL)]
        samples.extend(
            command(TICKET, ticket_id, amount_minor=amount, selection="home")
            for amount in (1, 2**63 - 1)
        )
        for sample in samples:
            with self.subTest(sample=sample):
                self.assertEqual(parse_command(json.dumps(sample)), sample)

    def test_rejects_non_object_or_unknown_command_type(self):
        """Accept only JSON objects with a supported command kind."""
        for raw in ("null", "[]", "123", "{}", '{"type":null}', '{"type":"UNKNOWN"}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                parse_command(raw)

    def test_requires_canonical_uuids_for_both_identifiers(self):
        """Validate the canonical UUID form of each ticket and command ID."""
        canonical = "550e8400-e29b-41d4-a716-446655440000"
        sample = command(CONFIRM, canonical)
        for field in ("ticket_id", "command_id"):
            for invalid in (None, 42, "not-a-uuid", canonical.upper(), canonical.replace("-", "")):
                with self.subTest(field=field, value=invalid), self.assertRaises(ValueError):
                    parse_command(json.dumps(sample | {field: invalid}))

    def test_requires_a_positive_integer_amount_and_non_empty_selection(self):
        """Require positive integer stakes and nonblank outcomes for ticket commands."""
        sample = command(TICKET, str(uuid4()), amount_minor=100, selection="home")
        for field, invalid_values in (
            ("amount_minor", (None, True, 0, -1, "100", 100.5)),
            ("selection", (None, 1, "", "   ")),
        ):
            for invalid in invalid_values:
                with self.subTest(field=field, value=invalid), self.assertRaises(ValueError):
                    parse_command(json.dumps(sample | {field: invalid}))
