"""Verify secure credentials handling and scoped WebSocket redirects."""

import asyncio
from http import HTTPStatus
from unittest.mock import AsyncMock, Mock, patch

from django.core.management import CommandError, call_command
from django.test import SimpleTestCase
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus, SecurityError
from websockets.http11 import Response

from risk.worker import ProviderConnection, WorkerConfig


class ProviderConfigurationTests(SimpleTestCase):
    def test_cli_rejects_bearer_on_cleartext_before_connecting(self):
        """Reject cleartext Bearer configuration before any network connection is attempted."""
        environment = {
            "RISK_PROVIDER_URL": "ws://localhost:8765",
            "RISK_PROVIDER_TOKEN": "test-token",
        }
        with (
            patch.dict("os.environ", environment),
            patch("risk.worker.ProviderConnection") as connect,
        ):
            with self.assertRaisesMessage(CommandError, "RISK_PROVIDER_TOKEN requires wss://"):
                call_command("risk_worker")
            connect.assert_not_called()

    def test_direct_configuration_rejects_insecure_token(self):
        """Require WSS for Bearer credentials and hide the token from configuration repr."""
        with self.assertRaisesMessage(ValueError, "RISK_PROVIDER_TOKEN requires wss://"):
            WorkerConfig(url="ws://localhost:8765", token="test-token")
        secure_config = WorkerConfig(url="wss://risk.example", token="test-token")
        self.assertEqual(secure_config.token, "test-token")
        self.assertNotIn("test-token", repr(secure_config))
        self.assertEqual(WorkerConfig(url="ws://localhost:8765").token, "")

    def test_rejects_invalid_endpoints_and_limits(self):
        """Reject unsupported endpoints and unusable worker limits during configuration."""
        cases = [
            {"url": "https://risk.example"},
            {"url": "wss://"},
            {"url": "wss://user:pass@risk.example"},
            {"url": "wss://risk.example:invalid"},
            {"url": "wss://risk.example#fragment"},
            {"url": "wss://risk.example", "max_in_flight": 0},
            {"url": "wss://risk.example", "shutdown_grace": float("inf")},
            {"url": "wss://risk.example", "shutdown_grace": 0},
        ]
        for fields in cases:
            with self.subTest(fields=fields):
                with self.assertRaises(ValueError):
                    WorkerConfig(**fields)


class ProviderRedirectTests(SimpleTestCase):
    def setUp(self):
        self.connector = ProviderConnection("wss://risk.example/source")

    def redirect(self, location):
        response = Response(
            HTTPStatus.TEMPORARY_REDIRECT, "Redirect", Headers({"Location": location})
        )
        return self.connector.process_redirect(InvalidStatus(response))

    def test_same_origin_redirect_preserves_default_port(self):
        """Treat an implicit HTTPS port and explicit port 443 as equivalent on WSS."""
        self.assertEqual(self.redirect("/new-path"), "wss://risk.example/new-path")
        self.assertEqual(
            self.redirect("wss://RISK.example:443/new-path"), "wss://RISK.example:443/new-path"
        )

    def test_rejects_other_origins_and_credential_bearing_redirects(self):
        """Reject redirects that change origin or supply credentials in the target URL."""
        locations = [
            "wss://other.example/new-path",
            "wss://risk.example:8443/new-path",
            "ws://risk.example/new-path",
            "wss://user:pass@risk.example/new-path",
        ]
        for location in locations:
            with self.subTest(location=location):
                self.assertIsInstance(self.redirect(location), SecurityError)

    def test_rejects_invalid_and_ambiguous_redirect_locations(self):
        """Reject malformed and duplicate Location headers during the handshake."""
        self.assertIsInstance(self.redirect("wss://risk.example:invalid/path"), SecurityError)
        headers = Headers([("Location", "/first"), ("Location", "/second")])
        response = Response(HTTPStatus.TEMPORARY_REDIRECT, "Redirect", headers)
        self.assertIsInstance(
            self.connector.process_redirect(InvalidStatus(response)), SecurityError
        )

    def test_returns_non_redirect_failure_to_caller(self):
        """Preserve a handshake rejection for the caller to handle."""
        failure = InvalidStatus(Response(HTTPStatus.UNAUTHORIZED, "Unauthorized", Headers()))
        self.assertIs(self.connector.process_redirect(failure), failure)

    async def test_untrusted_redirect_stops_before_a_second_handshake(self):
        """Prevent a second handshake from forwarding authorization to an untrusted target."""
        authorization = {"Authorization": "Bearer synthetic-test-token"}
        connector = ProviderConnection("wss://risk.example", additional_headers=authorization)
        response = Response(
            HTTPStatus.TEMPORARY_REDIRECT,
            "Redirect",
            Headers({"Location": "wss://other.example/path"}),
        )
        handshake = AsyncMock(side_effect=InvalidStatus(response))
        connection = Mock(handshake=handshake)
        with patch.object(
            connector, "create_connection", AsyncMock(return_value=connection)
        ) as dial:
            with self.assertRaises(SecurityError):
                await connector
            dial.assert_awaited_once()
            handshake.assert_awaited_once()
            self.assertEqual(handshake.await_args.args[0], authorization)

    async def test_real_connection_accepts_relative_redirect(self):
        """Complete a real WebSocket handshake after an allowed relative redirect."""
        paths = []

        def route(connection, request):
            paths.append(request.path)
            if request.path == "/old":
                response = connection.respond(HTTPStatus.TEMPORARY_REDIRECT, "")
                response.headers["Location"] = "/new"
                return response
            return None

        async def handler(connection):
            await connection.send("connected")

        async with serve(handler, "127.0.0.1", 0, process_request=route) as server:
            port = server.sockets[0].getsockname()[1]
            async with ProviderConnection(f"ws://127.0.0.1:{port}/old") as connection:
                self.assertEqual(await asyncio.wait_for(connection.recv(), timeout=2), "connected")
        self.assertEqual(paths, ["/old", "/new"])
