"""Exercise the bookmaker flow over real PostgreSQL and WebSocket connections."""

import asyncio
import json
import os
import socket
import sys
from contextlib import asynccontextmanager
from io import StringIO
from types import SimpleNamespace
from unittest.mock import patch

from asgiref.sync import sync_to_async
from django.core.management import call_command
from django.db import OperationalError, connection
from django.test import TransactionTestCase
from websockets.asyncio.server import serve

from provider_demo import DemoProvider, parse_command
from risk import store
from risk.models import OutgoingCommand, Ticket, Wallet, WalletEntry
from risk.store import create_ticket
from risk.worker import WorkerConfig, run_worker


async def eventually(predicate, *, timeout=5):
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(0.02)


async def delivered(ticket_id, kind):
    return await OutgoingCommand.objects.filter(
        ticket_id=ticket_id, kind=kind, status=OutgoingCommand.Status.DELIVERED
    ).aexists()


def websocket_url(server):
    return f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


@asynccontextmanager
async def worker_running(url):
    stop = asyncio.Event()
    config = WorkerConfig(url=url, health_port=0)
    worker = asyncio.create_task(run_worker(config, stop))
    try:
        yield
    finally:
        stop.set()
        await worker


async def start_worker_process(url, health_port=0):
    env = os.environ | {
        "POSTGRES_DB": connection.settings_dict["NAME"],
        "RISK_PROVIDER_URL": url,
        "RISK_HEALTH_HOST": "127.0.0.1",
        "RISK_HEALTH_PORT": str(health_port),
    }
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "manage.py",
        "risk_worker",
        env=env,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )


async def stop_process(process, *, crash=False):
    if process.returncode is None:
        if crash:
            process.kill()
        else:
            process.terminate()
    async with asyncio.timeout(10):
        return await process.wait()


async def http_response(port, path):
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
    except OSError:
        return None, b""
    try:
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        headers, _, body = (await reader.read()).partition(b"\r\n\r\n")
        return int(headers.split()[1]), body
    finally:
        writer.close()
        await writer.wait_closed()


async def http_status(port, path):
    status, _ = await http_response(port, path)
    return status


@sync_to_async
def change_ledger_constraint(*, install):
    with connection.cursor() as cursor:
        if install:
            cursor.execute(
                "ALTER TABLE risk_walletentry ADD CONSTRAINT force_test_rollback CHECK (amount_minor <> 10000)"
            )
        else:
            cursor.execute("ALTER TABLE risk_walletentry DROP CONSTRAINT force_test_rollback")


class WebSocketIntegrationTests(TransactionTestCase):
    def setUp(self):
        self.wallet = Wallet.objects.create(balance_minor=50_000)

    async def submit(self, selection="home", amount=10_000):
        output = StringIO()
        await sync_to_async(call_command)(
            "create_ticket", str(self.wallet.pk), amount, selection, stdout=output
        )
        return json.loads(output.getvalue())["ticket_id"]

    async def test_accepts_ticket_through_django_and_websocket(self):
        """Accept a submitted ticket, debit the wallet once, and deliver its confirmation."""
        provider = DemoProvider()
        async with serve(provider.handle, "127.0.0.1", 0) as server:
            ticket_id = await self.submit()
            async with worker_running(websocket_url(server)):
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))

        ticket = await Ticket.objects.aget(pk=ticket_id)
        await self.wallet.arefresh_from_db()
        self.assertEqual(ticket.status, Ticket.Status.ACCEPTED)
        self.assertEqual(self.wallet.balance_minor, 40_000)
        self.assertEqual(await WalletEntry.objects.filter(ticket=ticket).acount(), 1)
        self.assertEqual(provider.decisions[ticket_id], "CONFIRM_RECOMMENDATION")

    async def test_decoder_failure_does_not_interrupt_the_websocket_session(self):
        """Process a valid ticket in the same session after a simulated decoder failure."""
        provider = DemoProvider()
        connections = 0
        decoder_failures = 0

        async def handler(ws):
            nonlocal connections
            connections += 1
            await ws.send("simulated decoder error")
            await provider.handle(ws)

        def decode(raw):
            nonlocal decoder_failures
            if raw == "simulated decoder error":
                decoder_failures += 1
                raise RecursionError("decoder depth")
            return json.loads(raw)

        async with serve(handler, "127.0.0.1", 0) as server:
            ticket_id = await self.submit()
            with patch("risk.protocol.json", SimpleNamespace(loads=decode)):
                async with worker_running(websocket_url(server)):
                    await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))

        self.assertEqual(connections, 1)
        self.assertEqual(decoder_failures, 1)
        self.assertEqual(await WalletEntry.objects.acount(), 1)

    async def test_retryable_and_permanent_provider_errors(self):
        """Retry a temporary provider error with the same command and retain permanent failure."""
        provider = DemoProvider()
        retry_ticket = await self.submit()
        failed_ticket = await self.submit()
        retry_commands = []

        async def handler(ws):
            async for raw in ws:
                command = parse_command(raw)
                ticket_id = command["ticket_id"]
                receipt = {"ticket_id": ticket_id, "command_id": command["command_id"]}
                if command["type"] == OutgoingCommand.Kind.CONFIRM:
                    if ticket_id == failed_ticket:
                        await ws.send(json.dumps({**receipt, "type": "ERROR", "retryable": False}))
                        continue
                    retry_commands.append(command)
                    if len(retry_commands) == 1:
                        await ws.send(json.dumps({**receipt, "type": "ERROR", "retryable": True}))
                        continue

                provider.apply(command)
                await ws.send(json.dumps({**receipt, "type": "ACK"}))
                if command["type"] == OutgoingCommand.Kind.TICKET:
                    await provider.send_recommendation(ws, ticket_id)

        async with serve(handler, "127.0.0.1", 0) as server:
            async with worker_running(websocket_url(server)):
                await eventually(lambda: delivered(retry_ticket, OutgoingCommand.Kind.CONFIRM))

        failed = await OutgoingCommand.objects.aget(
            ticket_id=failed_ticket, kind=OutgoingCommand.Kind.CONFIRM
        )
        self.assertEqual(failed.status, OutgoingCommand.Status.FAILED)
        self.assertEqual(failed.attempt_count, 1)
        self.assertEqual(len(retry_commands), 2)
        self.assertEqual(retry_commands[0], retry_commands[1])
        self.assertEqual(await WalletEntry.objects.acount(), 2)

    async def test_rejection_and_insufficient_funds_do_not_create_entries(self):
        """Deliver declines for rejected or unaffordable stakes while preserving the balance."""
        provider = DemoProvider()
        async with serve(provider.handle, "127.0.0.1", 0) as server:
            rejected = await self.submit(selection="reject")
            too_expensive = await self.submit(amount=60_000)
            async with worker_running(websocket_url(server)):
                for ticket_id in (rejected, too_expensive):
                    await eventually(
                        lambda ticket_id=ticket_id: delivered(
                            ticket_id, OutgoingCommand.Kind.DECLINE
                        )
                    )

        self.assertEqual(await Ticket.objects.filter(status=Ticket.Status.DECLINED).acount(), 2)
        self.assertEqual(await WalletEntry.objects.acount(), 0)
        await self.wallet.arefresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 50_000)
        self.assertEqual(set(provider.decisions.values()), {"DECLINE_RECOMMENDATION"})

    async def test_two_tickets_cannot_spend_the_same_balance(self):
        """Accept only one of two stakes that require the same available funds."""
        provider = DemoProvider()
        async with serve(provider.handle, "127.0.0.1", 0) as server:
            await self.submit(amount=40_000)
            await self.submit(amount=40_000)

            async def both_decisions():
                return len(provider.decisions) == 2

            async with worker_running(websocket_url(server)):
                await eventually(both_decisions)

        self.assertEqual(await WalletEntry.objects.acount(), 1)
        await self.wallet.arefresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 10_000)
        self.assertEqual(
            set(provider.decisions.values()),
            {
                "CONFIRM_RECOMMENDATION",
                "DECLINE_RECOMMENDATION",
            },
        )

    async def test_real_postgres_wallet_rollback_sends_cancellation(self):
        """Roll back the debit and deliver a cancellation when PostgreSQL rejects the ledger entry."""
        provider = DemoProvider()
        await change_ledger_constraint(install=True)
        try:
            async with serve(provider.handle, "127.0.0.1", 0) as server:
                ticket_id = await self.submit()
                async with worker_running(websocket_url(server)):
                    await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CANCEL))
        finally:
            await change_ledger_constraint(install=False)

        await self.wallet.arefresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 50_000)
        self.assertEqual(await WalletEntry.objects.acount(), 0)
        self.assertIn(ticket_id, provider.cancelled)

    async def test_retries_compensation_after_temporary_database_failure(self):
        """Retain cancellation intent through a database outage and WebSocket reconnect."""
        provider = DemoProvider()
        actual_cancel = store.cancel_if_pending
        actual_schedule = store.schedule_outgoing
        cancellation_attempts = 0
        sender_failed = False

        def cancel_with_temporary_failure(ticket_id):
            nonlocal cancellation_attempts
            cancellation_attempts += 1
            if not sender_failed:
                provider.drop_recommendations = True
                raise OperationalError("temporary cancellation database failure")
            return actual_cancel(ticket_id)

        def schedule_with_temporary_failure(limit):
            nonlocal sender_failed
            if cancellation_attempts and not sender_failed:
                sender_failed = True
                raise OperationalError("temporary sender database failure")
            return actual_schedule(limit)

        await change_ledger_constraint(install=True)
        try:
            async with serve(provider.handle, "127.0.0.1", 0) as server:
                ticket_id = await self.submit()
                with (
                    patch("risk.store.cancel_if_pending", cancel_with_temporary_failure),
                    patch("risk.store.schedule_outgoing", schedule_with_temporary_failure),
                ):
                    async with worker_running(websocket_url(server)):
                        await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CANCEL))
        finally:
            await change_ledger_constraint(install=False)

        self.assertTrue(sender_failed)
        self.assertGreaterEqual(cancellation_attempts, 2)
        self.assertEqual(await WalletEntry.objects.acount(), 0)
        self.assertIn(ticket_id, provider.cancelled)

    async def test_late_recommendation_is_ignored(self):
        """Preserve the cancelled state and wallet balance when a recommendation arrives late."""
        provider = DemoProvider(drop_recommendations=True)
        send_late = asyncio.Event()
        late_sent = asyncio.Event()

        async def handler(socket):
            async def late_recommendation():
                await send_late.wait()
                await socket.send(
                    json.dumps(
                        {
                            "type": "RECOMMENDATION",
                            "ticket_id": ticket_id,
                            "recommendation": "ACCEPT",
                        }
                    )
                )
                late_sent.set()

            task = asyncio.create_task(late_recommendation())
            try:
                await provider.handle(socket)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        ticket_id = str(
            await sync_to_async(create_ticket)(self.wallet.pk, 10_000, "home", timeout=0.25)
        )
        async with serve(handler, "127.0.0.1", 0) as server:
            async with worker_running(websocket_url(server)):
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CANCEL))
                send_late.set()
                await asyncio.wait_for(late_sent.wait(), timeout=3)
                # A later decision on the same connection proves the receiver passed the late frame.
                provider.drop_recommendations = False
                next_ticket = await self.submit(selection="reject")
                await eventually(lambda: delivered(next_ticket, OutgoingCommand.Kind.DECLINE))

        self.assertEqual((await Ticket.objects.aget(pk=ticket_id)).status, Ticket.Status.CANCELLED)
        self.assertEqual(await WalletEntry.objects.acount(), 0)
        self.assertIn(ticket_id, provider.cancelled)

    async def test_restarts_between_local_commit_and_first_confirmation_send(self):
        """Deliver a committed confirmation after restart even if its first send never began."""
        provider = DemoProvider()
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        actual_apply = store.apply_recommendation

        def stop_after_commit(ticket_id, recommendation):
            result = actual_apply(ticket_id, recommendation)
            loop.call_soon_threadsafe(stop.set)
            return result

        async with serve(provider.handle, "127.0.0.1", 0) as server:
            ticket_id = await self.submit()
            url = websocket_url(server)
            with patch("risk.store.apply_recommendation", stop_after_commit):
                async with asyncio.timeout(5):
                    await run_worker(WorkerConfig(url=url, health_port=0), stop)

            command = await OutgoingCommand.objects.aget(
                ticket_id=ticket_id,
                kind=OutgoingCommand.Kind.CONFIRM,
            )
            self.assertEqual(command.status, OutgoingCommand.Status.PENDING)
            self.assertEqual(command.attempt_count, 0)
            self.assertEqual(await WalletEntry.objects.acount(), 1)
            self.assertNotIn(ticket_id, provider.decisions)
            process = await start_worker_process(url)
            try:
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))
            finally:
                self.assertEqual(await stop_process(process), 0)

        self.assertEqual(await WalletEntry.objects.acount(), 1)
        self.assertEqual(provider.decisions[ticket_id], "CONFIRM_RECOMMENDATION")

    async def test_lost_ack_recovers_after_a_new_process_starts(self):
        """Replay the same confirmation after restart and preserve a single wallet debit."""
        provider = DemoProvider(drop_ack_once_for={"CONFIRM_RECOMMENDATION"})
        async with serve(provider.handle, "127.0.0.1", 0) as server:
            url = websocket_url(server)
            ticket_id = await self.submit()
            first_process = await start_worker_process(url)

            async def applied_by_provider():
                return ticket_id in provider.decisions

            try:
                await eventually(applied_by_provider)
                self.assertFalse(await delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))
            finally:
                await stop_process(first_process, crash=True)

            second_process = await start_worker_process(url)
            try:
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))
            finally:
                self.assertEqual(await stop_process(second_process), 0)

        confirmations = [
            command for command in provider.received if command["type"] == "CONFIRM_RECOMMENDATION"
        ]
        self.assertEqual(len(confirmations), 2)
        self.assertEqual(confirmations[0], confirmations[1])
        self.assertEqual(await WalletEntry.objects.acount(), 1)

    async def test_sigterm_with_unacknowledged_final_command(self):
        """Recover an unacknowledged final command after a graceful SIGTERM shutdown."""
        provider = DemoProvider()
        final_command_received = asyncio.Event()
        session_count = 0

        async def handler(socket):
            nonlocal session_count
            session_count += 1
            if session_count > 1:
                await provider.handle(socket)
                return

            async for raw in socket:
                command = parse_command(raw)
                provider.apply(command)
                if command["type"] == OutgoingCommand.Kind.CONFIRM:
                    final_command_received.set()
                    await socket.wait_closed()
                    return
                await socket.send(
                    json.dumps(
                        {
                            "type": "ACK",
                            "ticket_id": command["ticket_id"],
                            "command_id": command["command_id"],
                        }
                    )
                )
                await provider.send_recommendation(socket, command["ticket_id"])

        async with serve(handler, "127.0.0.1", 0) as server:
            ticket_id = await self.submit()
            url = websocket_url(server)
            process = await start_worker_process(url)
            try:
                await asyncio.wait_for(final_command_received.wait(), timeout=5)
                self.assertFalse(await delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))
            finally:
                self.assertEqual(await stop_process(process), 0)

            process = await start_worker_process(url)
            try:
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CONFIRM))
            finally:
                self.assertEqual(await stop_process(process), 0)

        self.assertEqual(await WalletEntry.objects.acount(), 1)
        self.assertEqual(session_count, 2)

    async def test_outage_and_sigterm_through_health_http_endpoints(self):
        """Expose health changes during provider loss and deliver an expired ticket cancellation."""
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            health_port = reserved.getsockname()[1]

        provider = DemoProvider()
        server = await serve(provider.handle, "127.0.0.1", 0)
        url = websocket_url(server)
        provider_port = server.sockets[0].getsockname()[1]
        process = await start_worker_process(url, health_port)

        async def ready():
            return await http_status(health_port, "/health/ready") == 200

        async def unready():
            return await http_status(health_port, "/health/ready") == 503

        try:
            await eventually(ready)
            self.assertEqual(await http_status(health_port, "/health/startup"), 200)
            self.assertEqual(await http_status(health_port, "/unknown"), 404)
            status, metrics = await http_response(health_port, "/metrics")
            self.assertEqual(status, 200)
            self.assertIn(b"risk_provider_connected 1.0", metrics)
            server.close()
            await server.wait_closed()
            await eventually(unready)
            self.assertEqual(await http_status(health_port, "/health/live"), 200)
            status, metrics = await http_response(health_port, "/metrics")
            self.assertEqual(status, 200)
            self.assertIn(b"risk_provider_connected 0.0", metrics)

            ticket_id = await sync_to_async(create_ticket)(
                self.wallet.pk, 10_000, "home", timeout=0.1
            )

            async def cancelled_locally():
                return await Ticket.objects.filter(
                    pk=ticket_id, status=Ticket.Status.CANCELLED
                ).aexists()

            await eventually(cancelled_locally)
            async with serve(provider.handle, "127.0.0.1", provider_port):
                await eventually(ready)
                await eventually(lambda: delivered(ticket_id, OutgoingCommand.Kind.CANCEL))
            self.assertIn(str(ticket_id), provider.cancelled)
            self.assertEqual(await WalletEntry.objects.acount(), 0)
        finally:
            server.close()
            await server.wait_closed()
            self.assertEqual(await stop_process(process), 0)
