"""Run the asynchronous WebSocket worker around synchronous Django transactions."""

import asyncio
import json
import logging
import math
import os
import random
from dataclasses import dataclass, field
from time import monotonic

from asgiref.sync import sync_to_async
from django.db import DatabaseError, connections
from websockets.asyncio.client import connect
from websockets.datastructures import MultipleValuesError
from websockets.exceptions import InvalidURI, SecurityError, WebSocketException
from websockets.uri import parse_uri

from risk import health as telemetry
from risk import store
from risk.protocol import InvalidMessage, parse_message

logger = logging.getLogger(__name__)
# Pause between outbox polls when the provider connection is open.
OUTBOX_POLL_SECONDS = 0.1
# Per-frame WebSocket send timeout.
SEND_TIMEOUT_SECONDS = 2
# A connection must last this long before it resets the reconnect delay.
STABLE_SESSION_SECONDS = 10
# Pause between expiry and cancellation checks.
MAINTENANCE_POLL_SECONDS = 0.25
# Minimum interval between outbox metrics snapshots.
METRICS_REFRESH_SECONDS = 1
# Base reconnect delay after the first failure or a stable session.
INITIAL_RECONNECT_SECONDS = 0.25
# Maximum base reconnect delay before jitter.
MAX_RECONNECT_SECONDS = 5


class ProviderConnection(connect):
    def process_redirect(self, exc):
        try:
            target = super().process_redirect(exc)
        except (InvalidURI, MultipleValuesError, ValueError):
            return SecurityError("Invalid provider redirect.")
        if not isinstance(target, str):
            return target

        current = parse_uri(self.uri)
        destination = parse_uri(target)
        # The client reuses handshake headers when following a redirect.
        if destination.username is not None or (
            destination.secure,
            destination.host,
            destination.port,
        ) != (current.secure, current.host, current.port):
            return SecurityError("Provider redirect must stay on the configured origin.")
        return target


@dataclass(frozen=True)
class WorkerConfig:
    url: str
    token: str = field(default="", repr=False)
    max_in_flight: int = 64
    health_host: str = "127.0.0.1"
    health_port: int = 8080
    shutdown_grace: float = 5

    def __post_init__(self):
        try:
            endpoint = parse_uri(self.url)
        except (InvalidURI, ValueError):
            raise ValueError("RISK_PROVIDER_URL must be a valid WebSocket URL.") from None
        if endpoint.username is not None:
            raise ValueError("RISK_PROVIDER_URL must not contain credentials.")
        if self.token and not endpoint.secure:
            raise ValueError("RISK_PROVIDER_TOKEN requires wss://.")
        if self.max_in_flight < 1:
            raise ValueError("RISK_MAX_IN_FLIGHT must be positive.")
        if not math.isfinite(self.shutdown_grace) or self.shutdown_grace <= 0:
            raise ValueError("RISK_SHUTDOWN_GRACE must be positive and finite.")

    @classmethod
    def from_env(cls):
        return cls(
            url=os.getenv("RISK_PROVIDER_URL", "ws://127.0.0.1:8765"),
            token=os.getenv("RISK_PROVIDER_TOKEN", ""),
            max_in_flight=int(os.getenv("RISK_MAX_IN_FLIGHT", "64")),
            health_host=os.getenv("RISK_HEALTH_HOST", "127.0.0.1"),
            health_port=int(os.getenv("RISK_HEALTH_PORT", "8080")),
            shutdown_grace=float(os.getenv("RISK_SHUTDOWN_GRACE", "5")),
        )


@sync_to_async
def database_call(operation, *args):
    try:
        return operation(*args)
    except DatabaseError:
        # A disconnected session may have lost the COMMIT response. Reconnect before recovery.
        connections.close_all()
        raise


async def sleep_or_stop(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def heartbeat(stop, health):
    while not stop.is_set():
        health.last_heartbeat = monotonic()
        await sleep_or_stop(stop, MAINTENANCE_POLL_SECONDS)


def record_outcome(ticket_id, outcome):
    if outcome is not None:
        status, elapsed = outcome
        telemetry.outcomes.labels(status).inc()
        telemetry.recommendation_latency.observe(elapsed)
        logger.info("ticket_resolved ticket_id=%s status=%s", ticket_id, status)


async def maintain_outbox(stop, health, pending_cancellations):
    next_snapshot = 0
    while not stop.is_set():
        try:
            for ticket_id in tuple(pending_cancellations):
                outcome = await database_call(store.cancel_if_pending, ticket_id)
                pending_cancellations.remove(ticket_id)
                record_outcome(ticket_id, outcome)

            expired = await database_call(store.expire_tickets)
            for ticket_id in expired:
                telemetry.outcomes.labels("cancelled").inc()
                logger.info("ticket_deadline_expired ticket_id=%s", ticket_id)

            if monotonic() >= next_snapshot:
                count, age, failed = await database_call(store.outbox_snapshot)
                telemetry.pending_commands.set(count)
                telemetry.oldest_command_age.set(age)
                telemetry.failed_commands.set(failed)
                next_snapshot = monotonic() + METRICS_REFRESH_SECONDS
            health.last_database_check = monotonic()
        except DatabaseError:
            health.last_database_check = None
            logger.warning("database_unavailable operation=maintenance")

        await sleep_or_stop(stop, MAINTENANCE_POLL_SECONDS)


async def receive(socket, recommendations):
    async for raw in socket:
        try:
            kind, ticket_id, value = parse_message(raw)
        except InvalidMessage as exc:
            logger.warning("invalid_provider_message reason=%s", exc)
            continue

        if kind == "ACK":
            if await database_call(store.acknowledge, ticket_id, value):
                logger.info("command_delivered ticket_id=%s command_id=%s", ticket_id, value)
            continue
        if kind == "ERROR":
            command_id, retryable = value
            if not retryable:
                await database_call(store.mark_failed, ticket_id, command_id)
                logger.error("command_failed ticket_id=%s command_id=%s", ticket_id, command_id)
            else:
                logger.warning(
                    "provider_retryable_error ticket_id=%s command_id=%s", ticket_id, command_id
                )
            continue

        await recommendations.put((ticket_id, value))


async def process_recommendations(recommendations, stop, pending_cancellations):
    while not stop.is_set():
        try:
            async with asyncio.timeout(MAINTENANCE_POLL_SECONDS):
                ticket_id, value = await recommendations.get()
        except TimeoutError:
            continue
        if ticket_id in pending_cancellations:
            continue
        try:
            outcome = await database_call(store.apply_recommendation, ticket_id, value)
        except DatabaseError:
            # Keep cancellation intent across reconnects while the worker is alive.
            pending_cancellations.add(ticket_id)
            logger.warning("recommendation_transaction_uncertain ticket_id=%s", ticket_id)
        else:
            record_outcome(ticket_id, outcome)


async def exchange(socket, config, stop, recommendations):
    receiver = asyncio.create_task(receive(socket, recommendations))
    try:
        while not stop.is_set():
            if receiver.done():
                await receiver
                return

            for payload, attempt in await database_call(
                store.schedule_outgoing, config.max_in_flight
            ):
                if stop.is_set():
                    break
                kind = payload["type"]
                telemetry.outgoing_attempts.labels(kind).inc()
                if attempt > 1:
                    telemetry.outgoing_retries.labels(kind).inc()
                async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                    await socket.send(json.dumps(payload))

            await sleep_or_stop(stop, OUTBOX_POLL_SECONDS)
    finally:
        if stop.is_set():
            try:
                # Give the receiver time to read ACKs during the closing handshake.
                async with asyncio.timeout(config.shutdown_grace):
                    await socket.close()
                    await receiver
            except (TimeoutError, DatabaseError, WebSocketException):
                pass
        if not receiver.done():
            receiver.cancel()
        await asyncio.gather(receiver, return_exceptions=True)


async def connect_forever(config, stop, health, recommendations):
    delay = INITIAL_RECONNECT_SECONDS
    headers = {"Authorization": f"Bearer {config.token}"} if config.token else None
    while not stop.is_set():
        connected_at = None
        try:
            async with ProviderConnection(
                config.url,
                additional_headers=headers,
                open_timeout=2,
                close_timeout=min(1, config.shutdown_grace),
                ping_interval=10,
                ping_timeout=5,
                max_size=32_768,
            ) as socket:
                logger.info("provider_connected")
                health.connected = True
                telemetry.provider_connected.set(1)
                connected_at = monotonic()
                await exchange(socket, config, stop, recommendations)
        except (DatabaseError, OSError, TimeoutError, WebSocketException) as exc:
            logger.warning("provider_exchange_interrupted error_type=%s", type(exc).__name__)
        finally:
            health.connected = False
            telemetry.provider_connected.set(0)

        if connected_at is not None and monotonic() - connected_at >= STABLE_SESSION_SECONDS:
            delay = INITIAL_RECONNECT_SECONDS
        await sleep_or_stop(stop, delay * random.uniform(0.8, 1.2))
        delay = min(MAX_RECONNECT_SECONDS, delay * 2)


async def run_worker(config, stop):
    """Run the worker tasks and health endpoint until the process is stopped.

    The recommendation queue and cancellation intents belong to the process.
    Reconnecting replaces the socket while its business processor keeps running.
    The stop event lets the task group finish before closing the ORM connections.
    """
    health = telemetry.WorkerHealth()
    pending_cancellations = set()
    # The processor outlives each socket so a reconnect cannot interrupt a local transaction.
    recommendations = asyncio.Queue(maxsize=config.max_in_flight)
    try:
        with telemetry.serve_health(config.health_host, config.health_port, health):
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(heartbeat(stop, health))
                tasks.create_task(maintain_outbox(stop, health, pending_cancellations))
                tasks.create_task(
                    process_recommendations(recommendations, stop, pending_cancellations)
                )
                tasks.create_task(connect_forever(config, stop, health, recommendations))
                health.started = True
                await stop.wait()
                health.stopping = True
    finally:
        await sync_to_async(connections.close_all)()
