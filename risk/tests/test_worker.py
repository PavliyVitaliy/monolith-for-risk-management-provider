"""Verify the worker lifecycle around retries, shutdown, and pending cancellations."""

import asyncio
from time import monotonic
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch
from uuid import uuid4

from django.test import SimpleTestCase

from risk import store
from risk.health import WorkerHealth
from risk.worker import (
    INITIAL_RECONNECT_SECONDS,
    STABLE_SESSION_SECONDS,
    WorkerConfig,
    connect_forever,
    exchange,
    process_recommendations,
)


class WorkerHealthTests(SimpleTestCase):
    def test_readiness_uses_one_database_sample_per_probe(self):
        """Use a single sample even when the worker clears it between reads."""
        health = WorkerHealth()
        recent = monotonic()
        health.started = True
        health.connected = True
        health.last_heartbeat = recent

        with patch.object(
            WorkerHealth, "last_database_check", new_callable=PropertyMock, create=True
        ) as sample:
            sample.side_effect = [recent, None]
            self.assertTrue(health.ready())
            self.assertFalse(health.ready())


class WorkerLifecycleTests(SimpleTestCase):
    async def test_skips_repeat_recommendation_while_compensation_is_pending(self):
        """Keep a repeated recommendation from overtaking a pending cancellation."""
        stop = asyncio.Event()
        recommendations = asyncio.Queue()
        awaiting_cancellation, normal_ticket = uuid4(), uuid4()
        recommendations.put_nowait((awaiting_cancellation, "ACCEPT"))
        recommendations.put_nowait((normal_ticket, "DECLINE"))

        async def database_call(operation, *args):
            stop.set()

        with patch("risk.worker.database_call", AsyncMock(side_effect=database_call)) as db:
            await asyncio.wait_for(
                process_recommendations(recommendations, stop, {awaiting_cancellation}),
                timeout=2,
            )
        db.assert_awaited_once_with(store.apply_recommendation, normal_ticket, "DECLINE")

    async def test_shutdown_skips_new_send_and_bounds_a_stalled_close(self):
        """Skip new sends after a stop signal and bound waiting for socket closure."""
        stop = asyncio.Event()
        socket = MagicMock()
        socket.send = AsyncMock()

        async def wait_on_close():
            await asyncio.Future()

        socket.close = AsyncMock(side_effect=wait_on_close)

        async def schedule(*args):
            stop.set()
            return [({"type": "TICKET"}, 1)]

        with patch("risk.worker.database_call", AsyncMock(side_effect=schedule)):
            await asyncio.wait_for(
                exchange(
                    socket,
                    WorkerConfig("ws://localhost", shutdown_grace=0.01),
                    stop,
                    asyncio.Queue(),
                ),
                timeout=2,
            )

        socket.send.assert_not_awaited()
        socket.close.assert_awaited_once()

    async def test_stable_session_resets_the_reconnect_backoff(self):
        """Return to the initial reconnect delay after a stable provider session."""
        stop = asyncio.Event()
        delays = []
        health = WorkerHealth()
        session = MagicMock()

        async def record_delay(stop_event, seconds):
            delays.append(seconds)
            if len(delays) == 3:
                stop_event.set()

        async def complete_exchange(socket, config, stop_event, recommendations):
            self.assertTrue(health.connected)

        with (
            patch("risk.worker.ProviderConnection", side_effect=[OSError(), OSError(), session]),
            patch("risk.worker.exchange", side_effect=complete_exchange),
            patch("risk.worker.sleep_or_stop", side_effect=record_delay),
            patch("risk.worker.random.uniform", return_value=1),
            patch("risk.worker.monotonic", side_effect=[0, STABLE_SESSION_SECONDS]),
        ):
            await asyncio.wait_for(
                connect_forever(WorkerConfig("ws://localhost"), stop, health, asyncio.Queue()),
                timeout=2,
            )
        self.assertEqual(
            delays,
            [INITIAL_RECONNECT_SECONDS, 2 * INITIAL_RECONNECT_SECONDS, INITIAL_RECONNECT_SECONDS],
        )
        self.assertFalse(health.connected)
