"""Opt-in PostgreSQL and WebSocket profile: python manage.py test risk.tests.load_profile."""

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor

from asgiref.sync import sync_to_async
from django.db import connections
from django.test import TransactionTestCase
from websockets.asyncio.server import serve

from provider_demo import DemoProvider
from risk.models import OutgoingCommand, Wallet
from risk.store import create_ticket
from risk.worker import WorkerConfig, run_worker

PHASES = ((30, 50), (10, 100))
AMOUNT_MINOR = 100
MAX_IN_FLIGHT = 64
RECOMMENDATION_DELAY = 0.2
RECOMMENDATION_TIMEOUT = 3
COMPLETION_TARGET = 2
MIN_ON_TIME_FRACTION = 0.99
DRAIN_TIMEOUT = 10
POLL_INTERVAL = 0.1


async def submit_profile(wallet_id):
    loop = asyncio.get_running_loop()
    start = loop.time()
    tasks = []

    # Give ingress its own database connection, as it would have outside the WS worker.
    with ThreadPoolExecutor(max_workers=1) as ingress:
        create = sync_to_async(create_ticket, thread_sensitive=False, executor=ingress)
        close = sync_to_async(connections.close_all, thread_sensitive=False, executor=ingress)

        async def submit_at(scheduled_at):
            await create(wallet_id, AMOUNT_MINOR, "home", timeout=RECOMMENDATION_TIMEOUT)
            return loop.time() - scheduled_at

        try:
            phase_start = start
            for duration, rate in PHASES:
                for position in range(duration * rate):
                    scheduled_at = phase_start + position / rate
                    await asyncio.sleep(max(0, scheduled_at - loop.time()))
                    tasks.append(asyncio.create_task(submit_at(scheduled_at)))
                phase_start += duration
            return await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            await close()


class LoadProfileTests(TransactionTestCase):
    async def test_confirmation_throughput(self):
        """Measure timely, late, and unfinished confirmations against the opt-in load target."""
        planned = sum(duration * rate for duration, rate in PHASES)
        wallet = await Wallet.objects.acreate(balance_minor=planned * AMOUNT_MINOR)
        provider = DemoProvider(recommendation_delay=RECOMMENDATION_DELAY)
        connected = asyncio.Event()
        connection_count = 0
        stop = asyncio.Event()

        async def handle(socket):
            nonlocal connection_count
            connection_count += 1
            connected.set()
            await provider.handle(socket)

        confirmations = OutgoingCommand.objects.filter(
            ticket__wallet=wallet,
            kind=OutgoingCommand.Kind.CONFIRM,
            status=OutgoingCommand.Status.DELIVERED,
        )
        async with serve(handle, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            config = WorkerConfig(
                url=f"ws://127.0.0.1:{port}", health_port=0, max_in_flight=MAX_IN_FLIGHT
            )
            worker = asyncio.create_task(run_worker(config, stop))
            try:
                await asyncio.wait_for(connected.wait(), timeout=5)
                admissions = await submit_profile(wallet.pk)
                admission_errors = [
                    result for result in admissions if isinstance(result, BaseException)
                ]
                admission_lags = [result for result in admissions if isinstance(result, float)]
                submitted = len(admission_lags)

                deadline = asyncio.get_running_loop().time() + DRAIN_TIMEOUT
                while await confirmations.acount() < submitted:
                    if worker.done():
                        await worker
                        self.fail("Worker exited during the load profile")
                    if asyncio.get_running_loop().time() >= deadline:
                        break
                    await asyncio.sleep(POLL_INTERVAL)

                latencies = [
                    (delivered_at - created_at).total_seconds()
                    async for created_at, delivered_at in confirmations.values_list(
                        "ticket__created_at", "delivered_at"
                    )
                ]
            finally:
                stop.set()
                await worker

        on_time = sum(latency <= COMPLETION_TARGET for latency in latencies)
        late = len(latencies) - on_time
        print(
            json.dumps(
                {
                    "profile": [
                        {"seconds": seconds, "tickets_per_second": rate} for seconds, rate in PHASES
                    ],
                    "recommendation_delay_ms": round(RECOMMENDATION_DELAY * 1000),
                    "completion_target_ms": round(COMPLETION_TARGET * 1000),
                    "max_in_flight": MAX_IN_FLIGHT,
                    "websocket_connections": connection_count,
                    "planned": planned,
                    "submitted": submitted,
                    "on_time": on_time,
                    "late": late,
                    "unfinished": submitted - len(latencies),
                    "max_admission_lag_ms": round(max(admission_lags, default=0) * 1000, 1),
                    "max_completion_ms": round(max(latencies, default=0) * 1000, 1),
                }
            ),
            flush=True,
        )
        self.assertEqual(submitted, planned, repr(admission_errors[:3]))
        self.assertEqual(connection_count, 1)
        self.assertEqual(len(latencies), submitted)
        self.assertGreaterEqual(on_time / planned, MIN_ON_TIME_FRACTION)
