import asyncio
import signal

from django.core.management.base import BaseCommand, CommandError

from risk.worker import WorkerConfig, run_worker


class Command(BaseCommand):
    help = "Deliver risk commands and receive recommendations over WebSocket."

    def handle(self, *args, **options):
        try:
            config = WorkerConfig.from_env()
        except ValueError as exc:
            raise CommandError(str(exc)) from exc

        asyncio.run(self.serve(config))

    async def serve(self, config):
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        signals = (signal.SIGTERM, signal.SIGINT)
        for signum in signals:
            loop.add_signal_handler(signum, stop.set)
        try:
            await run_worker(config, stop)
        finally:
            for signum in signals:
                loop.remove_signal_handler(signum)
