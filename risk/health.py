from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import monotonic

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

provider_connected = Gauge("risk_provider_connected", "A provider WebSocket session is open.")
pending_commands = Gauge("risk_outbox_pending", "Outgoing commands awaiting completion.")
oldest_command_age = Gauge("risk_outbox_oldest_seconds", "Age of the oldest pending command.")
failed_commands = Gauge("risk_outbox_failed", "Commands requiring operator action.")
outgoing_attempts = Counter("risk_outgoing_attempts", "WebSocket send attempts.", ["command"])
outgoing_retries = Counter(
    "risk_outgoing_retries", "Repeated WebSocket send attempts.", ["command"]
)
outcomes = Counter("risk_ticket_outcomes", "Persisted ticket decisions.", ["status"])
recommendation_latency = Histogram(
    "risk_recommendation_seconds", "Time from ticket creation to processing the recommendation."
)


class WorkerHealth:
    def __init__(self):
        self.started = False
        self.stopping = False
        self.connected = False
        self.last_database_check = None
        self.last_heartbeat = None

    def live(self):
        return self.last_heartbeat is not None and monotonic() - self.last_heartbeat < 5

    def ready(self):
        # A failed check can clear this timestamp while the HTTP thread reads it.
        last_database_check = self.last_database_check
        database_ready = last_database_check is not None and monotonic() - last_database_check < 3
        return (
            self.started and not self.stopping and self.connected and database_ready and self.live()
        )


@contextmanager
def serve_health(host, port, health):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                self.respond(200, generate_latest(), CONTENT_TYPE_LATEST)
                return

            probes = {
                "/health/startup": lambda: health.started,
                "/health/ready": health.ready,
                "/health/live": health.live,
            }
            probe = probes.get(self.path)
            if probe is None:
                self.respond(404, b"unknown endpoint\n", "text/plain")
            elif probe():
                self.respond(200, b"ok\n", "text/plain")
            else:
                self.respond(503, b"unavailable\n", "text/plain")

        def respond(self, status, body, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer((host, port), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()
