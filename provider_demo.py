"""Run a local WebSocket provider for end-to-end testing without a vendor account.

The emulator applies the documented demo contract, including command replay,
acknowledgements, and cancellation. Its risk decision is deterministic and its
receipts survive reconnects for the lifetime of the emulator process.
"""

import argparse
import asyncio
import json
import logging
import os
from hmac import compare_digest
from http import HTTPStatus
from uuid import UUID

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

TICKET = "TICKET"
CONFIRM = "CONFIRM_RECOMMENDATION"
DECLINE = "DECLINE_RECOMMENDATION"
CANCEL = "REQUEST_CANCELLATION"
COMMAND_TYPES = {TICKET, CONFIRM, DECLINE, CANCEL}

logger = logging.getLogger(__name__)


class DemoProvider:
    """Keep receipts for replay until the emulator process exits."""

    def __init__(
        self,
        *,
        recommendation_delay: float = 0.0,
        drop_recommendations: bool = False,
        drop_ack_once_for: set[str] | None = None,
        token: str | None = None,
    ):
        self.recommendation_delay = recommendation_delay
        self.drop_recommendations = drop_recommendations
        self.drop_ack_once_for = set(drop_ack_once_for or ())
        self.token = token
        self.received: list[dict] = []
        self.applied: dict[str, dict] = {}
        self.recommendations: dict[str, str] = {}
        self.cancelled: set[str] = set()
        self.decisions: dict[str, str] = {}

    def apply(self, command: dict) -> None:
        command_id = command["command_id"]
        ticket_id = command["ticket_id"]
        command_type = command["type"]
        self.received.append(command)

        if command_id in self.applied:
            if command != self.applied[command_id]:
                raise ValueError("command_id reused with a different payload")
            return

        if command_type == CANCEL:
            # Keep cancellation even for an unknown ticket so a late TICKET cannot reopen it.
            self.cancelled.add(ticket_id)
            self.recommendations.pop(ticket_id, None)
            self.decisions.pop(ticket_id, None)
        elif ticket_id not in self.cancelled:
            if command_type == TICKET:
                # Demo-only rule: risk scoring belongs to the provider.
                recommendation = "DECLINE" if command["selection"] == "reject" else "ACCEPT"
                self.recommendations.setdefault(ticket_id, recommendation)
            else:
                if ticket_id not in self.recommendations:
                    raise ValueError("decision for an unknown ticket")
                if command_type == CONFIRM and self.recommendations[ticket_id] != "ACCEPT":
                    raise ValueError("cannot confirm a rejected recommendation")
                if self.decisions.get(ticket_id, command_type) != command_type:
                    raise ValueError("decision conflicts with an applied decision")
                self.decisions[ticket_id] = command_type

        self.applied[command_id] = command

    def authorize(self, connection, request):
        if self.token:
            headers = request.headers.get_all("Authorization")
            expected = f"Bearer {self.token}".encode()
            if len(headers) != 1 or not compare_digest(headers[0].encode(), expected):
                return connection.respond(HTTPStatus.UNAUTHORIZED, "Invalid authorization\n")
        return None

    async def handle(self, connection: ServerConnection) -> None:
        pending: dict[str, asyncio.Task] = {}
        try:
            async for message in connection:
                try:
                    command = parse_command(message)
                except ValueError as exc:
                    logger.warning("Rejected demo protocol message: %s", exc)
                    await connection.close(code=1008, reason="Invalid command")
                    return

                command_id = command["command_id"]
                ticket_id = command["ticket_id"]
                try:
                    self.apply(command)
                except ValueError as exc:
                    logger.warning("Rejected demo command: %s", exc)
                    await connection.send(
                        json.dumps(
                            {
                                "type": "ERROR",
                                "command_id": command_id,
                                "ticket_id": ticket_id,
                                "retryable": False,
                            }
                        )
                    )
                    continue
                command_type = command["type"]
                if command_type in self.drop_ack_once_for:
                    # Keep the receipt so a retry after reconnect returns the same result.
                    self.drop_ack_once_for.remove(command_type)
                    await connection.close(code=1011, reason="Simulated lost ACK")
                    return

                await connection.send(
                    json.dumps(
                        {
                            "type": "ACK",
                            "command_id": command_id,
                            "ticket_id": ticket_id,
                        }
                    )
                )
                if command_type == TICKET and ticket_id not in pending:
                    task = asyncio.create_task(self.send_recommendation(connection, ticket_id))
                    pending[ticket_id] = task
                    task.add_done_callback(
                        lambda _, ticket_id=ticket_id: pending.pop(ticket_id, None)
                    )
        except ConnectionClosed:
            pass
        finally:
            tasks = list(pending.values())
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def send_recommendation(self, connection: ServerConnection, ticket_id: str) -> None:
        if self.recommendation_delay:
            await asyncio.sleep(self.recommendation_delay)
        recommendation = self.recommendations.get(ticket_id)
        if self.drop_recommendations or recommendation is None:
            return
        try:
            await connection.send(
                json.dumps(
                    {
                        "type": "RECOMMENDATION",
                        "ticket_id": ticket_id,
                        "recommendation": recommendation,
                    }
                )
            )
        except ConnectionClosed:
            pass


def parse_command(message: str | bytes) -> dict:
    if not isinstance(message, str):
        raise ValueError("expected a text frame")
    command = json.loads(message)
    if not isinstance(command, dict):
        raise ValueError("expected a command object")
    command_type = command.get("type")
    if not isinstance(command_type, str) or command_type not in COMMAND_TYPES:
        raise ValueError("unknown command type")
    for field in ("command_id", "ticket_id"):
        value = command.get(field)
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError(f"{field} must be a canonical UUID")

    if command_type == TICKET:
        amount = command.get("amount_minor")
        selection = command.get("selection")
        if type(amount) is not int or amount <= 0:
            raise ValueError("amount_minor must be a positive integer")
        if not isinstance(selection, str) or not selection.strip():
            raise ValueError("selection must be a non-empty string")
    return command


async def run(host: str, port: int, token: str | None) -> None:
    provider = DemoProvider(token=token)
    async with serve(
        provider.handle, host, port, max_size=16_384, process_request=provider.authorize
    ):
        logger.info("Demo provider listening at %s:%s", host, port)
        await asyncio.Future()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--token", default=os.environ.get("PROVIDER_TOKEN"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        asyncio.run(run(args.host, args.port, args.token))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
