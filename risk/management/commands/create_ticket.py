import json

from django.core.management.base import BaseCommand, CommandError

from risk.models import Wallet
from risk.store import create_ticket, recommendation_timeout


# Demo entry point: the monolith would call create_ticket from its bet placement flow.
class Command(BaseCommand):
    help = "Submit a ticket to the risk integration."

    def add_arguments(self, parser):
        parser.add_argument("wallet_id", type=int)
        parser.add_argument("amount_minor", type=int)
        parser.add_argument("selection")

    def handle(self, *args, **options):
        try:
            ticket_id = create_ticket(
                options["wallet_id"],
                options["amount_minor"],
                options["selection"],
                timeout=recommendation_timeout(),
            )
        except (ValueError, Wallet.DoesNotExist) as exc:
            raise CommandError(str(exc)) from exc

        self.stdout.write(json.dumps({"ticket_id": str(ticket_id)}))
