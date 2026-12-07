import json

from django.core.management.base import BaseCommand, CommandError

from risk.models import Wallet
from risk.store import MAX_MINOR_UNITS


# Demo entry point: create a wallet without an account-management flow.
class Command(BaseCommand):
    help = "Create a demo wallet with the supplied balance in minor units."

    def add_arguments(self, parser):
        parser.add_argument("balance_minor", type=int)

    def handle(self, *args, **options):
        balance = options["balance_minor"]
        if not 0 <= balance <= MAX_MINOR_UNITS:
            raise CommandError("Balance is outside the supported range.")
        wallet = Wallet.objects.create(balance_minor=balance)
        self.stdout.write(json.dumps({"wallet_id": wallet.pk}))
