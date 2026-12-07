"""Check validation and persistence through the Django demo commands."""

import json
from io import StringIO

from django.core.management import CommandError, call_command
from django.test import TestCase

from risk.models import OutgoingCommand, Ticket, Wallet
from risk.store import MAX_MINOR_UNITS


class DemoCommandsTests(TestCase):
    def test_create_wallet_supports_balance_boundaries(self):
        """Persist both zero and the maximum supported opening balance through the CLI."""
        for balance in (0, MAX_MINOR_UNITS):
            with self.subTest(balance=balance):
                output = StringIO()
                call_command("create_wallet", str(balance), stdout=output)
                wallet_id = json.loads(output.getvalue())["wallet_id"]
                self.assertEqual(Wallet.objects.get(pk=wallet_id).balance_minor, balance)

    def test_invalid_wallet_balance_does_not_create_wallet(self):
        """Reject an out-of-range opening balance before creating a wallet."""
        for balance in (-1, MAX_MINOR_UNITS + 1):
            with self.subTest(balance=balance):
                with self.assertRaises(CommandError):
                    call_command("create_wallet", str(balance))
        self.assertEqual(Wallet.objects.count(), 0)

    def test_failed_ticket_submission_leaves_no_outgoing_command(self):
        """Leave the ticket and outbox tables unchanged when CLI submission fails."""
        wallet = Wallet.objects.create(balance_minor=50_000)
        with self.assertRaisesMessage(CommandError, "Amount must be positive"):
            call_command("create_ticket", str(wallet.pk), "0", "home")
        with self.assertRaisesMessage(CommandError, "Wallet does not exist"):
            call_command("create_ticket", str(wallet.pk + 1), "10000", "home")
        self.assertEqual(Ticket.objects.count(), 0)
        self.assertEqual(OutgoingCommand.objects.count(), 0)
