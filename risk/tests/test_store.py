"""Verify ticket, wallet, and outbox invariants against PostgreSQL."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from queue import Queue
from time import monotonic, sleep
from unittest.mock import patch
from uuid import uuid4

from django.db import IntegrityError, connection, connections, transaction
from django.test import TestCase, TransactionTestCase
from django.utils import timezone

from risk import store
from risk.models import OutgoingCommand, Ticket, Wallet, WalletEntry


class StoreTests(TestCase):
    def setUp(self):
        self.wallet = Wallet.objects.create(balance_minor=100)

    def create_ticket(self, *, amount=25, selection="home"):
        return store.create_ticket(self.wallet.pk, amount, selection, timeout=60)

    def test_create_validates_input_before_persisting_either_row(self):
        """Validate amount, outcome, and wallet before writing the ticket or its command."""
        for amount, selection in (
            (0, "home"),
            (-1, "home"),
            (store.MAX_MINOR_UNITS + 1, "home"),
            (25, "   "),
            (25, "x" * 101),
        ):
            with self.subTest(amount=amount, selection=selection), self.assertRaises(ValueError):
                self.create_ticket(amount=amount, selection=selection)

        with self.assertRaises(Wallet.DoesNotExist):
            store.create_ticket(self.wallet.pk + 1, 25, "home", timeout=60)

        self.assertFalse(Ticket.objects.exists())
        self.assertFalse(OutgoingCommand.objects.exists())

    def test_create_accepts_boundary_amount_and_normalizes_selection(self):
        """Store the maximum integer stake and a trimmed outcome with its initial command."""
        ticket_id = self.create_ticket(amount=store.MAX_MINOR_UNITS, selection=f"  {'x' * 100} ")
        ticket = Ticket.objects.get(pk=ticket_id)
        self.assertEqual(ticket.amount_minor, store.MAX_MINOR_UNITS)
        self.assertEqual(ticket.selection, "x" * 100)
        self.assertEqual(ticket.status, Ticket.Status.PENDING)
        self.assertTrue(
            OutgoingCommand.objects.filter(ticket=ticket, kind=store.Kind.TICKET).exists()
        )

    def test_failure_to_enqueue_rolls_back_ticket_creation(self):
        """Roll back ticket creation when its initial outbox command fails to persist."""
        with (
            patch("risk.store.OutgoingCommand.objects.create", side_effect=IntegrityError),
            self.assertRaises(IntegrityError),
        ):
            self.create_ticket()

        self.assertFalse(Ticket.objects.exists())
        self.assertFalse(OutgoingCommand.objects.exists())

    def test_recommendation_timeout_must_be_positive_and_finite(self):
        """Apply the default timeout and reject values that cannot form a valid deadline."""
        with patch.dict(os.environ, clear=True):
            self.assertEqual(store.recommendation_timeout(), 3)
        for value in ("0", "-1", "nan", "inf", "invalid"):
            with (
                self.subTest(value=value),
                patch.dict(os.environ, RISK_RECOMMENDATION_TIMEOUT=value),
                self.assertRaises(ValueError),
            ):
                store.recommendation_timeout()

    def test_unknown_ticket_and_late_recommendation_cannot_move_money(self):
        """Ignore unknown tickets and cancel expired ones while preserving the balance."""
        self.assertIsNone(store.apply_recommendation(uuid4(), "ACCEPT"))
        self.assertIsNone(store.cancel_if_pending(uuid4()))
        ticket_id = self.create_ticket()
        now = timezone.now()
        Ticket.objects.filter(pk=ticket_id).update(deadline_at=now)

        with patch("risk.store.timezone.now", return_value=now):
            status, _ = store.apply_recommendation(ticket_id, "ACCEPT")
        self.assertEqual(status, Ticket.Status.CANCELLED)
        self.assertIsNone(store.apply_recommendation(ticket_id, "ACCEPT"))
        self.assertIsNone(store.cancel_if_pending(ticket_id))
        self.assertFalse(WalletEntry.objects.exists())
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 100)
        self.assertCountEqual(
            OutgoingCommand.objects.filter(ticket_id=ticket_id).values_list("kind", "status"),
            [
                (store.Kind.TICKET, store.Delivery.SUPERSEDED),
                (store.Kind.CANCEL, store.Delivery.PENDING),
            ],
        )

    def test_expiry_processes_bounded_batches_without_touching_future_tickets(self):
        """Limit each expiry pass to its batch size and preserve tickets with time left."""
        ticket_ids = [self.create_ticket() for _ in range(3)]
        future_ticket = self.create_ticket()
        now = timezone.now()
        for index, ticket_id in enumerate(ticket_ids):
            Ticket.objects.filter(pk=ticket_id).update(
                deadline_at=now - timedelta(seconds=3 - index)
            )

        with (
            patch("risk.store.EXPIRY_BATCH", 2),
            patch("risk.store.timezone.now", return_value=now),
        ):
            self.assertEqual(
                store.expire_tickets(), [str(ticket_id) for ticket_id in ticket_ids[:2]]
            )
            self.assertEqual(store.expire_tickets(), [str(ticket_ids[2])])
            self.assertEqual(store.expire_tickets(), [])

        self.assertEqual(Ticket.objects.get(pk=future_ticket).status, Ticket.Status.PENDING)
        self.assertEqual(OutgoingCommand.objects.filter(kind=store.Kind.CANCEL).count(), 3)

    def test_ack_and_error_are_scoped_to_ticket_and_leave_terminal_delivery_unchanged(self):
        """Match both correlation IDs and preserve completed delivery states on repeated replies."""
        accepted = self.create_ticket()
        rejected = self.create_ticket()
        original_ticket = OutgoingCommand.objects.get(ticket_id=accepted, kind=store.Kind.TICKET)
        self.assertEqual(store.acknowledge(accepted, original_ticket.id), 0)
        original_ticket.refresh_from_db()
        self.assertEqual(original_ticket.status, store.Delivery.PENDING)
        store.apply_recommendation(accepted, "ACCEPT")
        store.apply_recommendation(rejected, "DECLINE")
        confirm = OutgoingCommand.objects.get(ticket_id=accepted, kind=store.Kind.CONFIRM)
        decline = OutgoingCommand.objects.get(ticket_id=rejected, kind=store.Kind.DECLINE)

        for operation in (store.acknowledge, store.mark_failed):
            with self.subTest(operation=operation.__name__):
                self.assertEqual(operation(rejected, confirm.id), 0)
                self.assertEqual(operation(accepted, uuid4()), 0)
        self.assertEqual(store.acknowledge(accepted, confirm.id), 1)
        self.assertEqual(store.acknowledge(accepted, confirm.id), 0)
        self.assertEqual(store.mark_failed(accepted, confirm.id), 0)
        self.assertEqual(store.mark_failed(rejected, decline.id), 1)
        self.assertEqual(store.mark_failed(rejected, decline.id), 0)
        self.assertEqual(store.acknowledge(rejected, decline.id), 0)
        confirm.refresh_from_db()
        decline.refresh_from_db()
        self.assertEqual(confirm.status, store.Delivery.DELIVERED)
        self.assertIsNotNone(confirm.delivered_at)
        self.assertEqual(decline.status, store.Delivery.FAILED)
        self.assertIsNone(decline.delivered_at)
        self.assertEqual(store.outbox_snapshot(), (0, 0, 1))

    def test_scheduler_prioritizes_final_commands_and_never_opens_extra_ticket_slots(self):
        """Send final commands first and reuse the original slot when replaying a ticket."""
        replay_ticket, active_ticket, new_ticket, finished_ticket = [
            self.create_ticket() for _ in range(4)
        ]
        store.cancel_if_pending(finished_ticket)
        now = timezone.now()
        OutgoingCommand.objects.filter(ticket_id=replay_ticket).update(attempt_count=1)
        OutgoingCommand.objects.filter(ticket_id=active_ticket).update(
            attempt_count=1, next_attempt_at=now + timedelta(seconds=30)
        )
        replay_command = OutgoingCommand.objects.get(ticket_id=replay_ticket)

        with patch("risk.store.timezone.now", return_value=now):
            first = store.schedule_outgoing(2)
            self.assertEqual(
                [(payload["type"], payload["ticket_id"]) for payload, _ in first],
                [
                    (store.Kind.CANCEL, str(finished_ticket)),
                    (store.Kind.TICKET, str(replay_ticket)),
                ],
            )
            self.assertEqual(first[1][0]["command_id"], str(replay_command.id))
            self.assertEqual(first[1][1], 2)
            self.assertEqual(store.schedule_outgoing(2), [])
            store.apply_recommendation(active_ticket, "DECLINE")
            OutgoingCommand.objects.filter(ticket_id=active_ticket, kind=store.Kind.DECLINE).update(
                next_attempt_at=now
            )
            second = store.schedule_outgoing(2)

        self.assertEqual(
            [(payload["type"], payload["ticket_id"]) for payload, _ in second],
            [(store.Kind.DECLINE, str(active_ticket)), (store.Kind.TICKET, str(new_ticket))],
        )
        self.assertEqual(second[1][1], 1)

    def test_due_final_commands_can_fill_the_whole_batch(self):
        """Defer new tickets when due final commands consume the outgoing batch."""
        queued = self.create_ticket()
        cancelled = self.create_ticket()
        store.cancel_if_pending(cancelled)

        [(payload, attempt)] = store.schedule_outgoing(1)

        self.assertEqual(
            (payload["type"], payload["ticket_id"]), (store.Kind.CANCEL, str(cancelled))
        )
        self.assertEqual(attempt, 1)
        self.assertEqual(OutgoingCommand.objects.get(ticket_id=queued).attempt_count, 0)

    def test_retry_backoff_is_capped_and_keeps_command_id_and_payload(self):
        """Cap retry delays and preserve the command ID and payload across retransmissions."""
        ticket_id = self.create_ticket()
        command = OutgoingCommand.objects.get(ticket_id=ticket_id)
        due_at = timezone.now()
        initial_payload = {
            "type": store.Kind.TICKET,
            "ticket_id": str(ticket_id),
            "command_id": str(command.id),
            "amount_minor": 25,
            "selection": "home",
        }

        for attempt, delay in enumerate((0.5, 1, 2, 4, 8, 10, 10), start=1):
            with self.subTest(attempt=attempt):
                with patch("risk.store.timezone.now", return_value=due_at):
                    self.assertEqual(store.schedule_outgoing(1), [(initial_payload, attempt)])
                due_at += timedelta(seconds=delay)
                command.refresh_from_db()
                self.assertEqual(command.next_attempt_at, due_at)
                self.assertEqual(command.status, store.Delivery.PENDING)
                with patch(
                    "risk.store.timezone.now", return_value=due_at - timedelta(microseconds=1)
                ):
                    self.assertEqual(store.schedule_outgoing(1), [])

    def test_snapshot_reports_age_of_oldest_pending_command(self):
        """Report queue depth and age using the earliest pending command."""
        first, second = [self.create_ticket() for _ in range(2)]
        now = timezone.now()
        OutgoingCommand.objects.filter(ticket_id=first).update(
            created_at=now - timedelta(seconds=12),
        )
        OutgoingCommand.objects.filter(ticket_id=second).update(
            created_at=now - timedelta(seconds=4),
        )
        with patch("risk.store.timezone.now", return_value=now):
            self.assertEqual(store.outbox_snapshot(), (2, 12, 0))


class StoreConcurrencyTests(TransactionTestCase):
    def setUp(self):
        self.wallet = Wallet.objects.create(balance_minor=100)

    def apply_while_locked(self, lock_row, ticket_ids, *, before_release=lambda: None):
        pids = Queue()

        def apply_in_connection(ticket_id):
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SET lock_timeout TO '8s'")
                    cursor.execute("SET statement_timeout TO '9s'")
                    cursor.execute("SELECT pg_backend_pid()")
                    pids.put(cursor.fetchone()[0])
                return store.apply_recommendation(ticket_id, "ACCEPT")
            finally:
                connections.close_all()

        with ThreadPoolExecutor(max_workers=len(ticket_ids)) as pool:
            with transaction.atomic():
                lock_row()
                outcomes = [pool.submit(apply_in_connection, ticket_id) for ticket_id in ticket_ids]
                sessions = [pids.get(timeout=3) for _ in ticket_ids]
                self.assertEqual(len(set(sessions)), len(ticket_ids))

                # Observe lock waits before releasing the competing transaction.
                wait_until = monotonic() + 3
                with connection.cursor() as cursor:
                    while True:
                        cursor.execute("SELECT pg_stat_clear_snapshot()")
                        cursor.execute(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE pid = ANY(%s) AND wait_event_type = 'Lock'",
                            [sessions],
                        )
                        waiting = cursor.fetchone()[0]
                        if waiting == len(sessions):
                            break
                        self.assertLess(
                            monotonic(), wait_until, "PostgreSQL lock wait not observed"
                        )
                        sleep(0.01)
                before_release()
            return [outcome.result(timeout=3) for outcome in outcomes]

    def lock_wallet(self):
        Wallet.objects.select_for_update().get(pk=self.wallet.pk)

    def create_ticket(self):
        return store.create_ticket(self.wallet.pk, 100, "home", timeout=60)

    def test_concurrent_tickets_can_only_spend_the_same_balance_once(self):
        """Serialize competing wallet debits across independent PostgreSQL sessions."""
        tickets = [self.create_ticket(), self.create_ticket()]
        outcomes = self.apply_while_locked(self.lock_wallet, tickets)

        self.assertCountEqual(
            [status for status, _ in outcomes],
            [Ticket.Status.ACCEPTED, Ticket.Status.DECLINED],
        )
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 0)
        self.assertEqual(WalletEntry.objects.filter(ticket_id__in=tickets).count(), 1)
        self.assertCountEqual(
            OutgoingCommand.objects.filter(ticket_id__in=tickets)
            .exclude(kind=store.Kind.TICKET)
            .values_list("kind", flat=True),
            [store.Kind.CONFIRM, store.Kind.DECLINE],
        )

    def test_concurrent_duplicate_recommendations_have_one_final_outcome(self):
        """Commit one debit and one final command for simultaneous duplicate recommendations."""
        ticket = self.create_ticket()
        outcomes = self.apply_while_locked(
            lambda: Ticket.objects.select_for_update().get(pk=ticket),
            [ticket, ticket],
        )

        self.assertCountEqual(
            [outcome[0] if outcome else None for outcome in outcomes],
            [Ticket.Status.ACCEPTED, None],
        )
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 0)
        self.assertEqual(WalletEntry.objects.filter(ticket_id=ticket).count(), 1)
        self.assertEqual(
            OutgoingCommand.objects.filter(ticket_id=ticket, kind=store.Kind.CONFIRM).count(), 1
        )

    def test_ticket_can_expire_while_waiting_for_the_wallet_lock(self):
        """Recheck the deadline after obtaining a contested wallet lock."""
        ticket = self.create_ticket()
        deadline = Ticket.objects.get(pk=ticket).deadline_at
        current_time = deadline - timedelta(microseconds=1)

        def advance_to_deadline():
            nonlocal current_time
            current_time = deadline

        with patch("risk.store.timezone.now", side_effect=lambda: current_time):
            outcomes = self.apply_while_locked(
                self.lock_wallet, [ticket], before_release=advance_to_deadline
            )

        self.assertEqual(outcomes[0][0], Ticket.Status.CANCELLED)
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance_minor, 100)
        self.assertFalse(WalletEntry.objects.filter(ticket_id=ticket).exists())
        self.assertTrue(
            OutgoingCommand.objects.filter(ticket_id=ticket, kind=store.Kind.CANCEL).exists()
        )
