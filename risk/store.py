"""Apply bookmaker state changes and maintain the PostgreSQL outbox."""

import math
import os
from datetime import timedelta

from django.db import transaction
from django.db.models import Count, Min
from django.utils import timezone

from risk.models import OutgoingCommand, Ticket, Wallet, WalletEntry

# Largest amount the database can represent in a signed BIGINT.
MAX_MINOR_UNITS = (1 << 63) - 1
# Maximum number of expired tickets cancelled in one transaction.
EXPIRY_BATCH = 64
# Initial delay before repeating an unconfirmed outgoing command.
RETRY_BASE_SECONDS = 0.5
# Upper bound on the delay between outbox send attempts.
MAX_RETRY_SECONDS = 10
Kind = OutgoingCommand.Kind
Delivery = OutgoingCommand.Status


def recommendation_timeout():
    """Read the default deadline in seconds from ticket creation to local decision."""
    timeout = float(os.getenv("RISK_RECOMMENDATION_TIMEOUT", "3"))
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("RISK_RECOMMENDATION_TIMEOUT must be positive and finite.")
    return timeout


@transaction.atomic
def create_ticket(wallet_id, amount_minor, selection, *, timeout):
    """Create a pending ticket and enqueue its first provider command atomically."""
    if not 0 < amount_minor <= MAX_MINOR_UNITS:
        raise ValueError("Amount must be positive and fit in a signed 64-bit integer.")
    selection = selection.strip()
    if not selection or len(selection) > Ticket._meta.get_field("selection").max_length:
        raise ValueError("Selection must contain 1 to 100 characters.")
    if not Wallet.objects.filter(pk=wallet_id).exists():
        raise Wallet.DoesNotExist("Wallet does not exist.")

    ticket = Ticket.objects.create(
        wallet_id=wallet_id,
        amount_minor=amount_minor,
        selection=selection,
        deadline_at=timezone.now() + timedelta(seconds=timeout),
    )
    OutgoingCommand.objects.create(ticket=ticket, kind=Kind.TICKET)
    return ticket.id


def finish(ticket, status, command, now):
    """Record the terminal ticket state and enqueue its outcome for the provider."""
    # The caller holds the ticket lock. The wallet update and final command commit together.
    ticket.status = status
    ticket.resolved_at = now
    ticket.save(update_fields=["status", "resolved_at"])
    outgoing_status = Delivery.SUPERSEDED if command == Kind.CANCEL else Delivery.DELIVERED
    OutgoingCommand.objects.filter(ticket=ticket, kind=Kind.TICKET, status=Delivery.PENDING).update(
        status=outgoing_status, delivered_at=now if command != Kind.CANCEL else None
    )
    OutgoingCommand.objects.create(ticket=ticket, kind=command)
    return status, (now - ticket.created_at).total_seconds()


@transaction.atomic
def apply_recommendation(ticket_id, recommendation):
    """Apply a live ticket's recommendation and debit the wallet at most once."""
    ticket = Ticket.objects.select_for_update().filter(pk=ticket_id).first()
    if ticket is None or ticket.status != Ticket.Status.PENDING:
        return None

    now = timezone.now()
    if now >= ticket.deadline_at:
        return finish(ticket, Ticket.Status.CANCELLED, Kind.CANCEL, now)

    if recommendation == "ACCEPT":
        wallet = Wallet.objects.select_for_update().get(pk=ticket.wallet_id)
        # Waiting for the wallet lock can consume the rest of the ticket's deadline.
        now = timezone.now()
        if now >= ticket.deadline_at:
            return finish(ticket, Ticket.Status.CANCELLED, Kind.CANCEL, now)
        if wallet.balance_minor >= ticket.amount_minor:
            wallet.balance_minor -= ticket.amount_minor
            wallet.save(update_fields=["balance_minor"])
            WalletEntry.objects.create(ticket=ticket, amount_minor=ticket.amount_minor)
            return finish(ticket, Ticket.Status.ACCEPTED, Kind.CONFIRM, now)

    return finish(ticket, Ticket.Status.DECLINED, Kind.DECLINE, now)


@transaction.atomic
def cancel_if_pending(ticket_id):
    """Enqueue cancellation after a failed or uncertain local transaction if still pending."""
    # Taking the same lock resolves an uncertain commit before deciding whether to cancel.
    ticket = Ticket.objects.select_for_update().filter(pk=ticket_id).first()
    if ticket is not None and ticket.status == Ticket.Status.PENDING:
        return finish(ticket, Ticket.Status.CANCELLED, Kind.CANCEL, timezone.now())
    return None


@transaction.atomic
def expire_tickets():
    """Cancel a bounded batch of overdue tickets available for locking."""
    now = timezone.now()
    tickets = (
        Ticket.objects.select_for_update(skip_locked=True)
        .filter(status=Ticket.Status.PENDING, deadline_at__lte=now)
        .order_by("deadline_at", "id")[:EXPIRY_BATCH]
    )
    expired = []
    for ticket in tickets:
        finish(ticket, Ticket.Status.CANCELLED, Kind.CANCEL, now)
        expired.append(str(ticket.id))
    return expired


@transaction.atomic
def schedule_outgoing(limit):
    """Prepare a bounded batch and persist the next attempt times before sending."""
    # One active sender owns this scheduler. It does not claim rows for multiple workers.
    now = timezone.now()
    pending = OutgoingCommand.objects.filter(status=Delivery.PENDING)
    due = pending.filter(next_attempt_at__lte=now).select_related("ticket")

    # Final decisions are sent before new tickets. Replayed tickets occupy their original slot.
    commands = list(due.exclude(kind=Kind.TICKET).order_by("created_at", "id")[:limit])
    capacity = limit - len(commands)
    if capacity:
        active = pending.filter(kind=Kind.TICKET, attempt_count__gt=0, ticket__deadline_at__gt=now)
        tickets = due.filter(kind=Kind.TICKET, ticket__deadline_at__gt=now)
        replays = list(
            tickets.filter(attempt_count__gt=0).order_by("next_attempt_at", "id")[:capacity]
        )
        commands.extend(replays)
        capacity = min(capacity - len(replays), max(0, limit - active.count()))
        if capacity:
            commands.extend(tickets.filter(attempt_count=0).order_by("created_at", "id")[:capacity])

    payloads = []
    for command in commands:
        delay = min(MAX_RETRY_SECONDS, RETRY_BASE_SECONDS * 2 ** min(command.attempt_count, 5))
        command.attempt_count += 1
        command.next_attempt_at = now + timedelta(seconds=delay)
        payload = {
            "type": command.kind,
            "command_id": str(command.id),
            "ticket_id": str(command.ticket_id),
        }
        if command.kind == Kind.TICKET:
            payload.update(
                amount_minor=command.ticket.amount_minor, selection=command.ticket.selection
            )
        payloads.append((payload, command.attempt_count))

    if commands:
        # A crash before send leaves the command pending for the next retry.
        OutgoingCommand.objects.bulk_update(commands, ["attempt_count", "next_attempt_at"])
    return payloads


def acknowledge(ticket_id, command_id):
    """Mark a matching terminal command delivered after the provider acknowledges it."""
    # Receipt of TICKET does not finish it. A replay can recover the recommendation.
    return (
        OutgoingCommand.objects.filter(pk=command_id, ticket_id=ticket_id, status=Delivery.PENDING)
        .exclude(kind=Kind.TICKET)
        .update(status=Delivery.DELIVERED, delivered_at=timezone.now())
    )


def mark_failed(ticket_id, command_id):
    """Stop retrying a matching pending command after a permanent provider error."""
    return OutgoingCommand.objects.filter(
        pk=command_id, ticket_id=ticket_id, status=Delivery.PENDING
    ).update(status=Delivery.FAILED)


def outbox_snapshot():
    """Return pending count, oldest pending age, and permanent failure count."""
    pending = OutgoingCommand.objects.filter(status=Delivery.PENDING).aggregate(
        count=Count("id"), oldest=Min("created_at")
    )
    oldest = pending["oldest"]
    age = (timezone.now() - oldest).total_seconds() if oldest else 0
    failed = OutgoingCommand.objects.filter(status=Delivery.FAILED).count()
    return pending["count"], age, failed
