import uuid

from django.db import models
from django.db.models import Q
from django.utils import timezone


# Demo domain: one currency and the fields needed to place a stake and record a debit.
class Wallet(models.Model):
    # Available balance in minor currency units, using US cents in the demo.
    balance_minor = models.PositiveBigIntegerField()


class Ticket(models.Model):
    class Status(models.TextChoices):
        PENDING = "pending"
        ACCEPTED = "accepted"
        DECLINED = "declined"
        CANCELLED = "cancelled"

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    wallet = models.ForeignKey(Wallet, on_delete=models.PROTECT)
    # Outcome reference sent to the provider, such as "home".
    selection = models.CharField(max_length=100)
    # Stake amount in minor currency units, using US cents in the demo.
    amount_minor = models.PositiveBigIntegerField()
    status = models.CharField(max_length=12, choices=Status, default=Status.PENDING)
    # The bookmaker must apply a recommendation before this time, including time queued.
    deadline_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)
    # Time of the local accept, decline, or cancel decision.
    resolved_at = models.DateTimeField(null=True)

    class Meta:
        # Enforce a positive stake and support scans for pending tickets past their deadline.
        constraints = [
            models.CheckConstraint(condition=Q(amount_minor__gt=0), name="ticket_positive_amount"),
        ]
        indexes = [models.Index(fields=["status", "deadline_at"], name="ticket_status_deadline")]


class WalletEntry(models.Model):
    ticket = models.OneToOneField(Ticket, on_delete=models.PROTECT)
    # Amount debited when the ticket was accepted, in the same units as the balance.
    amount_minor = models.PositiveBigIntegerField()
    created_at = models.DateTimeField(auto_now_add=True)


class OutgoingCommand(models.Model):
    class Kind(models.TextChoices):
        TICKET = "TICKET"
        CONFIRM = "CONFIRM_RECOMMENDATION"
        DECLINE = "DECLINE_RECOMMENDATION"
        CANCEL = "REQUEST_CANCELLATION"

    class Status(models.TextChoices):
        PENDING = "pending"
        DELIVERED = "delivered"
        SUPERSEDED = "superseded"
        FAILED = "failed"

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    ticket = models.ForeignKey(Ticket, on_delete=models.PROTECT)
    kind = models.CharField(max_length=24, choices=Kind)
    status = models.CharField(max_length=12, choices=Status, default=Status.PENDING)
    attempt_count = models.PositiveIntegerField(default=0)
    next_attempt_at = models.DateTimeField(default=timezone.now)
    created_at = models.DateTimeField(auto_now_add=True)
    delivered_at = models.DateTimeField(null=True)

    class Meta:
        # Allow one logical command per kind and ticket, then look up retries by when they are due.
        constraints = [
            models.UniqueConstraint(fields=["ticket", "kind"], name="one_command_per_ticket_kind"),
        ]
        indexes = [models.Index(fields=["status", "next_attempt_at"], name="outbox_status_next")]
