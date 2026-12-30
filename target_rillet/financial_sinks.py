"""Externally billed AR contracts, explicit amendments, and invoices (API v4)."""

import hashlib
import json
import os
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, UUID, uuid5

import hotglue_singer_sdk.target_sdk.target as sdk_target
import pandas as pd
import requests

from target_rillet.ar_sinks import ReferencedSink, reference_key

# Built-in integration reference types accepted on revenue-only documents, mapped to
# the spelling Rillet returns. Rillet's web app only renders invoices whose provider is
# in its own list, which includes CUSTOMER_CUSTOM and NUE but not HOTGLUE.
INTEGRATION_REFERENCE_TYPES = {
    "HOTGLUE": "Hotglue",
    "CUSTOMER_CUSTOM": "Customer_Custom",
    "NUE": "Nue",
}


class FinancialSink(ReferencedSink):
    """Create/reuse financial documents without implicitly replacing them."""

    allows_upserts = False
    payload_fields = ()
    required_fields = ()

    @staticmethod
    def require(record, fields):
        missing = [key for key in fields if record.get(key) is None]
        if missing:
            raise ValueError(f"Missing required fields: {', '.join(missing)}")

    def resolve_parent(self, collection, source_id, reference_type, reference=None):
        if not source_id:
            raise ValueError(f"Missing {collection} relationship")
        # Resolve through SDK state/snapshots, but reject failed same-job parents
        # before the SDK can fall back to a stale snapshot or a failed remote ID.
        bookmarks = self._target._latest_state.get("bookmarks", {}).get(collection, [])
        parent = next(
            (row for row in reversed(bookmarks) if row.get("externalId") == source_id),
            None,
        )
        if parent and not parent.get("success"):
            raise ValueError(f"Cannot use failed {collection} parent {source_id}")
        # A parent verified once stays valid for the job; invoices repeat products and
        # customers on every line and document.
        cache = self._target.__dict__.setdefault("_verified_parents", {})
        cache_key = (collection, source_id, reference_type, json.dumps(reference, sort_keys=True))
        if cache_key in cache:
            return cache[cache_key]
        remote_id = self._target._resolve_relation_external_id(collection, source_id)
        try:
            UUID(str(remote_id))
        except ValueError:
            raise ValueError(
                f"Unresolved {collection} ID {source_id}: sync parents first or supply a Rillet UUID"
            ) from None
        # Also validate direct UUID inputs; unresolved source UUIDs must not be
        # passed blindly to a financial write and left for the API to interpret.
        remote = self.request_api("GET", endpoint=f"/{collection}/{remote_id}").json()
        if str(remote.get("id")) != str(remote_id):
            raise ValueError(f"Invalid {collection} relationship {source_id}")
        expected = reference or {"type": reference_type, "id": source_id}
        if (remote_id != source_id or reference is not None) and not any(
            reference_key(ref) == reference_key(expected)
            for ref in remote.get("external_references", [])
        ):
            raise ValueError(
                f"Mapped {collection} parent does not reference {source_id}"
            )
        cache[cache_key] = remote_id
        return remote_id

    def preprocess_record(self, record, context):
        identity = self.source_identity(record)
        if (
            record.get("scope", "REVENUE_RECOGNITION_ONLY")
            != "REVENUE_RECOGNITION_ONLY"
        ):
            raise ValueError(
                "Financial demo sinks only support REVENUE_RECOGNITION_ONLY scope"
            )
        self.require(record, self.required_fields)
        payload = {
            key: deepcopy(record[key]) for key in self.payload_fields if key in record
        }
        payload["scope"] = "REVENUE_RECOGNITION_ONLY"
        payload["externalId"] = record["externalId"]
        if record.get("id"):
            payload["id"] = record["id"]
        payload["customer_id"] = self.resolve_parent(
            "customers", record.get("customer_id"), identity["type"]
        )
        return payload

    def posting_date(self, record, field):
        """Move a date in a closed book period to the day after the last closed period.

        Only for records sent with `roll_to_next_open_period`, since Rillet rejects
        documents, applications and payments dated in a closed period. Closing runs
        through every earlier period and reopening reopens every later one, so the
        closed periods always form one run; the day after it may have no period yet.
        """
        value = record[field]
        if not record.get("roll_to_next_open_period"):
            return value
        closed_through = max(
            (p["end"] for p in self._get_accounting_periods() if p.get("status") == "CLOSED"),
            default=None,
        )
        if not closed_through or value > closed_through:
            return value
        return (date.fromisoformat(closed_through) + timedelta(days=1)).isoformat()

    @staticmethod
    def dates(record, field):
        """The posting date and the source date it was moved from."""
        return {record[field], record["source_date"]}

    def write_result(self, response, expected_id=None):
        data = response.json()
        if response.status_code == 202 or data.get("approval_request_id"):
            raise ValueError(
                "Rillet is awaiting approval; no successful write is recorded. "
                f"Resource: {data.get('contract_id') or data.get('invoice_id')}; "
                f"approval request: {data.get('approval_request_id')}. Reconcile before retrying."
            )
        remote_id = data.get("id")
        if not remote_id or (expected_id and remote_id != expected_id):
            raise ValueError(
                "Rillet response did not include the expected financial record ID"
            )
        return remote_id

    def upsert_record(self, record, context):
        identity = self.source_identity(record)
        # Revenue-only writes retain the built-in integration reference, not
        # custom source references, and return it in Rillet's canonical spelling.
        # Types match exactly: Rillet treats a custom "nue" and the built-in "NUE" apart.
        integration_refs = [
            ref
            for ref in record["external_references"]
            if ref.get("type") in INTEGRATION_REFERENCE_TYPES
        ]
        if len(integration_refs) > 1:
            raise ValueError("Supply only one integration reference")
        remote_identity = (
            {
                "type": INTEGRATION_REFERENCE_TYPES[integration_refs[0]["type"]],
                "id": integration_refs[0]["id"],
            }
            if integration_refs
            else identity
        )
        existing = self.find_existing(
            self.name, remote_identity, record.get("id"), record.get("customer_id")
        )
        if existing:
            if existing.get("customer_id") != record["customer_id"]:
                raise ValueError(
                    "Existing financial record belongs to a different customer"
                )
            if (
                record.get("subsidiary_id")
                and existing.get("subsidiary_id") != record["subsidiary_id"]
            ):
                raise ValueError(
                    "Existing financial record belongs to a different subsidiary"
                )
            if (
                record.get("contract_id")
                and existing.get("contract_id") != record["contract_id"]
            ):
                raise ValueError("Invoice belongs to a different contract")
            return existing["id"], True, {"existing": True}
        if record.get("contract_id"):
            raise ValueError(
                "Contract-linked invoice not found; include it in the contract/amendment "
                "invoice_schedule instead of creating a standalone invoice"
            )
        payload = {
            key: deepcopy(record[key]) for key in self.payload_fields if key in record
        }
        if integration_refs and "external_references" in payload:
            # Rillet rejects a custom reference beside a provider's ("multiple references
            # of a restricted type") and kept only the integration one anyway.
            payload["external_references"] = deepcopy(integration_refs)
        key = str(
            uuid5(
                NAMESPACE_URL,
                json.dumps(
                    [self.get_base_url(), self.name, identity["type"], identity["id"]],
                    separators=(",", ":"),
                ),
            )
        )
        response = self.request_api(
            "POST", request_data=payload, params={"idempotency_key": key}
        )
        remote_id = self.write_result(response)
        self.index_record(self.name, remote_id, [identity, remote_identity])
        return remote_id, True, {}


class ContractsSink(FinancialSink):
    name = "contracts"
    endpoint = "/contracts"
    required_fields = ("name", "start_date", "customer_id", "items", "invoice_schedule")
    payload_fields = (
        "name",
        "close_date",
        "start_date",
        "end_date",
        "customer_id",
        "subsidiary_id",
        "items",
        "invoice_schedule",
        "external_references",
        "scope",
    )

    def prepare_items(self, items):
        if not items:
            raise ValueError("A contract requires at least one item")
        references = set()
        for item in items:
            self.require(
                item, ("product_id", "price", "revenue_pattern", "external_reference")
            )
            if "quantity" in item or "type" in item.get("price", {}):
                raise ValueError(
                    "Contract item price must be the total MonetaryAmount, not unit pricing"
                )
            reference = item["external_reference"]
            self.require(reference, ("type", "id"))
            if reference["id"] in references:
                raise ValueError("Contract item external reference IDs must be unique")
            references.add(reference["id"])
            item["product_id"] = self.resolve_parent(
                "products", item["product_id"], reference["type"]
            )
        return references

    def check_schedule(self, schedule, references):
        self.require(schedule, ("invoices",))
        invoice_references = set()
        for invoice in schedule["invoices"]:
            self.require(
                invoice,
                ("invoice_date", "invoice_number", "items", "external_references"),
            )
            if not invoice["items"] or not invoice["external_references"]:
                raise ValueError(
                    "Scheduled invoices require items and external references"
                )
            for reference in invoice["external_references"]:
                identity = (reference["type"], reference["id"])
                if identity in invoice_references:
                    raise ValueError(
                        "Scheduled invoice external references must be unique"
                    )
                invoice_references.add(identity)
            for item in invoice["items"]:
                self.require(
                    item,
                    (
                        "contract_item_reference",
                        "description",
                        "quantity",
                        "total_amount",
                        "external_references",
                    ),
                )
                if item["contract_item_reference"] not in references:
                    raise ValueError(
                        "Invoice schedule refers to an unknown contract item"
                    )

    def preprocess_record(self, record, context):
        payload = super().preprocess_record(record, context)
        references = self.prepare_items(payload["items"])
        self.check_schedule(payload["invoice_schedule"], references)
        return payload


class ContractAmendmentsSink(ContractsSink):
    """Apply immutable amendment events, guarded by the observed pre-change contract."""

    name = "contract-amendments"
    required_fields = (
        "contract_id",
        "contract_reference",
        "expected_contract_hash",
        "amendment_date",
        "amendment_reason",
        "items",
        "invoice_schedule",
    )
    payload_fields = (
        "amendment_date",
        "amendment_reason",
        "items",
        "invoice_schedule",
        "scope",
    )

    def preprocess_record(self, record, context):
        self.source_identity(record)
        self.require(record, self.required_fields)
        if (
            record.get("scope", "REVENUE_RECOGNITION_ONLY")
            != "REVENUE_RECOGNITION_ONLY"
        ):
            raise ValueError("Amendments only support REVENUE_RECOGNITION_ONLY scope")
        payload = deepcopy(record)
        payload["scope"] = "REVENUE_RECOGNITION_ONLY"
        contract_id = self.resolve_parent(
            "contracts",
            record["contract_id"],
            record["contract_reference"]["type"],
            record["contract_reference"],
        )
        contract = self.find_existing(
            "contracts", record["contract_reference"], contract_id
        )
        if record.get("id") and record["id"] != contract_id:
            raise ValueError("Amendment snapshot ID does not match its parent contract")
        completed = next(
            (
                row
                for row in self._target._latest_state.get("bookmarks", {}).get(
                    self.name, []
                )
                if row.get("externalId") == record["externalId"] and row.get("success")
            ),
            None,
        )
        if completed:
            if completed.get("id") != contract_id:
                raise ValueError(
                    "Amendment event was already applied to a different contract"
                )
            payload["id"] = completed["id"]
        payload["contract_id"] = contract_id
        context["contract"] = contract
        for item in payload["items"]:
            if item.get("type") == "NEW_ITEM":
                self.prepare_items([item])
        return payload

    def check_amendment(self, record, contract):
        references = {
            ref["id"]
            for item in contract["items"]
            for ref in item.get("external_references", [])
            if reference_key(ref)[0] == reference_key(record["contract_reference"])[0]
        }
        affected = set()
        for item in record["items"]:
            kind = item.get("type")
            if kind == "NEW_ITEM":
                reference = item["external_reference"]["id"]
                if reference in references:
                    raise ValueError(
                        "New amendment item already exists on the contract"
                    )
                references.add(reference)
            elif kind in ("AMENDING_ITEM", "TERMINATED_ITEM"):
                field = (
                    "amending_reference"
                    if kind == "AMENDING_ITEM"
                    else "external_reference"
                )
                self.require(
                    item, (field, "price") if kind == "AMENDING_ITEM" else (field,)
                )
                reference = item[field]
                if reference not in references:
                    raise ValueError("Amendment refers to an unknown contract item")
            else:
                raise ValueError(
                    "Amendment item type must be NEW_ITEM, AMENDING_ITEM, or TERMINATED_ITEM"
                )
            if reference in affected:
                raise ValueError(
                    "An amendment cannot change the same contract item twice"
                )
            affected.add(reference)
        self.check_schedule(record["invoice_schedule"], references)

    def upsert_record(self, record, context):
        contract = context["contract"]
        if record.get("id"):
            return contract["id"], True, {"existing": True}
        if (contract.get("approval") or {}).get("status") in ("WAITING", "PENDING"):
            raise ValueError(
                "Contract is awaiting approval; reconcile before submitting another amendment"
            )
        fingerprint = hashlib.sha256(
            json.dumps(
                contract,
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        if fingerprint != record["expected_contract_hash"]:
            raise ValueError(
                "Contract changed since amendment preparation; it may already have been applied. "
                "Reconcile before preparing a new amendment; do not blindly retry."
            )
        self.check_amendment(record, contract)
        response = self.request_api(
            "POST",
            endpoint=f"/contracts/{contract['id']}/amendments",
            request_data={key: deepcopy(record[key]) for key in self.payload_fields},
        )
        return self.write_result(response, contract["id"]), True, {"is_updated": True}


class InvoicesSink(FinancialSink):
    name = "invoices"
    endpoint = "/invoices"
    required_fields = ("customer_id", "invoice_date", "invoice_number", "items")
    payload_fields = (
        "customer_id",
        "invoice_date",
        "invoice_number",
        "due_date",
        "items",
        "tax_amount",
        "external_references",
        "subsidiary_id",
        "exchange_rate",
        "scope",
    )

    def preprocess_record(self, record, context):
        payload = super().preprocess_record(record, context)
        if not payload["items"]:
            raise ValueError("An invoice requires at least one item")
        payload["invoice_date"] = self.posting_date(record, "invoice_date")
        if payload.get("due_date") and payload["due_date"] < payload["invoice_date"]:
            # Rillet rejects a due date before the invoice date.
            payload["due_date"] = payload["invoice_date"]
        for item in payload["items"]:
            self.require(
                item,
                (
                    "product_id",
                    "description",
                    "quantity",
                    "total_amount",
                    "external_references",
                ),
            )
            item["product_id"] = self.resolve_parent(
                "products", item["product_id"], self.source_identity(record)["type"]
            )
            if "customFields" in item:
                item["fields"] = self._resolve_custom_fields(item.pop("customFields"))
        if record.get("contract_id"):
            payload["contract_id"] = self.resolve_parent(
                "contracts",
                record["contract_id"],
                self.source_identity(record)["type"],
                record.get("contract_reference"),
            )
        return payload


def monetary_amount(value):
    """Normalize a MonetaryAmount; Rillet expects the amount as a decimal string."""
    FinancialSink.require(value, ("amount", "currency"))
    return {"amount": format(Decimal(str(value["amount"])), "f"), "currency": value["currency"]}


def invoice_reference(record):
    """Invoices keep only Rillet's built-in reference, so the typed one is always required.

    With `linked_invoice`, invoice_id is the Rillet ID of an invoice another sync created
    before the cutover; it lacks the reference, so only its existence is checked.
    """
    if record.get("linked_invoice"):
        return None
    reference = record["invoice_reference"]
    if not isinstance(reference, dict) or not reference.get("type") or not reference.get("id"):
        raise ValueError("invoice_reference must be a typed reference with type and id")
    return reference


def same_amount(left, right):
    return Decimal(str(left["amount"])) == Decimal(str(right["amount"])) and left.get(
        "currency"
    ) == right.get("currency")


class CreditMemosSink(FinancialSink):
    """Customer credit memos, reused (never replaced) when their source reference exists.

    Rillet keeps custom reference types on credit memos and rejects the built-in
    HOTGLUE type, so the source identity alone is used for reconciliation.
    """

    name = "credit-memos"
    endpoint = "/credit-memos"
    required_fields = ("customer_id", "credit_memo_date", "items")
    payload_fields = (
        "customer_id",
        "subsidiary_id",
        "credit_memo_date",
        "credit_memo_number",
        "items",
        "external_references",
        "exchange_rate",
    )

    def preprocess_record(self, record, context):
        payload = super().preprocess_record(record, context)
        if not payload["items"]:
            raise ValueError("A credit memo requires at least one item")
        payload["credit_memo_date"] = self.posting_date(record, "credit_memo_date")
        source_type = self.source_identity(record)["type"]
        for item in payload["items"]:
            self.require(item, ("description", "price"))
            price = item["price"]
            self.require(price, ("product_id", "quantity", "amount_per_unit"))
            price["amount_per_unit"] = monetary_amount(price["amount_per_unit"])
            price["product_id"] = self.resolve_parent(
                "products", price["product_id"], source_type
            )
            if "customFields" in item:
                item["fields"] = self._resolve_custom_fields(item.pop("customFields"))
        return payload


class CreditMemoApplicationsSink(FinancialSink):
    """Apply a credit memo to an invoice.

    Rillet's applications endpoint replaces the memo's whole application set, so the
    current set is read and resent with this application added. The remote ID is the
    application ID.
    """

    name = "credit-memo-applications"
    required_fields = (
        "credit_memo_id",
        "invoice_id",
        "invoice_reference",
        "amount",
        "application_date",
    )

    def preprocess_record(self, record, context):
        identity = self.source_identity(record)
        self.require(record, self.required_fields)
        payload = {
            "externalId": record["externalId"],
            "credit_memo_id": self.resolve_parent(
                "credit-memos",
                record["credit_memo_id"],
                identity["type"],
                record.get("credit_memo_reference"),
            ),
            "invoice_id": self.resolve_parent(
                "invoices",
                record["invoice_id"],
                identity["type"],
                invoice_reference(record),
            ),
            "amount": monetary_amount(record["amount"]),
            "application_date": self.posting_date(record, "application_date"),
            # A run before the period closed may have posted the source date.
            "source_date": record["application_date"],
        }
        if record.get("id"):
            payload["id"] = record["id"]
        return payload

    def upsert_record(self, record, context):
        memo_id = record["credit_memo_id"]
        memo = self.request_api("GET", endpoint=f"/credit-memos/{memo_id}").json()
        applications = memo.get("applications") or []
        if record.get("id"):
            match = next((a for a in applications if a["id"] == record["id"]), None)
            if not match or match["invoice_id"] != record["invoice_id"]:
                raise ValueError(
                    f"Credit memo application {record['id']} is no longer on this memo and "
                    "invoice in Rillet; reconcile before retrying"
                )
            if not same_amount(match["amount"], record["amount"]) or (
                match["application_date"] not in self.dates(record, "application_date")
            ):
                raise ValueError(
                    f"Credit memo application {record['id']} has a different amount or date "
                    "in Rillet; reconcile before retrying"
                )
            return match["id"], True, {"existing": True}
        for application in applications:
            if application["invoice_id"] != record["invoice_id"]:
                continue
            if same_amount(application["amount"], record["amount"]) and (
                application["application_date"] in self.dates(record, "application_date")
            ):
                return application["id"], True, {"existing": True}
            raise ValueError(
                "Credit memo already has a different application to this invoice; "
                "reconcile in Rillet before retrying"
            )
        desired = [
            {
                "invoice_id": a["invoice_id"],
                "amount": a["amount"],
                "application_date": a["application_date"],
            }
            for a in applications
        ] + [
            {
                "invoice_id": record["invoice_id"],
                "amount": record["amount"],
                "application_date": record["application_date"],
            }
        ]
        response = self.request_api(
            "POST",
            endpoint=f"/credit-memos/{memo_id}/applications",
            request_data={"applications": desired},
        )
        created = [
            a
            for a in response.json().get("applications") or []
            if a["invoice_id"] == record["invoice_id"]
        ]
        if len(created) != 1:
            raise ValueError("Rillet response did not include the new credit memo application")
        return created[0]["id"], True, {}


class CreditMemoDeletionsSink(ReferencedSink):
    """Delete a synced credit memo after its source reversed it.

    Rillet removes the memo's applications and recalculates the invoices' statuses. It
    refuses a memo dated in a closed period, already refunded through bank matching,
    with tax committed to the tax provider, or with linked customer transactions; that
    error fails the record and is not retried. The memo is found through the snapshot,
    or by its source reference; one not in Rillet has nothing to delete, and one already
    gone counts as deleted.
    """

    name = "credit-memo-deletions"

    def preprocess_record(self, record, context):
        identity = self.source_identity(record)
        if not record.get("credit_memo_id"):
            raise ValueError("Missing required fields: credit_memo_id")
        payload = {
            "externalId": record["externalId"],
            "credit_memo_id": record["credit_memo_id"],
            "customer_id": record.get("customer_id"),
            "reference_type": identity["type"],
        }
        if record.get("id"):
            payload["id"] = record["id"]
        return payload

    def upsert_record(self, record, context):
        if record.get("id"):
            return record["id"], True, {"existing": True}  # Deleted in an earlier run.
        source_id = record["credit_memo_id"]
        identity = {"type": record["reference_type"], "id": source_id}
        remote_id = self._target._resolve_relation_external_id("credit-memos", source_id)
        # The SDK returns the source ID unchanged when state and snapshot lack it, and
        # source IDs may themselves be UUIDs.
        if str(remote_id) == str(source_id):
            # No snapshot entry (never synced, or lost state): look it up by reference
            # among its customer's memos. A customer never synced has none.
            customer_id = record.get("customer_id") and self._target._resolve_relation_external_id(
                "customers", record["customer_id"]
            )
            try:
                UUID(str(customer_id))
            except ValueError:
                customer_id = None
            existing = customer_id and self.find_existing(
                "credit-memos", identity, customer_id=customer_id
            )
            if not existing:
                self.logger.info(f"Credit memo {source_id} is not in Rillet; nothing to delete")
                return None, True, {"not_synced": True}
            remote_id = existing["id"]
        endpoint = f"/credit-memos/{remote_id}"
        # Rillet answers a missing memo with an empty 404, which validate_response cannot
        # tell apart from other client errors.
        response = requests.request(
            "GET", f"{self.get_base_url()}{endpoint}", headers=self.auth_headers, timeout=60
        )
        if response.status_code == 404:
            return remote_id, True, {"already_deleted": True}
        self.validate_response(response)
        if not any(
            reference_key(ref) == reference_key(identity)
            for ref in response.json().get("external_references", [])
        ):
            raise ValueError(f"Mapped credit memo {remote_id} does not reference {source_id}")
        self.request_api("DELETE", endpoint=endpoint)
        self.index_record("credit-memos", remote_id, [])
        return remote_id, True, {}


class InvoicePaymentsSink(FinancialSink):
    """Record a cash receipt against an invoice.

    Rillet payments carry no external references. A payment already on the invoice
    with the same amount, date, and cash account code is reused instead of posting a
    duplicate after lost state or a lost response.

    Records with `link_existing` are payments Rillet records itself (its Stripe
    connection). They are never posted: the matching payment on the invoice is linked,
    by cash account and amount within `link_days` of the source date. Until that window
    passes, a missing payment is left unrecorded so the next run retries it without
    failing the job; after it, the record fails with an alert.
    """

    name = "invoice_payments"
    required_fields = ("invoice_id", "invoice_reference", "amount", "date", "account_code")

    def preprocess_record(self, record, context):
        identity = self.source_identity(record)
        self.require(record, self.required_fields)
        payload = {
            "externalId": record["externalId"],
            "invoice_id": self.resolve_parent(
                "invoices",
                record["invoice_id"],
                identity["type"],
                invoice_reference(record),
            ),
            "amount": monetary_amount(record["amount"]),
            "date": self.posting_date(record, "date"),
            # A run before the period closed may have posted the source date.
            "source_date": record["date"],
            "account_code": str(record["account_code"]),
        }
        if record.get("link_existing"):
            payload["link_days"] = int(record["link_days"])
        if record.get("id"):
            payload["id"] = record["id"]
        return payload

    def update_state(self, state, *args, **kwargs):
        if state.pop("pending", False):
            # Neither success nor failure: nothing is saved, so the next run retries it.
            self.logger.info("Waiting for Rillet to record %s", state.get("externalId"))
            return
        super().update_state(state, *args, **kwargs)

    def link_existing(self, record, payments, claimed):
        source_day = date.fromisoformat(record["source_date"])
        window = timedelta(days=record["link_days"])
        candidates = [
            payment
            for payment in payments
            if payment["id"] not in claimed
            and payment.get("status") != "FAILED"
            and same_amount(payment["amount"], record["amount"])
            and str(payment.get("account_code")) == record["account_code"]
            and abs(date.fromisoformat(payment["date"]) - source_day) <= window
        ]
        if candidates:
            match = min(
                candidates,
                key=lambda p: (abs(date.fromisoformat(p["date"]) - source_day), p["id"]),
            )
            return match["id"], True, {"existing": True}
        if date.today() - source_day <= window:
            return None, False, {"pending": True}
        raise ValueError(
            f"ALERT: Rillet has not recorded payment {record['externalId']} "
            f"({record['amount']['amount']} {record['amount']['currency']} on "
            f"{record['source_date']}, cash account {record['account_code']}) on this invoice "
            f"within {record['link_days']} days. Link or record it in Rillet."
        )

    def claimed_payment_ids(self, external_id):
        """Remote payment IDs already recorded for a different source receipt."""
        rows = list(self._target._latest_state.get("bookmarks", {}).get(self.name, []))
        rows += (self.get_previous_state() or {}).get("bookmarks", {}).get(self.name, [])
        claimed = {
            row["id"]
            for row in rows
            if row.get("id") and row.get("success") and row.get("externalId") != external_id
        }
        name = f"{self.name}_{sdk_target.flow_id}"
        csv_path = os.path.join(sdk_target.SNAPSHOT_DIR, f"{name}.snapshot.csv")
        # Read source IDs literally: pandas defaults turn IDs such as "NA" into NaN.
        snapshot = (
            pd.read_csv(csv_path, dtype=str, keep_default_na=False)
            if os.path.exists(csv_path)
            else self._target.read_snapshot(name)
        )
        if snapshot is not None:
            claimed |= {
                str(remote)
                for source, remote in zip(snapshot["InputId"], snapshot["RemoteId"])
                if str(source) != external_id
            }
        return claimed

    def upsert_record(self, record, context):
        endpoint = f"/invoices/{record['invoice_id']}/payments"
        payments = self.request_api("GET", endpoint=endpoint).json().get("payments") or []
        if record.get("id"):
            match = next((p for p in payments if p["id"] == record["id"]), None)
            if not match:
                raise ValueError(
                    f"Invoice payment {record['id']} is no longer on this invoice in Rillet; "
                    "reconcile before retrying"
                )
            if match.get("status") == "FAILED":
                raise ValueError(
                    f"Invoice payment {record['id']} failed in Rillet; reconcile it before "
                    "recording this receipt again"
                )
            return record["id"], True, {"existing": True}
        claimed = self.claimed_payment_ids(record["externalId"])
        if record.get("link_days") is not None:
            return self.link_existing(record, payments, claimed)
        for payment in payments:
            if (
                payment["id"] not in claimed
                and payment.get("status") != "FAILED"
                and same_amount(payment["amount"], record["amount"])
                and payment.get("date") in self.dates(record, "date")
                and str(payment.get("account_code")) == record["account_code"]
            ):
                return payment["id"], True, {"existing": True}
        try:
            response = self.request_api(
                "POST",
                endpoint=endpoint,
                request_data={key: record[key] for key in ("amount", "date", "account_code")},
            )
        except Exception as error:
            if "Multiple cash accounts" in str(error):
                raise ValueError(
                    f"account_code {record['account_code']} maps to more than one Rillet cash "
                    "account; map payments to a code used by exactly one bank account"
                ) from error
            raise
        return self.write_result(response), True, {}
