"""Accounts-receivable sinks for Rillet API v4."""

from __future__ import annotations

from decimal import Decimal

from target_rillet.sinks import FallbackSink


class ARSink(FallbackSink):
    """Create a record once; a record that was already synced is not posted again."""

    api_version = "4"
    lookup_subsidiary = False
    allows_upserts = False


class CustomersSink(ARSink):
    name = "customers"
    allows_upserts = True


class ProductsSink(ARSink):
    """Reuse the Rillet product with the same name and currency before creating one.

    Rillet allows one name in several currencies. A record without a price currency matches by name.
    """

    name = "products"

    def preprocess_record(self, record: dict, context: dict) -> dict:
        record = super().preprocess_record(record, context)
        if not record.get("id"):
            matches = self.lookup_in_cache_object_list("products", "name", record["name"])
            currency = ((record.get("price") or {}).get("amount") or {}).get("currency")
            if currency:
                matches = [match for match in matches if ((match.get("price") or {}).get("amount") or {}).get("currency") == currency]
            if len(matches) > 1:
                raise ValueError(
                    f"Multiple products found for name '{record['name']}' and currency {currency}."
                )
            if matches:
                record["id"] = matches[0]["id"]
        return record

    def upsert_record(self, record: dict, context: dict):
        record_id, success, state_updates = super().upsert_record(record, context)
        if not state_updates.get("existing"):
            self.update_lookup_cache_object_list("products", {**record, "id": record_id})
        return record_id, success, state_updates


class InvoicesSink(ARSink):
    name = "invoices"
    relation_fields = [
        {"field": "customer_id", "objectName": "customers"},
        {"field": "product_id", "objectName": "products", "path": "$.items[*]"},
    ]

    def preprocess_record(self, record: dict, context: dict) -> dict:
        record = super().preprocess_record(record, context)
        record["scope"] = "REVENUE_RECOGNITION_ONLY"
        return record


class CreditMemosSink(ARSink):
    name = "credit_memos"
    endpoint = "/credit-memos"
    relation_fields = [
        {"field": "customer_id", "objectName": "customers"},
        {"field": "product_id", "objectName": "products", "path": "$.items[*].price"},
    ]


class CreditMemoApplicationsSink(ARSink):
    """Apply a credit memo to an invoice.

    Rillet replaces the memo's whole application set on POST, so the current
    applications are sent along with the new one.
    """

    name = "credit_memo_applications"
    relation_fields = [
        {"field": "credit_memo_id", "objectName": "credit_memos"},
        {"field": "invoice_id", "objectName": "invoices"},
    ]

    def upsert_record(self, record: dict, context: dict):
        if record.get("id"):
            return super().upsert_record(record, context)

        memo_id = record.pop("credit_memo_id")
        memo = self.request_api("GET", endpoint=f"/credit-memos/{memo_id}").json()
        applications = [
            {key: applied[key] for key in ("invoice_id", "amount", "application_date")}
            for applied in memo["applications"]
        ]
        for applied in applications:
            if applied["invoice_id"] != record["invoice_id"]:
                continue
            same_amount = Decimal(applied["amount"]["amount"]) == Decimal(record["amount"]["amount"])
            if same_amount and applied["application_date"] == record["application_date"]:
                return memo_id, True, {"existing": True}
            raise ValueError("Credit memo already has a different application to this invoice")

        self.endpoint = f"/credit-memos/{memo_id}/applications"
        return super().upsert_record({"applications": [*applications, record]}, context)


class InvoicePaymentsSink(ARSink):
    name = "invoice_payments"
    relation_fields = [{"field": "invoice_id", "objectName": "invoices"}]

    def upsert_record(self, record: dict, context: dict):
        self.endpoint = f"/invoices/{record.pop('invoice_id')}/payments"
        return super().upsert_record(record, context)
