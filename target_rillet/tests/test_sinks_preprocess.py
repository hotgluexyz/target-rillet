"""Unit tests for sink preprocess_record methods."""

import json
from copy import deepcopy
from io import StringIO
from typing import Optional, Type
from unittest.mock import MagicMock

import pytest
from hotglue_etl_exceptions import InvalidPayloadError

from target_rillet.client import RilletSink
from target_rillet.sinks import (
    BankTransactionsSink,
    BillPaymentsSink,
    BillsSink,
    ChargesSink,
    FallbackSink,
    JournalsSink,
    ReconcileTransactionsSink,
    ReimbursementsSink,
    VendorCreditsPaymentsSink,
    VendorCreditsSink,
    VendorsSink,
)
from target_rillet.target import TargetRillet


SAMPLE_CONFIG = {
    "api_key": "test-api-key",
}

LOOKUP_CACHE = {
    "accounts": {
        "Office Supplies": "6100",
        "Travel": "6200",
    },
    "accounts_by_id": {
        "acc-1": "6300",
    },
    # Seeded so process_prepaid_lines does not hit the live accounts API.
    "accounts_with_prepaid_account": set(),
    "subsidiaries": {
        "US Entity": "sub-123",
    },
    "vendors": [
        {
            "name": "Acme Corp",
            "id": "vendor-456",
        },
        {   "id": "vendor-1", 
            "name": "Acme Corp 2",
        },
    ],
    "fields": {
        "Department": {
            "id": "field-1",
            "values": [
                {"id": "val-1", "name": "Engineering"},
                {"id": "val-2", "name": "Sales"},
            ],
        },
    },
    "tax_rates": {
        "ZERO": {
            "code": "ZERO",
            "percentage": "0",
            "country": "US",
            "description": "Zero tax",
        },
        "VAT20": {
            "code": "VAT20",
            "percentage": "20",
            "country": "GB",
            "description": "VAT 20%",
        },
    },
    "tax_rates_by_id": {
        "tax-uuid-1": {
            "id": "tax-uuid-1",
            "code": "VAT20",
            "percentage": "20",
            "country": "GB",
            "description": "VAT 20%",
        },
    },
}


def make_sink(
    sink_class: Type[RilletSink],
    stream_name: str,
    config: Optional[dict] = None,
    lookup_cache: Optional[dict] = None,
) -> RilletSink:
    target = TargetRillet(config=config or SAMPLE_CONFIG)
    schema = {"type": "object", "properties": {}}
    sink = sink_class(target, stream_name, schema, [])
    if lookup_cache is not None:
        sink._lookup_cache = lookup_cache
    return sink


class TestJournalsSinkPreprocessRecord:
    def test_maps_journal_entry_to_rillet_payload(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        record = {
            "id": "je-1",
            "journalEntryNumber": "JE-001",
            "currency": "EUR",
            "transactionDate": "2024-03-15",
            "subsidiaryId": "sub-direct",
            "lineItems": [
                {
                    "debitAmount": "100.00",
                    "accountNumber": "1000",
                    "description": "Debit line",
                },
                {
                    "creditAmount": "100.00",
                    "accountName": "Office Supplies",
                },
            ],
        }

        payload = sink.preprocess_record(record, {})

        assert payload == {
            "id": "je-1",
            "name": "JE-001",
            "currency": "EUR",
            "date": "2024-03-15",
            "subsidiary_id": "sub-direct",
            "items": [
                {
                    "amount": {"amount": "100.00", "currency": "EUR"},
                    "account_code": "1000",
                    "side": "DEBIT",
                    "description": "Debit line",
                },
                {
                    "amount": {"amount": "100.00", "currency": "EUR"},
                    "account_code": "6100",
                    "side": "CREDIT",
                },
            ],
        }

    def test_resolves_name_from_number_or_description(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)

        assert (
            sink.preprocess_record(
                {
                    "number": "NUM-1",
                    "transactionDate": "2024-03-15",
                    "lineItems": [{"debitAmount": "1", "accountNumber": "1000"}],
                },
                {},
            )["name"]
            == "NUM-1"
        )
        assert (
            sink.preprocess_record(
                {
                    "description": "Monthly close",
                    "transactionDate": "2024-03-15",
                    "lineItems": [{"debitAmount": "1", "accountNumber": "1000"}],
                },
                {},
            )["name"]
            == "Monthly close"
        )

    def test_defaults_currency_to_usd(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "journalEntryNumber": "JE-002",
                "transactionDate": "2024-03-15",
                "lineItems": [{"debitAmount": "1", "accountNumber": "1000"}],
            },
            {},
        )
        assert payload["currency"] == "USD"

    def test_resolves_subsidiary_from_name(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "journalEntryNumber": "JE-003",
                "transactionDate": "2024-03-15",
                "subsidiaryName": "US Entity",
                "lineItems": [{"debitAmount": "1", "accountNumber": "1000"}],
            },
            {},
        )
        assert payload["subsidiary_id"] == "sub-123"

    def test_resolves_custom_fields_on_line_items(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "journalEntryNumber": "JE-004",
                "transactionDate": "2024-03-15",
                "lineItems": [
                    {
                        "debitAmount": "50",
                        "accountNumber": "1000",
                        "customFields": [
                            {"name": "Department", "value": "Engineering"}
                        ],
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["fields"] == [
            {"field_id": "field-1", "field_value_id": "val-1"},
        ]

    def test_raises_when_name_is_missing(self):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError) as error:
            sink.preprocess_record({"lineItems": []}, {})
        assert str(error.value) == "Enter a journal entry number or description."

    @pytest.mark.parametrize(
        ("line", "message"),
        [
            ({"debitAmount": "10"}, "Each line item needs a GL account."),
            (
                {"accountNumber": "6100", "debitAmount": "0", "creditAmount": "-1"},
                "Each journal line needs a debit or credit amount greater than zero.",
            ),
        ],
    )
    def test_line_validation_error_omits_line_payload(self, line, message):
        sink = make_sink(JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError) as error:
            sink.preprocess_record(
                {
                    "number": "JE-1",
                    "lineItems": [{**line, "description": "private line memo"}],
                },
                {},
            )
        assert str(error.value) == message


class TestBillsSinkPreprocessRecord:
    def test_maps_bill_to_rillet_payload(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        record = {
            "id": "bill-1",
            "vendorId": "vendor-1",
            "billNumber": "BILL-100",
            "issueDate": "2024-01-01",
            "dueDate": "2024-01-31",
            "subsidiaryId": "sub-1",
            "description": "Office supplies",
            "status": "UNPAID",
            "currency": "USD",
            "attachments": [{"url": "https://example.com/file.pdf"}],
            "expenses": [
                {
                    "description": "Supplies",
                    "accountNumber": "6100",
                    "amount": "250.00",
                }
            ],
            "lineItems": [
                {
                    "description": "Shipping",
                    "accountName": "Travel",
                    "amount": "25.00",
                }
            ],
            "customFields": [{"name": "po_number", "value": "PO-99"}],
        }

        payload = sink.preprocess_record(record, {})

        assert payload["id"] == "bill-1"
        assert payload["vendor_id"] == "vendor-1"
        assert payload["expense_number"] == "BILL-100"
        assert payload["bill_date"] == "2024-01-01"
        assert payload["due_date"] == "2024-01-31"
        assert payload["subsidiary_id"] == "sub-1"
        assert payload["description"] == "Office supplies"
        assert payload["status"] == "UNPAID"
        assert payload["attachments"] == [{"url": "https://example.com/file.pdf"}]
        assert payload["po_number"] == "PO-99"
        assert payload["items"] == [
            {
                "description": "Supplies",
                "account_code": "6100",
                "amount": {"amount": "250.00", "currency": "USD"},
            },
            {
                "description": "Shipping",
                "account_code": "6200",
                "amount": {"amount": "25.00", "currency": "USD"},
            },
        ]

    def test_falls_back_to_vendor_name_when_id_is_not_found(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {"vendorId": "missing-vendor", "vendorName": "Acme Corp"}, {}
        )
        assert payload["vendor_id"] == "vendor-456"

    def test_maps_impact_date(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        sink._lookup_cache["accounts_with_prepaid_account"] = set()
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "billNumber": "BILL-100",
                "issueDate": "2024-01-01T00:00:00.000000Z",
                "dueDate": "2024-01-31T00:00:00.000000Z",
                "impactDate": "2026-10-19T00:00:00.000000Z",
                "currency": "USD",
                "expenses": [{"accountNumber": "6100", "amount": "1"}],
            },
            {},
        )
        assert payload["impact_date"] == "2026-10-19T00:00:00.000000Z"
        assert payload["bill_date"] == "2024-01-01T00:00:00.000000Z"

    def test_resolves_subsidiary_from_name_when_id_missing(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "billNumber": "BILL-101",
                "subsidiaryName": "US Entity",
                "expenses": [{"accountNumber": "6100", "amount": "10"}],
            },
            {},
        )
        assert payload["subsidiary_id"] == "sub-123"

    def test_resolves_account_by_id(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "expenses": [{"accountId": "acc-1", "amount": "10"}],
            },
            {},
        )
        assert payload["items"][0]["account_code"] == "6300"

    def test_external_references_via_custom_fields(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        refs = [{"type": "pivot", "id": "inv-1", "url": "https://app.example/inv-1"}]
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "billNumber": "BILL-102",
                "currency": "USD",
                "customFields": [{"name": "external_references", "value": refs}],
                "expenses": [{"accountNumber": "6100", "amount": "10"}],
            },
            {},
        )
        assert payload["external_references"] == refs

    def test_accepts_zero_tax_amount(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "currency": "USD",
                "expenses": [
                    {
                        "accountNumber": "6100",
                        "amount": "10",
                        "taxCode": "ZERO",
                        "taxAmount": 0,
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["tax_rate"]["tax_amount"]["amount"] == 0
        assert payload["items"][0]["tax_rate"]["tax_code"] == "ZERO"

    @pytest.mark.parametrize("tax_fields", [{}, {"taxAmount": None}, {"taxAmount": ""}])
    def test_raises_when_tax_code_without_tax_amount(self, tax_fields):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError) as error:
            sink.preprocess_record(
                {
                    "vendorId": "vendor-1",
                    "currency": "USD",
                    "expenses": [
                        {
                            "accountNumber": "6100",
                            "amount": "10",
                            "taxCode": "VAT20",
                            "description": "private line memo",
                            **tax_fields,
                        }
                    ],
                },
                {},
            )
        assert str(error.value) == (
            "A tax amount is required when a line item has a tax code."
        )


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({}, "Bills: A vendor is required."),
        (
            {"vendorId": "missing-vendor"},
            "Vendor ID 'missing-vendor' was not found in Rillet.",
        ),
        (
            {"vendorId": "missing-vendor", "vendorName": "Unknown Supplier"},
            "Vendor name Unknown Supplier not found in Rillet",
        ),
        (
            {"vendorId": "vendor-1", "expenses": [{"amount": "10"}]},
            "Each line item needs a GL account.",
        ),
    ],
)
def test_bill_validation_message_in_emitted_state(fields, message, monkeypatch, capsys):
    target = TargetRillet(config=dict(SAMPLE_CONFIG))
    monkeypatch.setattr(target, "read_snapshot", lambda _name: None)
    monkeypatch.setattr(
        BillsSink,
        "get_paginated_response",
        MagicMock(return_value=LOOKUP_CACHE["vendors"]),
    )
    upsert = MagicMock()
    monkeypatch.setattr(BillsSink, "upsert_record", upsert)
    singer_messages = [
        {
            "type": "SCHEMA",
            "stream": "Bills",
            "schema": {
                "type": "object",
                "properties": {
                    "externalId": {"type": "string"},
                    "description": {"type": "string"},
                    "vendorId": {"type": "string"},
                    "vendorName": {"type": "string"},
                    "expenses": {"type": "array", "items": {"type": "object"}},
                },
            },
            "key_properties": [],
        },
        {
            "type": "RECORD",
            "stream": "Bills",
            "record": {
                "externalId": "bill-1",
                "description": "private bill memo",
                **fields,
            },
        },
    ]

    target.listen(StringIO("\n".join(map(json.dumps, singer_messages))))

    state_output = capsys.readouterr().out
    assert "private bill memo" not in state_output
    state = json.loads(state_output)
    [bookmark] = state["bookmarks"]["Bills"]
    assert bookmark["success"] is False
    assert bookmark["externalId"] == "bill-1"
    assert bookmark["error"] == message
    upsert.assert_not_called()


@pytest.mark.parametrize(
    ("sink_class", "message"),
    [
        (ChargesSink, "Charges: A vendor is required."),
        (ReimbursementsSink, "Reimbursements: A vendor is required."),
        (VendorCreditsSink, "Vendor credits: A vendor is required."),
    ],
)
def test_missing_vendor_message_names_each_fallback_record_type(sink_class, message):
    sink = make_sink(sink_class, sink_class.name, lookup_cache=LOOKUP_CACHE)
    with pytest.raises(ValueError) as error:
        sink.preprocess_record({}, {})
    assert str(error.value) == message


class TestFallbackSinkPreprocessRecord:
    def test_missing_vendor_message_with_singular_stream_name(self):
        sink = make_sink(FallbackSink, "vendor_credit", lookup_cache=LOOKUP_CACHE)
        sink.lookup_vendor = True
        with pytest.raises(ValueError) as error:
            sink.preprocess_record({}, {})
        assert str(error.value) == "Vendor credit: A vendor is required."

    def test_preserves_existing_subsidiary_id(self):
        sink = make_sink(FallbackSink, "custom-stream", lookup_cache=LOOKUP_CACHE)
        record = {"subsidiary_id": "sub-existing", "amount": "100"}

        payload = sink.preprocess_record(record, {})

        assert payload["subsidiary_id"] == "sub-existing"
        assert payload["amount"] == "100"

    def test_resolves_subsidiary_from_subsidiary_id_field(self):
        sink = make_sink(FallbackSink, "custom-stream", lookup_cache=LOOKUP_CACHE)
        record = {"subsidiaryId": "sub-from-id"}

        payload = sink.preprocess_record(record, {})

        assert payload["subsidiary_id"] == "sub-from-id"

    def test_resolves_subsidiary_from_name(self):
        sink = make_sink(FallbackSink, "custom-stream", lookup_cache=LOOKUP_CACHE)
        record = {"subsidiaryName": "US Entity"}

        payload = sink.preprocess_record(record, {})

        assert payload["subsidiary_id"] == "sub-123"


class TestBankTransactionsSinkPreprocessRecord:
    def test_preprocess_pops_subsidiary_id_after_resolution(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        payload = sink.preprocess_record(
            {"bank_account_id": "ba-1", "subsidiaryName": "US Entity"},
            {},
        )
        assert payload["bank_account_id"] == "ba-1"
        assert "subsidiary_id" not in payload

    def test_preprocess_raises_when_matching_record_failed(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        sink._target._latest_state = {
            "bookmarks": {
                "reimbursements": [
                    {"externalId": "ext-1", "success": False, "error": "invalid"},
                ],
            }
        }
        with pytest.raises(ValueError, match="matching record failed"):
            sink.preprocess_record(
                {
                    "bank_account_id": "ba-1",
                    "external_references": [{"type": "Navan-Hotglue", "id": "ext-1"}],
                },
                {},
            )

    def test_preprocess_converts_net_amount_when_flagged(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        sink._target._record_exchange_rates = {
            "ext-fx": {
                "base": "USD",
                "target": "GBP",
                "rate": "0.75",
                "date": "2026-09-24",
            }
        }
        payload = sink.preprocess_record(
            {
                "bank_account_id": "ba-gbp",
                "process_transaction_exchange_rate": True,
                "net_amount": {"amount": -100.0, "currency": "USD"},
                "external_references": [{"type": "Navan-Hotglue", "id": "ext-fx"}],
            },
            {},
        )

        assert payload["net_amount"] == {
            "amount": -75.0,
            "currency": "GBP",
        }
        assert "process_transaction_exchange_rate" not in payload

    def test_preprocess_fails_when_exchange_rate_missing(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        with pytest.raises(ValueError, match="requires exchange rate conversion"):
            sink.preprocess_record(
                {
                    "bank_account_id": "ba-gbp",
                    "process_transaction_exchange_rate": True,
                    "net_amount": {"amount": -100.0, "currency": "USD"},
                    "external_references": [
                        {"type": "Navan-Hotglue", "id": "ext-no-rate"}
                    ],
                },
                {},
            )

    def test_preprocess_fails_when_exchange_rate_pair_unsupported(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        sink._target._record_exchange_rates = {
            "ext-fx": {
                "base": "EUR",
                "target": "CAD",
                "rate": "1.5",
                "date": "2026-09-24",
            }
        }
        with pytest.raises(ValueError, match="does not match"):
            sink.preprocess_record(
                {
                    "bank_account_id": "ba-gbp",
                    "process_transaction_exchange_rate": True,
                    "net_amount": {"amount": -100.0, "currency": "USD"},
                    "external_references": [{"type": "Navan-Hotglue", "id": "ext-fx"}],
                },
                {},
            )

    def test_preprocess_leaves_net_amount_unflagged(self):
        sink = make_sink(
            BankTransactionsSink, "bank-transactions", lookup_cache=LOOKUP_CACHE
        )
        payload = sink.preprocess_record(
            {
                "bank_account_id": "ba-usd",
                "net_amount": {"amount": -50.0, "currency": "USD"},
                "external_references": [{"type": "Navan-Hotglue", "id": "ext-same"}],
            },
            {},
        )

        assert payload["net_amount"] == {
            "amount": -50.0,
            "currency": "USD",
        }


class TestChargesSinkExchangeRateCache:
    def test_upsert_stashes_exchange_rate_on_target(self, monkeypatch):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)

        class FakeResponse:
            def json(self):
                return {
                    "id": "ch-1",
                    "exchange_rate": {
                        "base": "USD",
                        "target": "GBP",
                        "rate": "0.75",
                    },
                }

        monkeypatch.setattr(
            sink,
            "request_api",
            lambda *args, **kwargs: FakeResponse(),
        )

        record_id, success, _ = sink.upsert_record(
            {
                "vendor_id": "vendor-1",
                "subsidiary_id": "sub-uk",
                "items": [],
                "external_references": [{"type": "Navan-Hotglue", "id": "navan-1"}],
            },
            {},
        )

        assert record_id == "ch-1"
        assert success is True
        assert sink._target._record_exchange_rates["navan-1"]["rate"] == "0.75"


class TestReimbursementsSinkExchangeRateCache:
    def test_upsert_stashes_exchange_rate_on_target(self, monkeypatch):
        sink = make_sink(
            ReimbursementsSink, "reimbursements", lookup_cache=LOOKUP_CACHE
        )

        class FakeResponse:
            def json(self):
                return {
                    "id": "reimb-1",
                    "exchange_rate": {
                        "base": "USD",
                        "target": "GBP",
                        "rate": "0.75",
                    },
                }

        monkeypatch.setattr(
            sink,
            "request_api",
            lambda *args, **kwargs: FakeResponse(),
        )

        record_id, success, _ = sink.upsert_record(
            {
                "vendor_id": "vendor-1",
                "subsidiary_id": "sub-uk",
                "items": [],
                "external_references": [{"type": "Navan-Hotglue", "id": "navan-reimb-1"}],
            },
            {},
        )

        assert record_id == "reimb-1"
        assert success is True
        assert sink._target._record_exchange_rates["navan-reimb-1"]["rate"] == "0.75"


class TestChargesSinkPreprocessRecord:
    def test_resolves_line_item_accounts(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        record = {
            "vendor_id": "vendor-1",
            "subsidiaryId": "sub-1",
            "items": [
                {
                    "accountName": "Office Supplies",
                    "accountNumber": "9999",
                    "accountId": "acc-1",
                    "amount": "75.00",
                },
                {"accountName": "Travel", "amount": "25.00"},
                {"accountId": "acc-1", "amount": "30.00"},
                {"account_code": "5000", "amount": "10.00"},
            ],
        }

        payload = sink.preprocess_record(record, {})

        assert payload["subsidiary_id"] == "sub-1"
        assert payload["items"][0]["account_code"] == "9999"
        assert "accountNumber" not in payload["items"][0]
        assert "accountName" not in payload["items"][0]
        assert "accountId" not in payload["items"][0]
        assert payload["items"][1]["account_code"] == "6200"
        assert "accountName" not in payload["items"][1]
        assert payload["items"][2]["account_code"] == "6300"
        assert "accountId" not in payload["items"][2]
        assert payload["items"][3]["account_code"] == "5000"

    def test_resolves_header_credit_card_account_id(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "credit_card_account_id": "acc-1",
                "items": [{"account_code": "6100", "amount": "10.00"}],
            },
            {},
        )
        assert payload["credit_card_account_code"] == "6300"
        assert "credit_card_account_id" not in payload

    def test_raises_hg_error_on_preprocess(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError, match="Failed to parse amortization date"):
            sink.preprocess_record(
                {
                    "vendor_id": "missing-vendor",
                    "subsidiaryId": "sub-1",
                    "hg_error": (
                        "Failed to parse amortization date for transaction txn-1: "
                        "field 'Service/Event Dates' value 'bad' with format "
                        "'%b %d-%d, %Y': boom"
                    ),
                    "items": [
                        {
                            "account_code": "60214",
                            "amount": {"amount": "10.00", "currency": "USD"},
                        }
                    ],
                },
                {},
            )

    def test_resolves_line_tax_code(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "currency": "EUR",
                "items": [
                    {
                        "account_code": "60212",
                        "amount": {"amount": "41.66", "currency": "EUR"},
                        "taxCode": "tax-uuid-1",
                        "taxAmount": "8.33",
                        "taxInclusive": False,
                    }
                ],
            },
            {},
        )
        line = payload["items"][0]
        assert "taxCode" not in line
        assert "taxAmount" not in line
        assert line["tax_rate"] == {
            "tax_code": "VAT20",
            "coverage": "EXCLUSIVE",
            "tax_amount": {"amount": "8.33", "currency": "EUR"},
            "percentage": "20",
            "country": "GB",
            "description": "VAT 20%",
            "type": "VAT",
        }

    def test_resolves_name_value_line_fields(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "items": [
                    {
                        "account_code": "60214",
                        "amount": {"amount": "10.00", "currency": "USD"},
                        "fields": [{"name": "Department", "value": "Engineering"}],
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["fields"] == [
            {"field_id": "field-1", "field_value_id": "val-1"},
        ]

    def test_leaves_airbase_style_line_fields_unchanged(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=LOOKUP_CACHE)
        airbase_fields = [
            {"field_id": "field-1", "field_value_id": "val-1"},
        ]
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "items": [
                    {
                        "account_code": "60214",
                        "amount": {"amount": "10.00", "currency": "USD"},
                        "fields": airbase_fields,
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["fields"] == airbase_fields


class TestReconcileTransactionsSink:
    def test_relation_fields_resolve_id_lists_from_target_state(self):
        sink = make_sink(
            ReconcileTransactionsSink, "reconcile-transactions", lookup_cache={}
        )
        sink._target._latest_state = {
            "bookmarks": {
                "bank-transactions": [
                    {"externalId": "ext-txn", "id": "bt-uuid-1", "success": True},
                ],
                "charges": [
                    {"externalId": "ext-charge", "id": "ch-uuid-1", "success": True},
                ],
                "reimbursements": [
                    {"externalId": "ext-reimb", "id": "re-uuid-1", "success": True},
                ],
                "Bills": [
                    {"externalId": "ext-bill", "id": "bill-uuid-1", "success": True},
                ],
            }
        }

        payload = sink._target.get_record_id(
            sink.name,
            {
                "transaction_ids": ["ext-txn"],
                "charge_ids": ["ext-charge"],
                "reimbursement_ids": ["ext-reimb"],
                "bill_ids": ["ext-bill"],
            },
            sink.relation_fields,
        )

        assert payload == {
            "transaction_ids": ["bt-uuid-1"],
            "charge_ids": ["ch-uuid-1"],
            "reimbursement_ids": ["re-uuid-1"],
            "bill_ids": ["bill-uuid-1"],
        }

    def test_relation_fields_leave_unresolved_external_ids(self):
        sink = make_sink(
            ReconcileTransactionsSink, "reconcile-transactions", lookup_cache={}
        )
        sink._target._latest_state = {
            "bookmarks": {
                "charges": [
                    {"externalId": "navan-1", "id": "ch-uuid-1", "success": True},
                ],
            }
        }

        payload = sink._target.get_record_id(
            sink.name,
            {
                "transaction_ids": ["navan-1"],
                "charge_ids": ["navan-1"],
            },
            sink.relation_fields,
        )

        assert payload["transaction_ids"] == ["navan-1"]
        assert payload["charge_ids"] == ["ch-uuid-1"]

    def test_upsert_posts_payload_and_returns_synthetic_id(self, monkeypatch):
        sink = make_sink(
            ReconcileTransactionsSink, "reconcile-transactions", lookup_cache={}
        )
        calls = []

        class FakeResponse:
            status_code = 204
            text = ""

        def fake_request(method, url, json=None, headers=None, **kwargs):
            calls.append(
                {
                    "method": method,
                    "url": url,
                    "json": json,
                }
            )
            return FakeResponse()

        monkeypatch.setattr(
            "target_rillet.sinks.requests.request", fake_request
        )
        monkeypatch.setattr(sink, "validate_response", lambda response: None)

        payload = {
            "id": "navan-txn-1",
            "transaction_ids": ["bt-uuid-1"],
            "reimbursement_ids": ["re-uuid-1"],
        }
        record_id, success, state_updates = sink.upsert_record(payload, {})

        assert record_id == "navan-txn-1"
        assert success is True
        assert state_updates == {}
        assert calls == [
            {
                "method": "POST",
                "url": f"{sink.get_base_url()}/bank-transactions/reconcile/transactions",
                "json": {
                    "transaction_ids": ["bt-uuid-1"],
                    "reimbursement_ids": ["re-uuid-1"],
                },
            }
        ]

    def test_upsert_skips_entries_already_settled(self, monkeypatch):
        sink = make_sink(
            ReconcileTransactionsSink, "reconcile-transactions", lookup_cache={}
        )

        class FakeResponse:
            status_code = 400
            text = (
                '{"type":"https://rillet.com/exception/entries_already_settled",'
                '"title":"EntriesAlreadySettled","status":400,'
                '"detail":"Match operation not allowed. All entries are already '
                'fully paid or reconciled and have no amount due: [ch-1]."}'
            )

        monkeypatch.setattr(
            "target_rillet.sinks.requests.request",
            lambda *args, **kwargs: FakeResponse(),
        )

        record_id, success, state_updates = sink.upsert_record(
            {
                "id": "navan-txn-1",
                "transaction_ids": ["bt-1"],
                "charge_ids": ["ch-1"],
            },
            {},
        )

        assert record_id == "navan-txn-1"
        assert success is True
        assert state_updates == {"existing": True}

    def test_upsert_skips_when_matching_record_failed(self, monkeypatch):
        sink = make_sink(
            ReconcileTransactionsSink, "reconcile-transactions", lookup_cache={}
        )
        sink._target._latest_state = {
            "bookmarks": {
                "charges": [
                    {"externalId": "navan-txn-1", "success": False, "error": "prepaid"},
                ],
            }
        }
        calls = []

        monkeypatch.setattr(
            "target_rillet.sinks.requests.request",
            lambda *args, **kwargs: calls.append(True) or None,
        )

        record_id, success, state_updates = sink.upsert_record(
            {
                "id": "navan-txn-1",
                "transaction_ids": ["navan-txn-1"],
                "charge_ids": ["navan-txn-1"],
            },
            {},
        )

        assert record_id == "navan-txn-1"
        assert success is True
        assert state_updates == {"existing": True}
        assert calls == []

    def test_relation_fields_declare_list_value_type(self):
        assert all(
            relation.get("valueType") == "list"
            for relation in ReconcileTransactionsSink.relation_fields
        )

    def test_get_sink_class_resolves_reconcile_stream(self):
        target = TargetRillet(config=SAMPLE_CONFIG)
        assert target.get_sink_class("reconcile-transactions") is ReconcileTransactionsSink


class TestReimbursementsSinkPreprocessRecord:
    def test_inherits_fallback_subsidiary_resolution(self):
        sink = make_sink(
            ReimbursementsSink, "reimbursements", lookup_cache=LOOKUP_CACHE
        )
        payload = sink.preprocess_record(
            {"vendor_id": "vendor-1", "subsidiaryId": "sub-99", "items": []},
            {},
        )
        assert payload["subsidiary_id"] == "sub-99"

    def test_resolves_name_value_line_fields(self):
        sink = make_sink(
            ReimbursementsSink, "reimbursements", lookup_cache=LOOKUP_CACHE
        )
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "items": [
                    {
                        "account_code": "60214",
                        "amount": {"amount": "10.00", "currency": "USD"},
                        "fields": [{"name": "Department", "value": "Sales"}],
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["fields"] == [
            {"field_id": "field-1", "field_value_id": "val-2"},
        ]


class TestVendorCreditsSinkPreprocessRecord:
    def test_raises_when_vendor_id_is_not_found(self):
        sink = make_sink(VendorCreditsSink, "vendor-credits", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError) as error:
            sink.preprocess_record({"vendor_id": "missing-vendor"}, {})
        assert str(error.value) == "Vendor ID 'missing-vendor' was not found in Rillet."

    def test_inherits_fallback_subsidiary_resolution(self):
        sink = make_sink(VendorCreditsSink, "vendor-credits", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {"vendor_id": "vendor-1", "subsidiaryName": "US Entity"},
            {},
        )
        assert payload["subsidiary_id"] == "sub-123"

    def test_resolves_line_account_tax_and_fields(self):
        sink = make_sink(VendorCreditsSink, "vendor-credits", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-123",
                "currency": "EUR",
                "line_items": [
                    {
                        "description": "Apples",
                        "accountId": "acc-1",
                        "amount": {"amount": "50.0", "currency": "EUR"},
                        "taxCode": "tax-uuid-1",
                        "taxAmount": "3.0",
                        "fields": [{"name": "Department", "value": "Sales"}],
                    }
                ],
            },
            {},
        )
        line = payload["line_items"][0]
        assert line["account_code"] == "6300"
        assert "accountId" not in line
        assert line["tax_rate"]["tax_code"] == "VAT20"
        assert line["tax_rate"]["coverage"] == "EXCLUSIVE"
        assert line["tax_rate"]["tax_amount"] == {"amount": "3.0", "currency": "EUR"}
        assert line["tax_rate"]["percentage"] == "20"
        assert line["tax_rate"]["type"] == "VAT"
        assert line["fields"] == [{"field_id": "field-1", "field_value_id": "val-2"}]

    def test_raises_when_tax_code_without_tax_amount(self):
        sink = make_sink(VendorCreditsSink, "vendor-credits", lookup_cache=LOOKUP_CACHE)
        with pytest.raises(ValueError) as error:
            sink.preprocess_record(
                {
                    "vendor_id": "vendor-1",
                    "currency": "USD",
                    "line_items": [
                        {
                            "account_code": "6100",
                            "taxCode": "ZERO",
                            "description": "private line memo",
                        }
                    ],
                },
                {},
            )
        assert str(error.value) == (
            "A tax amount is required when a line item has a tax code."
        )


class TestResolveTaxRateById:
    def test_map_line_taxes_accepts_tax_rate_uuid(self):
        sink = make_sink(VendorCreditsSink, "vendor-credits", lookup_cache=LOOKUP_CACHE)
        line = sink.map_line_taxes(
            {"taxCode": "tax-uuid-1", "taxAmount": "4.00"},
            "EUR",
        )
        assert line["tax_rate"]["tax_code"] == "VAT20"
        assert line["tax_rate"]["country"] == "GB"

    def test_bills_sink_resolves_tax_uuid_to_code(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "subsidiaryId": "sub-123",
                "currency": "USD",
                "lineItems": [
                    {
                        "description": "Item",
                        "accountId": "acc-1",
                        "amount": 100,
                        "taxCode": "tax-uuid-1",
                        "taxAmount": "20",
                    }
                ],
            },
            {},
        )
        assert payload["items"][0]["tax_rate"]["tax_code"] == "VAT20"


class TestVendorsSinkPreprocessRecord:
    def test_sets_id_from_vendor_cache_lookup(self):
        sink = make_sink(VendorsSink, "vendors", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {"name": "Acme Corp", "subsidiaryId": "sub-1"},
            {},
        )
        assert payload["id"] == "vendor-456"
        assert payload["subsidiary_id"] == "sub-1"

    def test_does_not_set_id_when_vendor_not_in_cache(self):
        sink = make_sink(VendorsSink, "vendors", lookup_cache=LOOKUP_CACHE)
        payload = sink.preprocess_record(
            {"name": "New Vendor Inc", "subsidiaryId": "sub-1"},
            {},
        )
        assert "id" not in payload
        assert payload["name"] == "New Vendor Inc"


class TestResolveCustomFields:
    def test_creates_missing_value_and_updates_cache(self):
        cache = deepcopy(LOOKUP_CACHE)
        sink = make_sink(
            ChargesSink,
            "charges",
            config={**SAMPLE_CONFIG, "create_missing_field_values": True},
            lookup_cache=cache,
        )
        created_value = {"id": "val-new", "name": "Navan-Dept-X"}
        sink.request_api = MagicMock(
            return_value=MagicMock(
                json=MagicMock(
                    return_value={
                        "id": "field-1",
                        "name": "Department",
                        "values": [
                            {"id": "val-1", "name": "Engineering"},
                            {"id": "val-2", "name": "Sales"},
                            created_value,
                        ],
                    }
                )
            )
        )

        resolved = sink._resolve_custom_fields(
            [{"name": "Department", "value": "Navan-Dept-X"}]
        )

        assert resolved == [{"field_id": "field-1", "field_value_id": "val-new"}]
        sink.request_api.assert_called_once_with(
            "POST",
            endpoint="/fields/field-1/values",
            request_data={"name": "Navan-Dept-X"},
        )
        assert created_value in sink._lookup_cache["fields"]["Department"]["values"]
        # Second resolve hits the updated cache (no extra create).
        sink.request_api.reset_mock()
        assert sink._resolve_custom_fields(
            [{"name": "Department", "value": "Navan-Dept-X"}]
        ) == [{"field_id": "field-1", "field_value_id": "val-new"}]
        sink.request_api.assert_not_called()

    def test_skips_missing_value_when_flag_disabled(self, caplog):
        sink = make_sink(ChargesSink, "charges", lookup_cache=deepcopy(LOOKUP_CACHE))
        sink.request_api = MagicMock()

        with caplog.at_level("WARNING"):
            resolved = sink._resolve_custom_fields(
                [{"name": "Department", "value": "Navan-Dept-X"}]
            )

        assert resolved == []
        sink.request_api.assert_not_called()
        assert "Field value Navan-Dept-X for field Department not found" in caplog.text

    def test_skips_missing_field_definition(self, caplog):
        sink = make_sink(ChargesSink, "charges", lookup_cache=deepcopy(LOOKUP_CACHE))
        sink.request_api = MagicMock()

        with caplog.at_level("WARNING"):
            resolved = sink._resolve_custom_fields(
                [{"name": "Unknown Field", "value": "Anything"}]
            )

        assert resolved == []
        sink.request_api.assert_not_called()
        assert "Field name Unknown Field not found" in caplog.text

    def test_passthrough_already_resolved_ids(self):
        sink = make_sink(ChargesSink, "charges", lookup_cache=deepcopy(LOOKUP_CACHE))
        sink.request_api = MagicMock()
        resolved = sink._resolve_custom_fields(
            [{"field_id": "field-1", "field_value_id": "val-1"}]
        )
        assert resolved == [{"field_id": "field-1", "field_value_id": "val-1"}]
        sink.request_api.assert_not_called()

    def test_exact_match_wins_over_hierarchy_leaf(self):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"]["Department"]["values"] = [
            {"id": "val-finance", "name": "Finance", "deactivated": False},
            {
                "id": "val-ga-finance",
                "name": "General & Administrative: Finance",
                "deactivated": False,
            },
        ]
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        resolved = sink._resolve_custom_fields(
            [{"name": "Department", "value": "Finance"}]
        )
        assert resolved == [{"field_id": "field-1", "field_value_id": "val-finance"}]

    def test_trimmed_full_name_wins_over_hierarchy_leaf(self):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"]["Department"]["values"] = [
            {"id": "val-finance", "name": "Finance", "deactivated": False},
            {
                "id": "val-ga-finance",
                "name": "General & Administrative: Finance",
                "deactivated": False,
            },
        ]
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        resolved = sink._resolve_custom_fields(
            [{"name": "Department", "value": " Finance "}]
        )
        assert resolved == [{"field_id": "field-1", "field_value_id": "val-finance"}]

    def test_hierarchy_leaf_match_after_split_and_strip(self):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"]["Department"]["values"] = [
            {
                "id": "val-ga-finance",
                "name": "General & Administrative: Finance",
                "deactivated": False,
            },
            {
                "id": "val-sales",
                "name": "Sales & Marketing: Sales : New Sales",
                "deactivated": False,
            },
        ]
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        resolved = sink._resolve_custom_fields(
            [
                {"name": "Department", "value": "Finance"},
                {"name": "Department", "value": " New Sales "},
            ]
        )
        assert resolved == [
            {"field_id": "field-1", "field_value_id": "val-ga-finance"},
            {"field_id": "field-1", "field_value_id": "val-sales"},
        ]

    def test_multi_segment_incoming_matches_hierarchy_suffix(self):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"]["Department"]["values"] = [
            {
                "id": "val-ga-admin",
                "name": "General & Administrative: G&A: Administration",
                "deactivated": False,
            },
            {
                "id": "val-cx-admin",
                "name": "Customer Experience: CX: Administration",
                "deactivated": False,
            },
        ]
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        resolved = sink._resolve_custom_fields(
            [{"name": "Department", "value": "G&A: Administration"}]
        )
        assert resolved == [{"field_id": "field-1", "field_value_id": "val-ga-admin"}]

    @pytest.mark.parametrize(
        ("field_name", "value", "display_name", "display_value"),
        [
            ("Department", "Finance", "Department", "Finance"),
            ("D" * 80, "F" * 80, "D" * 80, "F" * 80),
            ("D" * 200, "F" * 200, "D" * 79 + "…", "F" * 79 + "…"),
        ],
        ids=["short", "at-limit", "over-limit"],
    )
    def test_multi_match_hierarchy_leaf_raises(
        self, field_name, value, display_name, display_value
    ):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"][field_name] = {
            "id": "field-1",
            "values": [
                {"id": "val-1", "name": f"General & Administrative: {value}"},
                {"id": "val-2", "name": f"Corporate: {value}"},
            ],
        }
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        sink.request_api = MagicMock()

        with pytest.raises(ValueError) as error:
            sink._resolve_custom_fields([{"name": field_name, "value": value}])
        assert str(error.value) == (
            f'"{display_value}" matches more than one value of the '
            f"{display_name} field in Rillet."
        )

        sink.request_api.assert_not_called()

    def test_unknown_value_still_skips_when_create_disabled(self, caplog):
        cache = deepcopy(LOOKUP_CACHE)
        cache["fields"]["Department"]["values"] = [
            {
                "id": "val-ga-finance",
                "name": "General & Administrative: Finance",
                "deactivated": False,
            },
        ]
        sink = make_sink(ChargesSink, "charges", lookup_cache=cache)
        sink.request_api = MagicMock()

        with caplog.at_level("WARNING"):
            resolved = sink._resolve_custom_fields(
                [{"name": "Department", "value": "Human Resources"}]
            )

        assert resolved == []
        sink.request_api.assert_not_called()
        assert "Field value Human Resources for field Department not found" in caplog.text

    def test_non_string_value_skips_when_create_disabled(self, caplog):
        sink = make_sink(ChargesSink, "charges", lookup_cache=deepcopy(LOOKUP_CACHE))
        sink.request_api = MagicMock()

        with caplog.at_level("WARNING"):
            resolved = sink._resolve_custom_fields(
                [{"name": "Department", "value": 42}]
            )

        assert resolved == []
        sink.request_api.assert_not_called()
        assert "Field value 42 for field Department not found" in caplog.text


class TestUpdateLookupCacheObjectList:
    def test_updates_cached_vendor_by_id(self):
        sink = make_sink(
            VendorsSink,
            "vendors",
            lookup_cache={"vendors": [{"id": "vendor-1", "name": "Acme Corp"}]},
        )
        sink.update_lookup_cache_object_list(
            "vendors",
            {"id": "vendor-1", "name": "Acme Corp", "email": "a@acme.com"},
        )
        vendors = sink._lookup_cache["vendors"]
        assert len(vendors) == 1
        assert vendors[0]["email"] == "a@acme.com"
        assert (
            len(sink.lookup_in_cache_object_list("vendors", "name", "Acme Corp")) == 1
        )

    def test_appends_when_vendor_id_is_new(self):
        sink = make_sink(
            VendorsSink,
            "vendors",
            lookup_cache={"vendors": [{"id": "vendor-1", "name": "Acme Corp"}]},
        )
        sink.update_lookup_cache_object_list(
            "vendors",
            {"id": "vendor-2", "name": "New Vendor"},
        )
        vendors = sink._lookup_cache["vendors"]
        assert [vendor["id"] for vendor in vendors] == ["vendor-1", "vendor-2"]


class TestValidateResponse:
    def test_problem_details_error_is_cleaned(self):
        sink = make_sink(FallbackSink, "fallback")

        class FakeResponse:
            status_code = 409
            text = ""

            def json(self):
                return {
                    "type": "https://rillet.com/exception/cash_transaction_reconciled",
                    "title": "CashTransactionReconciled",
                    "status": 409,
                    "detail": "Operation not allowed for reconciled cash transaction: abc",
                }

        with pytest.raises(InvalidPayloadError) as exc_info:
            sink.validate_response(FakeResponse())

        assert str(exc_info.value) == (
            "Operation not allowed for reconciled cash transaction: abc"
            " - See: https://rillet.com/exception/cash_transaction_reconciled"
        )


class TestVendorCreditsPaymentsSink:
    def test_relation_fields_include_vendor_id(self):
        assert {
            "field": "vendor_id",
            "objectName": "vendors",
        } in VendorCreditsPaymentsSink.relation_fields

    def test_relation_fields_rewrite_spendesk_vendor_id_from_same_job_bookmark(self):
        sink = make_sink(
            VendorCreditsPaymentsSink, "vendor_credit_payments", lookup_cache={}
        )
        sink._target._latest_state = {
            "bookmarks": {
                "vendors": [
                    {
                        "externalId": "jcddz5cwmg4pfn",
                        "id": "01a250e3-f2bf-715b-835c-b7d105128a56",
                        "success": True,
                    },
                ],
            }
        }

        payload = sink._target.get_record_id(
            sink.name,
            {
                "vendor_id": "jcddz5cwmg4pfn",
                "vendor_credit_id": "vc-1",
            },
            sink.relation_fields,
        )

        assert payload["vendor_id"] == "01a250e3-f2bf-715b-835c-b7d105128a56"

    def test_relation_fields_leave_rillet_vendor_uuid_unchanged(self):
        sink = make_sink(
            VendorCreditsPaymentsSink, "vendor_credit_payments", lookup_cache={}
        )
        sink._target._latest_state = {
            "bookmarks": {
                "vendors": [
                    {
                        "externalId": "jcddz5cwmg4pfn",
                        "id": "01a250e3-f2bf-715b-835c-b7d105128a56",
                        "success": True,
                    },
                ],
            }
        }

        payload = sink._target.get_record_id(
            sink.name,
            {"vendor_id": "01a250e3-f2bf-715b-835c-b7d105128a56"},
            sink.relation_fields,
        )

        assert payload["vendor_id"] == "01a250e3-f2bf-715b-835c-b7d105128a56"

    def test_passthrough_when_bill_id_present(self):
        sink = make_sink(VendorCreditsPaymentsSink, "vendor_credit_payments")
        payload = sink.preprocess_record(
            {
                "vendor_credit_id": "vc-1",
                "bill_id": "bill-1",
                "amount": {"amount": "50.00", "currency": "EUR"},
            },
            {},
        )
        assert payload["vendor_credit_id"] == "vc-1"
        assert payload["applications"][0]["bill_id"] == "bill-1"
        assert "bill_expense_number" not in payload["applications"][0]

    def test_resolves_bill_id_from_expense_number(self):
        sink = make_sink(
            VendorCreditsPaymentsSink,
            "vendor_credit_payments",
            lookup_cache={
                "bills": [
                    {
                        "id": "rillet-bill-1",
                        "expense_number": "INV-9",
                        "vendor_id": "vend-1",
                        "subsidiary_id": "sub-1",
                    }
                ]
            },
        )
        payload = sink.preprocess_record(
            {
                "vendor_credit_id": "vc-1",
                "bill_expense_number": "INV-9",
                "vendor_id": "vend-1",
                "subsidiary_id": "sub-1",
                "amount": {"amount": "50.00", "currency": "EUR"},
            },
            {},
        )
        assert payload["applications"][0]["bill_id"] == "rillet-bill-1"
        assert "bill_expense_number" not in payload["applications"][0]
        assert "vendor_id" not in payload["applications"][0]

    def test_uses_shared_bills_lookup_cache(self):
        sink = make_sink(
            VendorCreditsPaymentsSink,
            "vendor_credit_payments",
            lookup_cache={
                "bills": [
                    {
                        "id": "rillet-bill-1",
                        "expense_number": "INV-9",
                        "vendor_id": "vend-1",
                        "subsidiary_id": "sub-1",
                    }
                ]
            },
        )
        sink._refresh_lookup_cache = MagicMock(
            side_effect=AssertionError("should use seeded bills cache")
        )
        sink.preprocess_record(
            {
                "vendor_credit_id": "vc-1",
                "bill_expense_number": "INV-9",
                "vendor_id": "vend-1",
                "subsidiary_id": "sub-1",
            },
            {},
        )
        sink.preprocess_record(
            {
                "vendor_credit_id": "vc-2",
                "bill_expense_number": "INV-9",
                "vendor_id": "vend-1",
                "subsidiary_id": "sub-1",
            },
            {},
        )

    def test_ambiguous_expense_number_raises(self):
        sink = make_sink(
            VendorCreditsPaymentsSink,
            "vendor_credit_payments",
            lookup_cache={
                "bills": [
                    {
                        "id": "b1",
                        "expense_number": "INV-9",
                        "vendor_id": "vend-1",
                        "subsidiary_id": "sub-1",
                    },
                    {
                        "id": "b2",
                        "expense_number": "INV-9",
                        "vendor_id": "vend-1",
                        "subsidiary_id": "sub-1",
                    },
                ]
            },
        )
        with pytest.raises(InvalidPayloadError, match="Could not uniquely resolve bill"):
            sink.preprocess_record(
                {
                    "vendor_credit_id": "vc-1",
                    "bill_expense_number": "INV-9",
                    "vendor_id": "vend-1",
                    "subsidiary_id": "sub-1",
                },
                {},
            )

    def test_missing_bill_id_and_lookup_keys_raises(self):
        sink = make_sink(VendorCreditsPaymentsSink, "vendor_credit_payments")
        with pytest.raises(InvalidPayloadError, match="bill_id is required"):
            sink.preprocess_record({"vendor_credit_id": "vc-1"}, {})


ROLL_PERIODS = [
    {"start": "2025-03-01", "end": "2025-03-31", "status": "CLOSED"},
    {"start": "2025-04-01", "end": "2025-04-30", "status": "CLOSED"},
    {"start": "2025-05-01", "end": "2025-05-31", "status": "OPEN"},
    {"start": "2025-06-01", "end": "2025-06-30", "status": "OPEN"},
]

class TestRollToNextOpenPeriodImpactDate:
    def test_disabled_leaves_impact_date_unchanged(self):
        sink = make_sink(BillsSink, "Bills", lookup_cache=LOOKUP_CACHE)
        impact = "2025-04-15T00:00:00.000000Z"
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "issueDate": "2024-01-01",
                "impactDate": impact,
                "expenses": [{"accountNumber": "6100", "amount": "1"}],
            },
            {},
        )
        assert payload["impact_date"] == impact

    def test_open_period_leaves_impact_date_unchanged(self):
        sink = make_sink(
            BillsSink, "Bills", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = ROLL_PERIODS
        impact = "2025-05-10T00:00:00.000000Z"
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "issueDate": "2024-01-01",
                "impactDate": impact,
                "roll_to_next_open_period": True,
                "expenses": [{"accountNumber": "6100", "amount": "1"}],
            },
            {},
        )
        assert payload["impact_date"] == impact

    def test_closed_period_rolls_bill_impact_date_preserves_bill_date(self):
        sink = make_sink(
            BillsSink, "Bills", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = ROLL_PERIODS
        payload = sink.preprocess_record(
            {
                "vendorId": "vendor-1",
                "issueDate": "2025-04-01T00:00:00.000000Z",
                "impactDate": "2025-04-15T00:00:00.000000Z",
                "roll_to_next_open_period": True,
                "expenses": [{"accountNumber": "6100", "amount": "1"}],
            },
            {},
        )
        assert payload["impact_date"] == "2025-05-01"
        assert payload["bill_date"] == "2025-04-01T00:00:00.000000Z"

    def test_closed_period_rolls_charge_impact_date_preserves_charge_date(self):
        sink = make_sink(
            ChargesSink, "charges", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = ROLL_PERIODS
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "charge_date": "2025-04-10T00:00:00.000000Z",
                "impact_date": "2025-04-15T00:00:00.000000Z",
                "roll_to_next_open_period": True,
                "items": [{"account_code": "6100", "amount": "10.00"}],
            },
            {},
        )
        assert payload["impact_date"] == "2025-05-01"
        assert payload["charge_date"] == "2025-04-10T00:00:00.000000Z"

    def test_closed_period_rolls_reimbursement_impact_date(self):
        sink = make_sink(
            ReimbursementsSink,
            "reimbursements",
            lookup_cache=LOOKUP_CACHE,
        )
        sink._target._accounting_periods = ROLL_PERIODS
        payload = sink.preprocess_record(
            {
                "vendor_id": "vendor-1",
                "subsidiaryId": "sub-1",
                "reimbursement_date": "2025-04-01",
                "impact_date": "2025-04-20",
                "roll_to_next_open_period": True,
                "items": [
                    {
                        "account_code": "6100",
                        "amount": {"amount": "10.00", "currency": "USD"},
                    }
                ],
            },
            {},
        )
        assert payload["impact_date"] == "2025-05-01"
        assert payload["reimbursement_date"] == "2025-04-01"

    def test_raises_when_no_subsequent_open_period(self):
        sink = make_sink(
            BillsSink, "Bills", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = [
            {"start": "2025-04-01", "end": "2025-04-30", "status": "CLOSED"},
        ]
        with pytest.raises(ValueError, match="No open accounting period exists"):
            sink.preprocess_record(
                {
                    "vendorId": "vendor-1",
                    "impactDate": "2025-04-15",
                    "roll_to_next_open_period": True,
                    "expenses": [{"accountNumber": "6100", "amount": "1"}],
                },
                {},
            )

    def test_fetches_periods_once_per_sync(self):
        sink = make_sink(
            BillsSink, "Bills", lookup_cache=LOOKUP_CACHE
        )
        response = MagicMock()
        response.json.return_value = {"periods": ROLL_PERIODS}
        sink.request_api = MagicMock(return_value=response)

        for impact in ("2025-04-10", "2025-04-20"):
            sink.preprocess_record(
                {
                    "vendorId": "vendor-1",
                    "impactDate": impact,
                    "roll_to_next_open_period": True,
                    "expenses": [{"accountNumber": "6100", "amount": "1"}],
                },
                {},
            )

        sink.request_api.assert_called_once_with(
            "GET",
            endpoint="/books/periods",
            headers={"X-Rillet-API-Version": "4"},
        )

    def test_raises_when_impact_date_not_in_any_period(self):
        sink = make_sink(
            BillsSink, "Bills", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = ROLL_PERIODS
        with pytest.raises(ValueError, match="No accounting period contains"):
            sink.preprocess_record(
                {
                    "vendorId": "vendor-1",
                    "impactDate": "2010-01-01",
                    "roll_to_next_open_period": True,
                    "expenses": [{"accountNumber": "6100", "amount": "1"}],
                },
                {},
            )

    def test_closed_period_rolls_journal_entry_date(self):
        sink = make_sink(
            JournalsSink, "JournalEntries", lookup_cache=LOOKUP_CACHE
        )
        sink._target._accounting_periods = ROLL_PERIODS
        payload = sink.preprocess_record(
            {
                "journalEntryNumber": "JE-ROLL",
                "transactionDate": "2025-04-15",
                "roll_to_next_open_period": True,
                "lineItems": [
                    {"debitAmount": "1", "accountNumber": "1000"},
                    {"creditAmount": "1", "accountNumber": "6100"},
                ],
            },
            {},
        )
        assert payload["date"] == "2025-05-01"

    def test_closed_period_rolls_bill_payment_date(self):
        sink = make_sink(
            BillPaymentsSink, "bill_payments"
        )
        sink._target._accounting_periods = ROLL_PERIODS
        payload = sink.preprocess_record(
            {
                "bill_id": "bill-1",
                "account_code": "15964",
                "amount": {"amount": "1.00", "currency": "USD"},
                "date": "2025-04-15",
                "roll_to_next_open_period": True,
            },
            {},
        )
        assert payload["date"] == "2025-05-01"
