"""Credit memos, credit memo applications, and invoice payments through Singer input."""

import json
from copy import deepcopy
from uuid import NAMESPACE_URL, uuid5

import pytest
import requests

from target_rillet.financial_sinks import INTEGRATION_REFERENCE_TYPES
from target_rillet.tests.test_financial_sinks import bookmark, sync

BASE = "https://sandbox.api.rillet.com/"
OTHER_INVOICE = "00000000-0000-4000-8000-0000000000ff"


def source(source_id, **fields):
    return {
        "externalId": source_id,
        "external_references": [{"type": "recurly", "id": source_id}],
        **fields,
    }


def usd(value):
    return {"amount": value, "currency": "USD"}


def integration_ref(source_id):
    return {"type": "CUSTOMER_CUSTOM", "id": f"recurly:{source_id}", "url": "https://acme.recurly.com/"}


def invoice_reference(source_id):
    # Rillet keeps only the built-in reference on invoices, spelled "Customer_Custom".
    return {"type": "Customer_Custom", "id": f"recurly:{source_id}"}


@pytest.fixture
def rillet(monkeypatch, tmp_path):
    import hotglue_singer_sdk.target_sdk.target as sdk

    monkeypatch.setattr(sdk, "SNAPSHOT_DIR", str(tmp_path))
    monkeypatch.setattr(sdk, "flow_id", "demo")
    from target_rillet.target import TargetRillet

    monkeypatch.setattr(
        TargetRillet, "incremental_target_state_path", str(tmp_path / "state.json")
    )
    remote = {name: {} for name in ("customers", "products", "invoices", "credit-memos")}
    payments = {}
    writes = []
    reads = []
    # Newest first, as Rillet lists them; no period exists yet after November.
    periods = [
        {"id": "nov", "start": "2026-11-01", "end": "2026-11-30", "status": "CLOSED"},
        {"id": "oct", "start": "2026-10-01", "end": "2026-10-31", "status": "CLOSED"},
    ]

    def respond(status, data):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(data).encode()
        return response

    def request(method, url, params=None, json=None, headers=None, **kwargs):
        parts = url[len(BASE):].split("/")
        collection = parts[0]
        if collection == "books":
            reads.append(url[len(BASE):])
            return respond(200, {"periods": deepcopy(periods)})
        if parts[-1] == "payments":
            if method == "GET":
                return respond(200, {"payments": deepcopy(payments.get(parts[1], []))})
            writes.append((method, url[len(BASE):], deepcopy(json)))
            payment = {
                **deepcopy(json),
                "id": f"payment-{len(writes)}",
                "status": "UNCLEARED",
                "invoice_id": parts[1],
            }
            payments.setdefault(parts[1], []).append(payment)
            return respond(200, payment)
        rows = remote[collection]
        if method == "GET":
            reads.append(url[len(BASE):])
            if len(parts) > 1:
                if parts[1] not in rows:
                    return respond(404, {"detail": "Not found"})
                return respond(200, deepcopy(rows[parts[1]]))
            listed = list(rows.values())
            if collection == "credit-memos":
                # Memos have no reference filter; listing every memo is the scan to avoid.
                assert (params or {}).get("customer_id"), "unfiltered credit memo scan"
                listed = [row for row in listed if row["customer_id"] == params["customer_id"]]
            return respond(
                200, {collection.replace("-", "_"): deepcopy(listed), "pagination": {}}
            )
        writes.append((method, url[len(BASE):], deepcopy(json)))
        if method == "DELETE":
            if rows[parts[1]].get("refunded"):
                return respond(422, {"detail": "Credit memo has been refunded"})
            del rows[parts[1]]
            return respond(204, {})
        if parts[-1] == "applications":
            memo = rows[parts[1]]
            current = {a["invoice_id"]: a["id"] for a in memo["applications"]}
            memo["applications"] = [
                {
                    **deepcopy(a),
                    "id": current.get(a["invoice_id"], f"application-{len(writes)}"),
                    "credit_memo_id": memo["id"],
                }
                for a in json["applications"]
            ]
            return respond(200, deepcopy(memo))
        remote_id = parts[1] if method == "PUT" else str(uuid5(NAMESPACE_URL, f"{collection}/{len(rows)}"))
        data = {**deepcopy(json), "id": remote_id}
        if collection == "invoices":
            data["external_references"] = [
                {**ref, "type": INTEGRATION_REFERENCE_TYPES[ref["type"]]}
                for ref in json["external_references"]
                if ref["type"] in INTEGRATION_REFERENCE_TYPES
            ]
        if collection == "credit-memos":
            data["applications"] = []
        rows[remote_id] = data
        return respond(200, deepcopy(data))

    monkeypatch.setattr(requests, "request", request)
    return remote, payments, writes, tmp_path, reads


# Nue IDs are UUIDs, like Rillet IDs, so resolution cannot tell them apart by shape.
MEMO_ID = "8b407c16-a2b8-4612-8894-c411ced5eae2"


def documents():
    return [
        ("customers", source("acct-1", name="Cascade Ridge Software")),
        ("products", source("item-1", name="Onboarding Fee")),
        (
            "invoices",
            {
                **source("inv-1"),
                "external_references": [{"type": "recurly", "id": "inv-1"}, integration_ref("inv-1")],
                "customer_id": "acct-1",
                "invoice_date": "2026-12-05",
                "invoice_number": "1011",
                "items": [
                    {
                        "product_id": "item-1",
                        "description": "Onboarding Fee",
                        "quantity": 1,
                        "total_amount": usd("2000.00"),
                        "external_references": [integration_ref("line-1")],
                    }
                ],
            },
        ),
        (
            "credit-memos",
            source(
                MEMO_ID,
                customer_id="acct-1",
                credit_memo_date="2026-12-05",
                credit_memo_number="1012",
                items=[
                    {
                        "description": "Service credit",
                        "price": {"product_id": "item-1", "quantity": 1, "amount_per_unit": usd(250.0)},
                    }
                ],
            ),
        ),
    ]


def application(**fields):
    record = source(
        "credit-payment-1",
        credit_memo_id=MEMO_ID,
        invoice_id="inv-1",
        invoice_reference=invoice_reference("inv-1"),
        amount=usd("250.00"),
        application_date="2026-12-05",
    )
    return "credit-memo-applications", {**record, **fields}


def payment(**fields):
    record = source(
        "transaction-1",
        invoice_id="inv-1",
        invoice_reference=invoice_reference("inv-1"),
        amount=usd(1750),
        date="2026-12-06",
        account_code="11160",
    )
    return "invoice_payments", {**record, **fields}


def test_credit_application_and_payment_create_then_replay_without_state(rillet):
    remote, payments, writes, _, _reads = rillet
    state = sync(*documents())
    memo_id = bookmark(state, "credit-memos")["id"]
    invoice_id = bookmark(state, "invoices")["id"]
    product_id = bookmark(state, "products")["id"]
    customer_id = bookmark(state, "customers")["id"]
    # Another integration already applied part of this memo elsewhere.
    remote["credit-memos"][memo_id]["applications"] = [
        {"id": "kept", "invoice_id": OTHER_INVOICE, "amount": usd("10"), "application_date": "2026-12-01"}
    ]

    state = sync(application(), payment(), state=state)

    # Rillet rejects a custom reference beside the built-in one on a new invoice.
    invoice_write = next(w for w in writes if w[1] == "invoices")
    assert [ref["type"] for ref in invoice_write[2]["external_references"]] == ["CUSTOMER_CUSTOM"]
    memo_write = next(w for w in writes if w[1] == "credit-memos")
    assert memo_write[2]["customer_id"] == customer_id
    assert memo_write[2]["items"][0]["price"] == {
        "product_id": product_id,
        "quantity": 1,
        "amount_per_unit": usd("250.0"),
    }
    assert "scope" not in memo_write[2] and "externalId" not in memo_write[2]
    applied = remote["credit-memos"][memo_id]["applications"]
    assert {(a["id"], a["invoice_id"]) for a in applied} == {
        ("kept", OTHER_INVOICE),
        (bookmark(state, "credit-memo-applications")["id"], invoice_id),
    }
    assert payments[invoice_id] == [
        {
            "amount": usd("1750"),
            "date": "2026-12-06",
            "account_code": "11160",
            "id": bookmark(state, "invoice_payments")["id"],
            "status": "UNCLEARED",
            "invoice_id": invoice_id,
        }
    ]

    # Lost local state: everything resolves to the same remote records, nothing is posted.
    writes.clear()
    replay = sync(*documents(), application(), payment())
    assert [w for w in writes if w[0] == "POST"] == []
    for stream in ("invoices", "credit-memos", "credit-memo-applications", "invoice_payments"):
        assert bookmark(replay, stream)["success"]
        assert bookmark(replay, stream)["id"] == bookmark(state, stream)["id"]
    assert len(payments[invoice_id]) == 1
    assert len(remote["credit-memos"][memo_id]["applications"]) == 2


@pytest.mark.parametrize(
    "record",
    [
        application(amount=usd("100.00")),  # conflicts with the existing application
        application(externalId="credit-payment-2", invoice_id="inv-missing"),
        payment(externalId="transaction-2", invoice_id="inv-missing"),
        application(invoice_reference=None),  # invoice keeps only its integration reference
    ],
)
def test_conflicting_or_unresolved_children_fail_without_writing(rillet, record):
    _, _, writes, _, _reads = rillet
    state = sync(*documents(), application())
    writes.clear()
    stream, data = record
    data = {k: v for k, v in data.items() if v is not None}
    data["external_references"] = [{"type": "recurly", "id": data["externalId"]}]

    state = sync((stream, data), state=state)

    assert bookmark(state, stream)["success"] is False
    assert [w for w in writes if w[0] == "POST"] == []


def test_pre_cutover_invoice_links_by_rillet_id_only_when_flagged(rillet):
    remote, payments, writes, _, _reads = rillet
    legacy = "01a2c400-0000-7000-8000-000000000004"
    # Created by the sync Rillet had before the cutover, with that sync's reference only.
    remote["invoices"][legacy] = {
        "id": legacy,
        "external_references": [{"type": "Salesforce", "id": "a0X000000000001"}],
    }
    state = sync(*documents())
    writes.clear()
    linked = {"invoice_id": legacy, "linked_invoice": True}
    unflagged = sync(application(invoice_id=legacy), payment(invoice_id=legacy), state=state)
    for stream in ("credit-memo-applications", "invoice_payments"):
        assert bookmark(unflagged, stream)["success"] is False
    assert writes == []

    state = sync(application(**linked), payment(**linked), state=state)
    for stream in ("credit-memo-applications", "invoice_payments"):
        assert bookmark(state, stream)["success"]
    memo_id = bookmark(state, "credit-memos")["id"]
    assert [a["invoice_id"] for a in remote["credit-memos"][memo_id]["applications"]] == [legacy]
    assert [p["amount"] for p in payments[legacy]] == [usd("1750")]
    # The flag does not stand in for a real invoice.
    missing = sync(payment(externalId="transaction-2", **{**linked, "invoice_id": OTHER_INVOICE}))
    assert bookmark(missing, "invoice_payments")["success"] is False


def snapshot(directory, stream, state):
    (directory / f"{stream}_demo.snapshot.csv").write_text(
        "InputId,RemoteId\n"
        + "".join(f"{row['externalId']},{row['id']}\n" for row in state["bookmarks"][stream])
    )


@pytest.mark.parametrize("change", ["application_amount", "failed_payment"])
def test_mapped_ids_are_checked_against_rillet(rillet, change):
    remote, payments, writes, directory, _reads = rillet
    state = sync(*documents(), application(), payment())
    for stream in ("customers", "products", "invoices", "credit-memos"):
        snapshot(directory, stream, state)
    if change == "application_amount":
        snapshot(directory, "credit-memo-applications", state)
        # The unchanged event resolves through the snapshot and is reused without writing.
        writes.clear()
        assert bookmark(sync(application()), "credit-memo-applications")["success"]
        assert writes == []
        record = application(amount=usd("100.00"))
    else:
        snapshot(directory, "invoice_payments", state)
        payments[bookmark(state, "invoices")["id"]][0]["status"] = "FAILED"
        record = payment()
    writes.clear()

    # No retained state: only the snapshot maps the source event to its remote ID.
    replay = sync(record)

    result = bookmark(replay, record[0])
    assert result["success"] is False
    expected = "different amount or date" if change == "application_amount" else "failed in Rillet"
    assert expected in str(result["error"])
    assert writes == []


def test_distinct_receipts_with_identical_details_each_post(rillet):
    _, payments, _, _, _reads = rillet
    state = sync(*documents(), payment(amount=usd(500)))
    second = payment(amount=usd(500))[1]
    second.update(source("transaction-2"))
    state = sync(("invoice_payments", second), state=state)

    invoice_id = bookmark(state, "invoices")["id"]
    assert len(payments[invoice_id]) == 2
    first, second = state["bookmarks"]["invoice_payments"]
    assert first["id"] != second["id"]


def deletion(memo_id=MEMO_ID, customer_id="acct-1"):
    return "credit-memo-deletions", source(
        f"delete:{memo_id}", credit_memo_id=memo_id, customer_id=customer_id
    )


def test_reversed_memo_is_deleted_once_and_refusals_fail(rillet):
    remote, _, writes, directory, _reads = rillet
    state = sync(*documents())
    memo_id = bookmark(state, "credit-memos")["id"]
    snapshot(directory, "customers", state)
    snapshot(directory, "credit-memos", state)
    writes.clear()

    # A memo this target never synced has nothing to delete.
    state = sync(deletion("credit-never-synced"))
    assert bookmark(state, "credit-memo-deletions")["success"]
    assert writes == []

    # Without the memo snapshot, its customer's memos are listed to find it, but a
    # customer never synced has none.
    (directory / "credit-memos_demo.snapshot.csv").unlink()
    assert bookmark(sync(deletion(customer_id="acct-never-synced")), "credit-memo-deletions")[
        "success"
    ]
    assert writes == []
    state = sync(deletion())
    deleted = bookmark(state, "credit-memo-deletions")
    assert (deleted["success"], deleted["id"]) == (True, memo_id)
    assert memo_id not in remote["credit-memos"]
    assert writes == [("DELETE", f"credit-memos/{memo_id}", None)]

    # Rerun from the deletion snapshot, or after the memo is already gone: no more calls.
    writes.clear()
    snapshot(directory, "credit-memo-deletions", state)
    assert bookmark(sync(deletion()), "credit-memo-deletions")["success"]
    (directory / "credit-memo-deletions_demo.snapshot.csv").unlink()
    assert bookmark(sync(deletion()), "credit-memo-deletions")["success"]
    assert writes == []


def test_memo_rillet_refuses_to_delete_fails_with_its_error(rillet):
    remote, _, writes, directory, _reads = rillet
    state = sync(*documents())
    memo_id = bookmark(state, "credit-memos")["id"]
    snapshot(directory, "credit-memos", state)
    remote["credit-memos"][memo_id]["refunded"] = True

    result = bookmark(sync(deletion()), "credit-memo-deletions")

    assert result["success"] is False
    assert "refunded" in str(result["error"])
    assert memo_id in remote["credit-memos"]


def test_one_job_reads_each_product_once_and_lists_only_the_memo_customers_memos(rillet):
    _, _, _, _, reads = rillet
    stream, invoice = documents()[2]
    line = invoice["items"][0]
    invoice["items"] = [
        {**deepcopy(line), "external_references": [integration_ref(f"line-{n}")]} for n in range(3)
    ]
    second = deepcopy(documents()[3][1])
    second.update(source("credit-2"), credit_memo_number="1013")

    state = sync(*documents()[:2], (stream, invoice), documents()[3], ("credit-memos", second))

    assert all(bookmark_row["success"] for rows in state["bookmarks"].values() for bookmark_row in rows)
    product_id = bookmark(state, "products")["id"]
    # Three invoice lines and two memo lines name the product; it is verified once.
    assert reads.count(f"products/{product_id}") == 1
    # Rillet cannot filter memos by reference; each new memo lists its customer's memos
    # (the mock rejects an unfiltered list).
    assert reads.count("credit-memos") == 2


def test_rillet_recasing_a_reference_type_still_matches(rillet):
    remote, _, writes, _, _ = rillet
    state = sync(*documents())
    # Rillet saves reference types it knows as providers in its own casing ("nue" -> "Nue").
    for product in remote["products"].values():
        for ref in product["external_references"]:
            ref["type"] = ref["type"].capitalize()
    writes.clear()

    replay = sync(*documents())

    assert [w for w in writes if w[0] == "POST"] == []
    for stream in ("products", "invoices", "credit-memos"):
        assert bookmark(replay, stream)["success"], bookmark(replay, stream)
        assert bookmark(replay, stream)["id"] == bookmark(state, stream)["id"]
    (product,) = remote["products"].values()
    assert len(product["external_references"]) == 1  # Not duplicated in the other casing.


def test_documents_dated_in_a_closed_period_post_the_day_after_it(rillet):
    remote, payments, writes, _, reads = rillet
    roll = {"roll_to_next_open_period": True}
    docs = documents()
    docs[2][1].update(roll, invoice_date="2026-11-20", due_date="2026-11-25")
    docs[3][1].update(roll, credit_memo_date="2026-11-20")
    records = [
        *docs,
        application(application_date="2026-11-30", **roll),  # last day of the closed period
        payment(date="2026-12-02", **roll),  # already open
    ]
    state = sync(*records)

    posted = {path.rsplit("/", 1)[-1]: body for _method, path, body in writes}
    # Due date may not precede the moved invoice date.
    assert (posted["invoices"]["invoice_date"], posted["invoices"]["due_date"]) == (
        "2026-12-01",
        "2026-12-01",
    )
    assert posted["credit-memos"]["credit_memo_date"] == "2026-12-01"
    assert posted["applications"]["applications"][0]["application_date"] == "2026-12-01"
    assert posted["payments"]["date"] == "2026-12-02"
    assert "roll_to_next_open_period" not in posted["invoices"]
    assert reads.count("books/periods") == 1

    # A run before November closed applied the memo on its source date; lost state reuses it.
    memo_id = bookmark(state, "credit-memos")["id"]
    remote["credit-memos"][memo_id]["applications"][0]["application_date"] = "2026-11-30"
    writes.clear()
    replay = sync(*records)
    assert [w for w in writes if w[0] == "POST"] == []
    assert bookmark(replay, "credit-memo-applications")["id"] == bookmark(
        state, "credit-memo-applications"
    )["id"]


def test_payments_rillet_records_itself_are_linked_deferred_then_alerted(rillet):
    from datetime import date, timedelta

    remote, payments, writes, _, _reads = rillet
    state = sync(*documents())
    invoice_id = bookmark(state, "invoices")["id"]
    today = date.today()
    day = lambda offset: (today + timedelta(days=offset)).isoformat()  # noqa: E731
    link = {"link_existing": True, "link_days": 3, "account_code": "11200"}
    # Rillet's Stripe connection dated it a day later; same-amount payments on another
    # account or outside the window are not it.
    payments[invoice_id] = [
        {"id": p, "status": "UNCLEARED", "invoice_id": invoice_id, "amount": usd(a), "date": d, "account_code": c}
        for p, a, d, c in [
            ("stripe-wrong-account", "1750", day(-4), "11160"),
            ("stripe-too-early", "1750", day(-20), "11200"),
            ("stripe", "1750", day(-4), "11200"),
        ]
    ]
    writes.clear()
    state = sync(payment(date=day(-5), **link), state=state)
    assert bookmark(state, "invoice_payments")["id"] == "stripe"
    assert writes == []

    # Not in Rillet yet and still inside the window: nothing posted, nothing recorded.
    pending = sync(payment(**source("transaction-2"), date=day(-1), **link), state=state)
    assert [r["externalId"] for r in pending["bookmarks"]["invoice_payments"]] == ["transaction-1"]
    assert pending["summary"]["invoice_payments"]["fail"] == 0
    assert writes == []

    # Past the window: the record fails with an alert instead of retrying silently.
    late = sync(payment(**source("transaction-3"), date=day(-10), **link), state=state)
    failed = bookmark(late, "invoice_payments")
    assert not failed["success"] and "ALERT" in failed["error"]
    assert writes == []
