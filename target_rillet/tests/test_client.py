"""Unit tests for shared Rillet sink client behavior."""

from unittest.mock import MagicMock

from target_rillet.client import RilletSink
from target_rillet.sinks import FallbackSink
from target_rillet.target import TargetRillet


def make_sink() -> RilletSink:
    return FallbackSink(
        TargetRillet(config={"api_key": "test-api-key"}),
        "custom-stream",
        {"type": "object", "properties": {}},
        [],
    )


def test_get_paginated_response_collects_all_pages_and_api_version():
    sink = make_sink()
    sink.request_api = MagicMock(
        side_effect=[
            MagicMock(
                json=lambda: {
                    "accounts": [{"id": "account-1"}],
                    "pagination": {"next_cursor": "next-page"},
                }
            ),
            MagicMock(
                json=lambda: {
                    "accounts": [{"id": "account-2"}],
                    "pagination": {},
                }
            ),
        ]
    )

    result = sink.get_paginated_response(
        "/accounts",
        {"collection": "accounts", "api_version": "4"},
    )

    assert result == [{"id": "account-1"}, {"id": "account-2"}]
    assert sink.request_api.call_args_list[0].kwargs == {
        "endpoint": "/accounts",
        "headers": {"X-Rillet-API-Version": "4"},
        "params": {"limit": 100},
    }
    assert sink.request_api.call_args_list[1].kwargs["params"] == {
        "cursor": "next-page",
        "limit": 100,
    }


def test_refresh_lookup_cache_indexes_accounts_by_name_and_id():
    sink = make_sink()
    sink.get_paginated_response = MagicMock(
        return_value=[
            {
                "id": "account-1",
                "name": "Office supplies",
                "code": "6100",
                "prepaid_account_code": "1700",
            },
            {"id": "account-2", "name": "Travel", "code": "6200"},
        ]
    )

    sink._refresh_lookup_cache("accounts")

    assert sink._lookup_cache["accounts"] == {
        "Office supplies": "6100",
        "Travel": "6200",
    }
    assert sink._lookup_cache["accounts_by_id"] == {
        "account-1": "6100",
        "account-2": "6200",
    }
    assert sink._lookup_cache["accounts_with_prepaid_account"] == {"6100"}


def test_update_lookup_cache_object_list_replaces_matching_record():
    sink = make_sink()
    sink._lookup_cache["vendors"] = [
        {"id": "vendor-1", "name": "Old name"},
        {"id": "vendor-2", "name": "Other vendor"},
    ]

    sink.update_lookup_cache_object_list(
        "vendors", {"id": "vendor-1", "name": "Updated name"}
    )

    assert sink._lookup_cache["vendors"] == [
        {"id": "vendor-1", "name": "Updated name"},
        {"id": "vendor-2", "name": "Other vendor"},
    ]


def test_target_routes_every_named_sink_and_uses_fallback_for_unknown_streams():
    target = TargetRillet(config={"api_key": "test-api-key"})

    for sink_class in TargetRillet.SINK_TYPES:
        sink_name = getattr(sink_class, "name", None)
        if isinstance(sink_name, str):
            assert target.get_sink_class(sink_name) is sink_class

    assert target.get_sink_class("unknown-stream") is FallbackSink
