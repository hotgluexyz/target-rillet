"""Rillet target sink base client."""

from __future__ import annotations

import random
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from time import sleep
from typing import Dict, List, Optional

import requests
from hotglue_etl_exceptions import InvalidCredentialsError, InvalidPayloadError
from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_singer_sdk.plugin_base import PluginBase
from hotglue_singer_sdk.target_sdk.client import HotglueSink

from target_rillet.attachment_helpers import resolve_attachment_filename_and_type


def _truncate_error_label(label: str) -> str:
    """Keep labels in user-facing errors to 80 characters, including the ellipsis."""
    limit = 80
    return label if len(label) <= limit else f"{label[:limit - 1]}…"


class RilletSink(HotglueSink):
    """Base Rillet target sink class."""

    base_url = "https://api.rillet.com"
    endpoint = ""
    allows_upserts = True

    @property
    def api_version(self) -> str:
        return self.config.get("api_version", "2")

    LOOKUPS = {
        "accounts": {"endpoint": "/accounts", "collection": "accounts", "key": "name", "value": "code", "api_version": "4"},
        "subsidiaries": {"endpoint": "/subsidiaries", "collection": "subsidiaries", "key": "trade_name", "value": "id"},
        "fields": {"endpoint": "/fields", "collection": "fields", "key": "name", "value": "FULL_OBJECT"},
        "vendors": {"endpoint": "/vendors", "collection": "vendors", "value": "OBJECT_LIST"},
        # API v4 required so account_code is present on bank accounts; list keeps all rows per GL code
        "bank-accounts": {"endpoint": "/bank-accounts", "collection": "accounts", "value": "OBJECT_LIST", "api_version": "4"},
        "bills": {"endpoint": "/bills", "collection": "bills", "value": "OBJECT_LIST", "api_version": "4"},
        "tax_rates": {"endpoint": "/tax-rates", "collection": "tax_rates", "key": "code", "value": "FULL_OBJECT"},
    }

    def __init__(
        self,
        target: PluginBase,
        stream_name: str,
        schema: Dict,
        key_properties: Optional[List[str]],
    ) -> None:
        self._lookup_cache: dict = {}
        super().__init__(target, stream_name, schema, key_properties)

    @property
    def auth_headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.config.get('api_key')}",
            "Content-Type": "application/json",
            "X-Rillet-API-Version": self.api_version,
        }

    def get_base_url(self) -> str:
        if self.config.get("sandbox", False):
            return "https://sandbox.api.rillet.com"
        return self.base_url

    def request_api(self, http_method, endpoint=None, params=None, request_data=None, headers=None):
        """Make an authenticated request to the Rillet API."""
        url = f"{self.get_base_url()}{endpoint or self.endpoint}"
        merged_headers = {**self.auth_headers, **(headers or {})}

        for attempt in range(5):
            response = requests.request(
                method=http_method,
                url=url,
                params=params,
                json=request_data,
                headers=merged_headers,
                timeout=60,
            )
            # Only retry rejected reads. Writes may already have taken effect,
            # and not all Rillet endpoints support idempotency keys.
            if http_method.upper() != "GET" or response.status_code != 429 or attempt == 4:
                break
            delay = 2**attempt + random.random()
            retry_after = response.headers.get("Retry-After")
            if retry_after:
                try:
                    delay = max(0, float(retry_after))
                except ValueError:
                    try:
                        delay = max(
                            0,
                            (parsedate_to_datetime(retry_after) - datetime.now(timezone.utc)).total_seconds(),
                        )
                    except (TypeError, ValueError):
                        pass
            sleep(delay)
        self.validate_response(response)
        return response

    def get_error_message(self, response: requests.Response) -> str:
        try:
            json_data = response.json()
            if "violations" in json_data and isinstance(json_data["violations"], list):
                messages = [item.get("field") + ": " + item.get("message") for item in json_data["violations"]]
                error_message = "\n".join(messages)
            elif json_data.get("detail"):
                # Problem details format: {"type": ..., "title": ..., "status": ..., "detail": ...}
                error_message = json_data["detail"]
                if json_data.get("type"):
                    error_message = f"{error_message} - See: {json_data['type']}"
            else:
                error_message = json_data["message"]
        except Exception:
            error_message = response.text
        return error_message
    
    def validate_response(self, response: requests.Response) -> None:
        if response.status_code in [401, 403]:
            raise InvalidCredentialsError(self.get_error_message(response))
        elif response.status_code == 400:
            if "Expense is missing an exchange rate" in response.text and self.name == "Bills":
                raise RetriableAPIError(self.get_error_message(response))
            self.logger.error("Invalid payload. Body sent: %s", response.request.body)
            raise InvalidPayloadError(self.get_error_message(response))
        elif response.status_code == 409:
            raise InvalidPayloadError(self.get_error_message(response))
        elif 400 <= response.status_code < 500 and response.status_code != 429:
            raise FatalAPIError(self.get_error_message(response))
        super().validate_response(response)

    def _get_accounting_periods(self) -> list[dict]:
        periods = getattr(self._target, "_accounting_periods", None)
        if periods is None:
            response = self.request_api(
                "GET",
                endpoint="/books/periods",
                headers={"X-Rillet-API-Version": "4"},
            )
            periods = response.json().get("periods") or []
            self._target._accounting_periods = periods
        return periods

    @staticmethod
    def _parse_calendar_date(value: str) -> date:
        normalized = value.replace("Z", "+00:00") if value.endswith("Z") else value
        if "T" in normalized:
            return datetime.fromisoformat(normalized).date()
        return date.fromisoformat(normalized)

    def _period_containing(self, impact_day: date, periods: list[dict]) -> dict | None:
        for period in periods:
            start = date.fromisoformat(period["start"])
            end = date.fromisoformat(period["end"])
            if start <= impact_day <= end:
                return period
        return None

    def _next_open_period_start(self, closed_period: dict, periods: list[dict]) -> str:
        closed_start = date.fromisoformat(closed_period["start"])
        sorted_periods = sorted(periods, key=lambda item: item["start"])
        for period in sorted_periods:
            if date.fromisoformat(period["start"]) <= closed_start:
                continue
            if period.get("status") == "OPEN":
                return period["start"]
        raise ValueError(
            f"No open accounting period exists after {closed_period['start']}; "
            "cannot roll impact_date forward."
        )

    def adjust_impact_date(self, impact_date: str | None, roll_to_next_open_period: bool = False) -> str | None:
        """Roll impact_date to the next open period when configured."""
        if not roll_to_next_open_period or not impact_date:
            return impact_date

        impact_day = self._parse_calendar_date(impact_date)
        periods = self._get_accounting_periods()
        containing = self._period_containing(impact_day, periods)
        if not containing:
            raise ValueError(
                f"No accounting period contains impact_date {impact_date!r}."
            )
        if containing.get("status") == "OPEN":
            return impact_date

        next_open_period_start = self._next_open_period_start(containing, periods)
        return next_open_period_start

    def get_paginated_response(self, endpoint: str, cfg: str = None) -> list:
        """Fetch a paginated response from Rillet."""
        all_items = []
        headers = None
        if cfg.get("api_version"):
            headers = {"X-Rillet-API-Version": cfg["api_version"]}
        next_cursor = None
        while True:
            params = {"cursor": next_cursor, "limit": 100} if next_cursor else {"limit": 100}
            response = self.request_api("GET", endpoint=endpoint, headers=headers, params=params)
            items = response.json().get(cfg["collection"], [])
            all_items.extend(items)
            next_cursor = response.json().get("pagination", {}).get("next_cursor")
            if not next_cursor:
                break
        return all_items
    
    def _refresh_lookup_cache(self, lookup_name: str) -> None:
        """Fetch a resource list from Rillet and build a name→value lookup cache."""
        cfg = self.LOOKUPS[lookup_name]
        items = self.get_paginated_response(cfg["endpoint"], cfg)
        if cfg["value"] == "FULL_OBJECT":
            self._lookup_cache[lookup_name] = {
                item[cfg["key"]]: item for item in items
            }
            # Also index by id so taxCode can be a Rillet tax-rate UUID.
            if lookup_name == "tax_rates":
                self._lookup_cache["tax_rates_by_id"] = {
                    item["id"]: item for item in items if item.get("id")
                }
        elif cfg["value"] == "OBJECT_LIST":
            self._lookup_cache[lookup_name] = items
        else:
            if lookup_name == "bank-accounts":
                # Don't include bank accounts not mapped to a GL account
                items = [item for item in items if item.get(cfg["key"]) is not None]
            self._lookup_cache[lookup_name] = {item[cfg["key"]]: item[cfg["value"]] for item in items}
            if lookup_name == "accounts":
                self._lookup_cache[f"{lookup_name}_by_id"] = {item["id"]: item[cfg["value"]] for item in items}
                # also store all accounts of type expense that are tied to a prepaid account
                self._lookup_cache["accounts_with_prepaid_account"] = {item["code"] for item in items if item.get("prepaid_account_code")}

    def lookup_in_cache(self, lookup_name: str, key: str) -> str | None:
        """Lazy-cached lookup: returns the mapped value for *key*, or None."""
        if lookup_name not in self._lookup_cache:
            self._refresh_lookup_cache(lookup_name)
        return self._lookup_cache.get(lookup_name, {}).get(key)

    def update_lookup_cache(self, lookup_name: str, key: str, value: str) -> None:
        """Add or update a single entry in a lookup cache."""
        if lookup_name not in self._lookup_cache:
            self._lookup_cache[lookup_name] = {}
        self._lookup_cache[lookup_name][key] = value
    
    def update_lookup_cache_object_list(self, lookup_name: str, record: dict) -> None:
        """Replace a cached object with the same id, or append when the id is new."""
        if lookup_name not in self._lookup_cache:
            self._lookup_cache[lookup_name] = []
        cache = self._lookup_cache[lookup_name]
        record_id = record.get("id")
        if record_id:
            for index, item in enumerate(cache):
                if item.get("id") == record_id:
                    cache[index] = record
                    return
        cache.append(record)

    def lookup_in_cache_by_id(self, lookup_name: str, id: str) -> str | None:
        """Lazy-cached lookup: returns the mapped value for *id*, or None."""
        if lookup_name not in self._lookup_cache:
            self._refresh_lookup_cache(lookup_name)
        return self._lookup_cache.get(f"{lookup_name}_by_id", {}).get(id)

    def lookup_account_id_by_code(self, account_code: str) -> str:
        """Lazy-cached lookup: returns the Rillet account UUID for *account_code*."""
        if "accounts_by_id" not in self._lookup_cache:
            self._refresh_lookup_cache("accounts")
        for account_id, code in self._lookup_cache.get("accounts_by_id", {}).items():
            if code == account_code:
                return account_id
        raise ValueError(f"Account code {account_code} not found in Rillet")
    
    def lookup_in_cache_object_list(self, lookup_name: str, key: str, value: str) -> List[dict] | None:
        """Lazy-cached lookup: returns the full object for *name*, or None."""
        if lookup_name not in self._lookup_cache:
            self._refresh_lookup_cache(lookup_name)
        matches = [item for item in self._lookup_cache.get(lookup_name, []) if item[key] == value]
        return matches

    def upsert_record(self, record: dict, context: dict):
        """Create or update a journal entry in Rillet."""
        state_updates = dict()
        method = "POST"
        endpoint = self.endpoint

        if record.get("id") and self.allows_upserts:
            id = record.pop("id")
            state_updates["is_updated"] = True
            method = "PUT"
            endpoint = f"{self.endpoint}/{id}"
        
        if record.get("id") and not self.allows_upserts:
            self.logger.warning(f"Record {record.get('id')} for {self.name} sink already exists in Rillet and upserts are not allowed. Skipping...")
            return record.get("id"), True, {"existing": True}

        response = self.request_api(method, endpoint=endpoint, request_data=record)
        payload = response.json()
        # Sinks (e.g. ChargesSink) may read response fields like exchange_rate.
        # So we store the response
        self._last_upsert_response = payload
        return payload.get("id"), True, state_updates

    def _resolve_subsidiary(self, record: dict) -> str:
        """Resolve subsidiary ID from direct ID or cached name lookup."""
        if record.get("subsidiaryId"):
            return record["subsidiaryId"]
        if record.get("subsidiaryName"):
            sub_id = self.lookup_in_cache("subsidiaries", record["subsidiaryName"])
            if sub_id:
                return sub_id
            raise ValueError(f"Subsidiary name {record['subsidiaryName']} not found in Rillet")
    
    def _resolve_vendor(self, record: dict, full_object: bool = False) -> str:
        """Resolve a vendor by ID or name.

        A lookup miss on the vendors stream returns None so the caller can
        create a new vendor. Other streams need to reference an existing vendor.
        """
        vendor_id = record.get("id") if self.name == "vendors" else record.get("vendorId") or record.get("vendor_id")
        vendor_name = record.get("name") if self.name == "vendors" else record.get("vendorName")
        if vendor_id:
            existing_vendor = self.lookup_in_cache_object_list("vendors", "id", vendor_id)
            if existing_vendor:
                return existing_vendor[0] if full_object else vendor_id
            if vendor_name:
                self.logger.warning(f"Vendor id {vendor_id} not found in Rillet. Trying to resolve by name...")
        if vendor_name:
            existing_vendor = self.lookup_in_cache_object_list("vendors", "name", vendor_name)
            if len(existing_vendor) == 0:
                if self.name == "vendors":
                    return None
                raise ValueError(f"Vendor name {vendor_name} not found in Rillet")
            if len(existing_vendor) > 1:
                raise ValueError(f"Multiple vendors found for name '{vendor_name}'.")
            return existing_vendor[0] if full_object else existing_vendor[0]["id"]
        if self.name == "vendors":
            return None
        if vendor_id:
            raise ValueError(f"Vendor ID {vendor_id!r} was not found in Rillet.")
        record_type = self.name.replace("-", " ").replace("_", " ").capitalize()
        raise ValueError(f"{record_type}: A vendor is required.")
    
    def _resolve_account(self, record: dict) -> str:
        """Resolve account code from number or cached name lookup."""
        if record.get("accountNumber"):
            return record["accountNumber"]
        if record.get("accountId"):
            account_code = self.lookup_in_cache_by_id("accounts", record["accountId"])
            if account_code:
                return account_code
            raise ValueError(f"Account id {record['accountId']} not found in Rillet")
        if record.get("accountName"):
            account_code = self.lookup_in_cache("accounts", record["accountName"])
            if account_code:
                return account_code
            raise ValueError(f"Account name {record['accountName']} not found in Rillet")
        raise ValueError("Each line item needs a GL account.")
    

    def _resolve_tax_rate(self, record: dict) -> dict:
        """Resolve a tax rate by code or Rillet tax-rate UUID.

        Returns percentage/country/description/type plus canonical ``code`` so
        callers can set ``tax_rate.tax_code`` even when the input was a UUID.
        """
        tax_code = record.get("taxCode")
        if not tax_code:
            return {}
        tax = self.lookup_in_cache("tax_rates", tax_code)
        if not tax:
            if "tax_rates" not in self._lookup_cache:
                self._refresh_lookup_cache("tax_rates")
            tax = self._lookup_cache.get("tax_rates_by_id", {}).get(tax_code)
        if not tax:
            raise ValueError(f"Tax code {tax_code} not found in Rillet")
        return {
            "code": tax.get("code") or tax_code,
            "percentage": tax.get("percentage"),
            "country": tax.get("country"),
            "description": tax.get("description"),
            "type": "SALES_TAX" if tax.get("country") == "US" else "VAT",  # Bills requires type; Rillet tax rates omit it — US→SALES_TAX, else VAT
        }

    def _create_field_value(self, field: dict, field_name: str, value_name: str) -> dict | None:
        """
        Create a new value for a custom field and update the cache.
        """
        response = self.request_api(
            "POST",
            endpoint=f"/fields/{field['id']}/values",
            request_data={"name": value_name},
        )
        updated_field = response.json()
        self.update_lookup_cache("fields", field_name, updated_field)
        return next(
            (value for value in updated_field.get("values", []) if value["name"] == value_name),
            None,
        )

    @staticmethod
    def _hierarchy_segments(name: str) -> list[str]:
        """Split a colon-separated hierarchy name and strip each segment."""
        return [part.strip() for part in name.split(":") if part.strip()]

    def _match_custom_field_value(self, field: dict, value_name: str) -> tuple[dict | None, bool]:
        """Match a custom field value by exact name, then by hierarchy suffix.

        Accounting systems commonly prefix dimension / custom field values with a
        colon-separated hierarchy (e.g. General & Administrative: Finance or
        General & Administrative: G&A: Administration). After an exact miss we
        strip the input and try a full-name match, then split on :, strip each
        segment, and match when the Rillet option's trailing segments equal the
        incoming segments. That covers both single-leaf values (Finance) and
        multi-segment values that themselves contain : (G&A: Administration).

        Returns (matched_value, multi_match). A multi-match is when more than
        one non-deactivated option shares the same trailing segments — e.g.
        incoming Finance against both General & Administrative: Finance
        and Corporate: Finance. Callers must reject those rather than guess
        or omit them from a full-replace payload.
        """
        values = field.get("values") or []
        exact = next((value for value in values if value["name"] == value_name), None)
        if exact:
            return exact, False
        if not isinstance(value_name, str):
            return None, False

        incoming = value_name.strip()
        trimmed_exact = next(
            (value for value in values if value["name"] == incoming),
            None,
        )
        if trimmed_exact:
            return trimmed_exact, False

        incoming_segments = self._hierarchy_segments(incoming)
        if not incoming_segments:
            return None, False

        candidates = []
        for value in values:
            if value.get("deactivated"):
                continue
            value_segments = self._hierarchy_segments(value["name"])
            if (
                len(value_segments) >= len(incoming_segments)
                and value_segments[-len(incoming_segments) :] == incoming_segments
            ):
                candidates.append(value)

        if len(candidates) == 1:
            return candidates[0], False
        # Multiple matches — signal ambiguity so callers can reject
        if len(candidates) > 1:
            return None, True
        return None, False

    def _resolve_custom_fields(self, custom_fields: list[dict]) -> list[dict]:
        """Resolve {name, value} custom field entries to {field_id, field_value_id}.

        Entries that already have this structure are passed through unchanged.
        When create_missing_field_values is true, missing values are created
        and written back into the cache. Otherwise they are skipped. Missing
        field definitions are always skipped — tenants must define the field in
        Rillet first. Ambiguous leaf matches raise so a full-replace PUT
        (e.g. BillsSink) cannot clear an existing field association by omission.
        """
        create_missing = self.config.get("create_missing_field_values", False)
        fields = []
        for custom_field in custom_fields:
            if custom_field.get("field_id") and custom_field.get("field_value_id"):
                fields.append({
                    "field_id": custom_field["field_id"],
                    "field_value_id": custom_field["field_value_id"],
                })
                continue

            if not custom_field.get("name") or not custom_field.get("value"):
                self.logger.warning(f"Custom field {custom_field} is missing name or value. Skipping...")
                continue

            field = self.lookup_in_cache("fields", custom_field["name"])
            if not field:
                self.logger.warning(f"Field name {custom_field['name']} not found in Rillet. Skipping...")
                continue

            field_value, multi_match = self._match_custom_field_value(field, custom_field["value"])
            if multi_match:
                display_value = _truncate_error_label(custom_field["value"])
                display_name = _truncate_error_label(custom_field["name"])
                raise ValueError(
                    f'"{display_value}" matches more than one value of the '
                    f"{display_name} field in Rillet."
                )
            if not field_value:
                if not create_missing:
                    self.logger.warning(
                        f"Field value {custom_field['value']} for field "
                        f"{custom_field['name']} not found in Rillet. Skipping..."
                    )
                    continue
                self.logger.info(
                    f"Field value {custom_field['value']!r} for field {custom_field['name']!r} "
                    "not found in Rillet; creating it."
                )
                field_value = self._create_field_value(
                    field, custom_field["name"], custom_field["value"]
                )
                if not field_value:
                    self.logger.warning(
                        f"Failed to create field value {custom_field['value']!r} "
                        f"for field {custom_field['name']!r}. Skipping..."
                    )
                    continue

            fields.append({
                "field_id": field["id"],
                "field_value_id": field_value["id"],
            })
        return fields

    def get_attachment_name(self, record_id: str, attachment: dict, index: int) -> str:
        if attachment.get("name"):
            return f"{attachment['name']}"
        if attachment.get("id"):
            return f"{attachment['id']}"
        return f"{record_id}_{index}"

    def post_attachment(self, record_id: str, attachment: dict, index: int) -> None:
        """Download an attachment by URL and upload it to a Rillet entity."""
        attachment_url = attachment.get("url")
        if not attachment_url:
            raise ValueError("Attachment URL is required")

        resp = requests.get(attachment_url)
        content = resp.content
        content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()

        att_name = self.get_attachment_name(record_id, attachment, index)
        filename, content_type = resolve_attachment_filename_and_type(
            att_name, content, content_type
        )

        files = {"file": (filename, content, content_type)}
        multipart_headers = {
            "Authorization": f"Bearer {self.config.get('api_key')}",
            "X-Rillet-API-Version": self.api_version,
        }
        response = requests.post(
            f"{self.get_base_url()}{self.endpoint}/{record_id}",
            files=files,
            headers=multipart_headers,
        )
        self.validate_response(response)

    def process_prepaid_lines(self, lines: dict) -> list[dict]:
        """Process prepaid lines for a record."""
        has_service_period = False
        has_item_with_prepaid_account = False

        if "accounts_with_prepaid_account" not in self._lookup_cache:
            self._refresh_lookup_cache("accounts")

        for line in lines:
            if line.get("service_period"):
                has_service_period = True
                if line.get("account_code") in self._lookup_cache["accounts_with_prepaid_account"]:
                    has_item_with_prepaid_account = True
                else:
                    line.pop("service_period", None)

        if has_service_period and not has_item_with_prepaid_account:
            raise ValueError(
                "A service period is present on at least one line item, but none of the lines use a prepaid account."
            )
       
        return lines
    

    def map_line_taxes(self, line: dict, currency: str) -> dict:
        if line.get("taxCode"):
            if "taxAmount" not in line:
                raise ValueError("A tax amount is required when a line item has a tax code.")
            resolved = self._resolve_tax_rate(line)
            code = resolved.pop("code", None) or line.get("taxCode")
            line.pop("taxCode", None)
            line["tax_rate"] = {
                "tax_code": code,
                "coverage": "INCLUSIVE" if line.pop("taxInclusive", None) else "EXCLUSIVE",
                "tax_amount": {
                    "amount": line.pop("taxAmount", 0),
                    "currency": currency,
                },
                **resolved,
            }
        return line
