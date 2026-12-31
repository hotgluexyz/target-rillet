# target-rillet

`target-rillet` is a Singer target for [Rillet](https://rillet.com/), built with the Hotglue Singer SDK.

## Overview

This target allows you to sync data to Rillet via their REST API. It currently supports the following streams:

- **Journals** - Create and update journal entries
- **Bank accounts** - Create cash/bank accounts; reuse existing matches by GL mapping
- **Accounts receivable** - Customers, products, invoices, credit memos, credit memo applications, and invoice payments

## Installation

```bash
pip install target-rillet
```

Or install from source:

```bash
git clone https://github.com/hotglue/target-rillet.git
cd target-rillet
pip install .
```

## Configuration

### Required Settings

| Setting   | Description                              |
|-----------|------------------------------------------|
| `api_key` | Your Rillet API key                      |
| `sandbox` | Use the sandbox environment (default: false) |
| `create_missing_field_values` | When `true`, create missing custom field values in Rillet during resolve (default: `false`) |

Create a `config.json` file:

```json
{
  "api_key": "your-rillet-api-key",
  "sandbox": false
}
```

### Environments

- **Production**: `https://api.rillet.com`
- **Sandbox**: `https://sandbox.api.rillet.com`

Set `"sandbox": true` in your config to use the sandbox environment.

### `roll_to_next_open_period`

`roll_to_next_open_period` is a field on each input record. When a record has `"roll_to_next_open_period": true`, the target loads accounting periods once per job from `GET /books/periods`. For each **Bills**, **charges**, or **reimbursements** record, if `impact_date` (or `impactDate` on bills) falls in a period with `status` `CLOSED`, it is set to the `start` date of the next period with `status` `OPEN`. Document dates (`issueDate` / `bill_date`, `charge_date`, `reimbursement_date`) are not changed. For **JournalEntries** and **bill_payments**, the posting `date` is rolled the same way (those streams have no separate impact date).

When the record field is `false` or omitted, dates are passed through unchanged. The record fails with a clear error if no later open period exists. The field is removed from the record before it is sent to Rillet.

## Supported Streams

### Journals

Posts journal entries to Rillet via `POST /journal-entries`. Supports both create and update operations.

**Expected record format:**

```json
{
  "name": "Monthly Accrual",
  "currency": "USD",
  "date": "2025-01-31",
  "items": [
    {
      "amount": "1000.00",
      "currency": "USD",
      "account_code": "40100",
      "side": "DEBIT",
      "description": "Revenue accrual"
    },
    {
      "amount": "1000.00",
      "currency": "USD",
      "account_code": "20100",
      "side": "CREDIT",
      "description": "Deferred revenue"
    }
  ]
}
```

**Optional fields:** `subsidiary_id`, `reversal_date`, `attachmentUrl`, `exchange_rate`

To **update** an existing journal entry, include `journal_entry_id` in the record.

### Bank accounts (`bank-accounts`)

Creates cash/bank accounts in Rillet (`POST /bank-accounts`, API v4). Updates are not supported (`allows_upserts` is off); records that already have a target `id` are treated as existing and are not posted again.

**Reuse existing accounts** — Before create, the target looks up Rillet cash accounts when the incoming record has no `id` (not in target state from a prior successful sync). After preprocess, the record must have `account_code`, `currency`, and `subsidiary_id` (subsidiary is resolved from `subsidiary_id`, `subsidiaryId`, or `subsidiaryName` like other fallback streams).

The target loads Rillet bank accounts into a cache and looks for a single match where those three fields are equal. If one match is found, its Rillet `id` is set on the record and the write is skipped (counted as **existing**). If none match, a new account is created. If more than one match, the job fails with an error.

Records that already have an `id` skip lookup and are not posted again.

### Accounts receivable sinks

These sinks use Rillet API v4, and each record is a Rillet request payload. Source IDs in `customer_id`, `product_id`, `credit_memo_id`, and `invoice_id` are replaced with the Rillet IDs of records synced earlier. A record that was already synced is not posted again, except for customers, which are updated.

| Sink | Write |
|--------|--------|
| `customers` | `POST /customers`, or `PUT /customers/{id}` once synced. `PUT` is a full replace |
| `products` | Reuse the product with the same `name` and price currency, otherwise `POST /products` |
| `invoices` | `POST /invoices` with `scope: REVENUE_RECOGNITION_ONLY` |
| `credit_memos` | `POST /credit-memos` |
| `credit_memo_applications` | `POST /credit-memos/{credit_memo_id}/applications`, keeping the memo's current applications |
| `invoice_payments` | `POST /invoices/{invoice_id}/payments`. `account_code` must belong to exactly one bank account |

To open an invoice in the Rillet UI, include a `CUSTOMER_CUSTOM` entry in its `external_references`.

## Usage

### Running the Target

```bash
# Display version
target-rillet --version

# Display help
target-rillet --help

# Run with a tap
tap-some-source | target-rillet --config config.json
```

## Development

### Setup

```bash
# Install poetry
pipx install poetry

# Install dependencies
poetry install
```

### Running Tests

```bash
poetry run pytest
```

### CLI Testing

```bash
poetry run target-rillet --help
```

## License

Apache 2.0
