"""The Python enums must match the Postgres enum types exactly."""

import pathlib
import re

import pytest

from pulsepay.models import AccountType, BatchStatus, PayoutStatus, TransferType, WebhookStatus

SCHEMA = (pathlib.Path(__file__).resolve().parent.parent / "migrations" / "001_schema.sql").read_text()


def sql_enum(name: str) -> list[str]:
    m = re.search(rf"CREATE TYPE {name}\s+AS ENUM \(([^)]*)\)", SCHEMA)
    assert m, f"enum {name} not found in schema"
    return re.findall(r"'([^']+)'", m.group(1))


@pytest.mark.parametrize("enum, sql_name", [
    (AccountType, "account_type"),
    (TransferType, "transfer_type"),
    (BatchStatus, "batch_status"),
    (PayoutStatus, "payout_status"),
    (WebhookStatus, "webhook_status"),
])
def test_enum_matches_schema(enum, sql_name):
    assert [e.value for e in enum] == sql_enum(sql_name)


def test_enum_members_are_plain_strings():
    assert PayoutStatus.SETTLED == "SETTLED" and isinstance(PayoutStatus.SETTLED, str)
