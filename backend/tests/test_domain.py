from datetime import datetime, timezone

import pytest

from pulsepay.domain import (
    PayoutRow, RowError, backoff_seconds, decode_cursor, dedupe_latest, encode_cursor,
    is_retryable_status, parse_timestamp, parse_uuid, platform_fee, seed_id, sign_webhook, validate_row,
    verify_webhook,
)

RCP = seed_id("rcp_00001")


@pytest.mark.parametrize("amount", [1, 49, 50, 99, 100, 149, 150, 12345, 10_000_000_000])
def test_fee_conserves_money(amount):
    fee = platform_fee(amount)
    assert 0 <= fee <= amount
    assert (amount - fee) + fee == amount


def test_fee_is_one_percent_half_up():
    assert platform_fee(10_000) == 100
    assert platform_fee(150) == 2   # 1.5 -> 2
    assert platform_fee(149) == 1   # 1.49 -> 1
    assert platform_fee(49) == 0


def test_validate_row_ok():
    r = validate_row(2, 4, "ext-1", RCP.upper(), "1500", "2026-12-01T10:00:00Z")
    assert r.amount_cents == 1500
    assert r.recipient_account_id == RCP  # canonical lowercase UUID
    assert r.updated_at == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)


@pytest.mark.parametrize("cols,ref,rcp,amt,ts", [
    (3, "a", RCP, "10", "2026-01-01T00:00:00Z"),       # wrong column count
    (4, "", RCP, "10", "2026-01-01T00:00:00Z"),        # missing ref
    (4, "a", "", "10", "2026-01-01T00:00:00Z"),            # missing recipient
    (4, "a", RCP, "-5", "2026-01-01T00:00:00Z"),       # negative
    (4, "a", RCP, "0", "2026-01-01T00:00:00Z"),        # zero
    (4, "a", RCP, "12.50", "2026-01-01T00:00:00Z"),    # not integer cents
    (4, "a", RCP, "abc", "2026-01-01T00:00:00Z"),
    (4, "a", RCP, "10", "not-a-date"),
    (4, "a", RCP, "10", ""),
    (4, "a", "rcp_00001", "10", "2026-01-01T00:00:00Z"),       # a name, not a UUID
    (4, "a", "1234", "10", "2026-01-01T00:00:00Z"),            # not a UUID
])
def test_validate_row_rejects(cols, ref, rcp, amt, ts):
    with pytest.raises(RowError):
        validate_row(2, cols, ref, rcp, amt, ts)


def test_parse_timestamp_variants():
    assert parse_timestamp("1700000000").year == 2023
    assert parse_timestamp("2026-01-01T00:00:00").tzinfo is not None
    assert parse_timestamp("2026-01-01T05:30:00+05:30") == datetime(2026, 1, 1, tzinfo=timezone.utc)


def _row(line, ref, ts):
    return PayoutRow(line, ref, "rcp", 1, datetime.fromtimestamp(ts, tz=timezone.utc))


def test_dedupe_keeps_newest_then_latest_line():
    rows = [_row(1, "a", 100), _row(2, "a", 300), _row(3, "a", 200), _row(4, "b", 5), _row(5, "b", 5)]
    winners, losers = dedupe_latest(rows)
    by_ref = {w.external_ref: w.line_no for w in winners}
    assert by_ref == {"a": 2, "b": 5}
    assert sorted(l.line_no for l in losers) == [1, 3, 4]


def test_webhook_signature_roundtrip_and_tamper():
    body = b'{"id":1}'
    header = sign_webhook("s3cret", 1_000, body)
    assert verify_webhook("s3cret", header, body, now=1_010)
    assert not verify_webhook("s3cret", header, b'{"id":2}', now=1_010)
    assert not verify_webhook("other", header, body, now=1_010)
    assert not verify_webhook("s3cret", header, body, now=10_000)  # replay outside tolerance
    assert not verify_webhook("s3cret", "garbage", body, now=1_010)


def test_backoff_grows_and_caps():
    for attempt in range(1, 10):
        d = backoff_seconds(attempt, base=2, cap=60)
        assert 0 < d <= min(60, 2 * 2 ** (attempt - 1))


def test_retryable_statuses():
    assert is_retryable_status(500) and is_retryable_status(503) and is_retryable_status(429)
    assert not is_retryable_status(400) and not is_retryable_status(404)


def test_cursor_roundtrip_and_garbage():
    assert decode_cursor(encode_cursor({"before": 42})) == {"before": 42}
    with pytest.raises(ValueError):
        decode_cursor("!!!not-base64")


def test_seed_ids_are_uuid5_of_the_name():
    # Must match 002_seed.sql: uuid_generate_v5(uuid_generate_v5(uuid_ns_dns(), 'pulsepay'), name)
    assert seed_id("wallet_alice") == "fadce7f5-e248-58f0-8841-9666f93c40d0"
    assert seed_id("rcp_00001") == "e4d63015-3fde-5edb-a415-7faed081a1a5"


def test_parse_uuid():
    assert parse_uuid(" E4D63015-3FDE-5EDB-A415-7FAED081A1A5 ") == "e4d63015-3fde-5edb-a415-7faed081a1a5"
    assert parse_uuid("rcp_00001") is None and parse_uuid("") is None and parse_uuid(None) is None
