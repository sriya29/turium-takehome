import io
import uuid

import pytest

from pulsepay.services.batches import BadUpload, LineReader
from pulsepay.domain import MAX_LINE_CHARS, RowError, clean_raw_line, is_header, parse_line, validate_line

TS = "2026-12-01T00:00:00Z"


def test_plain_and_quoted_lines():
    assert parse_line(f"r1,rcp_00001,100,{TS}") == ["r1", "rcp_00001", "100", TS]
    assert parse_line('"r,1",rcp_00001,"100",x') == ["r,1", "rcp_00001", "100", "x"]


def test_unclosed_quote_stays_on_its_line():
    row = parse_line(f'q-2,"rcp_00002,100,{TS}')
    assert row[0] == "q-2" and len(row) != 4  # one invalid row, nothing swallowed


def test_nul_bytes_are_kept_visible_not_repaired():
    raw = clean_raw_line("a,rcp_00\x0002,1,t\r\n")
    assert raw == "a,rcp_00\ufffd02,1,t"
    with pytest.raises(RowError):
        validate_line(3, raw)


def test_huge_line_is_truncated_and_rejected():
    raw = clean_raw_line("a," + "9" * 1_000_000 + f",{TS}")
    assert len(raw) == MAX_LINE_CHARS + 1
    with pytest.raises(RowError, match="longer than"):
        validate_line(4, raw)


def test_validate_line_ok_and_wrong_column_count():
    row = validate_line(2, f"ext-1,rcp_00001,1500,{TS}")
    assert (row.line_no, row.external_ref, row.amount_cents) == (2, "ext-1", 1500)
    with pytest.raises(RowError, match="columns"):
        validate_line(2, "ext-1,rcp_00001,1500")


def test_header_must_match_spec_order():
    assert is_header("\ufeffExternal_Ref, recipient_account_id ,amount_cents,updated_at")
    assert not is_header("recipient_account_id,external_ref,amount_cents,updated_at")


def test_reader_stores_every_physical_line_raw():
    text = io.StringIO(
        "external_ref,recipient_account_id,amount_cents,updated_at\n"
        f"ok-1,rcp_00001,100,{TS}\n"
        f'bad-1,"rcp_00002,100,{TS}\n'
        "bad-2,rcp\x0000003,100\n"
        "\n"
        f"ok-2,rcp_00004,100,{TS}\n"
    )
    reader = LineReader(text)
    reader.header()
    batch = uuid.uuid4()
    rows = reader.chunk(batch, 100)
    assert [(r[1], r[2].split(",")[0]) for r in rows] == [(2, "ok-1"), (3, "bad-1"), (4, "bad-2"), (6, "ok-2")]
    assert all(r[0] == batch for r in rows)


def test_reader_rejects_missing_header():
    with pytest.raises(BadUpload):
        LineReader(io.StringIO(f"ok-1,rcp_00001,100,{TS}\n")).header()
