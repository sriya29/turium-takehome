import io

import pytest

from pulsepay.uploads import BadUpload, UploadStore
from pulsepay.domain import MAX_LINE_CHARS, RowError, clean_raw_line, is_header, parse_line, seed_id, validate_line

TS = "2026-12-01T00:00:00Z"
RCP = seed_id("rcp_00001")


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
    row = validate_line(2, f"ext-1,{RCP},1500,{TS}")
    assert (row.line_no, row.external_ref, row.recipient_account_id, row.amount_cents) == (2, "ext-1", RCP, 1500)
    with pytest.raises(RowError, match="columns"):
        validate_line(2, f"ext-1,{RCP},1500")
    with pytest.raises(RowError, match="UUID"):
        validate_line(2, f"ext-1,rcp_00001,1500,{TS}")


def test_header_must_match_spec_order():
    assert is_header("\ufeffExternal_Ref, recipient_account_id ,amount_cents,updated_at")
    assert not is_header("recipient_account_id,external_ref,amount_cents,updated_at")


def _save(tmp_path, data: bytes):
    store = UploadStore(str(tmp_path))
    saved = store.save(io.BytesIO(data))
    store.publish(saved, "b1")
    return store, saved


def test_upload_keeps_physical_line_numbers_and_resumes_at_offset(tmp_path):
    store, saved = _save(tmp_path, (
        "external_ref,recipient_account_id,amount_cents,updated_at\r\n"
        f"ok-1,{RCP},100,{TS}\n"
        f'bad-1,"{RCP},100,{TS}\r'          # bare CR ends a line too
        "bad-2,rcp\x0000003,100\n"
        "\n"
        f"ok-2,{RCP},100,{TS}\n"
    ).encode())
    assert (saved.rows_total, saved.header_line) == (4, 1)
    first, off, line = store.read("b1", saved.data_offset, saved.header_line, 2)
    assert [(n, r.split(",")[0]) for n, r in first] == [(2, "ok-1"), (3, "bad-1")]
    rest, off2, line2 = store.read("b1", off, line, 100)
    assert [(n, r.split(",")[0]) for n, r in rest] == [(4, "bad-2"), (6, "ok-2")]
    assert "\ufffd" in rest[0][1]                # NUL kept visible
    assert store.read("b1", off2, line2, 100)[0] == []


def test_upload_rejects_missing_header_and_empty_file(tmp_path):
    with pytest.raises(BadUpload, match="header"):
        UploadStore(str(tmp_path)).save(io.BytesIO(f"ok-1,{RCP},100,{TS}\n".encode()))
    with pytest.raises(BadUpload, match="empty"):
        UploadStore(str(tmp_path)).save(io.BytesIO(b"\n\n"))
    assert list(tmp_path.iterdir()) == []          # no temp file left behind
