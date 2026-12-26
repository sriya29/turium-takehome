import io
import uuid

from pulsepay.batches import MAX_FIELD_CHARS, _LineReader, parse_line


def test_plain_line():
    assert parse_line("r1,rcp_00001,100,2026-12-01T00:00:00Z\n") == ["r1", "rcp_00001", "100", "2026-12-01T00:00:00Z"]


def test_quoted_fields():
    assert parse_line('"r,1",rcp_00001,"100",x\r\n') == ["r,1", "rcp_00001", "100", "x"]


def test_unclosed_quote_stays_on_its_line():
    row = parse_line('q-2,"rcp_00002,100,2026-12-01T00:00:00Z\n')
    assert row[0] == "q-2" and len(row) != 4  # one invalid row, nothing swallowed


def test_nul_bytes_are_kept_visible_not_repaired():
    assert parse_line("a,b\x00c,1,t") == ["a", "b\ufffdc", "1", "t"]


def test_huge_field_is_truncated():
    row = parse_line("a," + "x" * 1_000_000 + ",1,t")
    assert len(row[1]) == MAX_FIELD_CHARS


def test_reader_keeps_going_after_malformed_lines():
    text = io.StringIO(
        "external_ref,recipient_account_id,amount_cents,updated_at\n"
        "ok-1,rcp_00001,100,2026-12-01T00:00:00Z\n"
        'bad-1,"rcp_00002,100,2026-12-01T00:00:00Z\n'
        "bad-2,rcp\x0000003,100\n"
        "\n"
        "ok-2,rcp_00004,100,2026-12-01T00:00:00Z\n"
    )
    reader = _LineReader(text)
    assert reader.header()[0] == "external_ref"
    rows = reader.chunk([0, 1, 2, 3], uuid.uuid4(), 100)
    assert [(r[1], r[2], r[-1]) for r in rows] == [
        (2, "ok-1", 4), (3, "bad-1", 2), (4, "bad-2", 3), (6, "ok-2", 4)]
