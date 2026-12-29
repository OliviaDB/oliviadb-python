# SPDX-License-Identifier: Apache-2.0
"""The v2 facade (design sdk-0.6). Expected values are worked out by hand: RFC 3986 2.1/2.3 for
key text, u64 max 18446744073709551615 for versions, the decimal arithmetic by hand, and the retry
design 9.4 for the controller."""

import datetime as dt
import decimal
import re
import unittest
from types import TracebackType

from oliviadb import v2


class raises:
    """``with raises(Error, match=...) as ei``: the error is ``ei.value``."""

    def __init__(self, kind: type[BaseException], match: str | None = None) -> None:
        self.kind, self.match = kind, match
        self.value: BaseException = BaseException()

    def __enter__(self) -> "raises":
        return self

    def __exit__(self, t: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None) -> bool:
        assert t is not None and e is not None and issubclass(t, self.kind), f"{self.kind.__name__} was not raised"
        assert self.match is None or re.search(self.match, str(e)), f"{e} does not match {self.match}"
        self.value = e
        return True


def test_version_is_canonical_unsigned_and_lossless() -> None:
    assert str(v2.Version.parse("18446744073709551615")) == "18446744073709551615"
    for bad in ["18446744073709551616", "01", "-1", "", "1.0", " 1"]:
        with raises(v2.V2Error):
            v2.Version.parse(bad)
    big = v2.loads('{"version": 9007199254740993, "f": 1.5}')
    assert str(v2.Version.member(big, "version")) == "9007199254740993"
    with raises(v2.V2Error):
        v2.Version.from_json(big["f"])
    with raises(v2.V2Error):
        v2.Version.from_json(True)
    with raises(v2.V2Error):
        v2.Version.from_json(-1)
    with raises(v2.V2Error, match="missing"):
        v2.Version.member({}, "version")
    assert v2.Version.parse("9007199254740993") > v2.Version.parse("9007199254740992")
    assert v2.Version.parse("2") == v2.Version.parse("2")
    assert len({v2.Version.parse("2"), v2.Version.parse("2")}) == 1
    assert not hasattr(v2.Version.parse("1"), "__int__")
    with raises(TypeError):
        v2.Version()


def test_decimals_are_exact_whatever_the_ambient_context() -> None:
    d = decimal.Decimal
    with decimal.localcontext() as ctx:
        ctx.prec = 3
        assert str(v2.dec_add(v2.dec_parse("123456.50"), v2.dec_parse("0.25"))) == "123456.75"
    assert v2.dec_eq(v2.dec_parse("1.0"), v2.dec_parse("1.00"))
    assert hash(v2.dec_parse("1.0")) == hash(v2.dec_parse("1.00"))
    assert str(v2.dec_parse("1.00")) == "1.00"
    assert str(v2.dec_parse("-0.00")) == "0.00"
    assert str(v2.dec_sub(v2.dec_parse("10.5"), v2.dec_parse("0.75"))) == "9.75"
    assert str(v2.dec_mul(v2.dec_parse("1.5"), v2.dec_parse("-2.0"))) == "-3.00"
    assert str(v2.dec_rescale(d("2.5"), 0, "half-even")) == "2"
    assert str(v2.dec_rescale(d("3.5"), 0, "half-even")) == "4"
    assert str(v2.dec_rescale(d("-2.5"), 0, "half-up")) == "-3"
    assert str(v2.dec_rescale(d("-2.1"), 0, "floor")) == "-3"
    assert str(v2.dec_rescale(d("-2.9"), 0, "down")) == "-2"
    assert str(v2.dec_rescale(d("2.1"), 0, "ceiling")) == "3"
    assert str(v2.dec_rescale(d("1.5"), 3, "exact")) == "1.500"
    assert str(v2.dec_rescale(d("1.00"), 0, "exact")) == "1"
    with raises(v2.V2Error, match="non-zero digit"):
        v2.dec_rescale(d("1.5"), 0, "exact")
    with raises(TypeError):
        v2.dec_parse(1.5)  # type: ignore[arg-type]
    with raises(v2.V2Error):
        v2.dec_parse("1e5")
    assert str(v2.dec_parse("9" * 63)) == "9" * 63
    with raises(v2.V2Error, match="63"):
        v2.dec_parse("9" * 64)
    with raises(v2.V2Error, match="63"):
        v2.dec_add(v2.dec_parse("9" * 63), d(1))
    assert (
        str(v2.dec_parse("12345678901234567890123456789012345678901.50"))
        == "12345678901234567890123456789012345678901.50"
    )


def test_key_text_vectors() -> None:
    vectors = [
        ("C1", "C1"), ("a/b", "a%2Fb"), ("%2F", "%252F"), ("a,b", "a%2Cb"), ("a b", "a%20b"), ("*", "%2A"),
        ("~x", "%7Ex"), ("$s", "%24s"), ("é", "%C3%A9"), ("a-b_c.d", "a-b_c.d"), ("a:b", "a:b"),
    ]  # fmt: skip
    for raw, enc in vectors:
        assert v2.encode_key_part(raw) == enc
        assert v2.decode_key_part(enc) == raw
    t = v2.encode_key([["C1"], ["2024", "a/b"]])
    assert t == "C1/2024,a%2Fb"
    assert v2.parse_key(t) == [["C1"], ["2024", "a/b"]]
    assert v2.encode_key([["P1"], ["1"]]) != v2.encode_key([["P2"], ["1"]])
    for bad in ["a%2fb", "%41", "100%", "%G0", "*", "~", "a b", "é", "%FF"]:
        with raises(v2.V2Error):
            v2.decode_key_part(bad)
    with raises(v2.V2Error, match="at least one level"):
        v2.parse_key("")
    assert v2.parse_key("a//b") == [["a"], [""], ["b"]]


class Fake(v2.Clock):
    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s


def test_retry_controller() -> None:
    sends = []

    def always(kind: str, **kw: float) -> object:
        def f(a: v2.Attempt) -> None:
            sends.append(a.number)
            raise v2.AttemptFailed(kind, RuntimeError(kind), **kw)  # type: ignore[arg-type]

        return f

    with raises(v2.RetryError) as ei:
        v2.run_retry("read", v2.RetryBudget(), always("unsent"), clock=Fake())  # type: ignore[arg-type]
    assert ei.value.reason == "exhausted" and sends == [1]
    sends.clear()
    with raises(v2.RetryError) as ei:
        v2.run_retry("write", v2.RetryBudget.background(), always("lost"), clock=Fake())  # type: ignore[arg-type]
    assert ei.value.reason == "outcome-unknown" and sends == [1]
    stats = v2.RetryStats()

    def third(a: v2.Attempt) -> int:
        if a.number < 3:
            raise v2.AttemptFailed("lost", RuntimeError("x"))
        return a.number

    assert v2.run_retry("read", v2.RetryBudget.background(), third, clock=Fake(), stats=stats) == 3
    assert (stats.sends, stats.retries) == (3, 2) and abs(stats.waited_s - 0.15) < 1e-9
    waits: list[float] = []

    def refused_once(a: v2.Attempt) -> None:
        if a.number < 2:
            raise v2.AttemptFailed("refused", RuntimeError("429"), 0.7)

    v2.run_retry("write", v2.RetryBudget.background(), refused_once, clock=Fake(), observe=lambda n, w: waits.append(w))
    assert waits == [0.7]
    with raises(v2.RetryError) as ei:
        v2.run_retry("write", v2.RetryBudget.background(), always("refused", retry_after_s=20.0), clock=Fake())  # type: ignore[arg-type]
    assert ei.value.reason == "rate-limited" and ei.value.retry_after_s == 20.0
    sends.clear()
    with raises(v2.RetryError):
        v2.run_retry("read", v2.RetryBudget(1e9, 5), always("unsent"), clock=Fake())  # type: ignore[arg-type]
    assert sends == [1, 2, 3, 4, 5]
    with raises(TypeError):
        v2.Attempt(object(), 1)


def test_wire_forms() -> None:
    u64 = v2.int_codec(64, False)
    assert u64.encode(9007199254740993) == "9007199254740993"
    assert u64.encode(7) == 7
    assert u64.decode("9007199254740993") == 9007199254740993
    with raises(v2.V2Error):
        v2.int_codec(8, False).decode(300)
    with raises(v2.V2Error):
        v2.int_codec(8, False).decode(True)
    with raises(v2.V2Error):
        v2.DECIMAL.decode(1.5)
    assert v2.DECIMAL.encode(v2.DECIMAL.decode("1.50")) == "1.50"
    f = {"a": None, "b": "x"}
    assert v2.field_of(f, "a", v2.STRING) is None and v2.field_of(f, "c", v2.STRING) is None
    assert v2.required(f, "b", v2.STRING) == "x"
    with raises(v2.V2Error, match="missing"):
        v2.required(f, "a", v2.STRING)
    m = v2.MASKED.decode("***-**-1234")
    assert m.display() == "***-**-1234"
    with raises(v2.V2Error, match="never written back"):
        v2.MASKED.encode(m)
    assert v2.BYTES.decode("00ff") == b"\x00\xff" and v2.BYTES.encode(b"\x00\xff") == "00ff"
    with raises(v2.V2Error):
        v2.one_of(["a", "b"]).decode("c")
    assert v2.DATE.decode("2026-12-16") == dt.date(2026, 12, 16)
    with raises(v2.V2Error):
        v2.DATE.decode("2026-02-31")
    t = v2.TIMESTAMP.decode("2026-12-16t12:00:00+02:00")
    assert v2.TIMESTAMP.encode(t) == "2026-12-16T10:00:00.000000Z"
    with raises(v2.V2Error, match="naive"):
        v2.TIMESTAMP.encode(dt.datetime(2026, 12, 16))
    assert v2.reported_value(v2.Value(3)) == 3 and v2.reported_value(v2.Omitted()) is None


def test_find_reads_hits_with_and_without_a_root() -> None:
    f = v2.Find("Customer/Card", ("pan",), ("4111",), lambda n: n["key"]["id"])
    a = f.answer(
        {
            "index": "card_by_pan",
            "next": "ab",
            "results": [
                {"path": "Customer/C1/Card/1", "record": "Customer/C1", "root": {"key": {"id": "C1"}, "fields": {}}},
                {"path": "Customer/C2/Card/1", "record": "Customer/C2"},
            ],
        }
    )
    assert (a.index, a.next) == ("card_by_pan", "ab")
    assert (a.hits[0].root, a.hits[1].root, a.hits[1].path) == ("C1", None, "Customer/C2/Card/1")
    with raises(v2.V2Error, match="results"):
        f.answer({"index": "x"})
    with raises(v2.V2Error, match="one value"):
        v2.Find("T", ("a", "b"), ("1",), lambda n: n)


def test_find_reads_canonical_v2_shape() -> None:
    # OliviaDB/oliviadb#565, server shape.rs (GET /v1/find/<type>?shape=v2): items[] with node.
    f = v2.Find("Customer/Card", ("pan",), ("4111",), lambda n: n["key"]["id"])
    a = f.answer(
        {
            "index": "card_by_pan",
            "next": "ab",
            "items": [
                {"path": "Customer/C1/Card/1", "record": "Customer/C1", "node": {"key": {"id": "C1"}, "fields": {}}},
                {"path": "Customer/C2/Card/1", "record": "Customer/C2"},
            ],
        }
    )
    assert (a.index, a.next) == ("card_by_pan", "ab")
    assert (a.hits[0].root, a.hits[1].root, a.hits[1].path) == ("C1", None, "Customer/C2/Card/1")


class V2Tests(unittest.TestCase):
    def test_find(self) -> None:
        test_find_reads_hits_with_and_without_a_root()
        test_find_reads_canonical_v2_shape()

    def test_version(self) -> None:
        test_version_is_canonical_unsigned_and_lossless()

    def test_decimals(self) -> None:
        test_decimals_are_exact_whatever_the_ambient_context()

    def test_key_text(self) -> None:
        test_key_text_vectors()

    def test_retry(self) -> None:
        test_retry_controller()

    def test_wire(self) -> None:
        test_wire_forms()


if __name__ == "__main__":
    unittest.main()


def test_masked_prints_and_serialises_as_the_text_sent_and_equals_only_masked() -> None:
    """OliviaDB/oliviadb#357."""
    m = v2.Masked("***-**-1234")
    assert str(m) == f"{m}" == m.display() == "***-**-1234"
    assert m.to_json() == "***-**-1234"
    assert m == v2.Masked("***-**-1234") and m != v2.Masked("***-**-5678")
    assert m.__eq__("***-**-1234") is NotImplemented
