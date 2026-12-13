"""Independent FTB1 reference reader. Use read_frame on a buffered binary stream."""
import io
import struct
import sys


class Cursor:
    def __init__(self, body):
        self.data = io.BytesIO(body)
        self.slots = [None] * 64

    def take(self, n):
        value = self.data.read(n)
        if len(value) != n:
            raise ValueError("short field")
        return value

    def number(self, code="B"):
        fmt = "<" + code
        return struct.unpack(fmt, self.take(struct.calcsize(fmt)))[0]

    def tag(self, maximum):
        value = self.number()
        if value > maximum:
            raise ValueError("unknown tag")
        return value

    def text(self):
        tag = self.number()
        if tag < 128:
            size = tag if tag < 127 else self.number("I")
            return self.take(size).decode()
        slot = tag % 64
        if tag < 192:
            self.slots[slot] = self.take(self.number("H")).decode()
        if self.slots[slot] is None:
            raise ValueError("undefined dictionary slot")
        return self.slots[slot]

    def time(self, start):
        offset = self.number("I")
        value = self.number("Q") if offset == 0xffffffff else start + offset
        if value >= 2**64:
            raise ValueError("time overflow")
        return value

    def attrs(self):
        values = (self.text, lambda: self.number("q"), lambda: self.number("d"),
                  lambda: False, lambda: True, lambda: self.take(16))
        return [(self.text(), values[self.tag(5)]()) for _ in range(self.number("H"))]

    def record(self):
        tag = self.tag(7)
        if not tag:
            raise ValueError("reserved tag")
        if tag == 7:
            ids = (self.take(16), self.take(8), self.take(8))
            name, kind, start = self.text(), self.tag(4), self.number("Q")
            end, status = self.time(start), self.tag(2)
            error = self.text() if status == 2 else None
            attrs = self.attrs()
            events = [(self.text(), self.time(start), self.attrs())
                      for _ in range(self.number("H"))]
            return (tag, ids, name, kind, start, end, status, error, attrs, events)
        kind, name, help_text = self.tag(4), self.text(), self.text()
        unit = self.text() if self.tag(1) else None
        labels = [(self.text(), self.text()) for _ in range(self.number("H"))]
        if tag in (4, 5):
            payload = [self.number("Q"), self.number("Q")]
            if tag == 5:
                payload.append(self.number("Q"))
                payload.extend(self.number("Q") if self.tag(1) else None for _ in range(2))
            payload.append([(self.number("Q" if tag == 4 else "i"), self.number("Q"))
                            for _ in range(self.number("H"))])
        else:
            payload = self.number({1: "q", 2: "q", 3: "d", 6: "Q"}[tag])
        return tag, kind, name, help_text, unit, labels, payload


def read_frame(stream):
    header = stream.read(20)
    if not header:
        return None
    if len(header) != 20:
        raise ValueError("truncated header")
    magic, length, count, timestamp = struct.unpack("<4sIIQ", header)
    if magic != b"FTB1" or not 22 <= length <= 4 * 1024 * 1024:
        raise ValueError("invalid frame")
    body = stream.read(length - 20)
    if len(body) != length - 20:
        raise ValueError("truncated body")
    c = Cursor(body)
    service, scope = c.text(), c.text()
    records = [c.record() for _ in range(count)]
    if c.data.read(1):
        raise ValueError("trailing bytes")
    return service, scope, timestamp, records


def check(stream):
    raw = stream.read()
    stream = io.BytesIO(raw)
    service, scope, ns, points = read_frame(stream)
    # The decoder must not publish any incomplete prefix of a valid batch.
    for cut in range(1, stream.tell()):
        try:
            read_frame(io.BytesIO(raw[:cut]))
        except ValueError:
            continue
        raise AssertionError(f"accepted truncated frame at {cut}")
    assert (service, scope, ns) == ("demo", "test", 77)
    assert [p[0] for p in points] == list(range(1, 7))
    assert all(p[2:5] == ("requests", "", "ns") for p in points)
    assert all(p[5] == [("route", "/λ")] for p in points[:5])
    assert [p[-1] for p in points[:3]] == [2**63-1, -42, -0.25]
    assert points[3][-1] == [1, 5, [(4, 0), (2**64-1, 1)]]
    assert points[4][-1][:3] == [3, 3, 1]
    assert points[4][-1][-1] == [(-1, 1), (0, 1)]
    assert points[5][-1] == 3
    _, _, ns, spans = read_frame(stream)
    assert ns == 0 and len(spans) == 2 and spans[0] == spans[1]
    s = spans[0]
    assert s[1][0].hex() == "0123456789abcdef" * 2
    assert s[2:8] == ("fetch", 1, 20, 2**64-1, 2, "retry")
    assert s[8] == [("route", "/λ"), ("attempts", 2), ("ratio", 0.25), ("cached", False)]
    assert s[9] == [("sent", 25, [])]
    service, scope, ns, cases = read_frame(stream)
    assert (service, scope, ns, len(cases)) == ("", "", 0, 9)
    lengths = [0, 1, 3, 4, 126, 127, 128, 65535, 65536]
    for i, (n, item) in enumerate(zip(lengths, cases)):
        assert item[1][1] == item[1][2] == bytes.fromhex("0123456789abcdef")
        assert item[2:5] == ("x" * n, i % 5, 20)
        assert item[5] == [19, 20, 20 + 2**32 - 2, 20 + 2**32 - 1][i % 4]
        assert item[6:8] == (1 - i % 2, None)
        assert item[8][:2] == [("aaaa", -(2**63)), ("abba", True)]
        assert item[8][2][0] == "abba" and struct.pack("<d", item[8][2][1]) == struct.pack("<d", -0.0)
        assert item[8][3:] == [("aaaa", "λ" * n),
                               ("uuid", bytes.fromhex("218a342604fe4518b214b28b746dc68c"))]
        assert item[9] == [("sent", 0, [("inner", i)])]
    assert read_frame(stream) is None
    for magic, length, body in [(b"FTB2", 22, b"xx"), (b"FTB1", 2**32-1, b""),
                                (b"FTB1", 22, b"x"), (b"FTB1", 22, b"\xc0\0"),
                                (b"FTB1", 23, bytes(3))]:
        try:
            read_frame(io.BytesIO(struct.pack("<4sIIQ", magic, length, 0, 0) + body))
        except ValueError:
            continue
        raise AssertionError("accepted malformed frame")


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]:
        check(sys.stdin.buffer)
    else:
        while (frame := read_frame(sys.stdin.buffer)) is not None:
            print(len(frame[3]), "records")
