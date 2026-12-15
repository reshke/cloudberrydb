#!/usr/bin/env python3
"""Generate binary COPY inputs for pg_snapshot's receive function."""

import struct
from pathlib import Path


OUT = Path("/tmp")
SIGNATURE = b"PGCOPY\n\xff\r\n\x00"


def copy_stream(payload):
    stream = bytearray(SIGNATURE + struct.pack("!ii", 0, 0))
    stream += struct.pack("!h", 1)
    stream += struct.pack("!i", len(payload))
    stream += payload
    stream += struct.pack("!h", -1)
    return stream


def snapshot(nxip, xmin=3, xmax=20, xips=(), trailing=b""):
    payload = struct.pack("!iQQ", nxip, xmin, xmax)
    if xips:
        payload += struct.pack("!" + "Q" * len(xips), *xips)
    return payload + trailing


cases = [
    ("valid_zero", snapshot(0, 3, 20)),
    ("valid_one", snapshot(1, 3, 20, (5,))),
    ("valid_many", snapshot(4, 3, 20, (4, 5, 6, 7))),
    ("valid_epoch_wrap", snapshot(3, 4294967294, 4294967301,
                                   (4294967294, 4294967296, 4294967300))),
    ("negative_count", snapshot(-1)),
    ("int32_max_count", snapshot(2147483647)),
    ("zero_xmin", snapshot(0, 0, 20)),
    ("zero_xmax", snapshot(0, 3, 0)),
    ("xmax_before_xmin", snapshot(0, 20, 3)),
    ("missing_payload", b""),
    ("partial_count", b"\x00\x00"),
    ("missing_xmin", struct.pack("!i", 0)),
    ("partial_xmin", struct.pack("!iQ", 0, 3)),
    ("missing_xmax", struct.pack("!iQ", 0, 3)),
    ("partial_xmax", struct.pack("!iQI", 0, 3, 0)),
    ("missing_xip", snapshot(1, 3, 20)),
    ("partial_xip", snapshot(1, 3, 20) + b"\x00\x00\x00\x01"),
    ("xip_below_xmin", snapshot(1, 5, 20, (4,))),
    ("xip_equal_xmin", snapshot(1, 5, 20, (5,))),
    ("xip_equal_xmax", snapshot(1, 5, 20, (20,))),
    ("xip_above_xmax", snapshot(1, 5, 20, (21,))),
    ("xip_unsorted", snapshot(2, 3, 20, (5, 4))),
    ("xip_duplicate_pair", snapshot(2, 3, 20, (5, 5))),
    ("xip_duplicate_triple", snapshot(3, 3, 20, (5, 5, 5))),
    ("xip_duplicate_tail", snapshot(4, 3, 20, (5, 5, 5, 6))),
    ("xip_zero", snapshot(1, 0, 20, (0,))),
    ("trailing_byte", snapshot(0, 3, 20, trailing=b"Z")),
    ("trailing_full_xid", snapshot(0, 3, 20, trailing=struct.pack("!Q", 7))),
    ("count_too_large", snapshot(134217728)),
    ("large_count_truncated", snapshot(1000000)),
    ("max_xid_values", snapshot(2, 0xFFFFFFFFFFFFFFFF,
                                 0xFFFFFFFFFFFFFFFF,
                                 (0xFFFFFFFFFFFFFFFF, 0xFFFFFFFFFFFFFFFF))),
    ("near_wrap_unsorted", snapshot(2, 4294967290, 4294967300,
                                    (4294967297, 4294967296))),
    ("many_duplicate", snapshot(100, 3, 200, (5,) * 100)),
]

script = ["TRUNCATE vuln.snapshot_probe;", r"\set ON_ERROR_STOP off"]
for index, (name, payload) in enumerate(cases):
    path = OUT / f"pg-snapshot-{index:02d}.copy"
    path.write_bytes(copy_stream(payload))
    script.append(
        rf"\copy vuln.snapshot_probe FROM '{path}' WITH (FORMAT binary)"
    )
    script.append(rf"\echo case {index:02d} {name}")
script += [
    "SELECT count(*) AS accepted_rows FROM vuln.snapshot_probe;",
    "SELECT 42;",
]
(OUT / "pg-snapshot-fuzz.sql").write_text("\n".join(script) + "\n")
print(f"Generated {len(cases)} pg_snapshot binary COPY cases in {OUT}")
