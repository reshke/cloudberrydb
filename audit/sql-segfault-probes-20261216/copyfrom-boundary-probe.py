#!/usr/bin/env python3
"""Generate valid CSV rows that cross COPY parser read-buffer boundaries."""

import csv
import random


random.seed(0xCBDB)
lengths = [0, 1, 2, 32766, 32767, 32768, 32769, 65533, 65534, 65535,
           65536, 65537, 65538, 131070, 131071, 131072, 131073]
values = ["a" * n for n in lengths]

# Exercise CSV dequoting, doubled quotes, delimiters, CR/LF and escape bytes
# while each row straddles the 64 KiB input-buffer boundary.
alphabet = 'ab,"\\\r\n'
for n in (32760, 32767, 32768, 32769, 65530, 65535, 65536, 65537, 131068):
    values.append("".join(random.choice(alphabet) for _ in range(n)))

with open("/tmp/cb-copy-boundary.csv", "w", encoding="utf-8", newline="") as f:
    writer = csv.writer(f, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
    writer.writerows((v,) for v in values)

print(f"rows={len(values)} payload_bytes={sum(map(len, values))}")
