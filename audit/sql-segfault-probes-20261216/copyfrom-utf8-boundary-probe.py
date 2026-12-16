#!/usr/bin/env python3
"""Place 2-, 3-, and 4-byte UTF-8 code points across COPY buffer edges."""
import csv

positions = (65532, 65533, 65534, 65535, 65536, 65537,
             131068, 131069, 131070, 131071, 131072, 131073)
chars = ('é', '€', '𝄞')
rows = [[('A' * pos) + ch + ('Z' * 257)]
        for pos in positions for ch in chars]
with open('/tmp/cb-copy-utf8-boundary.csv', 'w', encoding='utf-8', newline='') as f:
    csv.writer(f, lineterminator='\n').writerows(rows)
print(f'rows={len(rows)} expected_octets={sum(len(r[0].encode("utf-8")) for r in rows)}')
