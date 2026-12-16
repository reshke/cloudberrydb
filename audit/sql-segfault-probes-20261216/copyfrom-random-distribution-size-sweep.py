#!/usr/bin/env python3
"""Create ASCII COPY rows around allocator size boundaries."""
lengths = (1023, 1024, 1025, 2047, 2048, 2049,
           4095, 4096, 4097, 8191, 8192, 8193)
with open('/tmp/cb-copy-ascii-sizes.csv', 'w', encoding='ascii', newline='') as f:
    for n in lengths:
        f.write('a' * n + '\n')
print('row lengths:', ', '.join(map(str, lengths)))
