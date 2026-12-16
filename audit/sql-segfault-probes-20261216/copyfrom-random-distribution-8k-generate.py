#!/usr/bin/env python3
"""Create the 8 KiB COPY inputs used by the psql repro scripts."""
for path in ('/tmp/cb-copy-minimal-8k.csv', '/tmp/cb-copy-minimal-text-8k.txt'):
    with open(path, 'w', encoding='ascii', newline='') as f:
        f.write('a' * 8192 + '\n')
