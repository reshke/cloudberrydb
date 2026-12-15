#!/usr/bin/env python3
"""Generate a bounded binary-COPY corpus for tsvector receive/consumer checks."""

import argparse
import os
import random
import struct


def tsvector_value(entries):
    value = bytearray(struct.pack("!i", len(entries)))
    for lexeme, positions in entries:
        value += lexeme + b"\0" + struct.pack("!H", len(positions))
        for position in positions:
            value += struct.pack("!H", position)
    return bytes(value)


def binary_copy_row(value):
    return (
        b"PGCOPY\n\xff\r\n\0"
        + struct.pack("!II", 0, 0)
        + struct.pack("!h", 1)
        + struct.pack("!i", len(value))
        + value
        + struct.pack("!h", -1)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output_dir")
    args = parser.parse_args()
    output_dir = os.path.abspath(args.output_dir)
    os.makedirs(output_dir, exist_ok=True)
    rng = random.Random(920261215)

    cases = [
        struct.pack("!i", -1),
        struct.pack("!i", 1073741824),
        b"",
        b"\0",
        struct.pack("!i", 1),
        struct.pack("!i", 1) + b"\0",
        struct.pack("!i", 1) + b"\0\0\0",
        struct.pack("!i", 1) + b"a\0" + struct.pack("!H", 16384),
        struct.pack("!i", 1) + b"\0" + struct.pack("!H", 0),
        struct.pack("!i", 1) + b"a\0" + struct.pack("!H", 2)
        + struct.pack("!HH", 2, 1),
        struct.pack("!i", 1) + b"a" * 2049 + b"\0" + struct.pack("!H", 0),
        tsvector_value([]),
    ]

    for case_number in range(260):
        entry_count = rng.randrange(0, 30)
        entries = []
        for entry_number in range(entry_count):
            lexeme_len = rng.randrange(1, 180)
            lexeme = (
                f"{entry_number:03d}_".encode()
                + bytes([97 + rng.randrange(26)]) * max(0, lexeme_len - 4)
            )
            position_count = rng.choice([0, 0, 1, 2, 3, 7, 31, 255])
            positions = [
                (rng.randrange(4) << 14) | position
                for position in range(1, position_count + 1)
            ]
            entries.append((lexeme, positions))

        if case_number % 3 == 0:
            rng.shuffle(entries)
        value = tsvector_value(entries)
        if case_number % 5 == 0 and value:
            value = value[:rng.randrange(len(value))]
        elif case_number % 7 == 0 and len(value) > 4:
            mutated = bytearray(value)
            mutated[rng.randrange(4, len(value))] = rng.randrange(256)
            value = bytes(mutated)
        cases.append(value)

    script_path = os.path.join(output_dir, "fuzz.sql")
    with open(script_path, "w", encoding="utf-8") as script:
        script.write("\\set ON_ERROR_STOP off\n")
        script.write("CREATE TEMP TABLE tsv_copy_probe(v tsvector);\n")
        for index, value in enumerate(cases):
            binary_path = os.path.join(output_dir, f"case-{index:04d}.bin")
            with open(binary_path, "wb") as binary_file:
                binary_file.write(binary_copy_row(value))
            script.write(
                f"\\copy tsv_copy_probe(v) FROM '{binary_path}' WITH (FORMAT binary)\n"
            )
            script.write(
                "SELECT count(*) FROM (SELECT v::text || strip(v)::text || "
                "ts_filter(v, ARRAY['A','B','C','D']::\"char\"[])::text || "
                "setweight(v, 'A'::\"char\")::text || "
                "setweight(v, 'B'::\"char\", ARRAY['alpha','beta']::text[])::text || "
                "tsvector_concat(v,v)::text || tsvector_to_array(v)::text || "
                "octet_length(tsvectorsend(v))::text || "
                "ts_rank(v, plainto_tsquery('simple', 'alpha beta'))::text || "
                "ts_rank_cd(v, plainto_tsquery('simple', 'alpha beta'))::text "
                "AS result FROM tsv_copy_probe) AS consumers;\n"
            )
            script.write("TRUNCATE tsv_copy_probe;\n")
        script.write("SELECT 42;\n")

    print(f"generated {len(cases)} cases in {output_dir}")


if __name__ == "__main__":
    main()
