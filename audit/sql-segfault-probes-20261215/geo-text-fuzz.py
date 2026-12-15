#!/usr/bin/env python3
"""Emit SQL that fuzzes built-in geometric type text input via pg_input_is_valid."""

import random
import sys

rng = random.Random(4312026)
chars = "(),[]<>+-.0123456789eENaIfity/\\{};: \t"
values = [
    "", " ", "(1,2)", "[(0,0),(1,1)]", "{1,2,3}",
    "((0,0),(1,1),(2,2))", "<(0,0),1>", "(1e309,-1e-9999)",
    "(NaN,Infinity)", "(-Infinity,+Infinity)", "[]", "{}", "<>",
    "((((", "))))", "(1,2),(3,4)", "[(1,2)]", "((1,2))",
]

for i in range(2030):
    mode = i % 8
    if mode == 0:
        value = "".join(rng.choice(chars) for _ in range(rng.randrange(0, 160)))
    elif mode == 1:
        n = rng.randrange(1, 800)
        value = "(" * n + rng.choice(["0", "1e9999", "NaN", "-0.0", ""]) + ")" * rng.randrange(0, n + 1)
    elif mode == 2:
        n = rng.randrange(1, 700)
        point = f"({rng.randrange(-10**9, 10**9)},{rng.randrange(-10**9, 10**9)})"
        value = "[" + ",".join([point] * n) + "]"
    elif mode == 3:
        token = rng.choice(["1e", "1e+", "1e-", "--1", "+-0", "Infinity", "NaN", "Inf", "0x1p+2", "1." + "9" * rng.randrange(1, 300)])
        value = "(" + token + "," + rng.choice([token, "0", "-0", "1e-9999"]) + ")"
    elif mode == 4:
        value = rng.choice(["π", "é", "💥", "\u202e", "\u0001"]) * rng.randrange(1, 40)
    elif mode == 5:
        value = rng.choice(["(", "[", "{", "<"]) + "1,2" * rng.randrange(1, 1000) + rng.choice([")", "]", "}", ">"])
    elif mode == 6:
        value = "(" * rng.randrange(0, 40) + rng.choice(["(0,0)", "(1,2)", ""]) + ")" * rng.randrange(0, 40)
    else:
        value = rng.choice(["point", "lseg", "line", "box", "path", "polygon", "circle"])
        value += "".join(rng.choice(chars) for _ in range(rng.randrange(0, 80)))
    values.append(value)


def sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


lines = [
    "CREATE ROLE geofuzz;",
    "SET ROLE geofuzz;",
    "CREATE TEMP TABLE geo_inputs(s text);",
    "INSERT INTO geo_inputs VALUES " + ",".join(f"({sql_literal(v)})" for v in values) + ";",
    "SELECT t.typname, count(*) FILTER (WHERE pg_input_is_valid(i.s,t.typname)) AS accepted, count(*) AS tested "
    "FROM geo_inputs i CROSS JOIN (VALUES ('point'),('lseg'),('line'),('box'),('path'),('polygon'),('circle')) AS t(typname) "
    "GROUP BY t.typname ORDER BY t.typname;",
    "SELECT 42;",
]
sys.stdout.write("\n".join(lines) + "\n")
