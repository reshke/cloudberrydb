#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct Buffer
{
    unsigned char data[150000];
    size_t len;
} Buffer;

static uint32_t rng_state = 0x8c1f3a75U;
static unsigned failures, successes;

static uint32_t
next_rand(void)
{
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 17;
    rng_state ^= rng_state << 5;
    return rng_state;
}

static void
put16(Buffer *b, int value)
{
    uint16_t v = htons((uint16_t) value);
    memcpy(&b->data[b->len], &v, 2);
    b->len += 2;
}

static Buffer
numeric_value(int ndigits, int weight, int sign, int dscale, int digit_mode)
{
    Buffer b = {{0}, 0};
    int i;
    put16(&b, ndigits);
    put16(&b, weight);
    put16(&b, sign);
    put16(&b, dscale);
    for (i = 0; i < ndigits; i++)
    {
        int digit = digit_mode == 0 ? (int) (next_rand() % 10000) : digit_mode;
        put16(&b, digit);
    }
    return b;
}

static void
send_case(PGconn *conn, unsigned case_no, const Buffer *b)
{
    Oid type = 1700; /* numeric */
    const char *value = (const char *) b->data;
    int length = (int) b->len;
    int format = 1;
    PGresult *res = PQexecParams(conn,
             "SELECT pg_column_size($1::numeric), length(($1::numeric)::text)",
             1, &type, &value, &length, &format, 0);
    if (res == NULL || PQstatus(conn) != CONNECTION_OK)
    {
        fprintf(stderr, "connection lost at case %u (len=%zu): %s\n",
                case_no, b->len, PQerrorMessage(conn));
        if (res)
            PQclear(res);
        exit(2);
    }
    if (PQresultStatus(res) == PGRES_TUPLES_OK)
        successes++;
    else
        failures++;
    PQclear(res);
}

int
main(void)
{
    PGconn *conn = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
    unsigned case_no = 0, i;
    int weights[] = { INT16_MIN, INT16_MIN + 1, -32760, -100, -1, 0, 1, 100, 32760, INT16_MAX };
    int scales[] = { 0, 1, 4, 16382, 16383, 16384, 32767, -1 };
    int signs[] = { 0x0000, 0x4000, 0xC000, 0xD000, 0xF000, 0x1000, -1 };
    Buffer b = numeric_value(1, 0, 0, 0, 1);

    if (PQstatus(conn) != CONNECTION_OK)
    {
        fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
        return 2;
    }

    send_case(conn, case_no++, &b);
    for (i = 0; i <= b.len; i++)
    {
        Buffer t = b;
        t.len = i;
        send_case(conn, case_no++, &t);
    }

    for (i = 0; i < 700; i++)
    {
        Buffer t = numeric_value(1, 0, 0, 0, 1);
        size_t pos = next_rand() % t.len;
        t.data[pos] ^= (unsigned char) (1U << (next_rand() % 8));
        send_case(conn, case_no++, &t);
    }

    for (i = 0; i < 1000; i++)
    {
        int ndigits = (int) (next_rand() % 32);
        int weight = weights[next_rand() % (sizeof(weights) / sizeof(weights[0]))];
        int scale = scales[next_rand() % (sizeof(scales) / sizeof(scales[0]))];
        int sign = signs[next_rand() % (sizeof(signs) / sizeof(signs[0]))];
        int mode = (next_rand() % 5 == 0) ? 10000 : 0;
        b = numeric_value(ndigits, weight, sign, scale, mode);
        send_case(conn, case_no++, &b);
    }

    /* Maximum uint16 digit count with no digits supplied: bounded 256-KiB alloc then ERROR. */
    b = (Buffer) {{0}, 0};
    put16(&b, 65535);
    put16(&b, INT16_MAX);
    put16(&b, 0);
    put16(&b, 0);
    send_case(conn, case_no++, &b);

    PGresult *res = PQexec(conn, "SELECT 42");
    if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK ||
        strcmp(PQgetvalue(res, 0, 0), "42") != 0)
    {
        fprintf(stderr, "control query failed: %s\n", PQerrorMessage(conn));
        return 3;
    }
    PQclear(res);
    printf("cases=%u valid_or_accepted=%u ordinary_errors=%u control=42\n",
           case_no, successes, failures);
    PQfinish(conn);
    return 0;
}
