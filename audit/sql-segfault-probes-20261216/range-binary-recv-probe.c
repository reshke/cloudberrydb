#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct Buffer { unsigned char data[256]; size_t len; } Buffer;
static uint32_t rng_state = 0x1ac4d023U;
static unsigned failures, successes;
static uint32_t next_rand(void) { rng_state ^= rng_state << 13; rng_state ^= rng_state >> 17; rng_state ^= rng_state << 5; return rng_state; }
static void put8(Buffer *b, unsigned v) { b->data[b->len++] = (unsigned char) v; }
static void put32(Buffer *b, int32_t x) { uint32_t v = htonl((uint32_t) x); memcpy(&b->data[b->len], &v, 4); b->len += 4; }
static void random_bytes(Buffer *b, size_t n) { while (n--) put8(b, next_rand()); }
static void send_case(PGconn *c, unsigned no, const Buffer *b)
{
    Oid type = 3904; /* int4range */
    const char *value = (const char *) b->data;
    int len = (int) b->len, format = 1;
    PGresult *r = PQexecParams(c, "SELECT pg_column_size($1::int4range), length(($1::int4range)::text)", 1, &type, &value, &len, &format, 0);
    if (!r || PQstatus(c) != CONNECTION_OK) { fprintf(stderr, "connection lost at case %u len=%zu: %s\n", no, b->len, PQerrorMessage(c)); if (r) PQclear(r); exit(2); }
    if (PQresultStatus(r) == PGRES_TUPLES_OK) successes++; else failures++;
    PQclear(r);
}
static void add_bound(Buffer *b, int32_t len, int32_t value)
{
    put32(b, len);
    if (len == 4) put32(b, value);
    else if (len > 0 && len < 17) random_bytes(b, (size_t) len);
}
static Buffer make_valid(unsigned flags, int32_t lo, int32_t hi)
{
    Buffer b = {{0},0};
    flags &= 0x1f;
    put8(&b, flags);
    if (!(flags & 1) && !(flags & 8)) add_bound(&b, 4, lo);
    if (!(flags & 1) && !(flags & 16)) add_bound(&b, 4, hi);
    return b;
}
static Buffer make_mutated(void)
{
    Buffer b = make_valid(0x02, (int32_t) next_rand(), (int32_t) next_rand());
    size_t pos = next_rand() % b.len;
    b.data[pos] ^= (unsigned char) (1U << (next_rand() % 8));
    return b;
}
static Buffer make_lengths(int32_t flags, int32_t lo_len, int32_t hi_len)
{
    Buffer b = {{0},0};
    put8(&b, (unsigned) flags);
    if (!(flags & 1) && !(flags & 8)) add_bound(&b, lo_len, (int32_t) next_rand());
    if (!(flags & 1) && !(flags & 16)) add_bound(&b, hi_len, (int32_t) next_rand());
    return b;
}
int main(void)
{
    PGconn *c = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
    int32_t vals[] = { INT32_MIN, INT32_MIN + 1, -1, 0, 1, INT32_MAX - 1, INT32_MAX };
    int32_t lens[] = { INT32_MIN, -2, -1, 0, 1, 3, 4, 5, 16, INT32_MAX };
    unsigned no = 0, i, j, k;
    Buffer b = make_valid(0x02, 1, 2);
    if (PQstatus(c) != CONNECTION_OK) { fprintf(stderr, "connect failed: %s\n", PQerrorMessage(c)); return 2; }
    send_case(c, no++, &b);
    for (i = 0; i <= b.len; i++) { Buffer t = b; t.len = i; send_case(c, no++, &t); }
    for (i = 0; i < 700; i++) { b = make_mutated(); send_case(c, no++, &b); }
    for (i = 0; i < 700; i++)
    {
        unsigned flags = next_rand() & 0xff;
        b = make_valid(flags, vals[next_rand() % 7], vals[next_rand() % 7]);
        send_case(c, no++, &b);
    }
    for (i = 0; i < sizeof(lens)/sizeof(lens[0]); i++)
        for (j = 0; j < sizeof(lens)/sizeof(lens[0]); j++)
            for (k = 0; k < 4; k++)
        {
            int32_t flags[] = { 0x00, 0x02, 0x04, 0x06 };
            b = make_lengths(flags[k], lens[i], lens[j]);
            send_case(c, no++, &b);
        }
    {
        PGresult *r = PQexec(c, "SELECT 42");
        if (!r || PQresultStatus(r) != PGRES_TUPLES_OK || strcmp(PQgetvalue(r,0,0),"42")) { fprintf(stderr, "control failed: %s\n", PQerrorMessage(c)); return 3; }
        PQclear(r);
    }
    printf("cases=%u valid_or_accepted=%u ordinary_errors=%u control=42\n", no, successes, failures);
    PQfinish(c);
    return 0;
}
