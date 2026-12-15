#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct Buffer
{
    unsigned char data[2048];
    size_t len;
} Buffer;

static uint32_t rng_state = 0x6d5a56e9U;
static unsigned failures;
static unsigned successes;

static uint32_t
next_rand(void)
{
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 17;
    rng_state ^= rng_state << 5;
    return rng_state;
}

static void
put32(Buffer *b, int32_t value)
{
    uint32_t v = htonl((uint32_t) value);
    memcpy(&b->data[b->len], &v, 4);
    b->len += 4;
}

static void
put_random(Buffer *b, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
        b->data[b->len++] = (unsigned char) next_rand();
}

static void
send_case(PGconn *conn, unsigned case_no, const Buffer *b)
{
    Oid type = 1007; /* int4[] */
    const char *value = (const char *) b->data;
    int length = (int) b->len;
    int format = 1;
    PGresult *res = PQexecParams(conn, "SELECT $1::int4[]", 1, &type,
                                 &value, &length, &format, 0);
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

static Buffer
valid_array(void)
{
    Buffer b = {{0}, 0};
    put32(&b, 1);  /* ndim */
    put32(&b, 0);  /* flags */
    put32(&b, 23); /* int4 element OID */
    put32(&b, 1);  /* length */
    put32(&b, 1);  /* lower bound */
    put32(&b, 4);  /* item length */
    put32(&b, 42);
    return b;
}

static Buffer
structured_array(void)
{
    Buffer b = {{0}, 0};
    int ndim = 1 + (int) (next_rand() % 6);
    int dims[6];
    int nitems = 1;
    int i, j;

    put32(&b, ndim);
    put32(&b, (int) (next_rand() % 2));
    put32(&b, 23);
    for (i = 0; i < ndim; i++)
    {
        dims[i] = (int) (next_rand() % 3);
        nitems *= dims[i];
        put32(&b, dims[i]);
        put32(&b, (int) (next_rand() % 7) - 3);
    }
    for (i = 0; i < nitems; i++)
    {
        unsigned r = next_rand() % 8;
        int len = r == 0 ? -1 : r == 1 ? 0 : r == 2 ? 1 : r == 3 ? 5 : 4;
        put32(&b, len);
        if (len > 0)
        {
            for (j = 0; j < len; j++)
                b.data[b.len++] = (unsigned char) next_rand();
        }
    }
    return b;
}

static Buffer
edge_header(int32_t ndim, int32_t flags, int32_t elemtype,
            int32_t dim, int32_t lb, int32_t itemlen)
{
    Buffer b = {{0}, 0};
    put32(&b, ndim);
    put32(&b, flags);
    put32(&b, elemtype);
    put32(&b, dim);
    put32(&b, lb);
    if (itemlen != INT32_MIN)
    {
        put32(&b, itemlen);
        if (itemlen > 0 && itemlen < 33)
            put_random(&b, (size_t) itemlen);
    }
    return b;
}

int
main(void)
{
    PGconn *conn = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
    Buffer b;
    unsigned i, case_no = 0;
    int32_t edge_dims[] = { -1, 0, 1, 2, 4096, INT32_MAX };
    int32_t edge_lbs[] = { INT32_MIN, -1, 0, 1, INT32_MAX };
    int32_t edge_itemlens[] = { INT32_MIN, -2, -1, 0, 1, 3, 4, 5, INT32_MAX };

    if (PQstatus(conn) != CONNECTION_OK)
    {
        fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
        return 2;
    }

    b = valid_array();
    send_case(conn, case_no++, &b);

    /* Every prefix length of a small valid message, including an empty value. */
    b = valid_array();
    for (i = 0; i <= b.len; i++)
    {
        Buffer t = b;
        t.len = i;
        send_case(conn, case_no++, &t);
    }

    /* Single-field mutations of a valid binary array. */
    for (i = 0; i < 700; i++)
    {
        Buffer t = valid_array();
        size_t pos = next_rand() % t.len;
        t.data[pos] ^= (unsigned char) (1U << (next_rand() % 8));
        send_case(conn, case_no++, &t);
    }

    /* Bounded dimensions, lower bounds, element lengths, and random payloads. */
    for (i = 0; i < 1000; i++)
    {
        b = structured_array();
        send_case(conn, case_no++, &b);
    }

    /* Header values at signed limits and invalid type/flag combinations. */
    for (i = 0; i < sizeof(edge_dims) / sizeof(edge_dims[0]); i++)
    {
        unsigned j, k;
        for (j = 0; j < sizeof(edge_lbs) / sizeof(edge_lbs[0]); j++)
        {
            for (k = 0; k < sizeof(edge_itemlens) / sizeof(edge_itemlens[0]); k++)
            {
                b = edge_header(1, (int32_t) (i % 3),
                                (i % 2) ? 999999 : 23,
                                edge_dims[i], edge_lbs[j], edge_itemlens[k]);
                send_case(conn, case_no++, &b);
            }
        }
    }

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
