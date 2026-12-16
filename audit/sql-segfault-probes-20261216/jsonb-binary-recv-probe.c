#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 32768

typedef struct Buffer
{
	unsigned char data[MAX_PAYLOAD];
	size_t len;
} Buffer;

static uint32_t rng_state = 0x7b2d49a1U;
static unsigned accepted;
static unsigned rejected;

static uint32_t
next_rand(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 17;
	rng_state ^= rng_state << 5;
	return rng_state;
}

static void
append_bytes(Buffer *b, const void *data, size_t len)
{
	if (b->len + len > sizeof(b->data))
		abort();
	memcpy(b->data + b->len, data, len);
	b->len += len;
}

static Buffer
json_payload(const char *json)
{
	Buffer b = {{0}, 0};
	unsigned char version = 1;
	append_bytes(&b, &version, 1);
	append_bytes(&b, json, strlen(json));
	return b;
}

static Buffer
nested_payload(int depth, int object_mode)
{
	Buffer b = {{0}, 0};
	unsigned char version = 1;
	int i;
	append_bytes(&b, &version, 1);
	for (i = 0; i < depth; i++)
	{
		if (object_mode)
			append_bytes(&b, "{\"a\":", 5);
		else
			append_bytes(&b, "[", 1);
	}
	append_bytes(&b, "0", 1);
	for (i = 0; i < depth; i++)
		append_bytes(&b, object_mode ? "}" : "]", 1);
	return b;
}

static int
send_case(PGconn *conn, unsigned case_no, const Buffer *b)
{
	Oid type = 3802; /* jsonb */
	const char *value = (const char *) b->data;
	int length = (int) b->len;
	int format = 1;
	PGresult *res = PQexecParams(conn,
								 "SELECT jsonb_typeof($1::jsonb), length(($1::jsonb)::text)",
								 1, &type, &value, &length, &format, 0);
	if (res == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connection lost at case %u (len=%zu): %s\n",
				case_no, b->len, PQerrorMessage(conn));
		if (res)
			PQclear(res);
		return 0;
	}
	if (PQresultStatus(res) == PGRES_TUPLES_OK)
		accepted++;
	else
		rejected++;
	PQclear(res);
	return 1;
}

int
main(int argc, char **argv)
{
	const char *conninfo = argc > 1 ? argv[1] :
		"host=127.0.0.1 port=59200 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	unsigned case_no = 0;
	int ok = 1;
	int i;
	Buffer base = json_payload("{\"a\":[1,true,null,{\"z\":\"caf\\u00e9\\u0000\\\\\\\"\"}],\"n\":-1.25e+40}");
	const int depths[] = {0, 1, 2, 8, 64, 256, 512, 1000, 1500, 2048};

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 2;
	}

	/* Valid JSON, all truncated prefixes, and every single-bit mutation. */
	ok = send_case(conn, case_no++, &base);
	for (i = 0; ok && i < (int) base.len; i++)
	{
		Buffer t = base;
		t.len = (size_t) i;
		ok = send_case(conn, case_no++, &t);
	}
	for (i = 0; ok && i < (int) base.len; i++)
	{
		int bit;
		for (bit = 0; ok && bit < 8; bit++)
		{
			Buffer t = base;
			t.data[i] ^= (unsigned char) (1U << bit);
			ok = send_case(conn, case_no++, &t);
		}
	}

	/* Deep arrays and objects test parser nesting limits in binary receive. */
	for (i = 0; ok && i < (int) (sizeof(depths) / sizeof(depths[0])); i++)
	{
		Buffer array = nested_payload(depths[i], 0);
		Buffer object = nested_payload(depths[i], 1);
		ok = send_case(conn, case_no++, &array) &&
			send_case(conn, case_no++, &object);
	}

	/* Short malformed payloads include invalid versions, NUL, and bad UTF-8. */
	for (i = 0; ok && i < 1200; i++)
	{
		Buffer random = {{0}, 0};
		int j;
		random.len = next_rand() % 512;
		for (j = 0; j < (int) random.len; j++)
			random.data[j] = (unsigned char) next_rand();
		ok = send_case(conn, case_no++, &random);
	}

	if (ok)
	{
		PGresult *res = PQexec(conn, "SELECT 42");
		ok = res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK &&
			strcmp(PQgetvalue(res, 0, 0), "42") == 0;
		if (res)
			PQclear(res);
	}
	printf("cases=%u accepted=%u ordinary_errors=%u connection_ok=%d control=%s\n",
		   case_no, accepted, rejected, PQstatus(conn) == CONNECTION_OK,
		   ok ? "42" : "failed");
	PQfinish(conn);
	return ok ? 0 : 1;
}
