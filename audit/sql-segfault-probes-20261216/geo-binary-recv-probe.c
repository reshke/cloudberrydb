#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct Buffer
{
	unsigned char data[128];
	size_t len;
} Buffer;

typedef struct GeoType
{
	const char *name;
	Oid oid;
	unsigned int fields;
	int variable;
} GeoType;

static const GeoType types[] = {
	{"point", 600, 2, 0},
	{"lseg", 601, 4, 0},
	{"path", 602, 0, 1},
	{"box", 603, 4, 0},
	{"polygon", 604, 0, 2},
	{"line", 628, 3, 0},
	{"circle", 718, 3, 0}
};

static uint32_t rng_state = 0x4c18b72dU;
static unsigned failures;
static unsigned successes;
static unsigned cases;

static uint32_t
next_rand(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 17;
	rng_state ^= rng_state << 5;
	return rng_state;
}

static void
put8(Buffer *b, unsigned char v)
{
	b->data[b->len++] = v;
}

static void
put32(Buffer *b, int32_t x)
{
	uint32_t v = htonl((uint32_t) x);

	memcpy(&b->data[b->len], &v, sizeof(v));
	b->len += sizeof(v);
}

static void
put_float8(Buffer *b, double x)
{
	uint64_t bits;

	memcpy(&bits, &x, sizeof(bits));
	for (int i = 7; i >= 0; i--)
		put8(b, (unsigned char) (bits >> (i * 8)));
}

static void
send_case(PGconn *c, unsigned int type_index, const Buffer *b)
{
	const GeoType *type = &types[type_index];
	char query[160];
	const char *value = (const char *) b->data;
	int len = (int) b->len;
	int format = 1;
	PGresult *r;

	snprintf(query, sizeof(query),
			 "SELECT pg_column_size($1::%s), length(($1::%s)::text)",
			 type->name, type->name);
	r = PQexecParams(c, query, 1, &type->oid, &value, &len, &format, 0);
	cases++;
	if (!r || PQstatus(c) != CONNECTION_OK)
	{
		fprintf(stderr, "connection lost at case %u type=%s len=%zu: %s\n",
				cases, type->name, b->len, PQerrorMessage(c));
		if (r)
			PQclear(r);
		exit(2);
	}
	if (PQresultStatus(r) == PGRES_TUPLES_OK)
		successes++;
	else
		failures++;
	PQclear(r);
}

static Buffer
make_valid(const GeoType *type)
{
	Buffer b = {{0}, 0};
	static const double coordinates[] = {1.25, -2.5, 3.75, 4.0, -5.0, 6.0};

	if (type->variable == 1)
	{
		put8(&b, 1);          /* closed */
		put32(&b, 2);         /* point count */
		for (unsigned int i = 0; i < 4; i++)
			put_float8(&b, coordinates[i]);
	}
	else if (type->variable == 2)
	{
		put32(&b, 3);         /* point count */
		for (unsigned int i = 0; i < 6; i++)
			put_float8(&b, coordinates[i]);
	}
	else
	{
		for (unsigned int i = 0; i < type->fields; i++)
			put_float8(&b, coordinates[i]);
	}
	return b;
}

static void
test_type(PGconn *c, unsigned int type_index)
{
	const GeoType *type = &types[type_index];
	Buffer base = make_valid(type);
	int32_t counts[] = {INT32_MIN, -1, 0, 1, 2, 3, 1000000, INT32_MAX};
	unsigned int i;

	send_case(c, type_index, &base);
	for (i = 0; i < base.len; i++)
	{
		Buffer truncated = base;
		truncated.len = i;
		send_case(c, type_index, &truncated);
	}
	for (i = 0; i < 300; i++)
	{
		Buffer mutated = base;
		size_t at = next_rand() % mutated.len;
		mutated.data[at] ^= (unsigned char) (1U << (next_rand() % 8));
		send_case(c, type_index, &mutated);
	}
	for (i = 0; i < 300; i++)
	{
		Buffer random = {{0}, 0};
		size_t len = next_rand() % 48;

		if (type->variable == 1)
		{
			put8(&random, next_rand());
			put32(&random, next_rand() % 4);
		}
		else if (type->variable == 2)
			put32(&random, next_rand() % 4);
		while (random.len < len)
			put8(&random, (unsigned char) next_rand());
		send_case(c, type_index, &random);
	}
	if (type->variable)
	{
		for (i = 0; i < sizeof(counts) / sizeof(counts[0]); i++)
		{
			Buffer count_only = {{0}, 0};

			if (type->variable == 1)
				put8(&count_only, 0);
			put32(&count_only, counts[i]);
			send_case(c, type_index, &count_only);
		}
	}
}

int
main(void)
{
	PGconn *c = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
	PGresult *r;

	if (PQstatus(c) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(c));
		return 2;
	}
	for (unsigned int i = 0; i < sizeof(types) / sizeof(types[0]); i++)
		test_type(c, i);
	r = PQexec(c, "SELECT 42");
	if (!r || PQresultStatus(r) != PGRES_TUPLES_OK ||
		strcmp(PQgetvalue(r, 0, 0), "42"))
	{
		fprintf(stderr, "control failed: %s\n", PQerrorMessage(c));
		return 3;
	}
	PQclear(r);
	printf("cases=%u valid_or_accepted=%u ordinary_errors=%u control=42\n",
		   cases, successes, failures);
	PQfinish(c);
	return 0;
}
