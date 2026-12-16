#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 512

typedef struct Payload
{
	unsigned char data[MAX_PAYLOAD];
	int len;
} Payload;

static int accepted;
static int rejected;

static void
append_bytes(Payload *p, const void *bytes, int len)
{
	if (len < 0 || p->len + len > MAX_PAYLOAD)
		abort();
	memcpy(p->data + p->len, bytes, len);
	p->len += len;
}

static void
append_i32(Payload *p, int32_t value)
{
	uint32_t netvalue = htonl((uint32_t) value);
	append_bytes(p, &netvalue, sizeof(netvalue));
}

static void
append_field(Payload *p, uint32_t type_oid, const void *value, int len)
{
	append_i32(p, (int32_t) type_oid);
	append_i32(p, len);
	if (len > 0)
		append_bytes(p, value, len);
}

static Payload
make_valid_record(void)
{
	Payload p = {{0}, 0};
	Payload array = {{0}, 0};
	int32_t value;
	const char text[] = "hello";
	const unsigned char bytes[] = {0, 1, 0x7f, 0xff};

	/* int4[] binary representation: ndim, flags, element OID, dim/lbound,
	 * then two length-prefixed int4 elements. */
	append_i32(&array, 1);
	append_i32(&array, 0);
	append_i32(&array, 23);
	append_i32(&array, 2);
	append_i32(&array, 1);
	value = htonl(10);
	append_i32(&array, 4);
	append_bytes(&array, &value, sizeof(value));
	value = htonl(20);
	append_i32(&array, 4);
	append_bytes(&array, &value, sizeof(value));

	append_i32(&p, 4);
	value = htonl(42);
	append_field(&p, 23, &value, sizeof(value));
	append_field(&p, 25, text, sizeof(text) - 1);
	append_field(&p, 1007, array.data, array.len);
	append_field(&p, 17, bytes, sizeof(bytes));
	return p;
}

static uint32_t
next_random(uint32_t *state)
{
	*state ^= *state << 13;
	*state ^= *state >> 17;
	*state ^= *state << 5;
	return *state;
}

static int
send_payload(PGconn *conn, Oid type_oid, const Payload *p)
{
	(void) type_oid;
	const char *values[1] = {(const char *) p->data};
	int lengths[1] = {p->len};
	int formats[1] = {1};
	PGresult *res = PQexecPrepared(conn, "record_recv_probe", 1, values,
									 lengths, formats, 0);
	ExecStatusType status;

	if (res == NULL)
	{
		fprintf(stderr, "PQexecPrepared failed: %s\n", PQerrorMessage(conn));
		return 0;
	}
	status = PQresultStatus(res);
	if (status == PGRES_TUPLES_OK)
		accepted++;
	else
		rejected++;
	PQclear(res);
	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connection lost: %s\n", PQerrorMessage(conn));
		return 0;
	}
	return 1;
}

static int
run_case(PGconn *conn, Oid type_oid, const unsigned char *data, int len)
{
	Payload p = {{0}, 0};
	if (len < 0 || len > MAX_PAYLOAD)
		abort();
	memcpy(p.data, data, len);
	p.len = len;
	return send_payload(conn, type_oid, &p);
}

int
main(int argc, char **argv)
{
	const char *conninfo = argc > 1 ? argv[1] :
		"host=127.0.0.1 port=59200 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	PGresult *res;
	Oid type_oid;
	Payload base;
	uint32_t random_state = 0x91e10da5U;
	int i;
	int ok = 1;

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 1;
	}
	res = PQexec(conn,
		"CREATE TEMP TABLE record_recv_probe_row (a int4, b text, c int4[], d bytea)");
	if (PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		fprintf(stderr, "temporary table creation failed: %s\n", PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	PQclear(res);
	res = PQexec(conn,
		"SELECT 'pg_temp.record_recv_probe_row'::regtype::oid");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "row type lookup failed: %s\n", PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	type_oid = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);
	{
		Oid types[1] = {type_oid};
		res = PQprepare(conn, "record_recv_probe", "SELECT ($1).a", 1, types);
	}
	if (PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		fprintf(stderr, "prepare failed: %s\n", PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	PQclear(res);

	base = make_valid_record();
	if (!send_payload(conn, type_oid, &base))
		ok = 0;

	/* Exercise every truncated prefix of the valid binary record. */
	for (i = 0; ok && i < base.len; i++)
		ok = run_case(conn, type_oid, base.data, i);

	/* Flip every bit in turn, retaining the valid record's exact length. */
	for (i = 0; ok && i < base.len; i++)
	{
		int bit;
		for (bit = 0; ok && bit < 8; bit++)
		{
			Payload mutated = base;
			mutated.data[i] ^= (unsigned char) (1U << bit);
			ok = send_payload(conn, type_oid, &mutated);
		}
	}

	/* Mutate the leading field count and each field length around its bounds. */
	if (ok)
	{
		const int32_t counts[] = {-2, -1, 0, 1, 3, 5, INT32_MAX};
		for (i = 0; ok && i < (int) (sizeof(counts) / sizeof(counts[0])); i++)
		{
			Payload mutated = base;
			uint32_t netvalue = htonl((uint32_t) counts[i]);
			memcpy(mutated.data, &netvalue, sizeof(netvalue));
			ok = send_payload(conn, type_oid, &mutated);
		}
	}
	if (ok)
	{
		const int offsets[] = {8, 20, 33, 77};
		const int32_t lens[] = {-2, -1, 0, 1, 4, 16, 255, INT32_MAX};
		int j;
		for (i = 0; ok && i < (int) (sizeof(offsets) / sizeof(offsets[0])); i++)
		{
			for (j = 0; ok && j < (int) (sizeof(lens) / sizeof(lens[0])); j++)
			{
				Payload mutated = base;
				uint32_t netvalue = htonl((uint32_t) lens[j]);
				memcpy(mutated.data + offsets[i], &netvalue, sizeof(netvalue));
				ok = send_payload(conn, type_oid, &mutated);
			}
		}
	}

	/* Deterministic short random payloads target nested receiver boundaries. */
	for (i = 0; ok && i < 1000; i++)
	{
		Payload random = {{0}, 0};
		int j;
		random.len = (int) (next_random(&random_state) % 160);
		for (j = 0; j < random.len; j++)
			random.data[j] = (unsigned char) next_random(&random_state);
		ok = send_payload(conn, type_oid, &random);
	}

	if (ok)
	{
		res = PQexec(conn, "SELECT 42");
		if (PQresultStatus(res) != PGRES_TUPLES_OK ||
			strcmp(PQgetvalue(res, 0, 0), "42") != 0)
			ok = 0;
		PQclear(res);
	}
	printf("accepted=%d rejected=%d connection_ok=%d final_select_ok=%d\n",
		   accepted, rejected, PQstatus(conn) == CONNECTION_OK, ok);
	PQfinish(conn);
	return ok ? 0 : 1;
}
