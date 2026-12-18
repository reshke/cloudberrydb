#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 256

typedef struct Payload
{
	unsigned char data[MAX_PAYLOAD];
	int len;
} Payload;

typedef struct TypeProbe
{
	const char *name;
	const char *seed_text;
	int is_multirange;
	Oid oid;
	int accepted;
	int rejected;
} TypeProbe;

static uint32_t random_state = 0x7d3908a1U;

static uint32_t
next_random(void)
{
	random_state ^= random_state << 13;
	random_state ^= random_state >> 17;
	random_state ^= random_state << 5;
	return random_state;
}

static void
put_u32(Payload *payload, uint32_t value)
{
	uint32_t netvalue = htonl(value);

	if (payload->len > MAX_PAYLOAD - (int) sizeof(netvalue))
		abort();
	memcpy(payload->data + payload->len, &netvalue, sizeof(netvalue));
	payload->len += sizeof(netvalue);
}

static int
send_payload(PGconn *conn, TypeProbe *probe, const Payload *payload)
{
	const char *values[1] = {(const char *) payload->data};
	int lengths[1] = {payload->len};
	int formats[1] = {1};
	PGresult *res = PQexecParams(conn, "SELECT $1::text", 1, &probe->oid,
								 values, lengths, formats, 0);
	ExecStatusType status;

	if (res == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "%s: connection lost at len=%d: %s\n", probe->name,
				payload->len, PQerrorMessage(conn));
		if (res)
			PQclear(res);
		return 0;
	}

	status = PQresultStatus(res);
	if (status == PGRES_TUPLES_OK)
		probe->accepted++;
	else
		probe->rejected++;
	PQclear(res);
	return 1;
}

static int
get_type_oid(PGconn *conn, TypeProbe *probe)
{
	char sql[128];
	PGresult *res;

	snprintf(sql, sizeof(sql), "SELECT 'pg_catalog.%s'::regtype::oid",
			 probe->name);
	res = PQexec(conn, sql);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "%s: type lookup failed: %s\n", probe->name,
				PQresultErrorMessage(res));
		PQclear(res);
		return 0;
	}
	probe->oid = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);
	return 1;
}

static int
get_seed(PGconn *conn, TypeProbe *probe, Payload *seed)
{
	const char *values[1] = {probe->seed_text};
	int lengths[1] = {0};
	int formats[1] = {0};
	PGresult *res = PQexecParams(conn, "SELECT $1", 1, &probe->oid, values,
								 lengths, formats, 1);
	int len;

	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "%s: seed input failed: %s\n", probe->name,
				PQresultErrorMessage(res));
		PQclear(res);
		return 0;
	}

	len = PQgetlength(res, 0, 0);
	if (len > MAX_PAYLOAD)
	{
		fprintf(stderr, "%s: seed is too large (%d bytes)\n", probe->name,
				len);
		PQclear(res);
		return 0;
	}
	memcpy(seed->data, PQgetvalue(res, 0, 0), len);
	seed->len = len;
	PQclear(res);
	return 1;
}

int
main(int argc, char **argv)
{
	static TypeProbe probes[] = {
		{"int8range", "[1,2]", 0, 0, 0, 0},
		{"numrange", "[1.25,2.75]", 0, 0, 0, 0},
		{"daterange", "[2000-01-01,2000-01-03]", 0, 0, 0, 0},
		{"tsrange", "[\"2000-01-01 00:00:00\",\"2000-01-02 00:00:00\"]", 0, 0, 0, 0},
		{"tstzrange", "[\"2000-01-01 00:00:00+00\",\"2000-01-02 00:00:00+00\"]", 0, 0, 0, 0},
		{"int8multirange", "{[1,2),[5,9]}", 1, 0, 0, 0},
		{"nummultirange", "{[1.25,2.75),[5.5,9.0]}", 1, 0, 0, 0},
		{"datemultirange", "{[2000-01-01,2000-01-03),[2000-02-01,2000-02-05)}", 1, 0, 0, 0},
		{"tsmultirange", "{[\"2000-01-01 00:00:00\",\"2000-01-02 00:00:00\"),[\"2000-02-01 00:00:00\",\"2000-02-05 00:00:00\"]}", 1, 0, 0, 0},
		{"tstzmultirange", "{[\"2000-01-01 00:00:00+00\",\"2000-01-02 00:00:00+00\"),[\"2000-02-01 00:00:00+00\",\"2000-02-05 00:00:00+00\"]}", 1, 0, 0, 0}
	};
	const char *conninfo = argc > 1 ? argv[1] :
		"host=/tmp port=59700 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	int nprobes = (int) (sizeof(probes) / sizeof(probes[0]));
	int ok = 1;

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 1;
	}

	for (int i = 0; i < nprobes && ok; i++)
	{
		Payload seed = {{0}, 0};
		ok = get_type_oid(conn, &probes[i]) && get_seed(conn, &probes[i], &seed);
		if (!ok)
			break;

		/* Valid input and every truncated prefix. */
		ok = send_payload(conn, &probes[i], &seed);
		for (int len = 0; ok && len < seed.len; len++)
		{
			Payload truncated = seed;
			truncated.len = len;
			ok = send_payload(conn, &probes[i], &truncated);
		}

		/* Every single-bit mutation of the valid binary representation. */
		for (int pos = 0; ok && pos < seed.len; pos++)
		{
			for (int bit = 0; ok && bit < 8; bit++)
			{
				Payload mutated = seed;
				mutated.data[pos] ^= (unsigned char) (1U << bit);
				ok = send_payload(conn, &probes[i], &mutated);
			}
		}

		/* Deterministic short random payloads. Keep multirange counts bounded. */
		for (int j = 0; ok && j < 256; j++)
		{
			Payload random = {{0}, 0};
			int len = (int) (next_random() % 97);

			if (probes[i].is_multirange && len >= 4)
				put_u32(&random, next_random() % 65);
			while (random.len < len)
				random.data[random.len++] = (unsigned char) next_random();
			ok = send_payload(conn, &probes[i], &random);
		}
	}

	if (ok)
	{
		PGresult *res = PQexec(conn, "SELECT 42");
		ok = res && PQresultStatus(res) == PGRES_TUPLES_OK &&
			strcmp(PQgetvalue(res, 0, 0), "42") == 0;
		if (res)
			PQclear(res);
	}

	for (int i = 0; i < nprobes; i++)
		printf("%s: accepted=%d rejected=%d\n", probes[i].name,
			   probes[i].accepted, probes[i].rejected);
	printf("post-probe SELECT 42: %s\n", ok ? "ok" : "failed");
	PQfinish(conn);
	return ok ? 0 : 1;
}
