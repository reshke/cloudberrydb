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
	Oid oid;
	int accepted;
	int rejected;
} TypeProbe;

static uint32_t random_state = 0x69d1b3a7U;

static uint32_t
next_random(void)
{
	random_state ^= random_state << 13;
	random_state ^= random_state >> 17;
	random_state ^= random_state << 5;
	return random_state;
}

static void
append_bytes(Payload *payload, const void *bytes, int len)
{
	if (len < 0 || payload->len + len > MAX_PAYLOAD)
		abort();
	memcpy(payload->data + payload->len, bytes, len);
	payload->len += len;
}

static void
append_i32(Payload *payload, int32_t value)
{
	uint32_t netvalue = htonl((uint32_t) value);
	append_bytes(payload, &netvalue, sizeof(netvalue));
}

static int
send_payload(PGconn *conn, TypeProbe *probe, const Payload *payload)
{
	const char *values[1] = {(const char *) payload->data};
	int lengths[1] = {payload->len};
	int formats[1] = {1};
	PGresult *res = PQexecParams(conn,
								 "SELECT $1::text, pg_column_size($1)",
								 1, &probe->oid, values, lengths, formats, 0);

	if (res == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "%s: connection lost at len=%d: %s\n", probe->name,
				payload->len, PQerrorMessage(conn));
		if (res)
			PQclear(res);
		return 0;
	}

	if (PQresultStatus(res) == PGRES_TUPLES_OK)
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
	if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "%s: type lookup failed: %s\n", probe->name,
				res ? PQresultErrorMessage(res) : PQerrorMessage(conn));
		if (res)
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

	if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "%s: seed input failed: %s\n", probe->name,
				res ? PQresultErrorMessage(res) : PQerrorMessage(conn));
		if (res)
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

static int
probe_count(PGconn *conn, TypeProbe *probe, int32_t npts, int is_path)
{
	Payload payload = {{0}, 0};
	unsigned char point[16] = {0};

	if (is_path)
	{
		unsigned char closed = 1;
		append_bytes(&payload, &closed, 1);
	}
	append_i32(&payload, npts);
	if (npts > 0 && npts <= 4)
		for (int i = 0; i < npts; i++)
			append_bytes(&payload, point, sizeof(point));
	return send_payload(conn, probe, &payload);
}

int
main(int argc, char **argv)
{
	static TypeProbe probes[] = {
		{"point", "(1,2)", 0, 0, 0},
		{"box", "(3,4),(1,2)", 0, 0, 0},
		{"line", "{1,1,0}", 0, 0, 0},
		{"lseg", "[(0,0),(1,1)]", 0, 0, 0},
		{"path", "[(0,0),(1,1)]", 0, 0, 0},
		{"polygon", "((0,0),(1,0),(0,1))", 0, 0, 0},
		{"circle", "<(0,0),1>", 0, 0, 0}
	};
	static const int32_t counts[] = {
		INT32_MIN, -1, 0, 1, 2, 3, 4,
		INT32_MAX / 16 - 1, INT32_MAX / 16, INT32_MAX
	};
	const char *conninfo = argc > 1 ? argv[1] :
		"host=/tmp port=56791 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	int nprobes = (int) (sizeof(probes) / sizeof(probes[0]));
	int ok = PQstatus(conn) == CONNECTION_OK;

	if (!ok)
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

		ok = send_payload(conn, &probes[i], &seed);
		for (int len = 0; ok && len < seed.len; len++)
		{
			Payload truncated = seed;
			truncated.len = len;
			ok = send_payload(conn, &probes[i], &truncated);
		}
		for (int pos = 0; ok && pos < seed.len; pos++)
		{
			for (int bit = 0; ok && bit < 8; bit++)
			{
				Payload mutated = seed;
				mutated.data[pos] ^= (unsigned char) (1U << bit);
				ok = send_payload(conn, &probes[i], &mutated);
			}
		}

		if (strcmp(probes[i].name, "path") == 0 ||
			strcmp(probes[i].name, "polygon") == 0)
		{
			int is_path = strcmp(probes[i].name, "path") == 0;

			for (size_t j = 0; ok && j < sizeof(counts) / sizeof(counts[0]); j++)
				ok = probe_count(conn, &probes[i], counts[j], is_path);
		}

		for (int j = 0; ok && j < 256; j++)
		{
			Payload random = {{0}, 0};
			int len = (int) (next_random() % 97);

			while (random.len < len)
				random.data[random.len++] = (unsigned char) next_random();
			/* Keep flexible-array allocations bounded in random cases. */
			if (random.len >= (strcmp(probes[i].name, "path") == 0 ? 5 : 4) &&
				(strcmp(probes[i].name, "path") == 0 ||
				 strcmp(probes[i].name, "polygon") == 0))
			{
				int offset = strcmp(probes[i].name, "path") == 0 ? 1 : 0;
				uint32_t bounded_npts = htonl(next_random() % 65);

				memcpy(random.data + offset, &bounded_npts, sizeof(bounded_npts));
			}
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
