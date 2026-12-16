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
	char stmtname[48];
	Oid oid;
	Payload seed;
	int accepted;
	int rejected;
} TypeProbe;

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
append_u64(Payload *p, uint64_t value)
{
	unsigned char bytes[8];
	int i;

	for (i = 7; i >= 0; i--)
	{
		bytes[i] = (unsigned char) value;
		value >>= 8;
	}
	append_bytes(p, bytes, sizeof(bytes));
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
send_payload(PGconn *conn, TypeProbe *probe, const Payload *p)
{
	const char *values[1] = {(const char *) p->data};
	int lengths[1] = {p->len};
	int formats[1] = {1};
	PGresult *res = PQexecPrepared(conn, probe->stmtname, 1,
								   values, lengths, formats, 0);
	ExecStatusType status;

	if (res == NULL)
	{
		fprintf(stderr, "%s: PQexecPrepared failed: %s\n", probe->name,
				PQerrorMessage(conn));
		return 0;
	}
	status = PQresultStatus(res);
	if (status == PGRES_TUPLES_OK)
		probe->accepted++;
	else
		probe->rejected++;
	PQclear(res);

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "%s: connection lost: %s\n", probe->name,
				PQerrorMessage(conn));
		return 0;
	}
	return 1;
}

static int
run_case(PGconn *conn, TypeProbe *probe, const unsigned char *data, int len)
{
	Payload p = {{0}, 0};

	if (len < 0 || len > MAX_PAYLOAD)
		abort();
	if (len > 0)
		memcpy(p.data, data, len);
	p.len = len;
	return send_payload(conn, probe, &p);
}

static Payload
make_seed(const char *name)
{
	Payload p = {{0}, 0};
	const unsigned char ipv4[] = {192, 0, 2, 1};
	const unsigned char cidrv4[] = {192, 0, 2, 0};
	const unsigned char mac6[] = {0, 1, 2, 3, 4, 5};
	const unsigned char mac8[] = {0, 1, 2, 3, 4, 5, 6, 7};
	const unsigned char uuid[] = {0x12, 0x34, 0x56, 0x78,
		0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78,
		0x9a, 0xbc, 0xde, 0xf0};
	const unsigned char tid[] = {0, 0, 0, 1, 0, 1};
	const char json[] = "{\"a\":1}";
	const char xml[] = "<a/>";

	if (strcmp(name, "pg_snapshot") == 0)
	{
		append_i32(&p, 1);
		append_u64(&p, 3);
		append_u64(&p, 10);
		append_u64(&p, 4);
	}
	else if (strcmp(name, "int2vector") == 0)
	{
		uint16_t value = htons(42);

		/* One-dimensional int2[] with the vector's required zero lower bound. */
		append_i32(&p, 1);
		append_i32(&p, 0);
		append_i32(&p, 21);
		append_i32(&p, 1);
		append_i32(&p, 0);
		append_i32(&p, sizeof(value));
		append_bytes(&p, &value, sizeof(value));
	}
	else if (strcmp(name, "oidvector") == 0)
	{
		uint32_t value = htonl(42);

		/* One-dimensional oid[] with the vector's required zero lower bound. */
		append_i32(&p, 1);
		append_i32(&p, 0);
		append_i32(&p, 26);
		append_i32(&p, 1);
		append_i32(&p, 0);
		append_i32(&p, sizeof(value));
		append_bytes(&p, &value, sizeof(value));
	}
	else if (strcmp(name, "inet") == 0)
	{
		const unsigned char header[] = {2, 32, 0, 4};
		append_bytes(&p, header, sizeof(header));
		append_bytes(&p, ipv4, sizeof(ipv4));
	}
	else if (strcmp(name, "cidr") == 0)
	{
		const unsigned char header[] = {2, 24, 1, 4};
		append_bytes(&p, header, sizeof(header));
		append_bytes(&p, cidrv4, sizeof(cidrv4));
	}
	else if (strcmp(name, "bit") == 0 || strcmp(name, "varbit") == 0)
	{
		const unsigned char bits[] = {0xa8, 0x68};
		append_i32(&p, 13);
		append_bytes(&p, bits, sizeof(bits));
	}
	else if (strcmp(name, "macaddr") == 0)
		append_bytes(&p, mac6, sizeof(mac6));
	else if (strcmp(name, "macaddr8") == 0)
		append_bytes(&p, mac8, sizeof(mac8));
	else if (strcmp(name, "uuid") == 0)
		append_bytes(&p, uuid, sizeof(uuid));
	else if (strcmp(name, "tid") == 0)
		append_bytes(&p, tid, sizeof(tid));
	else if (strcmp(name, "json") == 0)
		append_bytes(&p, json, sizeof(json) - 1);
	else if (strcmp(name, "xml") == 0)
		append_bytes(&p, xml, sizeof(xml) - 1);
	else if (strcmp(name, "pg_lsn") == 0 || strcmp(name, "xid8") == 0 ||
			strcmp(name, "money") == 0)
		append_u64(&p, UINT64_C(0x0000000100000002));
	else if (strcmp(name, "xid") == 0)
		append_i32(&p, 42);
	else
		abort();

	return p;
}

int
main(int argc, char **argv)
{
	static const char *names[] = {
		"pg_snapshot", "inet", "cidr", "bit", "varbit", "macaddr",
		"macaddr8", "uuid", "tid", "json", "xml", "pg_lsn", "xid",
		"xid8", "money", "int2vector", "oidvector"
	};
	TypeProbe probes[sizeof(names) / sizeof(names[0])] = {{0}};
	const char *conninfo = argc > 1 ? argv[1] :
		"host=127.0.0.1 port=59797 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	uint32_t random_state = 0x2b992ddfU;
	int nprobes = (int) (sizeof(names) / sizeof(names[0]));
	int i;
	int ok = 1;
	PGresult *role_res;

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 1;
	}
	role_res = PQexec(conn, "SET ROLE pg_read_all_data");
	if (PQresultStatus(role_res) != PGRES_COMMAND_OK)
	{
		fprintf(stderr, "could not switch to unprivileged role: %s\n",
				PQresultErrorMessage(role_res));
		PQclear(role_res);
		PQfinish(conn);
		return 1;
	}
	PQclear(role_res);

	for (i = 0; i < nprobes && ok; i++)
	{
		char sql[128];
		PGresult *res;
		Oid types[1];

		probes[i].name = names[i];
		probes[i].seed = make_seed(names[i]);
		snprintf(sql, sizeof(sql), "SELECT 'pg_catalog.%s'::regtype::oid",
				 names[i]);
		res = PQexec(conn, sql);
		if (PQresultStatus(res) != PGRES_TUPLES_OK)
		{
			fprintf(stderr, "%s: type lookup failed: %s\n", names[i],
					PQresultErrorMessage(res));
			PQclear(res);
			ok = 0;
			break;
		}
		probes[i].oid = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
		PQclear(res);

		types[0] = probes[i].oid;
		snprintf(probes[i].stmtname, sizeof(probes[i].stmtname),
				 "binary_recv_%s", names[i]);
		res = PQprepare(conn, probes[i].stmtname, "SELECT $1",
						1, types);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "%s: prepare failed: %s\n", names[i],
					PQresultErrorMessage(res));
			PQclear(res);
			ok = 0;
			break;
		}
		PQclear(res);

		/* Valid input, each truncated prefix, and every single-bit mutation. */
		ok = send_payload(conn, &probes[i], &probes[i].seed);
		for (int len = 0; ok && len < probes[i].seed.len; len++)
			ok = run_case(conn, &probes[i], probes[i].seed.data, len);
		for (int pos = 0; ok && pos < probes[i].seed.len; pos++)
		{
			for (int bit = 0; ok && bit < 8; bit++)
			{
				Payload mutated = probes[i].seed;
				mutated.data[pos] ^= (unsigned char) (1U << bit);
				ok = send_payload(conn, &probes[i], &mutated);
			}
		}

		/* Short deterministic noise targets truncated/length edge handling. */
		for (int j = 0; ok && j < 256; j++)
		{
			Payload random = {{0}, 0};
			int len = (int) (next_random(&random_state) % 97);

			/* Keep bit lengths bounded to avoid deliberate large allocations. */
			if ((strcmp(names[i], "bit") == 0 ||
				 strcmp(names[i], "varbit") == 0) && len >= 4)
			{
				int32_t nbits = (int32_t) (next_random(&random_state) % 8193);
				uint32_t netbits = htonl((uint32_t) nbits);
				memcpy(random.data, &netbits, sizeof(netbits));
			}
			for (int k = 0; k < len; k++)
			{
				if (k >= 4 && (strcmp(names[i], "bit") == 0 ||
							   strcmp(names[i], "varbit") == 0))
					random.data[k] = (unsigned char) next_random(&random_state);
				else if (k < 4 && (strcmp(names[i], "bit") == 0 ||
								strcmp(names[i], "varbit") == 0))
					continue;
				else
					random.data[k] = (unsigned char) next_random(&random_state);
			}
			random.len = len;
			ok = send_payload(conn, &probes[i], &random);
		}
	}

	if (ok)
	{
		PGresult *res = PQexec(conn, "SELECT 42");
		ok = res && PQresultStatus(res) == PGRES_TUPLES_OK &&
			strcmp(PQgetvalue(res, 0, 0), "42") == 0;
		if (!ok)
			fprintf(stderr, "post-probe health query failed: %s\n",
					res ? PQresultErrorMessage(res) : PQerrorMessage(conn));
		if (res)
			PQclear(res);
		if (ok)
			printf("post-probe SELECT 42: ok\n");
	}

	for (i = 0; i < nprobes; i++)
		printf("%s: accepted=%d rejected=%d\n", probes[i].name,
			   probes[i].accepted, probes[i].rejected);

	PQfinish(conn);
	return ok ? 0 : 1;
}
