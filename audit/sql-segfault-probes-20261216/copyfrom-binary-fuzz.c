#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 1024

typedef struct Payload
{
	unsigned char data[MAX_PAYLOAD];
	size_t len;
} Payload;

static unsigned int accepted;
static unsigned int rejected;
static unsigned int case_number;

static void
append_bytes(Payload *p, const void *data, size_t len)
{
	if (p->len + len > sizeof(p->data))
		abort();
	memcpy(p->data + p->len, data, len);
	p->len += len;
}

static void
append_i16(Payload *p, int16_t value)
{
	uint16_t wire = htons((uint16_t) value);
	append_bytes(p, &wire, sizeof(wire));
}

static void
append_i32(Payload *p, int32_t value)
{
	uint32_t wire = htonl((uint32_t) value);
	append_bytes(p, &wire, sizeof(wire));
}

static void
append_header(Payload *p, int32_t flags, int32_t extension_len)
{
	static const unsigned char signature[11] =
		{'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xff, '\r', '\n', '\0'};

	append_bytes(p, signature, sizeof(signature));
	append_i32(p, flags);
	append_i32(p, extension_len);
}

static Payload
make_valid_payload(void)
{
	Payload p = {{0}, 0};
	uint32_t value = htonl(42);
	static const unsigned char bytes[] = {0, 1, 0x7f, 0xff};

	append_header(&p, 0, 0);
	append_i16(&p, 3);
	append_i32(&p, 4);
	append_bytes(&p, &value, sizeof(value));
	append_i32(&p, 2);
	append_bytes(&p, "ok", 2);
	append_i32(&p, sizeof(bytes));
	append_bytes(&p, bytes, sizeof(bytes));
	append_i16(&p, -1);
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

static void
print_hex(const unsigned char *data, size_t len)
{
	size_t i;

	for (i = 0; i < len; i++)
		fprintf(stderr, "%02x", data[i]);
	fputc('\n', stderr);
}

static int
run_case(PGconn *conn, const char *label, const unsigned char *data, size_t len)
{
	PGresult   *res;
	ExecStatusType status;
	int			ok = 1;

	case_number++;
	res = PQexec(conn, "COPY copyfrom_binary_probe FROM STDIN BINARY");
	if (!res || PQresultStatus(res) != PGRES_COPY_IN)
	{
		fprintf(stderr, "COPY start failed at case %u (%s): %s\n",
				case_number, label, PQerrorMessage(conn));
		if (res)
			PQclear(res);
		return 0;
	}
	PQclear(res);

	if (PQputCopyData(conn, (const char *) data, (int) len) != 1)
	{
		fprintf(stderr, "COPY data failed at case %u (%s): %s\n",
				case_number, label, PQerrorMessage(conn));
		return 0;
	}
	if (PQputCopyEnd(conn, NULL) != 1)
	{
		fprintf(stderr, "COPY end failed at case %u (%s): %s\n",
				case_number, label, PQerrorMessage(conn));
		return 0;
	}

	while ((res = PQgetResult(conn)) != NULL)
	{
		status = PQresultStatus(res);
		if (status == PGRES_COMMAND_OK)
			accepted++;
		else
		{
			rejected++;
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "connection lost at case %u (%s): %s\n",
						case_number, label, PQerrorMessage(conn));
				fprintf(stderr, "payload hex: ");
				print_hex(data, len);
				ok = 0;
			}
		}
		PQclear(res);
	}

	return ok && PQstatus(conn) == CONNECTION_OK;
}

int
main(int argc, char **argv)
{
	const char *conninfo = argc > 1 ? argv[1] :
		"host=/tmp port=59600 dbname=postgres user=reshke";
	PGconn	   *conn = PQconnectdb(conninfo);
	PGresult   *res;
	Payload		valid;
	uint32_t	random_state = 0x3c6ef372U;
	int32_t		boundaries[] = {-2, -1, 0, 1, 3, 4, 5, INT32_MIN, INT32_MAX};
	int32_t		flags[] = {1, 2, 0x40000000, INT32_MIN};
	int32_t		extensions[] = {-1, 1, 7, INT32_MAX};
	int16_t		field_counts[] = {-1, 0, 1, 2, 4, INT16_MAX};
	unsigned char scratch[MAX_PAYLOAD];
	int			i;
	int			j;

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 1;
	}

	res = PQexec(conn,
		"CREATE TEMP TABLE copyfrom_binary_probe (a int4, b text, c bytea)");
	if (!res || PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		fprintf(stderr, "table creation failed: %s\n", PQerrorMessage(conn));
		if (res)
			PQclear(res);
		PQfinish(conn);
		return 1;
	}
	PQclear(res);

	valid = make_valid_payload();
	if (!run_case(conn, "valid control", valid.data, valid.len))
		goto failed;

	for (i = 0; i < (int) (sizeof(field_counts) / sizeof(field_counts[0])); i++)
	{
		Payload p = {{0}, 0};

		append_header(&p, 0, 0);
		append_i16(&p, field_counts[i]);
		append_i16(&p, -1);
		if (!run_case(conn, "field-count boundary", p.data, p.len))
			goto failed;
	}

	for (i = 0; i < (int) (sizeof(boundaries) / sizeof(boundaries[0])); i++)
	{
		Payload p = {{0}, 0};
		uint32_t value = htonl(42);

		append_header(&p, 0, 0);
		append_i16(&p, 3);
		append_i32(&p, boundaries[i]);
		append_bytes(&p, &value, sizeof(value));
		append_i32(&p, 2);
		append_bytes(&p, "ok", 2);
		append_i32(&p, 0);
		append_i16(&p, -1);
		if (!run_case(conn, "field-length boundary", p.data, p.len))
			goto failed;
	}

	for (i = 0; i < (int) (sizeof(flags) / sizeof(flags[0])); i++)
	{
		Payload p = {{0}, 0};
		append_header(&p, flags[i], 0);
		append_i16(&p, -1);
		if (!run_case(conn, "flags boundary", p.data, p.len))
			goto failed;
	}

	for (i = 0; i < (int) (sizeof(extensions) / sizeof(extensions[0])); i++)
	{
		Payload p = {{0}, 0};
		append_header(&p, 0, extensions[i]);
		append_i16(&p, -1);
		if (!run_case(conn, "extension-length boundary", p.data, p.len))
			goto failed;
	}

	/* Every truncated prefix and every single-bit mutation of a valid stream. */
	for (i = 0; i < (int) valid.len; i++)
		if (!run_case(conn, "truncated valid stream", valid.data, (size_t) i))
			goto failed;

	for (i = 0; i < (int) valid.len; i++)
	{
		for (j = 0; j < 8; j++)
		{
			memcpy(scratch, valid.data, valid.len);
			scratch[i] ^= (unsigned char) (1U << j);
			if (!run_case(conn, "single-bit mutation", scratch, valid.len))
				goto failed;
		}
	}

	/* Deterministic short random streams with a valid outer header. */
	for (i = 0; i < 1000; i++)
	{
		Payload p = {{0}, 0};
		int len = 2 + (int) (next_random(&random_state) % 256);
		int k;

		append_header(&p, 0, 0);
		for (k = 0; k < len; k++)
		{
			unsigned char byte = (unsigned char) next_random(&random_state);
			append_bytes(&p, &byte, 1);
		}
		if (!run_case(conn, "random binary body", p.data, p.len))
			goto failed;
	}

	res = PQexec(conn, "SELECT 42");
	if (!res || PQresultStatus(res) != PGRES_TUPLES_OK ||
		strcmp(PQgetvalue(res, 0, 0), "42") != 0)
	{
		fprintf(stderr, "final health query failed: %s\n", PQerrorMessage(conn));
		if (res)
			PQclear(res);
		goto failed;
	}
	PQclear(res);
	printf("cases=%u accepted=%u rejected=%u final_select=42\n",
		   case_number, accepted, rejected);
	PQfinish(conn);
	return 0;

failed:
	PQfinish(conn);
	return 2;
}
