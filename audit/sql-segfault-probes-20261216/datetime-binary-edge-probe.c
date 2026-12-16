#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

static void
put32(unsigned char *p, uint32_t v)
{
	p[0] = (unsigned char) (v >> 24);
	p[1] = (unsigned char) (v >> 16);
	p[2] = (unsigned char) (v >> 8);
	p[3] = (unsigned char) v;
}

static void
put64(unsigned char *p, uint64_t v)
{
	for (int i = 7; i >= 0; i--)
		p[7 - i] = (unsigned char) (v >> (i * 8));
}

static int
run_query(PGconn *conn, Oid type, const unsigned char *data, int len,
		  const char *query, unsigned *success, unsigned *errors)
{
	const char *values[1] = {(const char *) data};
	int		formats[1] = {1};
	int		lengths[1] = {len};
	PGresult   *result;

	result = PQexecParams(conn, query, 1, &type, values, lengths, formats, 0);
	if (result == NULL || PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connection lost for OID %u, query %s: %s\n",
				type, query, PQerrorMessage(conn));
		if (result)
			PQclear(result);
		return 0;
	}
	if (PQresultStatus(result) == PGRES_TUPLES_OK)
		(*success)++;
	else
		(*errors)++;
	PQclear(result);
	return 1;
}

int
main(void)
{
	static const int64_t timestamps[] = {
		INT64_MIN, INT64_MIN + 1, -211813488000000001LL,
		-211813488000000000LL, -211813487999999999LL,
		-1, 0, 1, 9223371331199999999LL,
		9223371331200000000LL, 9223371331200000001LL,
		INT64_MAX - 1, INT64_MAX
	};
	static const int32_t dates[] = {
		INT32_MIN, INT32_MIN + 1, -1, 0, 1, INT32_MAX - 1, INT32_MAX
	};
	static const int64_t times[] = {
		INT64_MIN, -1, 0, 1, 86399999999LL, 86400000000LL,
		INT64_MAX - 1, INT64_MAX
	};
	static const int32_t zones[] = {
		INT32_MIN, -86400, -1, 0, 1, 86400, INT32_MAX
	};
	static const char *const timestamp_queries[] = {
		"SELECT $1::text",
		"SELECT extract(year FROM $1)::text",
		"SELECT date_trunc('day', $1)::text",
		"SELECT ($1 AT TIME ZONE 'UTC')::text",
		"SELECT to_char($1, 'YYYY-MM-DD HH24:MI:SS.US')"
	};
	static const char *const date_queries[] = {
		"SELECT $1::text",
		"SELECT extract(year FROM $1)::text",
		"SELECT ($1 + 1)::text"
	};
	static const char *const time_queries[] = {
		"SELECT $1::text",
		"SELECT extract(hour FROM $1)::text",
		"SELECT ($1 + interval '1 second')::text"
	};
	static const char *const timetz_queries[] = {
		"SELECT $1::text",
		"SELECT extract(timezone FROM $1)::text",
		"SELECT ($1 AT TIME ZONE 'UTC')::text"
	};
	PGconn	   *conn;
	unsigned	success = 0;
	unsigned	errors = 0;

	conn = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 2;
	}

	if (PQresultStatus(PQexec(conn,
							  "SET TIME ZONE 'America/New_York'; SET DateStyle TO ISO"))
		!= PGRES_COMMAND_OK)
	{
		fprintf(stderr, "session setup: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 3;
	}

	for (size_t i = 0; i < sizeof(timestamps) / sizeof(timestamps[0]); i++)
	{
		unsigned char data[8];
		put64(data, (uint64_t) timestamps[i]);
		for (size_t q = 0; q < sizeof(timestamp_queries) / sizeof(timestamp_queries[0]); q++)
		{
			if (!run_query(conn, 1114, data, 8, timestamp_queries[q], &success, &errors))
				goto connection_lost;
			if (!run_query(conn, 1184, data, 8, timestamp_queries[q], &success, &errors))
				goto connection_lost;
		}
	}

	for (size_t i = 0; i < sizeof(dates) / sizeof(dates[0]); i++)
	{
		unsigned char data[4];
		put32(data, (uint32_t) dates[i]);
		for (size_t q = 0; q < sizeof(date_queries) / sizeof(date_queries[0]); q++)
			if (!run_query(conn, 1082, data, 4, date_queries[q], &success, &errors))
				goto connection_lost;
	}

	for (size_t i = 0; i < sizeof(times) / sizeof(times[0]); i++)
	{
		unsigned char data[8];
		put64(data, (uint64_t) times[i]);
		for (size_t q = 0; q < sizeof(time_queries) / sizeof(time_queries[0]); q++)
			if (!run_query(conn, 1083, data, 8, time_queries[q], &success, &errors))
				goto connection_lost;
	}

	for (size_t i = 0; i < sizeof(times) / sizeof(times[0]); i++)
	{
		for (size_t z = 0; z < sizeof(zones) / sizeof(zones[0]); z++)
		{
			unsigned char data[12];
			put64(data, (uint64_t) times[i]);
			put32(data + 8, (uint32_t) zones[z]);
			for (size_t q = 0; q < sizeof(timetz_queries) / sizeof(timetz_queries[0]); q++)
				if (!run_query(conn, 1266, data, 12, timetz_queries[q], &success, &errors))
					goto connection_lost;
		}
	}

	{
		PGresult   *result = PQexec(conn, "SELECT 42");
		if (result == NULL || PQresultStatus(result) != PGRES_TUPLES_OK ||
			strcmp(PQgetvalue(result, 0, 0), "42") != 0)
		{
			fprintf(stderr, "control query failed: %s\n", PQerrorMessage(conn));
			if (result)
				PQclear(result);
			goto connection_lost;
		}
		PQclear(result);
	}

	printf("timestamp/timestamptz=%zu edge values x %zu queries each; date=%zu x %zu; time=%zu x %zu; timetz=%zu x %zu x %zu; accepted=%u ordinary_errors=%u; control=42\n",
		   sizeof(timestamps) / sizeof(timestamps[0]),
		   sizeof(timestamp_queries) / sizeof(timestamp_queries[0]),
		   sizeof(dates) / sizeof(dates[0]),
		   sizeof(date_queries) / sizeof(date_queries[0]),
		   sizeof(times) / sizeof(times[0]),
		   sizeof(time_queries) / sizeof(time_queries[0]),
		   sizeof(times) / sizeof(times[0]),
		   sizeof(zones) / sizeof(zones[0]),
		   sizeof(timetz_queries) / sizeof(timetz_queries[0]),
		   success, errors);
	PQfinish(conn);
	return 0;

connection_lost:
	PQfinish(conn);
	return 4;
}
