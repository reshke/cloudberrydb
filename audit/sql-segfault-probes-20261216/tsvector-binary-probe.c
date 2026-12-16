#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 8192

typedef struct Buffer
{
	unsigned char data[MAX_PAYLOAD];
	int len;
} Buffer;

typedef struct QueryProbe
{
	const char *name;
	const char *sql;
	int accepted;
	int rejected;
} QueryProbe;

typedef struct Entry
{
	const char *lexeme;
	uint16_t positions[8];
	uint16_t npositions;
} Entry;

static void append_u32(Buffer *b, uint32_t value);

static void
append(Buffer *b, const void *data, int len)
{
	if (len < 0 || b->len + len > MAX_PAYLOAD)
		abort();
	memcpy(b->data + b->len, data, len);
	b->len += len;
}

static void
append_u8(Buffer *b, uint8_t value)
{
	append(b, &value, sizeof(value));
}

static void
append_u16(Buffer *b, uint16_t value)
{
	unsigned char bytes[2] = {(unsigned char) (value >> 8),
		(unsigned char) value};
	append(b, bytes, sizeof(bytes));
}

static void
append_tsquery_value(Buffer *b, const char *value)
{
	append_u8(b, 1);                 /* QI_VAL */
	append_u8(b, 0);                 /* weight */
	append_u8(b, 0);                 /* prefix */
	append(b, value, (int) strlen(value) + 1);
}

static void
append_tsquery_tree(Buffer *b, int op, int16_t distance,
					const char *left, const char *right)
{
	Buffer body = {{0}, 0};
	uint32_t count = op == 1 ? 2 : op == 0 ? 1 : 3;

	if (op == 0)
		append_tsquery_value(&body, left);
	else
	{
		append_u8(&body, 2);         /* QI_OPR */
		append_u8(&body, (uint8_t) op);
		if (op == 4)                 /* OP_PHRASE */
			append_u16(&body, (uint16_t) distance);
		append_tsquery_value(&body, left);
		if (op != 1)                 /* OP_NOT is unary */
			append_tsquery_value(&body, right);
	}
	append_u32(b, count);
	append(b, body.data, body.len);
}

static void
append_u32(Buffer *b, uint32_t value)
{
	uint32_t netvalue = htonl(value);
	append(b, &netvalue, sizeof(netvalue));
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
append_tsvector(Buffer *b, Entry *entries, int nentries)
{
	append_u32(b, (uint32_t) nentries);
	for (int i = 0; i < nentries; i++)
	{
		append(b, entries[i].lexeme, (int) strlen(entries[i].lexeme) + 1);
		append_u16(b, entries[i].npositions);
		for (int j = 0; j < entries[i].npositions; j++)
			append_u16(b, entries[i].positions[j]);
	}
}

int
main(int argc, char **argv)
{
	static QueryProbe probes[] = {
		{"out", "SELECT $1::text", 0, 0},
		{"array", "SELECT tsvector_to_array($1)", 0, 0},
		{"unnest", "SELECT * FROM unnest($1)", 0, 0},
		{"length", "SELECT length($1)", 0, 0},
		{"strip", "SELECT strip($1)", 0, 0},
		{"weight", "SELECT setweight($1, 'A')", 0, 0},
		{"delete_one", "SELECT ts_delete($1, 'a')", 0, 0},
		{"delete_many", "SELECT ts_delete($1, ARRAY['a','b']::text[])", 0, 0},
		{"filter", "SELECT ts_filter($1, ARRAY['A'::\"char\",'B'::\"char\",'C'::\"char\",'D'::\"char\"])", 0, 0},
		{"concat", "SELECT $1 || to_tsvector('simple', 'a b')", 0, 0},
		{"rank", "SELECT ts_rank($1, 'a'::tsquery)", 0, 0},
		{"rankcd", "SELECT ts_rank_cd($1, 'a'::tsquery)", 0, 0},
		{"match", "SELECT $1 @@ 'a'::tsquery", 0, 0},
		{"equal", "SELECT $1 = $1", 0, 0}
	};
	const char *conninfo = argc > 1 ? argv[1] :
		"host=/tmp port=59600 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	uint32_t random_state = 0x7f4a7c15U;
	Oid vector_type;
	Oid query_type;
	PGresult *res;
	int nprobes = (int) (sizeof(probes) / sizeof(probes[0]));
	int ok = 1;
	int gin_accepted = 0;
	int gin_rejected = 0;
	int gin_index_plan_uses_gin = 0;
	int gist_accepted = 0;
	int gist_rejected = 0;
	int gist_index_plan_uses_gist = 0;
	int total_accepted = 0;
	int total_rejected = 0;

	if (PQstatus(conn) != CONNECTION_OK)
	{
		fprintf(stderr, "connect failed: %s\n", PQerrorMessage(conn));
		PQfinish(conn);
		return 1;
	}
	res = PQexec(conn, "SET statement_timeout = '5s'");
	if (PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		fprintf(stderr, "could not set statement timeout: %s\n",
				PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	PQclear(res);

	res = PQexec(conn, "SELECT 'pg_catalog.tsvector'::regtype::oid");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "type lookup failed: %s\n", PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	vector_type = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);
	res = PQexec(conn, "SELECT 'pg_catalog.tsquery'::regtype::oid");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "tsquery type lookup failed: %s\n",
				PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	query_type = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);

	for (int i = 0; i < nprobes; i++)
	{
		Oid types[1] = {vector_type};
		res = PQprepare(conn, probes[i].name, probes[i].sql, 1, types);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "prepare %s failed: %s\n", probes[i].name,
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
		if (!ok)
			break;
	}
	if (ok)
	{
		res = PQexec(conn, "SET optimizer=off");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "could not select Postgres planner: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "SET enable_seqscan=off");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "could not disable sequential scans: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn,
					 "CREATE TEMP TABLE tsbinary_gin_probe(v tsvector) DISTRIBUTED RANDOMLY");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "temporary GIN probe table creation failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		Oid types[1] = {vector_type};
		res = PQprepare(conn, "gin_insert",
					"INSERT INTO tsbinary_gin_probe VALUES ($1)", 1, types);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GIN insertion prepare failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}

	for (int case_no = 0; case_no < 300 && ok; case_no++)
	{
		static const char *words[] = {"a", "b", "aa", "aaa", "z"};
		Entry entries[12] = {{0}};
		int nentries;
		Buffer p = {{0}, 0};

		if (case_no < 6)
		{
			/* Exercise zero/duplicate positions, duplicate lexemes, and
			 * lexeme payload order differing from WordEntry sort order. */
			static Entry special[][4] = {
				{{"a", {0}, 0}},
				{{"a", {0}, 1}},
				{{"a", {0, 1, 2}, 3}},
				{{"a", {1}, 1}, {"a", {2}, 1}},
				{{"b", {1}, 1}, {"a", {2}, 1}},
				{{"aa", {1, 3}, 2}, {"a", {2}, 1}, {"b", {1, 2}, 2}}
			};
			static const int counts[] = {1, 1, 1, 2, 2, 3};
			nentries = counts[case_no];
			memcpy(entries, special[case_no], sizeof(Entry) * nentries);
		}
		else
		{
			nentries = (int) (next_random(&random_state) % 10) + 1;
			for (int i = 0; i < nentries; i++)
			{
				uint32_t r = next_random(&random_state);
				entries[i].lexeme = words[r % (sizeof(words) / sizeof(words[0]))];
				entries[i].npositions = (uint16_t) ((r >> 8) % 5);
				for (int j = 0; j < entries[i].npositions; j++)
				{
					uint16_t pos = (uint16_t) ((r >> ((j % 4) * 4)) & 0x3fff);
					if (j > 0 && pos <= entries[i].positions[j - 1])
						pos = entries[i].positions[j - 1] + 1;
					entries[i].positions[j] = pos;
				}
			}
		}

		append_tsvector(&p, entries, nentries);
		for (int i = 0; i < nprobes; i++)
		{
			const char *values[1] = {(const char *) p.data};
			int lengths[1] = {p.len};
			int formats[1] = {1};
			res = PQexecPrepared(conn, probes[i].name, 1, values,
								 lengths, formats, 0);
			if (res == NULL)
			{
				fprintf(stderr, "case %d op %s lost connection: %s\n", case_no,
						probes[i].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
			if (PQresultStatus(res) == PGRES_TUPLES_OK)
				probes[i].accepted++;
			else
				probes[i].rejected++;
			PQclear(res);
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "case %d op %s connection failed: %s\n",
						case_no, probes[i].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
		}
		if (ok)
		{
			const char *values[1] = {(const char *) p.data};
			int lengths[1] = {p.len};
			int formats[1] = {1};
			res = PQexecPrepared(conn, "gin_insert", 1, values,
								 lengths, formats, 0);
			if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
			{
				fprintf(stderr, "case %d GIN insert failed: %s\n", case_no,
						PQerrorMessage(conn));
				ok = 0;
			}
			if (res)
				PQclear(res);
		}
	}

	if (ok)
	{
		res = PQexec(conn, "CREATE INDEX tsbinary_gin_probe_idx ON tsbinary_gin_probe USING gin(v)");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GIN index creation failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "ANALYZE tsbinary_gin_probe");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GIN probe ANALYZE failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "EXPLAIN (COSTS OFF) SELECT count(*) FROM tsbinary_gin_probe WHERE v @@ 'a'::tsquery");
		if (PQresultStatus(res) != PGRES_TUPLES_OK)
		{
			fprintf(stderr, "GIN index EXPLAIN failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		else
		{
			for (int i = 0; i < PQntuples(res); i++)
				if (strstr(PQgetvalue(res, i, 0), "Bitmap Index Scan") != NULL)
					gin_index_plan_uses_gin = 1;
		}
		PQclear(res);
	}
	if (ok)
	{
		Oid types[1] = {query_type};
		res = PQprepare(conn, "gin_query",
					"SELECT count(*) FROM tsbinary_gin_probe WHERE v @@ $1",
					1, types);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GIN query prepare failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		static const int16_t distances[] = {-32768, -1, 0, 1, 32767};
		for (int i = 0; i < 9; i++)
		{
			Buffer q = {{0}, 0};
			int op = (i == 0) ? 0 : (i == 1) ? 1 : (i == 2) ? 2 :
				(i == 3) ? 3 : 4;
			const char *right = (i % 2 == 0) ? "a" : "b";
			int16_t distance = distances[(i - 4 + 5) % 5];
			const char *values[1] = {(const char *) q.data};
			int lengths[1];
			int formats[1] = {1};
			append_tsquery_tree(&q, op, distance, "a", right);
			lengths[0] = q.len;
			res = PQexecPrepared(conn, "gin_query", 1, values,
								 lengths, formats, 0);
			if (res == NULL)
			{
				fprintf(stderr, "GIN query case %d lost connection: %s\n",
						i, PQerrorMessage(conn));
				ok = 0;
				break;
			}
			if (PQresultStatus(res) == PGRES_TUPLES_OK)
				gin_accepted++;
			else
				gin_rejected++;
			PQclear(res);
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "GIN query case %d connection failed: %s\n",
						i, PQerrorMessage(conn));
				ok = 0;
				break;
			}
		}
	}
	if (ok)
	{
		res = PQexec(conn, "DROP INDEX tsbinary_gin_probe_idx");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GIN index drop failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "CREATE INDEX tsbinary_gist_probe_idx ON tsbinary_gin_probe USING gist(v)");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GiST index creation failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "ANALYZE tsbinary_gin_probe");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GiST probe ANALYZE failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		res = PQexec(conn, "EXPLAIN (COSTS OFF) SELECT count(*) FROM tsbinary_gin_probe WHERE v @@ 'a'::tsquery");
		if (PQresultStatus(res) != PGRES_TUPLES_OK)
		{
			fprintf(stderr, "GiST index EXPLAIN failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		else
		{
			for (int i = 0; i < PQntuples(res); i++)
				if (strstr(PQgetvalue(res, i, 0), "tsbinary_gist_probe_idx") != NULL)
					gist_index_plan_uses_gist = 1;
		}
		PQclear(res);
	}
	if (ok)
	{
		Oid types[1] = {query_type};
		res = PQprepare(conn, "gist_query",
					"SELECT count(*) FROM tsbinary_gin_probe WHERE v @@ $1",
					1, types);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			fprintf(stderr, "GiST query prepare failed: %s\n",
					PQresultErrorMessage(res));
			ok = 0;
		}
		PQclear(res);
	}
	if (ok)
	{
		static const int16_t distances[] = {-32768, -1, 0, 1, 32767};
		for (int i = 0; i < 9; i++)
		{
			Buffer q = {{0}, 0};
			int op = (i == 0) ? 0 : (i == 1) ? 1 : (i == 2) ? 2 :
				(i == 3) ? 3 : 4;
			const char *right = (i % 2 == 0) ? "a" : "b";
			int16_t distance = distances[(i - 4 + 5) % 5];
			const char *values[1] = {(const char *) q.data};
			int lengths[1];
			int formats[1] = {1};
			append_tsquery_tree(&q, op, distance, "a", right);
			lengths[0] = q.len;
			res = PQexecPrepared(conn, "gist_query", 1, values,
								 lengths, formats, 0);
			if (res == NULL)
			{
				fprintf(stderr, "GiST query case %d lost connection: %s\n",
						i, PQerrorMessage(conn));
				ok = 0;
				break;
			}
			if (PQresultStatus(res) == PGRES_TUPLES_OK)
				gist_accepted++;
			else
				gist_rejected++;
			PQclear(res);
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "GiST query case %d connection failed: %s\n",
						i, PQerrorMessage(conn));
				ok = 0;
				break;
			}
		}
	}

	for (int i = 0; i < nprobes; i++)
	{
		printf("%s accepted=%d rejected=%d\n", probes[i].name,
			   probes[i].accepted, probes[i].rejected);
		total_accepted += probes[i].accepted;
		total_rejected += probes[i].rejected;
	}
	printf("total accepted=%d rejected=%d connection_ok=%d\n",
		   total_accepted, total_rejected, ok);
	printf("GIN index plan uses index=%d accepted=%d rejected=%d\n",
		   gin_index_plan_uses_gin, gin_accepted, gin_rejected);
	printf("GiST index plan uses index=%d accepted=%d rejected=%d\n",
		   gist_index_plan_uses_gist, gist_accepted, gist_rejected);

	PQfinish(conn);
	return ok ? 0 : 1;
}
