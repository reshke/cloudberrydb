#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_PAYLOAD 4096

typedef struct Buffer
{
	unsigned char data[MAX_PAYLOAD];
	int len;
} Buffer;

typedef struct Node
{
	int op;                 /* 0 is a value; otherwise tsquery operator code */
	int weight;
	int prefix;
	int distance;
	const char *value;
	struct Node *left;
	struct Node *right;
} Node;

typedef struct QueryProbe
{
	const char *name;
	const char *sql;
	int accepted;
	int rejected;
} QueryProbe;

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

static int
encode_node(Buffer *b, const Node *node)
{
	int count = 1;

	if (node->op == 0)
	{
		append_u8(b, 1);             /* QI_VAL */
		append_u8(b, (uint8_t) node->weight);
		append_u8(b, (uint8_t) node->prefix);
		append(b, node->value, (int) strlen(node->value) + 1);
		return count;
	}

	append_u8(b, 2);                 /* QI_OPR */
	append_u8(b, (uint8_t) node->op);
	if (node->op == 4)              /* OP_PHRASE */
		append_u16(b, (uint16_t) node->distance);

	count += encode_node(b, node->left);
	if (node->op != 1)              /* OP_NOT is unary */
		count += encode_node(b, node->right);
	return count;
}

static void
append_query(Buffer *out, const Node *root)
{
	Buffer body = {{0}, 0};
	int count = encode_node(&body, root);

	append_u32(out, (uint32_t) count);
	append(out, body.data, body.len);
}

static Node
leaf(const char *value)
{
	Node n = {0};
	n.value = value;
	return n;
}

static Node
op_node(int op, int distance, Node *left, Node *right)
{
	Node n = {0};
	n.op = op;
	n.distance = distance;
	n.left = left;
	n.right = right;
	return n;
}

static void
random_node(Node *nodes, int *used, int depth, uint32_t *state, Node **out)
{
	static const char *values[] = {"a", "b", "alpha", "", "x"};
	uint32_t r = next_random(state);
	Node *n = &nodes[(*used)++];

	memset(n, 0, sizeof(*n));
	if (depth >= 7 || r % 4 == 0)
	{
		n->value = values[(r >> 8) % (sizeof(values) / sizeof(values[0]))];
		n->weight = (r >> 16) & 0x0f;
		n->prefix = (r >> 24) & 1;
		*out = n;
		return;
	}

	n->op = (r >> 8) % 4 + 1;
	if (n->op == 4)
		n->distance = (int16_t) next_random(state);
	random_node(nodes, used, depth + 1, state, &n->left);
	if (n->op != 1)
		random_node(nodes, used, depth + 1, state, &n->right);
	*out = n;
}

int
main(int argc, char **argv)
{
	static QueryProbe probes[] = {
		{"out", "SELECT $1::text", 0, 0},
		{"tree", "SELECT querytree($1)", 0, 0},
		{"count", "SELECT numnode($1)", 0, 0},
		{"rank", "SELECT ts_rank(to_tsvector('simple', 'a b'), $1)", 0, 0},
		{"rankcd", "SELECT ts_rank_cd(to_tsvector('simple', 'a b'), $1)", 0, 0},
		{"match", "SELECT to_tsvector('simple', 'a b') @@ $1", 0, 0},
		{"not", "SELECT !!$1", 0, 0},
		{"and", "SELECT $1 && 'a'::tsquery", 0, 0},
		{"or", "SELECT $1 || 'a'::tsquery", 0, 0},
		{"rewrite", "SELECT ts_rewrite($1, 'a'::tsquery, 'b'::tsquery)", 0, 0},
		{"phrase", "SELECT tsquery_phrase($1, 'a'::tsquery, 1)", 0, 0}
	};
	const char *conninfo = argc > 1 ? argv[1] :
		"host=/tmp port=59600 dbname=postgres user=reshke";
	PGconn *conn = PQconnectdb(conninfo);
	uint32_t random_state = 0xc001d00dU;
	Oid query_type;
	PGresult *res;
	int nprobes = (int) (sizeof(probes) / sizeof(probes[0]));
	int i;
	int ok = 1;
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

	res = PQexec(conn, "SELECT 'pg_catalog.tsquery'::regtype::oid");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		fprintf(stderr, "type lookup failed: %s\n", PQresultErrorMessage(res));
		PQclear(res);
		PQfinish(conn);
		return 1;
	}
	query_type = (Oid) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);

	for (i = 0; i < nprobes; i++)
	{
		Oid types[1] = {query_type};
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

	for (i = 0; i < 10 && ok; i++)
	{
		Buffer p = {{0}, 0};
		Node a = leaf("a"), b = leaf("b");
		Node phrase = op_node(4, (i == 0) ? -1 : (i == 1) ? -32768 :
						 (i == 2) ? 32767 : (int) (i - 5), &a, &b);
		append_query(&p, &phrase);

		for (int j = 0; j < nprobes; j++)
		{
			const char *values[1] = {(const char *) p.data};
			int lengths[1] = {p.len};
			int formats[1] = {1};
			res = PQexecPrepared(conn, probes[j].name, 1, values,
								 lengths, formats, 0);
			if (res == NULL)
			{
				fprintf(stderr, "case %d op %s lost connection: %s\n", i,
						probes[j].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
			if (PQresultStatus(res) == PGRES_TUPLES_OK)
				probes[j].accepted++;
			else
				probes[j].rejected++;
			PQclear(res);
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "case %d op %s connection failed: %s\n", i,
						probes[j].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
		}
	}

	for (i = 0; i < 1000 && ok; i++)
	{
		Node nodes[512];
		Node *root;
		int used = 0;
		Buffer p = {{0}, 0};

		random_node(nodes, &used, 0, &random_state, &root);
		append_query(&p, root);
		for (int j = 0; j < nprobes; j++)
		{
			const char *values[1] = {(const char *) p.data};
			int lengths[1] = {p.len};
			int formats[1] = {1};
			res = PQexecPrepared(conn, probes[j].name, 1, values,
								 lengths, formats, 0);
			if (res == NULL)
			{
				fprintf(stderr, "random case %d op %s lost connection: %s\n", i,
						probes[j].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
			if (PQresultStatus(res) == PGRES_TUPLES_OK)
				probes[j].accepted++;
			else
				probes[j].rejected++;
			PQclear(res);
			if (PQstatus(conn) != CONNECTION_OK)
			{
				fprintf(stderr, "random case %d op %s connection failed: %s\n",
						 i, probes[j].name, PQerrorMessage(conn));
				ok = 0;
				break;
			}
		}
	}

	for (i = 0; i < nprobes; i++)
	{
		printf("%s accepted=%d rejected=%d\n", probes[i].name,
			   probes[i].accepted, probes[i].rejected);
		total_accepted += probes[i].accepted;
		total_rejected += probes[i].rejected;
	}
	printf("total accepted=%d rejected=%d connection_ok=%d\n",
		   total_accepted, total_rejected, ok);

	PQfinish(conn);
	return ok ? 0 : 1;
}
