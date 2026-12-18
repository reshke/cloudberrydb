#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static uint64_t next64(uint64_t *s)
{
																*s ^= *s << 13;
															*s ^= *s >> 7;
																*s ^= *s << 17;
												return *s;
}

static void put64(unsigned char *p, uint64_t x)
{
																																																						for (int i = 7; i >= 0; i--) { p[i] = (unsigned char)x; x >>= 8; }
}

int main(void)
{
																																																				PGconn *c = PQconnectdb("host=/tmp port=59600 dbname=postgres");
																																																																							if (PQstatus(c) != CONNECTION_OK) { fprintf(stderr, "%s", PQerrorMessage(c)); return 2; }
																Oid type = 7198;
																																																																																																																																								PGresult *r = PQprepare(c, "complex_fuzz", "SELECT complex_out($1), complexabs($1), re($1), im($1), sqrt($1), cbrt($1), ln($1), exp($1), sin($1), cos($1), asin($1)", 1, &type);
																																																																																									if (PQresultStatus(r) != PGRES_COMMAND_OK) { fprintf(stderr, "prepare: %s", PQresultErrorMessage(r)); return 3; }
													PQclear(r);
																																		uint64_t state = 0x7d1b3a995f4c2e61ULL;
																						int ok = 0, errors = 0;
																												for (int i = 0; i < 2048; i++) {
																												unsigned char payload[16];
																			uint64_t a, b;
																		if (i < 16) {
																																																																																																																																																																																																																																																																																										static const uint64_t edge[] = {0, 0x8000000000000000ULL, 1, 0x8000000000000001ULL, 0x7ff0000000000000ULL, 0xfff0000000000000ULL, 0x7ff8000000000000ULL, 0xfff8000000000000ULL, 0x7ff0000000000001ULL, 0xfff0000000000001ULL, 0x7fefffffffffffffULL, 0xffefffffffffffffULL, 0x4340000000000000ULL, 0xc340000000000000ULL, 0x0010000000000000ULL, 0x000fffffffffffffULL};
																																			a = edge[i]; b = edge[15 - i];
																																														} else { a = next64(&state); b = next64(&state); }
																																							put64(payload, a); put64(payload + 8, b);
																																												const char *values[] = {(const char *)payload};
																																					int lengths[] = {16}, formats[] = {1};
																																																													r = PQexecPrepared(c, "complex_fuzz", 1, values, lengths, formats, 0);
																																																																								if (!r) { fprintf(stderr, "null result at %d: %s", i, PQerrorMessage(c)); return 4; }
																																												if (PQresultStatus(r) == PGRES_TUPLES_OK) ok++;
																			else errors++;
																	PQclear(r);
																																																																																															if (PQstatus(c) != CONNECTION_OK) { fprintf(stderr, "connection lost at %d: %s", i, PQerrorMessage(c)); return 5; }
					}
																																																																																	printf("complex binary payloads: %d completed, %d raised SQL errors; connection alive\n", ok, errors);
													PQfinish(c);
											return 0;
}
