#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct { uint64_t time; int32_t day; int32_t month; } Fields;
static void put32(unsigned char *p, uint32_t v) { p[0]=v>>24; p[1]=v>>16; p[2]=v>>8; p[3]=v; }
static void put64(unsigned char *p, uint64_t v) { for (int i=7;i>=0;i--) p[7-i]=(unsigned char)(v>>(i*8)); }
int main(void)
{
  const Fields fields[] = {
    {0,0,0}, {0,INT32_MAX,0}, {0,INT32_MIN,0},
    {0,0,INT32_MAX}, {0,0,INT32_MIN},
    {INT64_MAX,0,0}, {INT64_MIN,0,0},
    {INT64_MAX,INT32_MAX,INT32_MAX}, {INT64_MIN,INT32_MIN,INT32_MIN},
    {INT64_MAX,INT32_MIN,INT32_MAX}, {INT64_MIN,INT32_MAX,INT32_MIN},
    {INT64_MAX-1,INT32_MAX-1,INT32_MAX-1},
    {INT64_MIN+1,INT32_MIN+1,INT32_MIN+1}
  };
  const char *queries[] = {
    "SELECT (timestamp '2000-01-01' + $1::interval)::text",
    "SELECT justify_interval($1::interval)::text",
    "SELECT extract(epoch FROM $1::interval)",
    "SELECT ($1::interval * 1.0)::text",
    "SELECT ($1::interval + interval '0')::text"
  };
  Oid type = 1186; int format = 1; unsigned ok=0, err=0;
  PGconn *c = PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
  if (PQstatus(c)!=CONNECTION_OK) { fprintf(stderr,"connect: %s\n",PQerrorMessage(c)); return 2; }
  for (unsigned i=0;i<sizeof(fields)/sizeof(fields[0]);i++) {
    unsigned char data[16]; put64(data,fields[i].time); put32(data+8,(uint32_t)fields[i].day); put32(data+12,(uint32_t)fields[i].month);
    const char *value=(const char *)data; int len=16;
    for (unsigned q=0;q<sizeof(queries)/sizeof(queries[0]);q++) {
      PGresult *r=PQexecParams(c,queries[q],1,&type,&value,&len,&format,0);
      if (!r || PQstatus(c)!=CONNECTION_OK) { fprintf(stderr,"connection lost i=%u q=%u: %s\n",i,q,PQerrorMessage(c)); if(r)PQclear(r); return 3; }
      if(PQresultStatus(r)==PGRES_TUPLES_OK) ok++; else err++;
      PQclear(r);
    }
  }
  PGresult *r=PQexec(c,"SELECT 42");
  if(!r || PQresultStatus(r)!=PGRES_TUPLES_OK || strcmp(PQgetvalue(r,0,0),"42")) { fprintf(stderr,"control: %s\n",PQerrorMessage(c)); return 4; }
  PQclear(r); printf("cases=%u accepted=%u ordinary_errors=%u control=42\n",(unsigned)(sizeof(fields)/sizeof(fields[0])*sizeof(queries)/sizeof(queries[0])),ok,err); PQfinish(c); return 0;
}
