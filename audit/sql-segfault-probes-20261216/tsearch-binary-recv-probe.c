#include <arpa/inet.h>
#include <libpq-fe.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct Buffer { unsigned char data[262144]; size_t len; } Buffer;
static uint32_t rng_state = 0x94b113d7U;
static unsigned failures, successes;
static uint32_t next_rand(void) { rng_state ^= rng_state << 13; rng_state ^= rng_state >> 17; rng_state ^= rng_state << 5; return rng_state; }
static void put8(Buffer *b, unsigned v) { b->data[b->len++] = (unsigned char) v; }
static void put16(Buffer *b, int v) { uint16_t x = htons((uint16_t)v); memcpy(b->data+b->len,&x,2); b->len += 2; }
static void put32(Buffer *b, int32_t v) { uint32_t x = htonl((uint32_t)v); memcpy(b->data+b->len,&x,4); b->len += 4; }
static void send_case(PGconn *c, unsigned no, Oid type, const char *sql, const Buffer *b)
{
    const char *value=(const char *)b->data; int len=(int)b->len, format=1;
    PGresult *r=PQexecParams(c,sql,1,&type,&value,&len,&format,0);
    if (!r || PQstatus(c)!=CONNECTION_OK) { fprintf(stderr,"connection lost at case %u oid=%u len=%zu: %s\n",no,type,b->len,PQerrorMessage(c)); if(r)PQclear(r); exit(2); }
    if(PQresultStatus(r)==PGRES_TUPLES_OK) successes++; else failures++;
    PQclear(r);
}
static Buffer valid_tsvector(void)
{
    Buffer b={{0},0}; put32(&b,1); memcpy(b.data+b.len,"alpha",5); b.len+=5; put8(&b,0); put16(&b,2); put16(&b,1); put16(&b,3); return b;
}
static Buffer random_tsvector(void)
{
    Buffer b={{0},0}; unsigned n=next_rand()%5; unsigned i,j; put32(&b,n);
    for(i=0;i<n;i++) { unsigned l=1+next_rand()%12, np=next_rand()%5; for(j=0;j<l;j++) put8(&b,'a'+next_rand()%26); put8(&b,0); put16(&b,(int)np); for(j=0;j<np;j++) put16(&b,(int)(j+1)); }
    return b;
}
static Buffer valid_tsquery(void)
{
    Buffer b={{0},0}; put32(&b,1); put8(&b,1); put8(&b,0); put8(&b,0); put8(&b,'a'); put8(&b,'l'); put8(&b,'p'); put8(&b,'h'); put8(&b,'a'); put8(&b,0); return b;
}
static Buffer unary_tsquery(unsigned depth)
{
    Buffer b={{0},0}; unsigned i; put32(&b,(int32_t)(depth+1));
    for(i=0;i<depth;i++) { put8(&b,2); put8(&b,1); }
    put8(&b,1); put8(&b,0); put8(&b,0); put8(&b,'x'); put8(&b,0); return b;
}
int main(void)
{
    PGconn *c=PQconnectdb("host=127.0.0.1 port=59200 user=reshke dbname=postgres");
    unsigned no=0,i; Buffer b;
    if(PQstatus(c)!=CONNECTION_OK){fprintf(stderr,"connect failed: %s\n",PQerrorMessage(c));return 2;}
    b=valid_tsvector(); send_case(c,no++,3614,"SELECT pg_column_size($1::tsvector), array_length(tsvector_to_array($1::tsvector),1)",&b);
    for(i=0;i<=b.len;i++){Buffer t=b;t.len=i;send_case(c,no++,3614,"SELECT pg_column_size($1::tsvector), array_length(tsvector_to_array($1::tsvector),1)",&t);}
    for(i=0;i<700;i++){Buffer t=valid_tsvector();size_t p=next_rand()%t.len;t.data[p]^=(unsigned char)(1U<<(next_rand()%8));send_case(c,no++,3614,"SELECT pg_column_size($1::tsvector), array_length(tsvector_to_array($1::tsvector),1)",&t);}
    for(i=0;i<700;i++){b=random_tsvector();send_case(c,no++,3614,"SELECT pg_column_size($1::tsvector), array_length(tsvector_to_array($1::tsvector),1)",&b);}
    { int pos[]={0,1,2,255,256,257,65535}; for(i=0;i<7;i++){Buffer t={{0},0};put32(&t,1);memcpy(t.data+t.len,"x",1);t.len++;put8(&t,0);put16(&t,pos[i]);for(int j=0;j<pos[i]&&j<257;j++)put16(&t,j+1);send_case(c,no++,3614,"SELECT pg_column_size($1::tsvector), array_length(tsvector_to_array($1::tsvector),1)",&t);} }
    b=valid_tsquery();send_case(c,no++,3615,"SELECT pg_column_size($1::tsquery), numnode($1::tsquery), length(($1::tsquery)::text)",&b);
    for(i=0;i<=b.len;i++){Buffer t=b;t.len=i;send_case(c,no++,3615,"SELECT pg_column_size($1::tsquery), numnode($1::tsquery), length(($1::tsquery)::text)",&t);}
    for(i=0;i<700;i++){Buffer t=valid_tsquery();size_t p=next_rand()%t.len;t.data[p]^=(unsigned char)(1U<<(next_rand()%8));send_case(c,no++,3615,"SELECT pg_column_size($1::tsquery), numnode($1::tsquery), length(($1::tsquery)::text)",&t);}
    for(i=0;i<300;i++){Buffer t={{0},0};unsigned n=next_rand()%10;put32(&t,n);for(unsigned j=0;j<n;j++){unsigned kind=next_rand()%3;put8(&t,kind?2:1);if(kind){put8(&t,1+(next_rand()%4));if((t.data[t.len-1]&0xff)==4)put16(&t,1);}else{put8(&t,0);put8(&t,0);put8(&t,'x');put8(&t,0);}}send_case(c,no++,3615,"SELECT pg_column_size($1::tsquery), numnode($1::tsquery), length(($1::tsquery)::text)",&t);}
    { unsigned depths[]={32,128,512,1024,2048,4096};for(i=0;i<6;i++){b=unary_tsquery(depths[i]);send_case(c,no++,3615,"SELECT pg_column_size($1::tsquery), numnode($1::tsquery), length(($1::tsquery)::text)",&b);} }
    { PGresult *r=PQexec(c,"SELECT 42");if(!r||PQresultStatus(r)!=PGRES_TUPLES_OK||strcmp(PQgetvalue(r,0,0),"42")){fprintf(stderr,"control failed: %s\n",PQerrorMessage(c));return 3;}PQclear(r); }
    printf("cases=%u valid_or_accepted=%u ordinary_errors=%u control=42\n",no,successes,failures);PQfinish(c);return 0;
}
