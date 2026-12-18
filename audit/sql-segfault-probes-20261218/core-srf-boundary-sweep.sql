DROP SCHEMA IF EXISTS core_boundary_fuzz CASCADE;
CREATE SCHEMA core_boundary_fuzz AUTHORIZATION binfuzz;
CREATE TYPE core_boundary_fuzz.e AS ENUM ('a', 'b');

DO $$
DECLARE
    frow record;
    a oid;
    t text;
    lit text;
    edge text;
    args text[];
    test_args text[];
    arg_types oid[];
    call_sql text;
    supported boolean;
    attempted integer := 0;
    caught_errors integer := 0;
    skipped integer := 0;
    i integer;
    variant integer;
    result_record record;
BEGIN
    FOR frow IN
        SELECT p.oid, p.proname, p.pronargs, p.proargtypes
        FROM pg_proc p
        JOIN pg_language l ON l.oid = p.prolang
        WHERE p.pronamespace = 'pg_catalog'::regnamespace
          AND l.lanname IN ('internal', 'c')
          AND p.provolatile IN ('i', 's')
          AND p.proretset
          AND p.prokind = 'f'
          AND p.proname ~ '^[A-Za-z_][A-Za-z_0-9]*$'
          AND p.proname <> 'generate_series'
          AND p.pronargs BETWEEN 0 AND 4
        ORDER BY p.oid
    LOOP
        args := ARRAY[]::text[];
        SELECT array_agg(arg_oid ORDER BY ord) INTO arg_types
        FROM unnest(frow.proargtypes::oid[]) WITH ORDINALITY AS u(arg_oid, ord);
        supported := true;

        FOR i IN 1..frow.pronargs LOOP
            SELECT typname INTO t FROM pg_type WHERE oid = arg_types[i];
            lit := CASE t
                WHEN 'bool' THEN 'true'
                WHEN 'int2' THEN '1::pg_catalog.int2'
                WHEN 'int4' THEN '1::pg_catalog.int4'
                WHEN 'int8' THEN '1::pg_catalog.int8'
                WHEN 'oid' THEN '1::pg_catalog.oid'
                WHEN 'float4' THEN '1::pg_catalog.float4'
                WHEN 'float8' THEN '1::pg_catalog.float8'
                WHEN 'numeric' THEN '1::pg_catalog.numeric'
                WHEN 'text' THEN '''x''::pg_catalog.text'
                WHEN 'varchar' THEN '''x''::pg_catalog.varchar'
                WHEN 'bpchar' THEN '''x''::pg_catalog.bpchar'
                WHEN 'name' THEN '''x''::pg_catalog.name'
                WHEN 'cstring' THEN '''x''::pg_catalog.cstring'
                WHEN 'bytea' THEN '''\x01''::pg_catalog.bytea'
                WHEN 'json' THEN '''{}''::pg_catalog.json'
                WHEN 'jsonb' THEN '''{}''::pg_catalog.jsonb'
                WHEN 'date' THEN '''2000-01-01''::pg_catalog.date'
                WHEN 'timestamp' THEN '''2000-01-01 12:00:00''::pg_catalog.timestamp'
                WHEN 'timestamptz' THEN '''2000-01-01 12:00:00+00''::pg_catalog.timestamptz'
                WHEN 'time' THEN '''12:00:00''::pg_catalog.time'
                WHEN 'timetz' THEN '''12:00:00+00''::pg_catalog.timetz'
                WHEN 'interval' THEN '''1 second''::pg_catalog.interval'
                WHEN 'uuid' THEN '''00000000-0000-0000-0000-000000000001''::pg_catalog.uuid'
                WHEN 'inet' THEN '''127.0.0.1''::pg_catalog.inet'
                WHEN 'cidr' THEN '''127.0.0.0/8''::pg_catalog.cidr'
                WHEN 'macaddr' THEN '''08:00:2b:01:02:03''::pg_catalog.macaddr'
                WHEN 'macaddr8' THEN '''08:00:2b:01:02:03:04:05''::pg_catalog.macaddr8'
                WHEN 'money' THEN '''1.00''::pg_catalog.money'
                WHEN 'bit' THEN 'B''1''::pg_catalog.bit'
                WHEN 'varbit' THEN 'B''101''::pg_catalog.varbit'
                WHEN 'int2vector' THEN '''1 2''::pg_catalog.int2vector'
                WHEN 'oidvector' THEN '''1 2''::pg_catalog.oidvector'
                WHEN 'xid' THEN '1::pg_catalog.xid'
                WHEN 'xid8' THEN '1::pg_catalog.xid8'
                WHEN 'cid' THEN '1::pg_catalog.cid'
                WHEN 'tid' THEN '''(0,1)''::pg_catalog.tid'
                WHEN 'pg_lsn' THEN '''0/1''::pg_catalog.pg_lsn'
                WHEN 'regclass' THEN '''pg_class''::pg_catalog.regclass'
                WHEN 'regtype' THEN '''int4''::pg_catalog.regtype'
                WHEN 'regproc' THEN '''abs''::pg_catalog.regproc'
                WHEN 'regprocedure' THEN '''abs(integer)''::pg_catalog.regprocedure'
                WHEN 'regoper' THEN '''=''::pg_catalog.regoper'
                WHEN 'regoperator' THEN '''=(integer,integer)''::pg_catalog.regoperator'
                WHEN 'int4range' THEN '''[1,2)''::pg_catalog.int4range'
                WHEN 'int8range' THEN '''[1,2)''::pg_catalog.int8range'
                WHEN 'numrange' THEN '''[1,2)''::pg_catalog.numrange'
                WHEN 'daterange' THEN '''[2000-01-01,2000-01-02)''::pg_catalog.daterange'
                WHEN 'tsrange' THEN '''[2000-01-01,2000-01-02)''::pg_catalog.tsrange'
                WHEN 'tstzrange' THEN '''[2000-01-01 00:00+00,2000-01-02 00:00+00)''::pg_catalog.tstzrange'
                WHEN 'int4multirange' THEN '''{[1,2)}''::pg_catalog.int4multirange'
                WHEN 'int8multirange' THEN '''{[1,2)}''::pg_catalog.int8multirange'
                WHEN 'nummultirange' THEN '''{[1,2)}''::pg_catalog.nummultirange'
                WHEN 'datemultirange' THEN '''{[2000-01-01,2000-01-02)}''::pg_catalog.datemultirange'
                WHEN 'tsmultirange' THEN '''{[2000-01-01,2000-01-02)}''::pg_catalog.tsmultirange'
                WHEN 'tstzmultirange' THEN '''{[2000-01-01 00:00+00,2000-01-02 00:00+00)}''::pg_catalog.tstzmultirange'
                WHEN 'anyarray' THEN 'ARRAY[1]::pg_catalog.int4[]'
                WHEN 'anycompatiblearray' THEN 'ARRAY[1]::pg_catalog.int4[]'
                WHEN 'anyelement' THEN '1::pg_catalog.int4'
                WHEN 'anynonarray' THEN '1::pg_catalog.int4'
                WHEN 'anycompatible' THEN '1::pg_catalog.int4'
                WHEN 'anycompatiblenonarray' THEN '1::pg_catalog.int4'
                WHEN 'anyrange' THEN '''[1,2)''::pg_catalog.int4range'
                WHEN 'anymultirange' THEN '''{[1,2)}''::pg_catalog.int4multirange'
                WHEN 'anyenum' THEN '''a''::core_boundary_fuzz.e'
                WHEN 'point' THEN '''(1,1)''::pg_catalog.point'
                WHEN 'box' THEN '''(1,1),(0,0)''::pg_catalog.box'
                WHEN 'circle' THEN '''<(0,0),1>''::pg_catalog.circle'
                WHEN 'lseg' THEN '''[(0,0),(1,1)]''::pg_catalog.lseg'
                WHEN 'path' THEN '''[(0,0),(1,1)]''::pg_catalog.path'
                WHEN 'line' THEN '''{1,1,1}''::pg_catalog.line'
                WHEN 'polygon' THEN '''((0,0),(1,0),(1,1))''::pg_catalog.polygon'
                WHEN 'complex' THEN '''1+1i''::pg_catalog.complex'
                WHEN 'tsvector' THEN '''foo:1 bar:2''::pg_catalog.tsvector'
                WHEN 'tsquery' THEN '''foo & bar''::pg_catalog.tsquery'
                WHEN 'jsonpath' THEN '''$.a''::pg_catalog.jsonpath'
                WHEN 'xml' THEN '''<a/>''::pg_catalog.xml'
                WHEN 'regconfig' THEN '''english''::pg_catalog.regconfig'
                WHEN 'regdictionary' THEN '''simple''::pg_catalog.regdictionary'
                WHEN 'record' THEN 'ROW(1, ''x''::text)::record'
                WHEN 'refcursor' THEN '''edge_cursor''::pg_catalog.refcursor'
                WHEN 'aclitem' THEN '''binfuzz=r/binfuzz''::pg_catalog.aclitem'
                WHEN 'pg_snapshot' THEN '''0:3:1,2''::pg_catalog.pg_snapshot'
                WHEN 'txid_snapshot' THEN '''0:3:1,2''::pg_catalog.txid_snapshot'
                WHEN '_float8' THEN 'ARRAY[1.0]::pg_catalog.float8[]'
                WHEN '_text' THEN 'ARRAY[''x'']::pg_catalog.text[]'
                WHEN '_int4' THEN 'ARRAY[1]::pg_catalog.int4[]'
                WHEN '_int8' THEN 'ARRAY[1]::pg_catalog.int8[]'
                WHEN '_int2' THEN 'ARRAY[1]::pg_catalog.int2[]'
                WHEN '_bool' THEN 'ARRAY[true]::pg_catalog.bool[]'
                WHEN '_oid' THEN 'ARRAY[1]::pg_catalog.oid[]'
                WHEN '_numeric' THEN 'ARRAY[1]::pg_catalog.numeric[]'
                WHEN '_uuid' THEN 'ARRAY[''00000000-0000-0000-0000-000000000001''::uuid]::uuid[]'
                WHEN '_char' THEN 'ARRAY[''a''::pg_catalog."char"]::pg_catalog."char"[]'
                WHEN 'char' THEN '''a''::pg_catalog."char"'
                ELSE NULL
            END;
            IF lit IS NULL THEN
                supported := false;
                EXIT;
            END IF;
            args := array_append(args, lit);
        END LOOP;

        IF NOT supported THEN
            skipped := skipped + 1;
            CONTINUE;
        END IF;

        IF frow.pronargs = 0 THEN
            call_sql := format('SELECT * FROM pg_catalog.%I() LIMIT 1', frow.proname);
            attempted := attempted + 1;
            BEGIN
                EXECUTE call_sql INTO result_record;
            EXCEPTION WHEN OTHERS THEN
                caught_errors := caught_errors + 1;
            END;
            CONTINUE;
        END IF;

        FOR i IN 1..frow.pronargs LOOP
            SELECT typname INTO t FROM pg_type WHERE oid = arg_types[i];
            FOR variant IN 1..2 LOOP
                edge := CASE t
                    WHEN 'bool' THEN CASE variant WHEN 1 THEN 'false' ELSE 'true' END
                    WHEN 'int2' THEN CASE variant WHEN 1 THEN '-32768::pg_catalog.int2' ELSE '32767::pg_catalog.int2' END
                    WHEN 'int4' THEN CASE variant WHEN 1 THEN '-2147483648::pg_catalog.int4' ELSE '2147483647::pg_catalog.int4' END
                    WHEN 'int8' THEN CASE variant WHEN 1 THEN '-9223372036854775808::pg_catalog.int8' ELSE '9223372036854775807::pg_catalog.int8' END
                    WHEN 'oid' THEN CASE variant WHEN 1 THEN '0::pg_catalog.oid' ELSE '4294967295::pg_catalog.oid' END
                    WHEN 'float4' THEN CASE variant WHEN 1 THEN '''-Infinity''::pg_catalog.float4' ELSE '''NaN''::pg_catalog.float4' END
                    WHEN 'float8' THEN CASE variant WHEN 1 THEN '''-Infinity''::pg_catalog.float8' ELSE '''NaN''::pg_catalog.float8' END
                    WHEN 'numeric' THEN CASE variant WHEN 1 THEN '''-1e1000''::pg_catalog.numeric' ELSE '''1e1000''::pg_catalog.numeric' END
                    WHEN 'text' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.text' ELSE 'repeat(''x'',32768)::pg_catalog.text' END
                    WHEN 'varchar' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.varchar' ELSE 'repeat(''x'',32768)::pg_catalog.varchar' END
                    WHEN 'bpchar' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.bpchar' ELSE 'repeat(''x'',32768)::pg_catalog.bpchar' END
                    WHEN 'name' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.name' ELSE 'repeat(''x'',63)::pg_catalog.name' END
                    WHEN 'bytea' THEN CASE variant WHEN 1 THEN '''\x''::pg_catalog.bytea' ELSE 'decode(repeat(''00'',32768),''hex'')::pg_catalog.bytea' END
                    WHEN 'json' THEN CASE variant WHEN 1 THEN '''null''::pg_catalog.json' ELSE '(''['' || repeat(''0,'',512) || ''0]'')::pg_catalog.json' END
                    WHEN 'jsonb' THEN CASE variant WHEN 1 THEN '''null''::pg_catalog.jsonb' ELSE '(''['' || repeat(''0,'',512) || ''0]'')::pg_catalog.jsonb' END
                    WHEN 'date' THEN CASE variant WHEN 1 THEN '''-infinity''::pg_catalog.date' ELSE '''infinity''::pg_catalog.date' END
                    WHEN 'timestamp' THEN CASE variant WHEN 1 THEN '''-infinity''::pg_catalog.timestamp' ELSE '''infinity''::pg_catalog.timestamp' END
                    WHEN 'timestamptz' THEN CASE variant WHEN 1 THEN '''-infinity''::pg_catalog.timestamptz' ELSE '''infinity''::pg_catalog.timestamptz' END
                    WHEN 'time' THEN CASE variant WHEN 1 THEN '''00:00:00''::pg_catalog.time' ELSE '''24:00:00''::pg_catalog.time' END
                    WHEN 'timetz' THEN CASE variant WHEN 1 THEN '''00:00:00+00''::pg_catalog.timetz' ELSE '''24:00:00+00''::pg_catalog.timetz' END
                    WHEN 'interval' THEN CASE variant WHEN 1 THEN '''-2147483648 days''::pg_catalog.interval' ELSE '''2147483647 days''::pg_catalog.interval' END
                    WHEN 'uuid' THEN CASE variant WHEN 1 THEN '''00000000-0000-0000-0000-000000000000''::pg_catalog.uuid' ELSE '''ffffffff-ffff-ffff-ffff-ffffffffffff''::pg_catalog.uuid' END
                    WHEN 'inet' THEN CASE variant WHEN 1 THEN '''0.0.0.0/0''::pg_catalog.inet' ELSE '''255.255.255.255/32''::pg_catalog.inet' END
                    WHEN 'cidr' THEN CASE variant WHEN 1 THEN '''0.0.0.0/0''::pg_catalog.cidr' ELSE '''255.255.255.255/32''::pg_catalog.cidr' END
                    WHEN 'macaddr' THEN CASE variant WHEN 1 THEN '''00:00:00:00:00:00''::pg_catalog.macaddr' ELSE '''ff:ff:ff:ff:ff:ff''::pg_catalog.macaddr' END
                    WHEN 'macaddr8' THEN CASE variant WHEN 1 THEN '''00:00:00:00:00:00:00:00''::pg_catalog.macaddr8' ELSE '''ff:ff:ff:ff:ff:ff:ff:ff''::pg_catalog.macaddr8' END
                    WHEN 'money' THEN CASE variant WHEN 1 THEN '''-92233720368547758.07''::pg_catalog.money' ELSE '''92233720368547758.07''::pg_catalog.money' END
                    WHEN 'bit' THEN CASE variant WHEN 1 THEN 'B''''::pg_catalog.bit' ELSE 'B''0''::pg_catalog.bit' END
                    WHEN 'varbit' THEN CASE variant WHEN 1 THEN 'B''''::pg_catalog.varbit' ELSE 'repeat(''1'',32768)::pg_catalog.varbit' END
                    WHEN 'int2vector' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.int2vector' ELSE '''32767 -32768''::pg_catalog.int2vector' END
                    WHEN 'oidvector' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.oidvector' ELSE '''0 4294967295''::pg_catalog.oidvector' END
                    WHEN 'xid' THEN CASE variant WHEN 1 THEN '0::pg_catalog.xid' ELSE '4294967295::pg_catalog.xid' END
                    WHEN 'xid8' THEN CASE variant WHEN 1 THEN '0::pg_catalog.xid8' ELSE '18446744073709551615::pg_catalog.xid8' END
                    WHEN 'cid' THEN CASE variant WHEN 1 THEN '0::pg_catalog.cid' ELSE '4294967295::pg_catalog.cid' END
                    WHEN 'tid' THEN CASE variant WHEN 1 THEN '''(0,0)''::pg_catalog.tid' ELSE '''(2147483647,65535)''::pg_catalog.tid' END
                    WHEN 'pg_lsn' THEN CASE variant WHEN 1 THEN '''0/0''::pg_catalog.pg_lsn' ELSE '''FFFFFFFF/FFFFFFFF''::pg_catalog.pg_lsn' END
                    WHEN 'regclass' THEN CASE variant WHEN 1 THEN '''pg_class''::pg_catalog.regclass' ELSE '''pg_database''::pg_catalog.regclass' END
                    WHEN 'regtype' THEN CASE variant WHEN 1 THEN '''int2''::pg_catalog.regtype' ELSE '''numeric''::pg_catalog.regtype' END
                    WHEN 'regproc' THEN CASE variant WHEN 1 THEN '''abs''::pg_catalog.regproc' ELSE '''length''::pg_catalog.regproc' END
                    WHEN 'regprocedure' THEN CASE variant WHEN 1 THEN '''abs(integer)''::pg_catalog.regprocedure' ELSE '''length(text)''::pg_catalog.regprocedure' END
                    WHEN 'regoper' THEN CASE variant WHEN 1 THEN '''=''::pg_catalog.regoper' ELSE '''<>''::pg_catalog.regoper' END
                    WHEN 'regoperator' THEN CASE variant WHEN 1 THEN '''=(integer,integer)''::pg_catalog.regoperator' ELSE '''<>(integer,integer)''::pg_catalog.regoperator' END
                    WHEN 'int4range' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.int4range' ELSE '''(,)''::pg_catalog.int4range' END
                    WHEN 'int8range' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.int8range' ELSE '''(,)''::pg_catalog.int8range' END
                    WHEN 'numrange' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.numrange' ELSE '''(,)''::pg_catalog.numrange' END
                    WHEN 'daterange' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.daterange' ELSE '''(,)''::pg_catalog.daterange' END
                    WHEN 'tsrange' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.tsrange' ELSE '''(,)''::pg_catalog.tsrange' END
                    WHEN 'tstzrange' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.tstzrange' ELSE '''(,)''::pg_catalog.tstzrange' END
                    WHEN 'int4multirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.int4multirange' ELSE '''{[1,2),[3,4)}''::pg_catalog.int4multirange' END
                    WHEN 'int8multirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.int8multirange' ELSE '''{[1,2),[3,4)}''::pg_catalog.int8multirange' END
                    WHEN 'nummultirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.nummultirange' ELSE '''{[1,2),[3,4)}''::pg_catalog.nummultirange' END
                    WHEN 'datemultirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.datemultirange' ELSE '''{[2000-01-01,2000-01-02),[2000-01-03,2000-01-04)}''::pg_catalog.datemultirange' END
                    WHEN 'tsmultirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.tsmultirange' ELSE '''{[2000-01-01,2000-01-02),[2000-01-03,2000-01-04)}''::pg_catalog.tsmultirange' END
                    WHEN 'tstzmultirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.tstzmultirange' ELSE '''{[2000-01-01 00:00+00,2000-01-02 00:00+00),[2000-01-03 00:00+00,2000-01-04 00:00+00)}''::pg_catalog.tstzmultirange' END
                    WHEN 'anyarray' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.int4[]' ELSE 'ARRAY[NULL::int4]::pg_catalog.int4[]' END
                    WHEN 'anycompatiblearray' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.int4[]' ELSE 'ARRAY[NULL::int4]::pg_catalog.int4[]' END
                    WHEN 'anyelement' THEN CASE variant WHEN 1 THEN '0::pg_catalog.int4' ELSE '2147483647::pg_catalog.int4' END
                    WHEN 'anynonarray' THEN CASE variant WHEN 1 THEN '0::pg_catalog.int4' ELSE '2147483647::pg_catalog.int4' END
                    WHEN 'anycompatible' THEN CASE variant WHEN 1 THEN '0::pg_catalog.int4' ELSE '2147483647::pg_catalog.int4' END
                    WHEN 'anycompatiblenonarray' THEN CASE variant WHEN 1 THEN '0::pg_catalog.int4' ELSE '2147483647::pg_catalog.int4' END
                    WHEN 'anyrange' THEN CASE variant WHEN 1 THEN '''empty''::pg_catalog.int4range' ELSE '''(,)''::pg_catalog.int4range' END
                    WHEN 'anymultirange' THEN CASE variant WHEN 1 THEN '''{}''::pg_catalog.int4multirange' ELSE '''{[1,2),[3,4)}''::pg_catalog.int4multirange' END
                    WHEN 'anyenum' THEN CASE variant WHEN 1 THEN '''a''::core_boundary_fuzz.e' ELSE '''b''::core_boundary_fuzz.e' END
                    WHEN 'point' THEN CASE variant WHEN 1 THEN '''(0,0)''::pg_catalog.point' ELSE '''(1e300,1e300)''::pg_catalog.point' END
                    WHEN 'box' THEN CASE variant WHEN 1 THEN '''(0,0),(0,0)''::pg_catalog.box' ELSE '''(1e300,1e300),(-1e300,-1e300)''::pg_catalog.box' END
                    WHEN 'circle' THEN CASE variant WHEN 1 THEN '''<(0,0),0>''::pg_catalog.circle' ELSE '''<(1e300,1e300),1e300>''::pg_catalog.circle' END
                    WHEN 'lseg' THEN CASE variant WHEN 1 THEN '''[(0,0),(0,0)]''::pg_catalog.lseg' ELSE '''[(1e300,0),(-1e300,0)]''::pg_catalog.lseg' END
                    WHEN 'path' THEN CASE variant WHEN 1 THEN '''[(0,0),(1,1)]''::pg_catalog.path' ELSE '''[(1e300,0),(-1e300,0)]''::pg_catalog.path' END
                    WHEN 'line' THEN CASE variant WHEN 1 THEN '''{1,0,0}''::pg_catalog.line' ELSE '''{1e300,1e300,1e300}''::pg_catalog.line' END
                    WHEN 'polygon' THEN CASE variant WHEN 1 THEN '''((0,0),(1,0),(1,1))''::pg_catalog.polygon' ELSE '''((1e300,0),(0,1e300),(-1e300,0))''::pg_catalog.polygon' END
                    WHEN 'complex' THEN CASE variant WHEN 1 THEN '''0+0i''::pg_catalog.complex' ELSE '''1e300+1e300i''::pg_catalog.complex' END
                    WHEN 'tsvector' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.tsvector' ELSE '(''x '' || repeat(''x '',512))::pg_catalog.tsvector' END
                    WHEN 'tsquery' THEN CASE variant WHEN 1 THEN '''x''::pg_catalog.tsquery' ELSE '(''x & '' || repeat(''x & '',256) || ''x'')::pg_catalog.tsquery' END
                    WHEN 'jsonpath' THEN CASE variant WHEN 1 THEN '''$''::pg_catalog.jsonpath' ELSE '''$.a[*] ? (@ >= 0)''::pg_catalog.jsonpath' END
                    WHEN 'xml' THEN CASE variant WHEN 1 THEN '''<a/>''::pg_catalog.xml' ELSE '''<a></a>''::pg_catalog.xml' END
                    WHEN 'regconfig' THEN CASE variant WHEN 1 THEN '''simple''::pg_catalog.regconfig' ELSE '''english''::pg_catalog.regconfig' END
                    WHEN 'regdictionary' THEN CASE variant WHEN 1 THEN '''simple''::pg_catalog.regdictionary' ELSE '''english_stem''::pg_catalog.regdictionary' END
                    WHEN 'record' THEN CASE variant WHEN 1 THEN 'ROW(NULL::int4, NULL::text)::record' ELSE 'ROW(2147483647, repeat(''x'',32768))::record' END
                    WHEN 'refcursor' THEN CASE variant WHEN 1 THEN '''''::pg_catalog.refcursor' ELSE '''edge_cursor''::pg_catalog.refcursor' END
                    WHEN 'aclitem' THEN CASE variant WHEN 1 THEN '''binfuzz=r/binfuzz''::pg_catalog.aclitem' ELSE '''binfuzz=rw/binfuzz''::pg_catalog.aclitem' END
                    WHEN 'pg_snapshot' THEN CASE variant WHEN 1 THEN '''0:1:''::pg_catalog.pg_snapshot' ELSE '''0:3:1,2''::pg_catalog.pg_snapshot' END
                    WHEN 'txid_snapshot' THEN CASE variant WHEN 1 THEN '''0:1:''::pg_catalog.txid_snapshot' ELSE '''0:3:1,2''::pg_catalog.txid_snapshot' END
                    WHEN '_float8' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.float8[]' ELSE 'ARRAY[''NaN''::float8]::pg_catalog.float8[]' END
                    WHEN '_text' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.text[]' ELSE 'ARRAY[repeat(''x'',32768)]::pg_catalog.text[]' END
                    WHEN '_int4' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.int4[]' ELSE 'ARRAY[-2147483648,2147483647]::pg_catalog.int4[]' END
                    WHEN '_int8' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.int8[]' ELSE 'ARRAY[-9223372036854775808,9223372036854775807]::pg_catalog.int8[]' END
                    WHEN '_int2' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.int2[]' ELSE 'ARRAY[-32768,32767]::pg_catalog.int2[]' END
                    WHEN '_bool' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.bool[]' ELSE 'ARRAY[NULL::bool,true]::pg_catalog.bool[]' END
                    WHEN '_oid' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.oid[]' ELSE 'ARRAY[0,4294967295]::pg_catalog.oid[]' END
                    WHEN '_numeric' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog.numeric[]' ELSE 'ARRAY[''-1e1000''::numeric,''1e1000''::numeric]::pg_catalog.numeric[]' END
                    WHEN '_uuid' THEN CASE variant WHEN 1 THEN 'ARRAY[''00000000-0000-0000-0000-000000000000''::uuid]::uuid[]' ELSE 'ARRAY[''ffffffff-ffff-ffff-ffff-ffffffffffff''::uuid]::uuid[]' END
                    WHEN '_char' THEN CASE variant WHEN 1 THEN 'ARRAY[]::pg_catalog."char"[]' ELSE 'ARRAY[''a''::pg_catalog."char"]::pg_catalog."char"[]' END
                    WHEN 'char' THEN CASE variant WHEN 1 THEN '''''::pg_catalog."char"' ELSE '''z''::pg_catalog."char"' END
                    ELSE NULL
                END;

                IF edge IS NULL THEN
                    CONTINUE;
                END IF;
                test_args := args;
                test_args[i] := edge;
                call_sql := format('SELECT * FROM pg_catalog.%I(%s) LIMIT 1', frow.proname,
                                   array_to_string(test_args, ','));
                attempted := attempted + 1;
                BEGIN
                    EXECUTE call_sql INTO result_record;
                EXCEPTION WHEN OTHERS THEN
                    caught_errors := caught_errors + 1;
                END;
            END LOOP;
        END LOOP;
    END LOOP;
    RAISE NOTICE 'set-returning calls attempted=%, caught errors=%, skipped functions=%',
                 attempted, caught_errors, skipped;
END
$$;
DROP SCHEMA core_boundary_fuzz CASCADE;
SELECT 42;
