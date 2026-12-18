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
          AND p.provolatile = 'i'
          AND NOT p.proretset
          AND p.prokind = 'f'
          AND p.proname ~ '^[A-Za-z_][A-Za-z_0-9]*$'
          AND p.pronargs BETWEEN 1 AND 4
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
                    ELSE NULL
                END;

                IF edge IS NULL THEN
                    CONTINUE;
                END IF;
                test_args := args;
                test_args[i] := edge;
                call_sql := format('SELECT pg_catalog.%I(%s)', frow.proname,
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
    RAISE NOTICE 'boundary calls attempted=%, caught errors=%, skipped functions=%',
                 attempted, caught_errors, skipped;
END
$$;
SELECT 42;
