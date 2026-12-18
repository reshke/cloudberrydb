DO $$
DECLARE
    frow record;
    a oid;
    t text;
    lit text;
    args text;
    call_sql text;
    supported boolean;
    attempted integer := 0;
    caught_errors integer := 0;
    unsupported integer := 0;
    result_record record;
BEGIN
    FOR frow IN
        SELECT p.oid, p.proname, p.pronargs, p.proargtypes
        FROM pg_proc p
        JOIN pg_language l ON l.oid = p.prolang
        WHERE p.pronamespace = 'pg_catalog'::regnamespace
          AND l.lanname IN ('internal', 'c')
          AND p.provolatile = 's'
          AND NOT p.proretset
          AND p.prokind = 'f'
          AND p.proname ~ '^[A-Za-z_][A-Za-z_0-9]*$'
          AND p.pronargs <= 4
        ORDER BY p.oid
    LOOP
        args := '';
        supported := true;
        FOR a IN SELECT unnest(frow.proargtypes::oid[]) LOOP
            SELECT typname INTO t FROM pg_type WHERE oid = a;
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
            IF args <> '' THEN args := args || ','; END IF;
            args := args || lit;
        END LOOP;
        IF NOT supported THEN
            unsupported := unsupported + 1;
            CONTINUE;
        END IF;
        call_sql := format('SELECT pg_catalog.%I(%s)', frow.proname, args);
        attempted := attempted + 1;
        BEGIN
            EXECUTE call_sql INTO result_record;
        EXCEPTION WHEN OTHERS THEN
            caught_errors := caught_errors + 1;
        END;
    END LOOP;
    RAISE NOTICE 'stable calls attempted=%, caught errors=%, skipped unsupported=%', attempted, caught_errors, unsupported;
END$$;
SELECT 42;
