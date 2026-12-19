DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'volatile_probe') THEN CREATE ROLE volatile_probe; END IF; END $$;
SET ROLE volatile_probe;
CREATE TEMP TABLE volatile_ts_probe(v tsvector);
INSERT INTO volatile_ts_probe VALUES ('alpha beta'::tsvector), ('alpha:2 beta:3'::tsvector), (NULL);
SET client_min_messages = notice;
DO $$
DECLARE
    q text;
    cases text[] := ARRAY[
        'SELECT * FROM pg_catalog.cbdb_relation_size(ARRAY[]::oid[])',
        'SELECT * FROM pg_catalog.cbdb_relation_size(ARRAY[1259,1249,0,999999]::oid[])',
        'SELECT * FROM pg_catalog.gp_current_snapshot() LIMIT 4',
        'SELECT * FROM pg_catalog.gp_distributed_log LIMIT 4',
        'SELECT * FROM pg_catalog.gp_distributed_xacts LIMIT 4',
        'SELECT * FROM pg_catalog.gp_transaction_log LIMIT 4',
        'SELECT * FROM pg_catalog.gp_pgdatabase LIMIT 4',
        'SELECT * FROM pg_catalog.gp_get_segment_configuration() LIMIT 4',
        'SELECT * FROM pg_catalog.gp_dist_wait_status() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_stat_get_io() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_stat_get_recovery_prefetch() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_lock_status() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_get_wal_resource_managers() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_prepared_xact() LIMIT 4',
        'SELECT * FROM pg_catalog.pg_exttable LIMIT 4',
        'SELECT * FROM pg_catalog.pg_partition_tree(''pg_catalog.pg_class''::regclass) LIMIT 4',
        'SELECT * FROM pg_catalog.pg_partition_ancestors(''pg_catalog.pg_class''::regclass) LIMIT 4',
        'SELECT * FROM pg_catalog.pg_stat_bgwriter_func() LIMIT 4',
        'SELECT * FROM pg_catalog.ts_stat(''SELECT v FROM volatile_ts_probe'') LIMIT 4',
        'SELECT * FROM pg_catalog.ts_stat(''SELECT v FROM volatile_ts_probe'', ''AB'') LIMIT 4',
        'SELECT * FROM pg_catalog.pg_get_multixact_members(''0''::xid) LIMIT 4',
        'SELECT 42'
    ];
    n int := 0;
    errors int := 0;
BEGIN
    FOREACH q IN ARRAY cases LOOP
        RAISE NOTICE 'TRY %', q;
        BEGIN
            EXECUTE q;
        EXCEPTION WHEN OTHERS THEN
            errors := errors + 1;
            RAISE NOTICE 'CAUGHT %: %', SQLSTATE, SQLERRM;
        END;
        n := n + 1;
    END LOOP;
    RAISE NOTICE 'completed % volatile set-returning probes; % returned catchable errors', n, errors;
END
$$;
RESET ROLE;
SELECT 42;
