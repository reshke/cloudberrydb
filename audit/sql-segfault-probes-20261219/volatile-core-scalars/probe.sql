DROP ROLE IF EXISTS volatile_probe;
CREATE ROLE volatile_probe;
SET ROLE volatile_probe;
SET client_min_messages = notice;
DO $$
DECLARE
    q text;
    cases text[] := ARRAY[
        'SELECT pg_catalog.clock_timestamp()',
        'SELECT pg_catalog.current_query()',
        'SELECT pg_catalog.gen_random_uuid()',
        'SELECT pg_catalog.gp_distributed_xid()',
        'SELECT pg_catalog.gp_execution_dbid()',
        'SELECT pg_catalog.gp_execution_segment()',
        'SELECT pg_catalog.gp_foreign_server_id(0::oid)',
        'SELECT pg_catalog.get_ao_compression_ratio(''pg_catalog.pg_class''::regclass)',
        'SELECT pg_catalog.gp_ao_segment_file_count(''pg_catalog.pg_class''::regclass)',
        'SELECT pg_catalog.pg_notification_queue_usage()',
        'SELECT pg_catalog.pg_stat_clear_snapshot()',
        'SELECT pg_catalog.pg_stat_force_next_flush()',
        'SELECT pg_catalog.pg_stat_get_xact_blocks_fetched(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_blocks_hit(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_function_calls(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_function_self_time(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_function_total_time(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_numscans(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_deleted(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_fetched(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_hot_updated(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_inserted(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_newpage_updated(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_returned(0::oid)',
        'SELECT pg_catalog.pg_stat_get_xact_tuples_updated(0::oid)',
        'SELECT pg_catalog.pg_stat_have_stats('''', 0::oid, 0::oid)',
        'SELECT pg_catalog.pg_tablespace_size(1663::oid)',
        'SELECT pg_catalog.pg_tablespace_size(''pg_default''::name)',
        'SELECT pg_catalog.pg_relation_size(''pg_catalog.pg_class''::regclass, ''main'')',
        'SELECT pg_catalog.pg_table_size(''pg_catalog.pg_class''::regclass)',
        'SELECT pg_catalog.pg_total_relation_size(''pg_catalog.pg_class''::regclass)',
        'SELECT pg_catalog.pg_try_advisory_lock(2147483647, -2147483648)',
        'SELECT pg_catalog.pg_try_advisory_lock_shared(''-9223372036854775808''::int8)',
        'SELECT pg_catalog.pg_try_advisory_xact_lock(9223372036854775807::int8)',
        'SELECT pg_catalog.pg_advisory_unlock_all()',
        'SELECT pg_catalog.pg_safe_snapshot_blocking_pids(0)',
        'SELECT pg_catalog.pg_xact_commit_timestamp(''0''::xid)',
        'SELECT pg_catalog.pg_xact_commit_timestamp_origin(''0''::xid)',
        'SELECT pg_catalog.pg_xact_status(''0''::xid8)',
        'SELECT pg_catalog.random()',
        'SELECT pg_catalog.random_normal(0::float8, 1::float8)',
        'SELECT pg_catalog.random_normal(0::float8, 0::float8)',
        'SELECT pg_catalog.setseed(0::float8)',
        'SELECT pg_catalog.timeofday()',
        'SELECT pg_catalog.txid_status(''-9223372036854775808''::int8)',
        'SELECT pg_catalog.txid_status(9223372036854775807::int8)',
        'SELECT pg_catalog.array_shuffle(ARRAY[NULL::int, 1, 2, 3])',
        'SELECT pg_catalog.array_sample(ARRAY[NULL::int, 1, 2, 3], 3)',
        'SELECT pg_catalog.array_sample(ARRAY[1,2,3], 0)'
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
    RAISE NOTICE 'completed % volatile scalar probes; % returned catchable errors', n, errors;
END
$$;
RESET ROLE;
SELECT 42;
