# -------------------------------------------------------------------------
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# -------------------------------------------------------------------------
#
# Check that malformed directory-table metadata fails with a SQL error rather
# than crashing the backend in directory_table() or COPY TO.
#
# -------------------------------------------------------------------------

use strict;
use warnings;
use PostgresNode;
use TestLib;
use Test::More;
use File::Temp qw(tempfile);

my $node = get_new_node('primary');
$node->init;
$node->start;

$node->safe_psql('postgres', q{
    CREATE ROLE directory_owner LOGIN;
    CREATE SCHEMA directory_owner_schema AUTHORIZATION directory_owner;
});

my ($ret, $stdout, $stderr);

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	'CREATE DIRECTORY TABLE directory_owner_schema.null_path');
is($ret, 0, 'ordinary owner creates a directory table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"COPY BINARY directory_owner_schema.null_path FROM STDIN 'path_probe';\n\\.\n");
is($ret, 0, 'ordinary owner copies a file into the directory table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres', q{
    CREATE FUNCTION directory_owner_schema.nullify_path() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN NEW.relative_path := NULL; RETURN NEW; END $$;
    CREATE TRIGGER nullify_path BEFORE UPDATE OF tag
    ON directory_owner_schema.null_path FOR EACH ROW
    EXECUTE FUNCTION directory_owner_schema.nullify_path();
    UPDATE directory_owner_schema.null_path SET tag = 'owner-value'
    WHERE relative_path = 'path_probe';
});
is($ret, 0, 'tag-only update stores a NULL path through the owner trigger');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	'SELECT relative_path IS NULL FROM directory_owner_schema.null_path');
is($ret, 0, 'owner can inspect the malformed metadata row');
is($stdout, 't', 'the tag-only update stored a NULL relative_path');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	'SELECT rolsuper FROM pg_roles WHERE rolname = current_user');
is($stdout, 'f', 'reproducer runs as a non-superuser');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"SELECT has_function_privilege(current_user, 'pg_catalog.directory_table(regclass)', 'EXECUTE')");
is($stdout, 't', 'ordinary owner has EXECUTE on directory_table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"SELECT * FROM directory_table('directory_owner_schema.null_path')");
is($ret, 3, 'directory_table rejects a NULL relative_path without crashing');
like($stderr, qr/directory table row has NULL value for column "relative_path"/,
	'directory_table reports the malformed path');
is($node->safe_psql('postgres', 'SELECT 42'), '42',
	'backend remains available after the directory_table error');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	'CREATE DIRECTORY TABLE directory_owner_schema.null_md5');
is($ret, 0, 'ordinary owner creates a second directory table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"COPY BINARY directory_owner_schema.null_md5 FROM STDIN 'copy_probe';\n\\.\n");
is($ret, 0, 'ordinary owner copies a second file into the directory table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres', q{
    CREATE FUNCTION directory_owner_schema.nullify_md5() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN NEW.md5 := NULL; RETURN NEW; END $$;
    CREATE TRIGGER nullify_md5 BEFORE UPDATE OF tag
    ON directory_owner_schema.null_md5 FOR EACH ROW
    EXECUTE FUNCTION directory_owner_schema.nullify_md5();
    UPDATE directory_owner_schema.null_md5 SET tag = 'owner-value'
    WHERE relative_path = 'copy_probe';
});
is($ret, 0, 'tag-only update stores a NULL md5 through the owner trigger');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"COPY BINARY DIRECTORY TABLE directory_owner_schema.null_md5 'copy_probe' TO STDOUT");
is($ret, 3, 'directory-table COPY TO rejects a NULL md5 without crashing');
like($stderr, qr/directory table row has NULL value for column "md5"/,
	'COPY TO reports the malformed md5');
is($node->safe_psql('postgres', 'SELECT 42'), '42',
	'backend remains available after the COPY TO error');

# A persistent error-log frame has an outer length and an inner HeapTuple
# length.  Keep the outer frame small while claiming a much larger inner
# tuple, which used to make minimal_tuple_from_heap_tuple() read past the
# allocation when the SRF result was put into a tuplestore.
my $db_oid = $node->safe_psql('postgres',
	"SELECT oid FROM pg_database WHERE datname = 'postgres'");
my $nsp_oid = $node->safe_psql('postgres',
	"SELECT oid FROM pg_namespace WHERE nspname = 'directory_owner_schema'");
my $error_log_dir = $node->data_dir . '/errlogpersistent';
mkdir($error_log_dir) unless -d $error_log_dir;
my ($frame_fh, $frame_path) = tempfile('sreh-inner-length-XXXXXX',
	DIR => $node->data_dir, UNLINK => 1);
binmode($frame_fh);
print {$frame_fh} pack('H*',
	'20000000be4eff560008af2fffffffffc90800000000000000000100000018000000000000000000');
close($frame_fh) or die "could not close crafted error-log frame: $!";

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres', "CREATE TABLE directory_owner_schema.sreh_target (a int);
CREATE DIRECTORY TABLE directory_owner_schema.sreh_writer
    WITH LOCATION '../errlogpersistent/${db_oid}_${nsp_oid}_';");
is($ret, 0, 'ordinary owner creates an error-log target and directory table');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"\\copy BINARY directory_owner_schema.sreh_writer FROM '$frame_path' 'sreh_target'");
is($ret, 0, 'ordinary owner writes the malformed persistent error-log frame');

($ret, $stdout, $stderr) = $node->role_psql(
	'directory_owner', 'postgres',
	"SELECT count(*) FROM pg_catalog.gp_read_persistent_error_log('directory_owner_schema.sreh_target')");
is($ret, 0, 'persistent error-log reader rejects the mismatched inner tuple length');
is($stdout, '0', 'malformed persistent error-log frame yields no rows');

is($node->safe_psql('postgres', 'SELECT 42'), '42',
	'backend remains available after the malformed persistent error-log frame');

done_testing();
