# Copyright (c) 2026, Apache Software Foundation

# A publisher can send a tuple with fewer columns than its preceding RELATION
# message.  Make sure the apply worker rejects that protocol violation instead
# of indexing past LogicalRepTupleData arrays.
use strict;
use warnings;
use IO::Socket::INET;
use POSIX qw(_exit);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

sub read_exact
{
	my ($sock, $wanted) = @_;
	my $data = '';

	while (length($data) < $wanted)
	{
		my $nread = sysread($sock, my $chunk, $wanted - length($data));
		return undef if !defined($nread) || $nread == 0;
		$data .= $chunk;
	}

	return $data;
}

sub write_all
{
	my ($sock, $data) = @_;

	while (length($data) > 0)
	{
		my $nwrote = syswrite($sock, $data);
		return 0 if !defined($nwrote) || $nwrote == 0;
		substr($data, 0, $nwrote, '');
	}

	return 1;
}

# Handle one frontend connection.  The proxy only changes pgoutput INSERT
# tuples in CopyData/XLogData messages, reducing the tuple column count from
# 129 to 16.  All other PostgreSQL protocol traffic is forwarded unchanged.
sub proxy_connection
{
	my ($client, $publisher_port) = @_;
	my $upstream = IO::Socket::INET->new(
		PeerAddr => '127.0.0.1',
		PeerPort => $publisher_port,
		Proto => 'tcp',
		Timeout => 10);
	return unless $upstream;

	binmode($client);
	binmode($upstream);

	# Forward the initial untyped StartupMessage (sslmode=disable is used by
	# the subscription, so no SSLRequest is expected).
	my $startup_len = read_exact($client, 4);
	return unless defined($startup_len);
	my $startup_size = unpack('N', $startup_len);
	return if $startup_size < 8;
	my $startup_body = read_exact($client, $startup_size - 4);
	return unless defined($startup_body);
	return unless write_all($upstream, $startup_len . $startup_body);

	# One child copies frontend messages upstream without interpreting them.
	my $forward_pid = fork();
	return unless defined($forward_pid);
	if ($forward_pid == 0)
	{
		while (1)
		{
			my $nread = sysread($client, my $buf, 8192);
			last if !defined($nread) || $nread == 0;
			last unless write_all($upstream, $buf);
		}
		close($client);
		close($upstream);
		_exit(0);
	}

	# The parent reads backend messages so it can mutate CopyData only.
	while (1)
	{
		my $type = read_exact($upstream, 1);
		last unless defined($type);
		my $length = read_exact($upstream, 4);
		last unless defined($length);
		my $message_size = unpack('N', $length);
		last if $message_size < 4;
		my $body = read_exact($upstream, $message_size - 4);
		last unless defined($body);

		if ($type eq 'd' && length($body) >= 33 && substr($body, 0, 1) eq 'w')
		{
			# XLogData has a 24-byte header after 'w'.  pgoutput INSERT is
			# 'I' + relation OID + 'N' + uint16 ncols.
			my $plugin_offset = 25;
			if (substr($body, $plugin_offset, 1) eq 'I')
			{
				my $count_offset = $plugin_offset + 6;
				my $ncols = unpack('n', substr($body, $count_offset, 2));
				if ($ncols > 16)
				{
					substr($body, $count_offset, 2, pack('n', 16));
				}
			}
		}

		last unless write_all($client, $type . $length . $body);
	}

	kill 'TERM', $forward_pid;
	waitpid($forward_pid, 0);
	close($client);
	close($upstream);
}

# Start a loopback-only replication protocol proxy and return its port/PID.
sub start_proxy
{
	my ($publisher_port) = @_;
	my $listener = IO::Socket::INET->new(
		LocalAddr => '127.0.0.1',
		LocalPort => 0,
		Listen => 16,
		ReuseAddr => 1,
		Proto => 'tcp') or die "could not start test proxy: $!";
	my $proxy_port = $listener->sockport;
	my $proxy_pid = fork();
	die "could not fork test proxy: $!" unless defined($proxy_pid);
	if ($proxy_pid == 0)
	{
		$SIG{CHLD} = 'IGNORE';
		while (my $client = $listener->accept())
		{
			my $handler_pid = fork();
			last unless defined($handler_pid);
			if ($handler_pid == 0)
			{
				close($listener);
				proxy_connection($client, $publisher_port);
				_exit(0);
			}
			close($client);
		}
		_exit(0);
	}
	close($listener);
	return ($proxy_port, $proxy_pid);
}

my $proxy_pid;
END
{
	if ($proxy_pid)
	{
		kill 'TERM', $proxy_pid;
		waitpid($proxy_pid, 0);
	}
}

my $node_publisher = PostgreSQL::Test::Cluster->new('publisher');
$node_publisher->init(allows_streaming => 'logical');
$node_publisher->append_conf('postgresql.conf', "listen_addresses = '127.0.0.1'");
$node_publisher->start;

my $node_subscriber = PostgreSQL::Test::Cluster->new('subscriber');
$node_subscriber->init;
$node_subscriber->start;

my @publisher_columns = map {
	'c' . $_ . ($_ < 16 ? ' text' : ' integer')
} (0 .. 128);
my @subscriber_columns = ('c128 integer', map {
	'c' . $_ . ($_ < 16 ? ' text' : ' integer')
} (0 .. 127));

$node_publisher->safe_psql('postgres',
	'CREATE TABLE public.malformed_tuple (' . join(', ', @publisher_columns) . ')');
$node_publisher->safe_psql('postgres',
	'CREATE PUBLICATION malformed_tuple_pub FOR TABLE public.malformed_tuple');
$node_subscriber->safe_psql('postgres',
	'CREATE TABLE public.malformed_tuple (' . join(', ', @subscriber_columns) . ')');

my $proxy_port;
($proxy_port, $proxy_pid) = start_proxy($node_publisher->port);
my $publisher_connstr =
  "host=127.0.0.1 port=$proxy_port dbname=postgres " .
  "sslmode=disable gssencmode=disable";
$node_subscriber->safe_psql('postgres',
	"CREATE SUBSCRIPTION malformed_tuple_sub CONNECTION '$publisher_connstr' " .
	"PUBLICATION malformed_tuple_pub WITH (copy_data = false, disable_on_error = true)"
);

my @insert_columns = map { 'c' . $_ } (0 .. 15);
my @insert_values = map { "repeat('t', 200)" } (0 .. 15);
$node_publisher->safe_psql('postgres',
	'INSERT INTO public.malformed_tuple (' . join(', ', @insert_columns) .
	') VALUES (' . join(', ', @insert_values) . ')');

ok($node_subscriber->poll_query_until('postgres',
	"SELECT subenabled = false FROM pg_subscription " .
	"WHERE subname = 'malformed_tuple_sub'"),
	'malformed tuple disables subscription with a protocol error');

is($node_subscriber->safe_psql('postgres', 'SELECT count(*) FROM public.malformed_tuple'),
	'0', 'subscriber remains available and does not apply the malformed tuple');

$node_subscriber->stop;
$node_publisher->stop;
kill 'TERM', $proxy_pid;
waitpid($proxy_pid, 0);
$proxy_pid = undef;

done_testing();
