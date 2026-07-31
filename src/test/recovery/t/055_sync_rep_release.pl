
# Copyright (c) 2025, PostgreSQL Global Development Group

# Test the synchronous-replication wait/release path (condition-variable based,
# see src/backend/replication/syncrep.c): that a committing backend is released
# when a sync standby acknowledges it; that a backend blocked because no sync
# standby is available is released when one takes over; that a blocked waiter is
# released promptly by pg_cancel_backend()/pg_terminate_backend() (and emits the
# expected warnings), with the already-committed transaction preserved; and that
# a blocked waiter is released when synchronous replication is disabled.  This
# complements 007_sync_rep.pl, which only checks pg_stat_replication sync_state
# transitions.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Primary node with streaming replication and sync commit enabled.
my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 1);
$primary->append_conf('postgresql.conf', "synchronous_commit = on\n");
$primary->start;
my $backup = 'primary_backup';
$primary->backup($backup);

# standby1: will be the initial sync standby.
my $standby1 = PostgreSQL::Test::Cluster->new('standby1');
$standby1->init_from_backup($primary, $backup, has_streaming => 1);
$standby1->start;
$primary->wait_for_catchup('standby1');

# standby2: prepared from the same backup but not started yet; used later for
# the takeover/release scenario.
my $standby2 = PostgreSQL::Test::Cluster->new('standby2');
$standby2->init_from_backup($primary, $backup, has_streaming => 1);

# Enable synchronous replication requiring one sync standby.
$primary->safe_psql('postgres',
	"ALTER SYSTEM SET synchronous_standby_names = '1(*)';");
$primary->reload;
$primary->poll_query_until(
	'postgres',
	"SELECT sync_state = 'sync' FROM pg_stat_replication "
	  . "WHERE application_name = 'standby1';")
  or die "standby1 did not become synchronous";

# ---------------------------------------------------------------------------
# Test 1: a sync-replicated commit returns (is released) and is replicated.
# ---------------------------------------------------------------------------
$primary->safe_psql('postgres',
	"CREATE TABLE sr_test (a int); INSERT INTO sr_test VALUES (1);");
$primary->wait_for_catchup('standby1');
is($standby1->safe_psql('postgres', "SELECT count(*) FROM sr_test;"),
	'1', 'sync-replicated commit reached the standby');
pass('commit was released by a sync standby ack');

# ---------------------------------------------------------------------------
# Test 2: many concurrent commits under sync rep all complete (no lost
# wakeups would surface as hung/failed transactions).
# ---------------------------------------------------------------------------
$primary->pgbench(
	'--no-vacuum --client=8 --jobs=4 --transactions=50',
	0,
	[qr/number of failed transactions: 0/],
	[],
	'concurrent sync-rep commits all released',
	{ 'sr_commit.pgb' => 'INSERT INTO sr_test VALUES (1);' });
is($standby1->safe_psql('postgres', "SELECT count(*) FROM sr_test;"),
	'401', 'all 400 concurrent commits plus the first row are present');

# ---------------------------------------------------------------------------
# Test 3: a backend blocked because the sync standby went away is released
# when a new standby takes over and acknowledges the WAL.  This exercises the
# CV broadcast on the ack path for a backend that was already waiting.
# ---------------------------------------------------------------------------
# Stop standby1 so the next commit has no sync standby to acknowledge it.
$standby1->stop;

# Launch a commit that must block in SyncRepWaitForLSN (no sync standby).
my $bg = $primary->background_psql('postgres', on_error_stop => 1);
$bg->query_until(
	qr/waiter_started/,
	q{
\echo waiter_started
INSERT INTO sr_test VALUES (999);
\echo waiter_done
});

# Confirm the backend is actually parked in the SyncRep wait.
$primary->wait_for_event('client backend', 'SyncRep');
pass('backend waits in SyncRep when no sync standby is available');

# Start standby2; it connects, catches up, becomes sync and acknowledges the
# waiter's WAL, which must release the blocked backend.
$standby2->start;
$primary->wait_for_catchup('standby2');
$bg->query_until(qr/waiter_done/, '');
pass('blocked backend released when a standby took over and acked');
$bg->quit;

# ---------------------------------------------------------------------------
# Test 4: pg_cancel_backend() must release a waiter blocked because no sync
# standby is connected.  This is the regression the explicit WaitLatch() loop
# guards against: ConditionVariableSleep() swallows the cancel while interrupts
# are held, so the waiter would hang indefinitely otherwise.
# ---------------------------------------------------------------------------
# No sync standby is connected now (standby2 was the last one): commits block.
$standby2->stop;

my $bg_cancel = $primary->background_psql('postgres', on_error_stop => 1);
$bg_cancel->query_until(
	qr/cancel_waiter_started/,
	q{
\echo cancel_waiter_started
INSERT INTO sr_test VALUES (777);
\echo cancel_waiter_done
});
$primary->wait_for_event('client backend', 'SyncRep');

my $cancel_pid = $primary->safe_psql('postgres',
	"SELECT pid FROM pg_stat_activity WHERE wait_event = 'SyncRep' LIMIT 1;");

# Remember the log position so the warning check only sees new lines.
my $log_offset = -s $primary->logfile;
$primary->safe_psql('postgres', "SELECT pg_cancel_backend($cancel_pid);");

# The cancel releases the wait (the INSERT was already committed locally, so
# it returns) and the marker appears promptly.
ok($bg_cancel->query_until(qr/cancel_waiter_done/, ''),
	'pg_cancel_backend releases a SyncRep waiter promptly');
ok( $primary->log_contains(
		qr/canceling wait for synchronous replication due to user request/,
		$log_offset),
	'pg_cancel_backend emitted the expected sync-rep cancel warning');
$bg_cancel->quit;

# ---------------------------------------------------------------------------
# Test 5: pg_terminate_backend() must release a waiter and tear it down
# promptly (the ProcDiePending path), with the already-committed transaction
# preserved locally.
# ---------------------------------------------------------------------------
my $bg_term = $primary->background_psql('postgres', on_error_stop => 1);
$bg_term->query_until(
	qr/term_waiter_started/,
	q{
\echo term_waiter_started
INSERT INTO sr_test VALUES (888);
\echo term_waiter_done
});
$primary->wait_for_event('client backend', 'SyncRep');

my $term_pid = $primary->safe_psql('postgres',
	"SELECT pid FROM pg_stat_activity WHERE wait_event = 'SyncRep' LIMIT 1;");

$log_offset = -s $primary->logfile;
$primary->safe_psql('postgres', "SELECT pg_terminate_backend($term_pid);");

# Terminate sets ProcDiePending; the wait is released and the backend exits.
$primary->poll_query_until(
	'postgres',
	"SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $term_pid);")
  or die "terminated SyncRep waiter did not exit";
ok( $primary->log_contains(
		qr/canceling the wait for synchronous replication and terminating connection due to administrator command/,
		$log_offset),
	'pg_terminate_backend emitted the expected sync-rep terminate warning');
pass('pg_terminate_backend releases and tears down a SyncRep waiter');

# The transaction was already committed locally before the wait, so it must be
# visible to a fresh session despite the terminate.
is($primary->safe_psql('postgres',
	"SELECT count(*) FROM sr_test WHERE a = 888;"),
	'1', 'terminated waiter had already committed locally');

# ---------------------------------------------------------------------------
# Test 6: a waiter blocked while no sync standby is connected is released when
# synchronous replication is disabled outright.  The checkpointer clears
# SYNC_STANDBY_DEFINED and broadcasts the per-mode condition variables, and the
# waiter notices the cleared status on its next recheck.  Covers the
# disable-during-wait release path.
# ---------------------------------------------------------------------------
my $bg_disable = $primary->background_psql('postgres', on_error_stop => 1);
$bg_disable->query_until(
	qr/disable_waiter_started/,
	q{
\echo disable_waiter_started
INSERT INTO sr_test VALUES (666);
\echo disable_waiter_done
});
$primary->wait_for_event('client backend', 'SyncRep');

# Disable sync rep; the checkpointer flips the status and broadcasts the CV,
# which must release the blocked waiter.
$primary->safe_psql('postgres',
	"ALTER SYSTEM SET synchronous_standby_names = '';");
$primary->reload;

ok($bg_disable->query_until(qr/disable_waiter_done/, ''),
	'blocked waiter released when synchronous replication is disabled');
$bg_disable->quit;

done_testing();
