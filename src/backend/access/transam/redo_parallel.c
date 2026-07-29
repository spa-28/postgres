/*-------------------------------------------------------------------------
 *
 * redo_parallel.c
 *	  Parallel WAL redo dispatcher (prototype).
 *
 * Single-threaded WAL replay is the main replication/recovery bottleneck: the
 * startup process applies WAL records serially, capped at one core.  This
 * module will let the startup process dispatch certain records to redo worker
 * processes.  It is built incrementally and is a no-op when
 * recovery_parallel_workers == 0 (the default), so the recovery path is
 * identical to today until explicitly enabled.  See
 * src/backend/access/transam/parallel_wal_apply_redesign.md for the design.
 *
 * Portions Copyright (c) 2025, PostgreSQL Global Development Group
 *
 * src/backend/access/transam/redo_parallel.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/redo_parallel.h"

/*
 * Initialized to the GUC boot value (0).  The GUC machinery keeps this in sync
 * with recovery_parallel_workers; see the boot_val/C-var consistency assertion
 * in InitializeGUCOptions().
 */
int			recovery_parallel_workers = 0;

/*
 * C1 stubs: no workers yet.  The dispatcher, the per-block "busy" table and
 * the worker pool are added in later phases; until then Init/Shutdown are
 * no-ops and the main redo loop applies records serially via ApplyWalRecord().
 */
void
RedoParallelInit(int nworkers)
{
	/* TODO (later phases): spin up nworkers redo workers and shared state. */
	(void) nworkers;
}

void
RedoParallelShutdown(void)
{
	/* TODO (later phases): drain and tear down workers and shared state. */
}
