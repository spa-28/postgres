/*-------------------------------------------------------------------------
 *
 * redo_parallel.h
 *	  Parallel WAL redo dispatcher (prototype).
 *
 * Portions Copyright (c) 2025, PostgreSQL Global Development Group
 *
 * src/include/access/redo_parallel.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef REDO_PARALLEL_H
#define REDO_PARALLEL_H

#include "postgres.h"

/*
 * recovery_parallel_workers: number of parallel WAL redo workers the startup
 * process may use during recovery (0 = disabled, i.e. the current
 * single-threaded redo).  PGC_POSTMASTER.  See redo_parallel.c and the design
 * doc src/backend/access/transam/parallel_wal_apply_redesign.md.
 */
extern PGDLLIMPORT int recovery_parallel_workers;

/*
 * Set up / tear down the parallel-redo machinery around the main redo loop.
 * At recovery_parallel_workers == 0 these are no-ops and recovery is identical
 * to today.
 */
extern void RedoParallelInit(int nworkers);
extern void RedoParallelShutdown(void);

#endif							/* REDO_PARALLEL_H */
