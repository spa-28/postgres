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

#include "access/xlogreader.h"
#include "storage/dsm.h"
#include "storage/shm_mq.h"

/*
 * recovery_parallel_workers: number of parallel WAL redo workers the startup
 * process may use during recovery (0 = disabled, i.e. the current
 * single-threaded redo).  PGC_POSTMASTER.  See redo_parallel.c and the design
 * doc src/backend/access/transam/parallel_wal_apply_redesign.md.
 */
extern PGDLLIMPORT int recovery_parallel_workers;

/* Set up / tear down the parallel-redo machinery around the main redo loop. */
extern void RedoParallelInit(int nworkers);
extern void RedoParallelShutdown(void);

/*
 * Try to hand the given record to a parallel redo worker.  Returns true if a
 * worker will apply it (so the leader must skip its own ApplyWalRecord() for
 * this record), false if the leader must apply it itself.  Until record
 * dispatch is wired up (later phase), always returns false and the leader
 * applies everything serially; the workers stay idle.
 */
extern bool RedoParallelDispatch(XLogReaderState *record);

/*
 * Background-worker entry point for a redo worker.  Exported so it can be
 * named in a BackgroundWorker.bgw_function_name.
 */
extern void redo_parallel_worker_main(Datum main_arg);

#endif							/* REDO_PARALLEL_H */
