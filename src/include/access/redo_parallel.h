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

#include "access/xlogdefs.h"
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

/* How a record may be handled by the dispatcher. */
typedef enum
{
	PAR_REJECT,					/* global/state rmgr: leader only, barrier */
	PAR_SERIAL,					/* leader applies; drain-all barrier first */
	PAR_BLOCK,					/* candidate for an async redo worker */
} ParallelRedoClass;

/* Set up / tear down the parallel-redo machinery around the main redo loop. */
extern void RedoParallelInit(int nworkers);
extern void RedoParallelShutdown(void);

/* True when at least one redo worker is running (else the leader is serial). */
extern bool RedoParallelActive(void);

/*
 * Classify a WAL record without running rm_redo().  Safe to call in any mode;
 * the leader uses it to choose between the parallel and serial apply paths.
 */
extern ParallelRedoClass RedoParallelClassify(XLogReaderState *record);

/*
 * Leader-side Post-apply step, run in strict WAL order once a record (and all
 * before it) is fully applied: publishes lastReplayedEndRecPtr, wakes
 * walsenders, checks recovery consistency.  The leader registers its
 * implementation via RedoParallelSetPostCallback(); the dispatcher calls it as
 * a completed contiguous prefix drains from the in-flight queue.
 */
typedef void (*RedoPostCallback) (XLogRecPtr read_ptr, XLogRecPtr end_ptr,
								  TimeLineID tli, bool switched_tli);
extern void RedoParallelSetPostCallback(RedoPostCallback cb);

/*
 * Hand a PAR_BLOCK record to a free, non-conflicting redo worker and return
 * (the worker applies rm_redo asynchronously).  The record's Post-apply step is
 * queued and runs later, in WAL order, during a drain.  If no worker is free or
 * the record's relfilenode is already in flight, drains in-flight records from
 * the head (preserving Post order) until a slot frees up -- this serializes
 * same-relation records while letting different relations run concurrently.
 * Caller must already have run the Pre-apply step for this record.
 */
extern void RedoParallelDispatchAsync(XLogReaderState *record,
									  TimeLineID tli, bool switched_tli);

/* Run Post-apply for every in-flight record now (wait for each).  A barrier. */
extern void RedoParallelDrainAll(void);

/*
 * Drain only until no in-flight record shares the given relfilenode, so the
 * leader can safely apply an inline record on that relation.  Lighter than a
 * full DrainAll(): unrelated relations stay in flight.
 */
extern void RedoParallelDrainForConflict(const RelFileLocator *rlocator);

/* Run Post-apply for any in-flight records already finished (non-blocking). */
extern void RedoParallelDrainPrefix(void);

/*
 * Background-worker entry point for a redo worker.  Exported so it can be
 * named in a BackgroundWorker.bgw_function_name.
 */
extern void redo_parallel_worker_main(Datum main_arg);

#endif							/* REDO_PARALLEL_H */
