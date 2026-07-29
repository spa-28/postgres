/*-------------------------------------------------------------------------
 *
 * redo_parallel.c
 *	  Parallel WAL redo dispatcher (prototype).
 *
 * Single-threaded WAL replay is the main replication/recovery bottleneck: the
 * startup process applies WAL records serially, capped at one core.  This
 * module lets the startup process dispatch certain records to redo worker
 * processes (later phases).  It is built incrementally and is a no-op when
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

#include "access/heapam_xlog.h"
#include "access/redo_parallel.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"

/*
 * Initialized to the GUC boot value (0).  The GUC machinery keeps this in sync
 * with recovery_parallel_workers.
 */
int			recovery_parallel_workers = 0;

/* How a record may be handled by the parallel-redo dispatcher. */
typedef enum
{
	PAR_REJECT,					/* must run in the leader, with a barrier */
	PAR_SERIAL,					/* leader applies; no extra barrier needed */
	PAR_BLOCK,					/* candidate for a redo worker */
} ParallelRedoClass;

/*
 * Classify a WAL record for parallel redo, without running rm_redo().  We look
 * only at the decoded record's header and block references, both available
 * before apply.
 *
 * PAR_REJECT: global/state rmgrs (must run serially and act as a barrier),
 * any full-page-image record (must precede its incremental updates), any
 * multi-block record (touches >1 block), or any record with no block
 * references to classify by.
 *
 * PAR_BLOCK: a small allowlist of single-block HEAP records with no FPI
 * (INSERT/DELETE/HOT_UPDATE).  These are the only records a worker may apply
 * in the first parallel phase.
 *
 * PAR_SERIAL: block-referencing records not yet allowlisted (HEAP2, indexes,
 * sequences, ...).  The leader applies them, but they don't force a barrier
 * beyond what the block-busy table (later phase) already enforces.
 */
static ParallelRedoClass
ParallelRedoClassify(XLogReaderState *record)
{
	RmgrId		rmid = XLogRecGetRmid(record);
	uint8		info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;
	int			block_id;

	/* Global/state rmgrs must run serially in the leader. */
	if (rmid == RM_XLOG_ID || rmid == RM_XACT_ID || rmid == RM_SMGR_ID ||
		rmid == RM_STANDBY_ID || rmid == RM_RELMAP_ID || rmid == RM_DBASE_ID ||
		rmid == RM_TBLSPC_ID || rmid == RM_CLOG_ID || rmid == RM_MULTIXACT_ID ||
		rmid == RM_COMMIT_TS_ID || rmid == RM_REPLORIGIN_ID ||
		rmid == RM_LOGICALMSG_ID)
		return PAR_REJECT;

	/* Records with no block references cannot be classified by block. */
	if (!XLogRecHasAnyBlockRefs(record))
		return PAR_REJECT;

	/* Full-page-image records must precede their incremental updates. */
	for (block_id = 0; block_id <= XLogRecMaxBlockId(record); block_id++)
	{
		if (XLogRecHasBlockImage(record, block_id))
			return PAR_REJECT;
	}

	/* Multi-block records stay serial in this phase. */
	if (XLogRecMaxBlockId(record) > 0)
		return PAR_REJECT;

	/* Allowlist: single-block HEAP INSERT/DELETE/HOT_UPDATE (no FPI). */
	if (rmid == RM_HEAP_ID &&
		(info == XLOG_HEAP_INSERT ||
		 info == XLOG_HEAP_DELETE ||
		 info == XLOG_HEAP_HOT_UPDATE))
		return PAR_BLOCK;

	/* Everything else stays serial for now. */
	return PAR_SERIAL;
}

/*
 * Try to dispatch a record to a redo worker.  Until workers are wired up
 * (later phase), every record is applied by the leader, so this always returns
 * false.  Classification is performed already so the dispatch policy is
 * exercised by tests even before workers exist.
 */
bool
RedoParallelDispatch(XLogReaderState *record)
{
	if (recovery_parallel_workers <= 0)
		return false;			/* serial path: leader applies everything */

	(void) ParallelRedoClassify(record);	/* TODO: dispatch PAR_BLOCK records */

	return false;				/* leader applies */
}

/*
 * C1/C3 stubs: no shared state or workers yet.  The block-busy table,
 * dispatch queue and worker pool are added in later phases; until then these
 * are no-ops and the main redo loop applies records serially via ApplyWalRecord().
 */
void
RedoParallelInit(int nworkers)
{
	(void) nworkers;
}

void
RedoParallelShutdown(void)
{
}
