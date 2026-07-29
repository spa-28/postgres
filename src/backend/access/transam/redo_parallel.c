/*-------------------------------------------------------------------------
 *
 * redo_parallel.c
 *	  Parallel WAL redo dispatcher (prototype).
 *
 * Single-threaded WAL replay is the main replication/recovery bottleneck: the
 * startup process applies WAL records serially, capped at one core.  This
 * module lets the startup process dispatch certain records to redo worker
 * processes.  It is built incrementally and is a no-op when
 * recovery_parallel_workers == 0 (the default).  See
 * src/backend/access/transam/parallel_wal_apply_redesign.md for the design.
 *
 * Phase C4a: the startup process spawns N redo workers (dynamic background
 * workers, one DSM + shm_mq per worker, modeled on logical replication's
 * parallel apply).  No records are dispatched yet: RedoParallelDispatch()
 * always returns false and the leader applies every record, so behavior is
 * unchanged.  Workers sit idle on their queue until shutdown.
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
#include "access/xlogutils.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "storage/bufmgr.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/shm_mq.h"
#include "storage/shm_toc.h"
#include "utils/memutils.h"
#include "utils/resowner.h"

/* Magic + toc keys for the per-worker DSM segment. */
#define REDO_PARALLEL_SHM_MAGIC		0x52454431U /* "RED1" */
#define REDO_PARALLEL_KEY_MQ		0
#define REDO_PARALLEL_KEY_DONE		1
#define REDO_PARALLEL_QUEUE_SIZE	(16 * 1024)

int			recovery_parallel_workers = 0;

/* How a record may be handled by the dispatcher. */
typedef enum
{
	PAR_REJECT,					/* must run in the leader, with a barrier */
	PAR_SERIAL,					/* leader applies; no extra barrier needed */
	PAR_BLOCK,					/* candidate for a redo worker */
}			ParallelRedoClass;

/* Leader-side state for one redo worker. */
typedef struct RedoWorkerSlot
{
	dsm_segment *seg;
	shm_mq_handle *mq_handle;
	pg_atomic_uint32 *done;
	BackgroundWorkerHandle *handle;
}			RedoWorkerSlot;

static struct
{
	int			nworkers;
	RedoWorkerSlot *slots;		/* [nworkers], NULL entries are not running */
}			redo_parallel = {0, NULL};

/*
 * Classify a WAL record for parallel redo, without running rm_redo().  See
 * redo_parallel.h / the design doc for the policy.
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

	if (!XLogRecHasAnyBlockRefs(record))
		return PAR_REJECT;

	for (block_id = 0; block_id <= XLogRecMaxBlockId(record); block_id++)
	{
		if (XLogRecHasBlockImage(record, block_id))
			return PAR_REJECT;	/* full-page image must precede updates */
	}

	if (XLogRecMaxBlockId(record) > 0)
		return PAR_REJECT;		/* multi-block: serial in this phase */

	if (rmid == RM_HEAP_ID &&
		(info == XLOG_HEAP_INSERT ||
		 info == XLOG_HEAP_DELETE ||
		 info == XLOG_HEAP_HOT_UPDATE))
		return PAR_BLOCK;

	return PAR_SERIAL;
}

/*
 * Serialize the redo-relevant fields of a WAL record into a self-contained
 * message (header + main_data + per-block tags), so a worker could redo it
 * without the leader's XLogReaderState.  Block images and per-block "data" are
 * not included yet; they will be once workers actually run rm_redo.  In this
 * phase the message is round-tripped in the leader to validate the format.
 */
static void
SerializeWalRecord(XLogReaderState *record, StringInfo buf)
{
	RmgrId		rmid = XLogRecGetRmid(record);
	uint8		info = XLogRecGetInfo(record);
	TransactionId xid = XLogRecGetXid(record);
	Size		main_len = XLogRecGetDataLen(record);
	int			max_block_id = XLogRecMaxBlockId(record);
	int			block_id;

	appendBinaryStringInfo(buf, (char *) &rmid, sizeof(rmid));
	appendBinaryStringInfo(buf, (char *) &info, sizeof(info));
	appendBinaryStringInfo(buf, (char *) &xid, sizeof(xid));
	appendBinaryStringInfo(buf, (char *) &record->ReadRecPtr, sizeof(XLogRecPtr));
	appendBinaryStringInfo(buf, (char *) &record->EndRecPtr, sizeof(XLogRecPtr));
	appendBinaryStringInfo(buf, (char *) &main_len, sizeof(main_len));
	appendBinaryStringInfo(buf, (char *) &max_block_id, sizeof(max_block_id));

	appendBinaryStringInfo(buf, XLogRecGetData(record), main_len);

	for (block_id = 0; block_id <= max_block_id; block_id++)
	{
		RelFileLocator rlocator;
		ForkNumber	forknum;
		BlockNumber blkno;
		uint8		present;

		present = XLogRecHasBlockRef(record, block_id) ? 1 : 0;
		appendBinaryStringInfo(buf, (char *) &present, sizeof(present));
		if (present)
		{
			Size		data_len = 0;
			char	   *data;
			uint8		has_data;

			XLogRecGetBlockTag(record, block_id, &rlocator, &forknum, &blkno);
			appendBinaryStringInfo(buf, (char *) &rlocator, sizeof(rlocator));
			appendBinaryStringInfo(buf, (char *) &forknum, sizeof(forknum));
			appendBinaryStringInfo(buf, (char *) &blkno, sizeof(blkno));

			/*
			 * Per-block "data" payload (e.g. tuple bytes for HEAP records).
			 * Block images are not needed: the allowlist excludes FPI
			 * records.
			 */
			data = XLogRecGetBlockData(record, block_id, &data_len);
			has_data = (data != NULL) ? 1 : 0;
			appendBinaryStringInfo(buf, (char *) &has_data, sizeof(has_data));
			if (has_data)
			{
				appendBinaryStringInfo(buf, (char *) &data_len, sizeof(data_len));
				appendBinaryStringInfo(buf, data, data_len);
			}
		}
	}
}

#define REDO_COPY(dst, type) do { \
	Assert(end - p >= (ptrdiff_t) sizeof(type)); \
	memcpy(&(dst), p, sizeof(type)); \
	p += sizeof(type); \
} while (0)

/*
 * Deserialize a message produced by SerializeWalRecord and Assert that it
 * matches the original record.  Pure validation in this phase (no worker rm_redo).
 */
static void
DeserializeAndVerifyWalRecord(XLogReaderState *record, const char *msg, Size len)
{
	const char *p = msg;
	const char *end = msg + len;
	RmgrId		rmid;
	uint8		info;
	TransactionId xid;
	XLogRecPtr	read_ptr;
	XLogRecPtr	end_ptr;
	Size		main_len;
	int			max_block_id;
	int			block_id;

	REDO_COPY(rmid, RmgrId);
	REDO_COPY(info, uint8);
	REDO_COPY(xid, TransactionId);
	REDO_COPY(read_ptr, XLogRecPtr);
	REDO_COPY(end_ptr, XLogRecPtr);
	REDO_COPY(main_len, Size);
	REDO_COPY(max_block_id, int);

	Assert(rmid == XLogRecGetRmid(record));
	Assert(info == XLogRecGetInfo(record));
	Assert(xid == XLogRecGetXid(record));
	Assert(read_ptr == record->ReadRecPtr);
	Assert(end_ptr == record->EndRecPtr);
	Assert(main_len == XLogRecGetDataLen(record));

	Assert(end - p >= (ptrdiff_t) main_len);
	Assert(memcmp(p, XLogRecGetData(record), main_len) == 0);
	p += main_len;

	for (block_id = 0; block_id <= max_block_id; block_id++)
	{
		RelFileLocator rlocator;
		ForkNumber	forknum;
		BlockNumber blkno;
		RelFileLocator orig_rlocator;
		ForkNumber	orig_forknum;
		BlockNumber orig_blkno;
		uint8		present;

		REDO_COPY(present, uint8);
		if (present)
		{
			Size		orig_data_len = 0;
			char	   *orig_data;
			uint8		has_data;

			REDO_COPY(rlocator, RelFileLocator);
			REDO_COPY(forknum, ForkNumber);
			REDO_COPY(blkno, BlockNumber);
			Assert(XLogRecHasBlockRef(record, block_id));
			XLogRecGetBlockTag(record, block_id,
							   &orig_rlocator, &orig_forknum, &orig_blkno);
			Assert(memcmp(&rlocator, &orig_rlocator,
						  sizeof(RelFileLocator)) == 0);
			Assert(forknum == orig_forknum);
			Assert(blkno == orig_blkno);

			REDO_COPY(has_data, uint8);
			orig_data = XLogRecGetBlockData(record, block_id, &orig_data_len);
			if (has_data)
			{
				Size		data_len;

				REDO_COPY(data_len, Size);
				Assert(orig_data != NULL);
				Assert(data_len == orig_data_len);
				Assert(memcmp(p, orig_data, data_len) == 0);
				p += data_len;
			}
			else
				Assert(orig_data == NULL);
		}
		else
			Assert(!XLogRecHasBlockRef(record, block_id));
	}
	Assert(p == end);
}

/*
 * Rebuild a DecodedXLogRecord from a serialized message, exactly as a redo
 * worker must (it has no access to the leader's XLogReaderState), and Assert
 * that every field rm_redo consults matches the leader's actual decoded record.
 * This is the prerequisite for running rm_redo() in a worker; the worker still
 * needs buffer-manager setup before it can actually call it.  Caller frees the
 * result with ReconstructFreeDecodedRecord().
 */
static DecodedXLogRecord *
ReconstructDecodedRecord(XLogReaderState *record, const char *msg, Size len)
{
	const char *p = msg;
	const char *end = msg + len;
	DecodedXLogRecord *d;
	RmgrId		rmid;
	uint8		info;
	TransactionId xid;
	XLogRecPtr	read_ptr;
	XLogRecPtr	end_ptr;
	Size		main_len;
	int			max_block_id;
	int			block_id;
	Size		need;

	REDO_COPY(rmid, RmgrId);
	REDO_COPY(info, uint8);
	REDO_COPY(xid, TransactionId);
	REDO_COPY(read_ptr, XLogRecPtr);
	REDO_COPY(end_ptr, XLogRecPtr);
	REDO_COPY(main_len, Size);
	REDO_COPY(max_block_id, int);

	need = offsetof(DecodedXLogRecord, blocks) +
		sizeof(DecodedBkpBlock) * (max_block_id + 1);
	d = palloc0(need);
	d->size = need;
	d->oversized = true;
	d->lsn = read_ptr;
	d->next_lsn = end_ptr;
	/* Carry the full header from the leader if available (for verification),
	 * else zero (rm_redo doesn't use tot_len/prev/crc). */
	if (record)
		d->header = record->record->header;
	else
		memset(&d->header, 0, sizeof(d->header));
	d->header.xl_rmid = rmid;
	d->header.xl_info = info;
	d->header.xl_xid = xid;
	d->max_block_id = max_block_id;
	d->main_data_len = main_len;
	if (main_len > 0)
	{
		Assert(end - p >= (ptrdiff_t) main_len);
		d->main_data = palloc(main_len);
		memcpy(d->main_data, p, main_len);
		p += main_len;
	}

	for (block_id = 0; block_id <= max_block_id; block_id++)
	{
		DecodedBkpBlock *b = &d->blocks[block_id];
		uint8		present;

		REDO_COPY(present, uint8);
		b->in_use = present;
		b->prefetch_buffer = InvalidBuffer;
		b->has_image = false;
		b->apply_image = false;
		b->bkp_image = NULL;
		if (present)
		{
			uint8		has_data;

			REDO_COPY(b->rlocator, RelFileLocator);
			REDO_COPY(b->forknum, ForkNumber);
			REDO_COPY(b->blkno, BlockNumber);
			REDO_COPY(has_data, uint8);
			b->has_data = has_data;
			if (has_data)
			{
				Size		data_len;

				REDO_COPY(data_len, Size);
				Assert(data_len <= PG_UINT16_MAX);
				b->data_len = (uint16) data_len;
				b->data_bufsz = (uint16) data_len;
				Assert(end - p >= (ptrdiff_t) data_len);
				b->data = palloc(data_len);
				memcpy(b->data, p, data_len);
				p += data_len;
			}
			else
			{
				b->data_len = 0;
				b->data_bufsz = 0;
				b->data = NULL;
			}
		}
	}
	Assert(p == end);

	/* Verify the reconstruction against the leader's record (leader only). */
	if (record)
	{
		Assert(d->header.xl_rmid == XLogRecGetRmid(record));
		Assert(d->header.xl_info == XLogRecGetInfo(record));
		Assert(d->header.xl_xid == XLogRecGetXid(record));
		Assert(d->lsn == record->ReadRecPtr);
		Assert(d->next_lsn == record->EndRecPtr);
		Assert(d->main_data_len == XLogRecGetDataLen(record));
		if (d->main_data_len > 0)
			Assert(memcmp(d->main_data, XLogRecGetData(record),
						  d->main_data_len) == 0);
		Assert(d->max_block_id == XLogRecMaxBlockId(record));
		for (block_id = 0; block_id <= d->max_block_id; block_id++)
		{
			DecodedBkpBlock *b = &d->blocks[block_id];

			Assert(b->in_use == XLogRecHasBlockRef(record, block_id));
			if (b->in_use)
			{
				RelFileLocator rlocator;
				ForkNumber	forknum;
				BlockNumber	blkno;
				Size		orig_data_len = 0;
				char	   *orig_data;

				XLogRecGetBlockTag(record, block_id, &rlocator, &forknum, &blkno);
				Assert(memcmp(&b->rlocator, &rlocator,
							  sizeof(RelFileLocator)) == 0);
				Assert(b->forknum == forknum);
				Assert(b->blkno == blkno);
				orig_data = XLogRecGetBlockData(record, block_id, &orig_data_len);
				Assert(b->has_data == (orig_data != NULL));
				if (b->has_data)
				{
					Assert(b->data_len == orig_data_len);
					Assert(memcmp(b->data, orig_data, b->data_len) == 0);
				}
				Assert(!b->has_image);
				Assert(!XLogRecHasBlockImage(record, block_id));
			}
		}
	}

	return d;
}

static void
ReconstructFreeDecodedRecord(DecodedXLogRecord *d)
{
	int			block_id;

	if (d->main_data)
		pfree(d->main_data);
	for (block_id = 0; block_id <= d->max_block_id; block_id++)
	{
		DecodedBkpBlock *b = &d->blocks[block_id];

		if (b->in_use && b->has_data && b->data)
			pfree(b->data);
	}
	pfree(d);
}

bool
RedoParallelDispatch(XLogReaderState *record)
{
	RedoWorkerSlot *slot;
	StringInfoData msg;
	shm_mq_result res;

	if (recovery_parallel_workers <= 0 || redo_parallel.nworkers <= 0)
		return false;

	/* Only dispatch during steady-state standby (past initial crash recovery).
	 * During crash recovery with a large WAL backlog, serial redo avoids the
	 * per-record dispatch overhead that would make startup too slow. */
	if (standbyState < STANDBY_SNAPSHOT_READY)
		return false;

	if (ParallelRedoClassify(record) != PAR_BLOCK)
		return false;

	/* Serial dispatch to worker[0] for now. */
	slot = &redo_parallel.slots[0];
	if (!slot->mq_handle || !slot->done)
		return false;

	initStringInfo(&msg);
	SerializeWalRecord(record, &msg);
	pg_atomic_write_u32(slot->done, 0);

	res = shm_mq_send(slot->mq_handle, msg.len, msg.data, false, false);
	pfree(msg.data);
	if (res != SHM_MQ_SUCCESS)
		return false;			/* fallback: leader applies */

	/* Wait for worker to finish (poll — no cross-process latch needed). */
	while (pg_atomic_read_u32(slot->done) == 0)
	{
		pid_t		pid;

		if (GetBackgroundWorkerPid(slot->handle, &pid) != BGWH_STARTED)
			elog(PANIC, "parallel redo worker died during rm_redo");
		WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
				  1L, 0);
		ResetLatch(MyLatch);
	}

	if (pg_atomic_read_u32(slot->done) != 1)
		elog(PANIC, "parallel redo worker reported error during rm_redo");

	return true;				/* worker applied rm_redo */
}

/*
 * Build the per-worker DSM segment + leader→worker shm_mq, and start a
 * background worker pointed at it.  Returns false (and cleans up) if the
 * worker could not be started.
 */
static bool
redo_parallel_setup_worker(RedoWorkerSlot * slot)
{
	shm_toc_estimator estimator;
	Size		segsize;
	Size		queue_size = REDO_PARALLEL_QUEUE_SIZE;
	dsm_segment *seg;
	shm_toc    *toc;
	shm_mq	   *mq;
	BackgroundWorker bgw;
	BgwHandleStatus status;
	pid_t		pid;

	shm_toc_initialize_estimator(&estimator);
	shm_toc_estimate_chunk(&estimator, queue_size);
	shm_toc_estimate_chunk(&estimator, sizeof(pg_atomic_uint32));
	shm_toc_estimate_keys(&estimator, 2);
	segsize = shm_toc_estimate(&estimator);

	seg = dsm_create(segsize, 0);
	toc = shm_toc_create(REDO_PARALLEL_SHM_MAGIC, dsm_segment_address(seg),
						 segsize);
	mq = shm_mq_create(shm_toc_allocate(toc, queue_size), queue_size);
	shm_toc_insert(toc, REDO_PARALLEL_KEY_MQ, mq);
	shm_mq_set_sender(mq, MyProc);

	slot->done = shm_toc_allocate(toc, sizeof(pg_atomic_uint32));
	pg_atomic_init_u32(slot->done, 0);
	shm_toc_insert(toc, REDO_PARALLEL_KEY_DONE, slot->done);

	slot->seg = seg;
	slot->mq_handle = shm_mq_attach(mq, seg, NULL);

	memset(&bgw, 0, sizeof(bgw));
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS;
	bgw.bgw_start_time = BgWorkerStart_ConsistentState;
	strlcpy(bgw.bgw_library_name, "postgres", MAXPGPATH);
	strlcpy(bgw.bgw_function_name, "redo_parallel_worker_main", BGW_MAXLEN);
	strlcpy(bgw.bgw_name, "parallel WAL redo worker", BGW_MAXLEN);
	strlcpy(bgw.bgw_type, "parallel WAL redo worker", BGW_MAXLEN);
	bgw.bgw_restart_time = BGW_NEVER_RESTART;
	bgw.bgw_notify_pid = MyProcPid;
	bgw.bgw_main_arg = UInt64GetDatum(dsm_segment_handle(seg));

	if (!RegisterDynamicBackgroundWorker(&bgw, &slot->handle))
	{
		shm_mq_detach(slot->mq_handle);
		dsm_detach(seg);
		slot->seg = NULL;
		slot->mq_handle = NULL;
		slot->handle = NULL;
		return false;
	}

	/* Wait until the worker has attached (or failed to start). */
	status = WaitForBackgroundWorkerStartup(slot->handle, &pid);
	if (status != BGWH_STARTED)
		return false;

	return true;
}

void
RedoParallelInit(int nworkers)
{
	int			i;
	int			started = 0;

	if (nworkers <= 0)
		return;

	redo_parallel.nworkers = nworkers;
	redo_parallel.slots = palloc0(sizeof(RedoWorkerSlot) * nworkers);

	for (i = 0; i < nworkers; i++)
	{
		if (redo_parallel_setup_worker(&redo_parallel.slots[i]))
			started++;
		else
			elog(WARNING, "could not start parallel WAL redo worker %d/%d",
				 i + 1, nworkers);
	}

	if (started == 0)
	{
		/* No workers at all: fall back fully to serial redo. */
		pfree(redo_parallel.slots);
		redo_parallel.slots = NULL;
		redo_parallel.nworkers = 0;
	}
	else if (started < nworkers)
		elog(LOG, "started %d/%d parallel WAL redo workers", started, nworkers);
	else
		elog(LOG, "started %d parallel WAL redo workers", nworkers);
}

/*
 * Wait for a worker (identified by its slot) to stop, polling its pid.
 */
static void
redo_parallel_wait_worker_stopped(BackgroundWorkerHandle *handle)
{
	for (;;)
	{
		BgwHandleStatus status;
		pid_t		pid;

		status = GetBackgroundWorkerPid(handle, &pid);
		if (status == BGWH_STOPPED)
			break;
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 100L, 0);
		ResetLatch(MyLatch);
	}
}

void
RedoParallelShutdown(void)
{
	int			i;

	if (redo_parallel.nworkers <= 0)
		return;

	for (i = 0; i < redo_parallel.nworkers; i++)
	{
		RedoWorkerSlot *slot = &redo_parallel.slots[i];

		/*
		 * Detaching the leader→worker queue makes the worker's next
		 * shm_mq_receive() return SHM_MQ_DETACHED, so it exits its idle loop.
		 */
		if (slot->mq_handle)
			shm_mq_detach(slot->mq_handle);
		if (slot->handle)
			redo_parallel_wait_worker_stopped(slot->handle);
		if (slot->seg)
			dsm_detach(slot->seg);
	}

	pfree(redo_parallel.slots);
	redo_parallel.slots = NULL;
	redo_parallel.nworkers = 0;
}

/*
 * Background-worker entry point for a redo worker.  Attaches its DSM segment
 * and waits on its leader→worker queue.  In this phase the leader never sends
 * anything, so the worker just waits until the leader detaches the queue
 * (SHM_MQ_DETACHED), then exits.
 */
void
redo_parallel_worker_main(Datum main_arg)
{
	dsm_handle	handle = (dsm_handle) DatumGetUInt64(main_arg);
	dsm_segment *seg;
	shm_toc    *toc;
	shm_mq	   *mq;
	shm_mq_handle *mqh;
	pg_atomic_uint32 *done;

	seg = dsm_attach(handle);
	if (seg == NULL)
		ereport(ERROR,
				(errmsg("could not attach DSM for parallel redo worker")));

	toc = shm_toc_attach(REDO_PARALLEL_SHM_MAGIC, dsm_segment_address(seg));
	mq = shm_toc_lookup(toc, REDO_PARALLEL_KEY_MQ, false);
	shm_mq_set_receiver(mq, MyProc);
	mqh = shm_mq_attach(mq, seg, NULL);
	done = shm_toc_lookup(toc, REDO_PARALLEL_KEY_DONE, false);

	/* Auxiliary processes need a resource owner for buffer pin tracking. */
	CreateAuxProcessResourceOwner();

	for (;;)
	{
		Size		len;
		void	   *data;
		shm_mq_result res;

		res = shm_mq_receive(mqh, &len, &data, true);

		if (res == SHM_MQ_SUCCESS)
		{
			DecodedXLogRecord *decoded;
			XLogReaderState *reader;

			/* Reconstruct the record from the serialized message, wrap it in a
			 * minimal XLogReaderState, and run rm_redo in this process. */
			decoded = ReconstructDecodedRecord(NULL, (const char *) data, len);
			reader = palloc0(sizeof(XLogReaderState));
			reader->record = decoded;
			reader->ReadRecPtr = decoded->lsn;
			reader->EndRecPtr = decoded->next_lsn;
			GetRmgr(decoded->header.xl_rmid).rm_redo(reader);
			ReconstructFreeDecodedRecord(decoded);
			pfree(reader);

			pg_atomic_write_u32(done, 1);
		}
		else if (res == SHM_MQ_WOULD_BLOCK)
		{
			int			rc;

			rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, -1, 0);
			if (rc & WL_LATCH_SET)
				ResetLatch(MyLatch);
		}
		else
			break;				/* SHM_MQ_DETACHED: leader is done */
	}

	shm_mq_detach(mqh);
	dsm_detach(seg);
	proc_exit(0);
}
