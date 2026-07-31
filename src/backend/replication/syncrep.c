/*-------------------------------------------------------------------------
 *
 * syncrep.c
 *
 * Synchronous replication is new as of PostgreSQL 9.1.
 *
 * If requested, transaction commits wait until their commit LSN are
 * acknowledged by the synchronous standbys.
 *
 * This module contains the code for waiting and release of backends.
 * All code in this module executes on the primary. The core streaming
 * replication transport remains within WALreceiver/WALsender modules.
 *
 * The essence of this design is that it isolates all logic about
 * waiting/releasing onto the primary. The primary defines which standbys
 * it wishes to wait for. The standbys are completely unaware of the
 * durability requirements of transactions on the primary, reducing the
 * complexity of the code and streamlining both standby operations and
 * network bandwidth because there is no requirement to ship
 * per-transaction state information.
 *
 * Replication is either synchronous or not synchronous (async). If it is
 * async, we just fastpath out of here. If it is sync, then we wait for
 * the write, flush or apply location on the standby before releasing
 * the waiting backend. Further complexity in that interaction is
 * expected in later releases.
 *
 * The best performing way to manage the waiting backends is to have a
 * single ordered queue of waiting backends, so that we can avoid
 * searching the through all waiters each time we receive a reply.
 *
 * In 9.5 or before only a single standby could be considered as
 * synchronous. In 9.6 we support a priority-based multiple synchronous
 * standbys. In 10.0 a quorum-based multiple synchronous standbys is also
 * supported. The number of synchronous standbys that transactions
 * must wait for replies from is specified in synchronous_standby_names.
 * This parameter also specifies a list of standby names and the method
 * (FIRST and ANY) to choose synchronous standbys from the listed ones.
 *
 * The method FIRST specifies a priority-based synchronous replication
 * and makes transaction commits wait until their WAL records are
 * replicated to the requested number of synchronous standbys chosen based
 * on their priorities. The standbys whose names appear earlier in the list
 * are given higher priority and will be considered as synchronous.
 * Other standby servers appearing later in this list represent potential
 * synchronous standbys. If any of the current synchronous standbys
 * disconnects for whatever reason, it will be replaced immediately with
 * the next-highest-priority standby.
 *
 * The method ANY specifies a quorum-based synchronous replication
 * and makes transaction commits wait until their WAL records are
 * replicated to at least the requested number of synchronous standbys
 * in the list. All the standbys appearing in the list are considered as
 * candidates for quorum synchronous standbys.
 *
 * If neither FIRST nor ANY is specified, FIRST is used as the method.
 * This is for backward compatibility with 9.6 or before where only a
 * priority-based sync replication was supported.
 *
 * Before the standbys chosen from synchronous_standby_names can
 * become the synchronous standbys they must have caught up with
 * the primary; that may take some time. Once caught up,
 * the standbys which are considered as synchronous at that moment
 * will release waiters from the queue.
 *
 * Portions Copyright (c) 2010-2025, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/replication/syncrep.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <unistd.h>

#include "access/xact.h"
#include "common/int.h"
#include "lib/ilist.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "replication/syncrep.h"
#include "replication/walsender.h"
#include "replication/walsender_private.h"
#include "storage/condition_variable.h"
#include "storage/proc.h"
#include "tcop/tcopprot.h"
#include "utils/guc_hooks.h"
#include "utils/ps_status.h"

/* User-settable parameters for sync rep */
char	   *SyncRepStandbyNames;

#define SyncStandbysDefined() \
	(SyncRepStandbyNames != NULL && SyncRepStandbyNames[0] != '\0')

static bool announce_next_takeover = true;

SyncRepConfigData *SyncRepConfig = NULL;
static int	SyncRepWaitMode = SYNC_REP_NO_WAIT;

/* Selects the wakeup mechanism; see syncrep_wakeup_redesign.md. */
int			syncrep_wakeup_method = SYNCREP_WAKEUP_BROADCAST;

static bool SyncRepGetSyncRecPtr(XLogRecPtr *writePtr,
								 XLogRecPtr *flushPtr,
								 XLogRecPtr *applyPtr,
								 bool *am_sync);
static void SyncRepGetOldestSyncRecPtr(XLogRecPtr *writePtr,
									   XLogRecPtr *flushPtr,
									   XLogRecPtr *applyPtr,
									   SyncRepStandbyData *sync_standbys,
									   int num_standbys);
static void SyncRepGetNthLatestSyncRecPtr(XLogRecPtr *writePtr,
										  XLogRecPtr *flushPtr,
										  XLogRecPtr *applyPtr,
										  SyncRepStandbyData *sync_standbys,
										  int num_standbys,
										  uint8 nth);
static int	SyncRepGetStandbyPriority(void);
static int	standby_priority_comparator(const void *a, const void *b);
static int	cmp_lsn(const void *a, const void *b);

static void SyncRepWakeupPublish(int mode, XLogRecPtr lsn);
static void SyncRepWakeupRelease(int mode, XLogRecPtr synced_lsn);
static void SyncRepWakeupCancel(void);

/*
 * Sharded wakeup helpers (Design A).  A waiter is inserted into the shard
 * selected by its backend slot (MyProcNumber % SYNCREP_WAKEUP_SHARDS), kept
 * ordered by waitLSN ascending; a walsender pops the covered prefix of every
 * shard and SetLatch()es only those waiters.  minLSN per shard lets the
 * walsender skip a shard in O(1) when even its lowest waiter is not covered.
 */
static inline SyncRepShard *
SyncRepShardFor(int mode, int pgprocno)
{
	return &WalSndCtl->syncRepShard[mode][pgprocno % SYNCREP_WAKEUP_SHARDS];
}

/* Insert MyProc into the shard's queue (ordered by waitLSN) if not in it. */
static void
SyncRepShardPublish(int mode, XLogRecPtr lsn)
{
	SyncRepShard *shard = SyncRepShardFor(mode, MyProcNumber);
	dlist_iter iter;

	MyProc->waitLSN = lsn;
	MyProc->syncRepWaitMode = mode;

	SpinLockAcquire(&shard->lock);
	if (dlist_node_is_detached(&MyProc->syncRepLinks))
	{
		MyProc->syncRepGen++;
		dlist_reverse_foreach(iter, &shard->queue)
		{
			PGPROC	   *proc = dlist_container(PGPROC, syncRepLinks, iter.cur);

			if (proc->waitLSN < lsn)
			{
				dlist_insert_after(&proc->syncRepLinks, &MyProc->syncRepLinks);
				goto inserted;
			}
		}
		dlist_push_head(&shard->queue, &MyProc->syncRepLinks);
inserted:
		if (lsn < pg_atomic_read_u64(&shard->minLSN))
			pg_atomic_write_u64(&shard->minLSN, lsn);
	}
	SpinLockRelease(&shard->lock);
}

/* Pop every waiter with waitLSN <= synced_lsn from every shard; wake them. */
static void
SyncRepShardRelease(int mode, XLogRecPtr synced_lsn)
{
	int			j;

	for (j = 0; j < SYNCREP_WAKEUP_SHARDS; j++)
	{
		SyncRepShard *shard = &WalSndCtl->syncRepShard[mode][j];

		if (pg_atomic_read_u64(&shard->minLSN) > synced_lsn)
			continue;			/* whole shard above the bar */

		SpinLockAcquire(&shard->lock);
		while (!dlist_is_empty(&shard->queue))
		{
			PGPROC	   *proc = dlist_head_element(PGPROC, syncRepLinks,
												   &shard->queue);

			if (proc->waitLSN > synced_lsn)
				break;			/* head not covered; the rest are higher */

			dlist_delete_thoroughly(&proc->syncRepLinks);
			dlist_node_init(&proc->syncRepLinks);
			SetLatch(&proc->procLatch);
		}
		if (dlist_is_empty(&shard->queue))
			pg_atomic_write_u64(&shard->minLSN, PG_UINT64_MAX);
		else
		{
			PGPROC	   *head = dlist_head_element(PGPROC, syncRepLinks,
												   &shard->queue);

			pg_atomic_write_u64(&shard->minLSN, head->waitLSN);
		}
		SpinLockRelease(&shard->lock);
	}
}

/* Remove MyProc from its shard (if queued). */
static void
SyncRepShardCancel(void)
{
	int			mode = MyProc->syncRepWaitMode;
	SyncRepShard *shard;

	if (mode < 0 || mode >= NUM_SYNC_REP_WAIT_MODE)
		return;					/* never published */

	shard = SyncRepShardFor(mode, MyProcNumber);
	SpinLockAcquire(&shard->lock);
	if (!dlist_node_is_detached(&MyProc->syncRepLinks))
	{
		dlist_delete_thoroughly(&MyProc->syncRepLinks);
		dlist_node_init(&MyProc->syncRepLinks);
		if (dlist_is_empty(&shard->queue))
			pg_atomic_write_u64(&shard->minLSN, PG_UINT64_MAX);
		else
		{
			PGPROC	   *head = dlist_head_element(PGPROC, syncRepLinks,
												   &shard->queue);
			pg_atomic_write_u64(&shard->minLSN, head->waitLSN);
		}
	}
	SpinLockRelease(&shard->lock);
	MyProc->syncRepWaitMode = SYNC_REP_NO_WAIT;
}

/*
 * Wakeup-mechanism dispatchers.  Publish registers before the predicate
 * recheck, Release wakes covered waiters after lsn[mode] advances, Cancel
 * unregisters on the way out.  "broadcast" is the baseline; "sharded" is the
 * targeted wakeup (Design A).  See syncrep_wakeup_redesign.md.
 */
static void
SyncRepWakeupPublish(int mode, XLogRecPtr lsn)
{
	if (syncrep_wakeup_method == SYNCREP_WAKEUP_SHARDED)
		SyncRepShardPublish(mode, lsn);
	else
		ConditionVariablePrepareToSleep(&WalSndCtl->syncRepCV[mode]);
}

static void
SyncRepWakeupRelease(int mode, XLogRecPtr synced_lsn)
{
	if (syncrep_wakeup_method == SYNCREP_WAKEUP_SHARDED)
		SyncRepShardRelease(mode, synced_lsn);
	else
		ConditionVariableBroadcast(&WalSndCtl->syncRepCV[mode]);
}

static void
SyncRepWakeupCancel(void)
{
	if (syncrep_wakeup_method == SYNCREP_WAKEUP_SHARDED)
		SyncRepShardCancel();
	else
		ConditionVariableCancelSleep();
}

/*
 * ===========================================================
 * Synchronous Replication functions for normal user backends
 * ===========================================================
 */

/*
 * Wait for synchronous replication, if requested by user.
 *
 * A backend that must wait sets its state to SYNC_REP_WAITING and sleeps until
 * the synced position (WalSndCtl->lsn[mode]) reaches its LSN.  A walsender
 * advances that position atomically and broadcasts the per-mode condition
 * variable; the broadcast sets this backend's latch, and on each wakeup the
 * backend rechecks whether its LSN has been reached.  There is no shared wait
 * queue and no SyncRepLock acquire on this path.
 *
 * Because this runs with interrupts held during commit, the wait loop drives
 * an explicit WaitLatch() (not ConditionVariableSleep()); see the detailed
 * comment above the loop.
 *
 * 'lsn' represents the LSN to wait for.  'commit' indicates whether this LSN
 * represents a commit record.  If it doesn't, then we wait only for the WAL
 * to be flushed if synchronous_commit is set to the higher level of
 * remote_apply, because only commit records provide apply feedback.
 */
void
SyncRepWaitForLSN(XLogRecPtr lsn, bool commit)
{
	int			mode;

	/*
	 * This should be called while holding interrupts during a transaction
	 * commit to prevent the follow-up shared memory queue cleanups to be
	 * influenced by external interruptions.
	 */
	Assert(InterruptHoldoffCount > 0);

	/*
	 * Fast exit if user has not requested sync replication, or there are no
	 * sync replication standby names defined.  Since this routine is called on
	 * every commit, it is important to exit quickly.
	 *
	 * WalSndCtl->sync_standbys_status is a single byte read without a lock:
	 * if SYNC_STANDBY_INIT is set but SYNC_STANDBY_DEFINED is not, no sync
	 * replication is configured and there is nothing to wait for.
	 */
	if (!SyncRepRequested() ||
		((((volatile WalSndCtlData *) WalSndCtl)->sync_standbys_status) &
		 (SYNC_STANDBY_INIT | SYNC_STANDBY_DEFINED)) == SYNC_STANDBY_INIT)
		return;

	/* Cap the level for anything other than commit to remote flush only. */
	if (commit)
		mode = SyncRepWaitMode;
	else
		mode = Min(SyncRepWaitMode, SYNC_REP_WAIT_FLUSH);

	Assert(MyProc->syncRepState == SYNC_REP_NOT_WAITING);
	Assert(WalSndCtl != NULL);

	/*
	 * Fast path: if our LSN is already covered by the synced position, or sync
	 * replication has been turned off, there is nothing to wait for.  lsn[mode]
	 * is read atomically (no SyncRepLock): it is advanced monotonically by
	 * walsenders, and sync_standbys_status is a single byte.  There is no
	 * shared queue to operate on, so the former lock-protected recheck that
	 * guarded the queue is no longer needed.
	 */
	if (WalSndCtl->sync_standbys_status & SYNC_STANDBY_INIT)
	{
		if ((WalSndCtl->sync_standbys_status & SYNC_STANDBY_DEFINED) == 0 ||
			lsn <= pg_atomic_read_u64(&WalSndCtl->lsn[mode]))
			return;
	}
	else if (lsn <= pg_atomic_read_u64(&WalSndCtl->lsn[mode]))
	{
		/* Sync standby data not initialized yet, but LSN already covered. */
		return;
	}
	else if (!SyncStandbysDefined())
	{
		/*
		 * Not initialized, LSN not covered, and the GUC is empty: there is no
		 * point waiting (e.g. cluster initialization, where the default is no
		 * sync standbys).  If the GUC is set, we wait until the checkpointer
		 * initializes the status data.
		 */
		return;
	}

	/*
	 * Mark ourselves as waiting.  Unlike the former queue-based design we do
	 * NOT take SyncRepLock here, and the walsender no longer reads these
	 * fields: it advances WalSndCtl->lsn[mode] atomically and broadcasts the
	 * per-mode condition variable, and each waiter rechecks its own LSN.
	 * waitLSN/syncRepState are therefore owned solely by this backend (the
	 * latter is consulted by SyncRepCleanupAtProcExit()); waitLSN is kept only
	 * as a diagnostic.  No barrier is required to publish them.
	 */
	MyProc->waitLSN = lsn;
	MyProc->syncRepState = SYNC_REP_WAITING;

	/* Alter ps display to show waiting for sync rep. */
	if (update_process_title)
	{
		char		buffer[32];

		snprintf(buffer, sizeof(buffer), "waiting for %X/%X",
				 LSN_FORMAT_ARGS(lsn));
		set_ps_display_suffix(buffer);
	}

	/*
	 * Wait for the synced position to reach our LSN.
	 *
	 * We cannot use ConditionVariableSleep() here.  This routine runs with
	 * interrupts held (InterruptHoldoffCount > 0), and ConditionVariableSleep()
	 * calls CHECK_FOR_INTERRUPTS() internally, which is a no-op while
	 * interrupts are held.  A cancel/terminate signal would set our latch, but
	 * ConditionVariableSleep()'s internal loop would just reset it and sleep
	 * again, so pg_cancel_backend()/pg_terminate_backend() could leave us
	 * waiting indefinitely.  We therefore drive an explicit WaitLatch() loop:
	 * the CV is used only to deliver wakeups (a walsender broadcast sets our
	 * latch), and each wakeup returns here so the predicate and the
	 * cancel/terminate flags are re-evaluated.
	 *
	 * Lost-wakeup avoidance: we (re-)register on the CV before re-checking the
	 * predicate, because ConditionVariableBroadcast() removes us from the wait
	 * list.  Registering first and then reading lsn[mode] means a broadcast
	 * that races with us is observed either as a covered LSN or as a latch
	 * wakeup.  The latch is reset before the predicate check, in the usual way.
	 */
	for (;;)
	{
		int			rc;

		/* (Re-)register on the wait list before re-checking the predicate. */
		SyncRepWakeupPublish(mode, lsn);

		/* Reset latch before testing state. */
		ResetLatch(MyLatch);

		/* Has the synced position reached (or passed) our LSN? */
		if (lsn <= pg_atomic_read_u64(&WalSndCtl->lsn[mode]))
			break;

		/*
		 * If synchronous replication was disabled while we waited, the
		 * checkpointer cleared SYNC_STANDBY_DEFINED and broadcast us; there is
		 * nothing left to wait for.
		 */
		if ((WalSndCtl->sync_standbys_status & SYNC_STANDBY_INIT) &&
			(WalSndCtl->sync_standbys_status & SYNC_STANDBY_DEFINED) == 0)
			break;

		/*
		 * If a wait for synchronous replication is pending, we can neither
		 * acknowledge the commit nor raise ERROR or FATAL.  The latter would
		 * lead the client to believe that the transaction aborted, which is
		 * not true: it's already committed locally. The former is no good
		 * either: the client has requested synchronous replication, and is
		 * entitled to assume that an acknowledged commit is also replicated,
		 * which might not be true. So in this case we issue a WARNING (which
		 * some clients may be able to interpret) and shut off further output.
		 * We do NOT reset ProcDiePending, so that the process will die after
		 * the commit is cleaned up.
		 */
		if (ProcDiePending)
		{
			ereport(WARNING,
					(errcode(ERRCODE_ADMIN_SHUTDOWN),
					 errmsg("canceling the wait for synchronous replication and terminating connection due to administrator command"),
					 errdetail("The transaction has already committed locally, but might not have been replicated to the standby.")));
			whereToSendOutput = DestNone;
			break;
		}

		/*
		 * It's unclear what to do if a query cancel interrupt arrives.  We
		 * can't actually abort at this point, but ignoring the interrupt
		 * altogether is not helpful, so we just terminate the wait with a
		 * suitable warning.
		 */
		if (QueryCancelPending)
		{
			QueryCancelPending = false;
			ereport(WARNING,
					(errmsg("canceling wait for synchronous replication due to user request"),
					 errdetail("The transaction has already committed locally, but might not have been replicated to the standby.")));
			break;
		}

		/*
		 * Sleep on our own latch.  Use WL_POSTMASTER_DEATH rather than
		 * WL_EXIT_ON_PM_DEATH so that, if the postmaster dies, we set
		 * ProcDiePending and let the normal commit-cleanup path run, matching
		 * the pre-existing behavior, instead of exiting from inside the wait.
		 */
		rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_POSTMASTER_DEATH, -1,
					   WAIT_EVENT_SYNC_REP);
		if (rc & WL_POSTMASTER_DEATH)
		{
			ProcDiePending = true;
			whereToSendOutput = DestNone;
			break;
		}
	}

	SyncRepWakeupCancel();

	/*
	 * Clean up state.  No SyncRepLock is needed: we are not on any shared
	 * queue, and these fields are owned solely by this backend, so no barrier
	 * is required.
	 */
	MyProc->syncRepState = SYNC_REP_NOT_WAITING;
	MyProc->waitLSN = InvalidXLogRecPtr;

	/* reset ps display to remove the suffix */
	if (update_process_title)
		set_ps_display_remove_suffix();
}

/*
 * There is no shared wait queue (waiters sleep on per-mode condition
 * variables and recheck WalSndCtl->lsn[mode] themselves), so cancelling a
 * wait needs no lock: the caller breaks out of its wait loop and calls
 * ConditionVariableCancelSleep() to leave the CV's wait list, then resets its
 * own state.  This helper just resets the local state.
 */

void
SyncRepCleanupAtProcExit(void)
{
	/*
	 * A backend should not exit while still waiting for sync rep, but be
	 * defensive: if it somehow does, make sure we are no longer registered on
	 * any condition variable and clear our state so walsenders ignore us.
	 */
	if (MyProc->syncRepState != SYNC_REP_NOT_WAITING)
	{
		SyncRepWakeupCancel();
		MyProc->syncRepState = SYNC_REP_NOT_WAITING;
		MyProc->waitLSN = InvalidXLogRecPtr;
	}
}

/*
 * ===========================================================
 * Synchronous Replication functions for wal sender processes
 * ===========================================================
 */

/*
 * Take any action required to initialise sync rep state from config
 * data. Called at WALSender startup and after each SIGHUP.
 */
void
SyncRepInitConfig(void)
{
	int			priority;

	/*
	 * Determine if we are a potential sync standby and remember the result
	 * for handling replies from standby.
	 */
	priority = SyncRepGetStandbyPriority();
	if (MyWalSnd->sync_standby_priority != priority)
	{
		SpinLockAcquire(&MyWalSnd->mutex);
		MyWalSnd->sync_standby_priority = priority;
		SpinLockRelease(&MyWalSnd->mutex);

		ereport(DEBUG1,
				(errmsg_internal("standby \"%s\" now has synchronous standby priority %d",
								 application_name, priority)));
	}
}

/*
 * Update the LSNs on each queue based upon our latest state. This
 * implements a simple policy of first-valid-sync-standby-releases-waiter.
 *
 * Other policies are possible, which would change what we do here and
 * perhaps also which information we store as well.
 */
void
SyncRepReleaseWaiters(void)
{
	XLogRecPtr	writePtr;
	XLogRecPtr	flushPtr;
	XLogRecPtr	applyPtr;
	bool		got_recptr;
	bool		am_sync;

	/*
	 * If this WALSender is serving a standby that is not on the list of
	 * potential sync standbys then we have nothing to do. If we are still
	 * starting up, still running base backup or the current flush position is
	 * still invalid, then leave quickly also.  Streaming or stopping WAL
	 * senders are allowed to release waiters.
	 */
	if (MyWalSnd->sync_standby_priority == 0 ||
		(MyWalSnd->state != WALSNDSTATE_STREAMING &&
		 MyWalSnd->state != WALSNDSTATE_STOPPING) ||
		XLogRecPtrIsInvalid(MyWalSnd->flush))
	{
		announce_next_takeover = true;
		return;
	}

	/*
	 * Compute the synced positions and whether we are part of the sync set.
	 * SyncRepGetSyncRecPtr() reads each walsender under its own spinlock and
	 * touches no shared sync-rep state, so it needs no SyncRepLock.  In fact
	 * the whole routine now runs without SyncRepLock: the synced position is
	 * advanced atomically and the wakeups are delivered by condition-variable
	 * broadcast, neither of which needs the lock.  This removes the lock from
	 * the per-reply walsender path as well.
	 */
	got_recptr = SyncRepGetSyncRecPtr(&writePtr, &flushPtr, &applyPtr, &am_sync);

	/*
	 * If we are managing a sync standby, though we weren't prior to this,
	 * then announce we are now a sync standby.  announce_next_takeover is
	 * private to this walsender, so it needs no lock.
	 */
	if (announce_next_takeover && am_sync)
	{
		announce_next_takeover = false;

		if (SyncRepConfig->syncrep_method == SYNC_REP_PRIORITY)
			ereport(LOG,
					(errmsg("standby \"%s\" is now a synchronous standby with priority %d",
							application_name, MyWalSnd->sync_standby_priority)));
		else
			ereport(LOG,
					(errmsg("standby \"%s\" is now a candidate for quorum synchronous standby",
							application_name)));
	}

	/*
	 * If the number of sync standbys is less than requested or we aren't
	 * managing a sync standby then there is nothing to release.
	 */
	if (!got_recptr || !am_sync)
	{
		announce_next_takeover = !am_sync;
		return;
	}

	/*
	 * Advance the synced position monotonically and broadcast the per-mode
	 * condition variable so any waiter whose waitLSN is now covered completes
	 * itself.  Broadcasting only when the position actually advanced keeps the
	 * wakeup cost zero for replies that bring nothing new.
	 *
	 * The advance MUST precede the broadcast: a waiter woken by the broadcast
	 * rechecks waitLSN against lsn[mode], so a broadcast before the advance
	 * would find the old position and the waiter would re-sleep with no
	 * further wakeup coming -- a lost wakeup.
	 *
	 * Releasing waiters from a position computed without SyncRepLock is safe:
	 * lsn[mode] only ever increases, and a waiter is released only once its
	 * waitLSN is covered by a synced position that the required number of
	 * standbys have truly reached, regardless of which walsender advanced it.
	 * A walsender that computes a position and finds itself in the sync set
	 * always reaches the broadcast below, so its value is never lost.
	 */
	if (pg_atomic_read_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_WRITE]) < writePtr)
	{
		pg_atomic_monotonic_advance_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_WRITE],
										writePtr);
		SyncRepWakeupRelease(SYNC_REP_WAIT_WRITE, writePtr);
	}
	if (pg_atomic_read_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_FLUSH]) < flushPtr)
	{
		pg_atomic_monotonic_advance_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_FLUSH],
										flushPtr);
		SyncRepWakeupRelease(SYNC_REP_WAIT_FLUSH, flushPtr);
	}
	if (pg_atomic_read_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_APPLY]) < applyPtr)
	{
		pg_atomic_monotonic_advance_u64(&WalSndCtl->lsn[SYNC_REP_WAIT_APPLY],
										applyPtr);
		SyncRepWakeupRelease(SYNC_REP_WAIT_APPLY, applyPtr);
	}

	elog(DEBUG3, "released waiters up to write %X/%X, flush %X/%X, apply %X/%X",
		 LSN_FORMAT_ARGS(writePtr),
		 LSN_FORMAT_ARGS(flushPtr),
		 LSN_FORMAT_ARGS(applyPtr));
}

/*
 * Calculate the synced Write, Flush and Apply positions among sync standbys.
 *
 * Return false if the number of sync standbys is less than
 * synchronous_standby_names specifies. Otherwise return true and
 * store the positions into *writePtr, *flushPtr and *applyPtr.
 *
 * On return, *am_sync is set to true if this walsender is connecting to
 * sync standby. Otherwise it's set to false.
 */
static bool
SyncRepGetSyncRecPtr(XLogRecPtr *writePtr, XLogRecPtr *flushPtr,
					 XLogRecPtr *applyPtr, bool *am_sync)
{
	SyncRepStandbyData *sync_standbys;
	int			num_standbys;
	int			i;

	/* Initialize default results */
	*writePtr = InvalidXLogRecPtr;
	*flushPtr = InvalidXLogRecPtr;
	*applyPtr = InvalidXLogRecPtr;
	*am_sync = false;

	/* Quick out if not even configured to be synchronous */
	if (SyncRepConfig == NULL)
		return false;

	/* Get standbys that are considered as synchronous at this moment */
	num_standbys = SyncRepGetCandidateStandbys(&sync_standbys);

	/* Am I among the candidate sync standbys? */
	for (i = 0; i < num_standbys; i++)
	{
		if (sync_standbys[i].is_me)
		{
			*am_sync = true;
			break;
		}
	}

	/*
	 * Nothing more to do if we are not managing a sync standby or there are
	 * not enough synchronous standbys.
	 */
	if (!(*am_sync) ||
		num_standbys < SyncRepConfig->num_sync)
	{
		pfree(sync_standbys);
		return false;
	}

	/*
	 * In a priority-based sync replication, the synced positions are the
	 * oldest ones among sync standbys. In a quorum-based, they are the Nth
	 * latest ones.
	 *
	 * SyncRepGetNthLatestSyncRecPtr() also can calculate the oldest
	 * positions. But we use SyncRepGetOldestSyncRecPtr() for that calculation
	 * because it's a bit more efficient.
	 *
	 * XXX If the numbers of current and requested sync standbys are the same,
	 * we can use SyncRepGetOldestSyncRecPtr() to calculate the synced
	 * positions even in a quorum-based sync replication.
	 */
	if (SyncRepConfig->syncrep_method == SYNC_REP_PRIORITY)
	{
		SyncRepGetOldestSyncRecPtr(writePtr, flushPtr, applyPtr,
								   sync_standbys, num_standbys);
	}
	else
	{
		SyncRepGetNthLatestSyncRecPtr(writePtr, flushPtr, applyPtr,
									  sync_standbys, num_standbys,
									  SyncRepConfig->num_sync);
	}

	pfree(sync_standbys);
	return true;
}

/*
 * Calculate the oldest Write, Flush and Apply positions among sync standbys.
 */
static void
SyncRepGetOldestSyncRecPtr(XLogRecPtr *writePtr,
						   XLogRecPtr *flushPtr,
						   XLogRecPtr *applyPtr,
						   SyncRepStandbyData *sync_standbys,
						   int num_standbys)
{
	int			i;

	/*
	 * Scan through all sync standbys and calculate the oldest Write, Flush
	 * and Apply positions.  We assume *writePtr et al were initialized to
	 * InvalidXLogRecPtr.
	 */
	for (i = 0; i < num_standbys; i++)
	{
		XLogRecPtr	write = sync_standbys[i].write;
		XLogRecPtr	flush = sync_standbys[i].flush;
		XLogRecPtr	apply = sync_standbys[i].apply;

		if (XLogRecPtrIsInvalid(*writePtr) || *writePtr > write)
			*writePtr = write;
		if (XLogRecPtrIsInvalid(*flushPtr) || *flushPtr > flush)
			*flushPtr = flush;
		if (XLogRecPtrIsInvalid(*applyPtr) || *applyPtr > apply)
			*applyPtr = apply;
	}
}

/*
 * Calculate the Nth latest Write, Flush and Apply positions among sync
 * standbys.
 */
static void
SyncRepGetNthLatestSyncRecPtr(XLogRecPtr *writePtr,
							  XLogRecPtr *flushPtr,
							  XLogRecPtr *applyPtr,
							  SyncRepStandbyData *sync_standbys,
							  int num_standbys,
							  uint8 nth)
{
	XLogRecPtr *write_array;
	XLogRecPtr *flush_array;
	XLogRecPtr *apply_array;
	int			i;

	/* Should have enough candidates, or somebody messed up */
	Assert(nth > 0 && nth <= num_standbys);

	write_array = (XLogRecPtr *) palloc(sizeof(XLogRecPtr) * num_standbys);
	flush_array = (XLogRecPtr *) palloc(sizeof(XLogRecPtr) * num_standbys);
	apply_array = (XLogRecPtr *) palloc(sizeof(XLogRecPtr) * num_standbys);

	for (i = 0; i < num_standbys; i++)
	{
		write_array[i] = sync_standbys[i].write;
		flush_array[i] = sync_standbys[i].flush;
		apply_array[i] = sync_standbys[i].apply;
	}

	/* Sort each array in descending order */
	qsort(write_array, num_standbys, sizeof(XLogRecPtr), cmp_lsn);
	qsort(flush_array, num_standbys, sizeof(XLogRecPtr), cmp_lsn);
	qsort(apply_array, num_standbys, sizeof(XLogRecPtr), cmp_lsn);

	/* Get Nth latest Write, Flush, Apply positions */
	*writePtr = write_array[nth - 1];
	*flushPtr = flush_array[nth - 1];
	*applyPtr = apply_array[nth - 1];

	pfree(write_array);
	pfree(flush_array);
	pfree(apply_array);
}

/*
 * Compare lsn in order to sort array in descending order.
 */
static int
cmp_lsn(const void *a, const void *b)
{
	XLogRecPtr	lsn1 = *((const XLogRecPtr *) a);
	XLogRecPtr	lsn2 = *((const XLogRecPtr *) b);

	return pg_cmp_u64(lsn2, lsn1);
}

/*
 * Return data about walsenders that are candidates to be sync standbys.
 *
 * *standbys is set to a palloc'd array of structs of per-walsender data,
 * and the number of valid entries (candidate sync senders) is returned.
 * (This might be more or fewer than num_sync; caller must check.)
 */
int
SyncRepGetCandidateStandbys(SyncRepStandbyData **standbys)
{
	int			i;
	int			n;

	/* Create result array */
	*standbys = (SyncRepStandbyData *)
		palloc(max_wal_senders * sizeof(SyncRepStandbyData));

	/* Quick exit if sync replication is not requested */
	if (SyncRepConfig == NULL)
		return 0;

	/* Collect raw data from shared memory */
	n = 0;
	for (i = 0; i < max_wal_senders; i++)
	{
		volatile WalSnd *walsnd;	/* Use volatile pointer to prevent code
									 * rearrangement */
		SyncRepStandbyData *stby;
		WalSndState state;		/* not included in SyncRepStandbyData */

		walsnd = &WalSndCtl->walsnds[i];
		stby = *standbys + n;

		SpinLockAcquire(&walsnd->mutex);
		stby->pid = walsnd->pid;
		state = walsnd->state;
		stby->write = walsnd->write;
		stby->flush = walsnd->flush;
		stby->apply = walsnd->apply;
		stby->sync_standby_priority = walsnd->sync_standby_priority;
		SpinLockRelease(&walsnd->mutex);

		/* Must be active */
		if (stby->pid == 0)
			continue;

		/* Must be streaming or stopping */
		if (state != WALSNDSTATE_STREAMING &&
			state != WALSNDSTATE_STOPPING)
			continue;

		/* Must be synchronous */
		if (stby->sync_standby_priority == 0)
			continue;

		/* Must have a valid flush position */
		if (XLogRecPtrIsInvalid(stby->flush))
			continue;

		/* OK, it's a candidate */
		stby->walsnd_index = i;
		stby->is_me = (walsnd == MyWalSnd);
		n++;
	}

	/*
	 * In quorum mode, we return all the candidates.  In priority mode, if we
	 * have too many candidates then return only the num_sync ones of highest
	 * priority.
	 */
	if (SyncRepConfig->syncrep_method == SYNC_REP_PRIORITY &&
		n > SyncRepConfig->num_sync)
	{
		/* Sort by priority ... */
		qsort(*standbys, n, sizeof(SyncRepStandbyData),
			  standby_priority_comparator);
		/* ... then report just the first num_sync ones */
		n = SyncRepConfig->num_sync;
	}

	return n;
}

/*
 * qsort comparator to sort SyncRepStandbyData entries by priority
 */
static int
standby_priority_comparator(const void *a, const void *b)
{
	const SyncRepStandbyData *sa = (const SyncRepStandbyData *) a;
	const SyncRepStandbyData *sb = (const SyncRepStandbyData *) b;

	/* First, sort by increasing priority value */
	if (sa->sync_standby_priority != sb->sync_standby_priority)
		return sa->sync_standby_priority - sb->sync_standby_priority;

	/*
	 * We might have equal priority values; arbitrarily break ties by position
	 * in the WalSnd array.  (This is utterly bogus, since that is arrival
	 * order dependent, but there are regression tests that rely on it.)
	 */
	return sa->walsnd_index - sb->walsnd_index;
}


/*
 * Check if we are in the list of sync standbys, and if so, determine
 * priority sequence. Return priority if set, or zero to indicate that
 * we are not a potential sync standby.
 *
 * Compare the parameter SyncRepStandbyNames against the application_name
 * for this WALSender, or allow any name if we find a wildcard "*".
 */
static int
SyncRepGetStandbyPriority(void)
{
	const char *standby_name;
	int			priority;
	bool		found = false;

	/*
	 * Since synchronous cascade replication is not allowed, we always set the
	 * priority of cascading walsender to zero.
	 */
	if (am_cascading_walsender)
		return 0;

	if (!SyncStandbysDefined() || SyncRepConfig == NULL)
		return 0;

	standby_name = SyncRepConfig->member_names;
	for (priority = 1; priority <= SyncRepConfig->nmembers; priority++)
	{
		if (pg_strcasecmp(standby_name, application_name) == 0 ||
			strcmp(standby_name, "*") == 0)
		{
			found = true;
			break;
		}
		standby_name += strlen(standby_name) + 1;
	}

	if (!found)
		return 0;

	/*
	 * In quorum-based sync replication, all the standbys in the list have the
	 * same priority, one.
	 */
	return (SyncRepConfig->syncrep_method == SYNC_REP_PRIORITY) ? priority : 1;
}

/*
 * The checkpointer calls this as needed to update the shared
 * sync_standbys_status flag, so that backends don't remain permanently wedged
 * if synchronous_standby_names is unset.  It's safe to check the current value
 * without the lock, because it's only ever updated by one process.  But we
 * must take the lock to change it.
 */
void
SyncRepUpdateSyncStandbysDefined(void)
{
	bool		sync_standbys_defined = SyncStandbysDefined();

	if (sync_standbys_defined !=
		((WalSndCtl->sync_standbys_status & SYNC_STANDBY_DEFINED) != 0))
	{
		/*
		 * If synchronous_standby_names has been reset to empty, it's futile
		 * for backends to continue waiting.  Remember to wake them after we
		 * have flipped the status: a waiter rechecks and completes once it
		 * sees SYNC_STANDBY_DEFINED cleared.
		 */
		bool		wake_waiters = !sync_standbys_defined;

		LWLockAcquire(SyncRepLock, LW_EXCLUSIVE);

		/*
		 * Only consider sync rep active when standbys are defined.  Backends
		 * check this flag (locklessly) before waiting, so updating it under
		 * the lock prevents the race where a backend that hasn't reloaded its
		 * config would otherwise wait with no sync standby to release it.
		 */
		WalSndCtl->sync_standbys_status = SYNC_STANDBY_INIT |
			(sync_standbys_defined ? SYNC_STANDBY_DEFINED : 0);

		LWLockRelease(SyncRepLock);

		if (wake_waiters)
		{
			int			i;

			for (i = 0; i < NUM_SYNC_REP_WAIT_MODE; i++)
				SyncRepWakeupRelease(i, InvalidXLogRecPtr);
		}
	}
	else if ((WalSndCtl->sync_standbys_status & SYNC_STANDBY_INIT) == 0)
	{
		LWLockAcquire(SyncRepLock, LW_EXCLUSIVE);

		/*
		 * There is no need to wake waiters here: we only reach this path when
		 * SyncStandbysDefined() returns false, so no backend should be
		 * waiting.  See SyncRepWaitForLSN().
		 */
		Assert(!SyncStandbysDefined());

		/*
		 * Even with no sync standby defined, let readers know the sync
		 * standby data has been initialized.  Done once, hence the previous
		 * check on SYNC_STANDBY_INIT to avoid useless work.
		 */
		WalSndCtl->sync_standbys_status |= SYNC_STANDBY_INIT;

		LWLockRelease(SyncRepLock);
	}
}

/*
 * ===========================================================
 * Synchronous Replication functions executed by any process
 * ===========================================================
 */

bool
check_synchronous_standby_names(char **newval, void **extra, GucSource source)
{
	if (*newval != NULL && (*newval)[0] != '\0')
	{
		yyscan_t	scanner;
		int			parse_rc;
		SyncRepConfigData *pconf;

		/* Result of parsing is returned in one of these two variables */
		SyncRepConfigData *syncrep_parse_result = NULL;
		char	   *syncrep_parse_error_msg = NULL;

		/* Parse the synchronous_standby_names string */
		syncrep_scanner_init(*newval, &scanner);
		parse_rc = syncrep_yyparse(&syncrep_parse_result, &syncrep_parse_error_msg, scanner);
		syncrep_scanner_finish(scanner);

		if (parse_rc != 0 || syncrep_parse_result == NULL)
		{
			GUC_check_errcode(ERRCODE_SYNTAX_ERROR);
			if (syncrep_parse_error_msg)
				GUC_check_errdetail("%s", syncrep_parse_error_msg);
			else
				/* translator: %s is a GUC name */
				GUC_check_errdetail("\"%s\" parser failed.",
									"synchronous_standby_names");
			return false;
		}

		if (syncrep_parse_result->num_sync <= 0)
		{
			GUC_check_errmsg("number of synchronous standbys (%d) must be greater than zero",
							 syncrep_parse_result->num_sync);
			return false;
		}

		/* GUC extra value must be guc_malloc'd, not palloc'd */
		pconf = (SyncRepConfigData *)
			guc_malloc(LOG, syncrep_parse_result->config_size);
		if (pconf == NULL)
			return false;
		memcpy(pconf, syncrep_parse_result, syncrep_parse_result->config_size);

		*extra = pconf;

		/*
		 * We need not explicitly clean up syncrep_parse_result.  It, and any
		 * other cruft generated during parsing, will be freed when the
		 * current memory context is deleted.  (This code is generally run in
		 * a short-lived context used for config file processing, so that will
		 * not be very long.)
		 */
	}
	else
		*extra = NULL;

	return true;
}

void
assign_synchronous_standby_names(const char *newval, void *extra)
{
	SyncRepConfig = (SyncRepConfigData *) extra;
}

void
assign_synchronous_commit(int newval, void *extra)
{
	switch (newval)
	{
		case SYNCHRONOUS_COMMIT_REMOTE_WRITE:
			SyncRepWaitMode = SYNC_REP_WAIT_WRITE;
			break;
		case SYNCHRONOUS_COMMIT_REMOTE_FLUSH:
			SyncRepWaitMode = SYNC_REP_WAIT_FLUSH;
			break;
		case SYNCHRONOUS_COMMIT_REMOTE_APPLY:
			SyncRepWaitMode = SYNC_REP_WAIT_APPLY;
			break;
		default:
			SyncRepWaitMode = SYNC_REP_NO_WAIT;
			break;
	}
}
