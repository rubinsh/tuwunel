use std::{collections::BTreeMap, fmt::Debug, sync::Arc};

use futures::{StreamExt, future::join, stream::select};
use ruma::{EventId, OwnedEventId, RoomId, UserId, events::receipt::ReceiptThread, push::Action};
use serde::Serialize;
use tuwunel_core::{
	Error, Result, implement, trace,
	utils::{
		bytes::{escape_bytes, u64_from_bytes},
		stream::{BroadbandExt, ReadyExt, TryIgnore},
	},
	warn,
};
use tuwunel_database::{
	Deserialized, Ignore, IgnoreAll, Interfix, KeyBuf, Map, SEP, Txn,
	deserialize_from_slice as deserialize_key,
};
use tuwunel_matrix::{
	Event,
	pdu::{Count, PduCount, PduId, RawPduId},
};

use super::{
	Counters, Notified,
	counters::{counted_value, counter_key},
};

/// Per-thread unread counts: `(notification, highlight)` keyed by thread root.
type ThreadCounts = BTreeMap<OwnedEventId, (u64, u64)>;

/// Notified events past a read position: `(notification, highlight)` for the
/// main timeline and for each thread.
#[derive(Debug, Default)]
struct Unread {
	main: (u64, u64),
	threads: ThreadCounts,
}

/// Per-thread last-read counts keyed by thread root.
///
/// Sync compares each count against its window to tell whether a thread's zero
/// is news to the client.
type ThreadLastReads = BTreeMap<OwnedEventId, u64>;

/// One user's counts in one room, cleared by a write through a position.
///
/// An append stamps its event's own count, which commits with the event; a
/// receipt stamps a count taken under the user's notification counter lock.
#[derive(Clone, Copy, Debug)]
pub struct Reset<'a> {
	/// The user whose counts clear.
	pub user_id: &'a UserId,

	/// The room they clear in.
	pub room_id: &'a RoomId,

	/// The receipt's thread: `Main` clears the main timeline, `Thread` one
	/// thread, any other both and every thread.
	pub thread: &'a ReceiptThread,

	/// The position read through, stamped as the cleared timeline's last read.
	pub stamp: u64,
}

/// Reset the room's main-timeline notification counts.
///
/// The last-read stamp gates sync output; callers dispatch the badge refresh
/// after every reset.
#[implement(super::Service)]
pub async fn reset_notification_counts(&self, user_id: &UserId, room_id: &RoomId) {
	self.reset_notification_counts_for_thread(user_id, room_id, None, &ReceiptThread::Main)
		.await;
}

/// Dispatcher: route a receipt's `ReceiptThread` to the matching reset path.
///
/// `Unthreaded` clears all room and thread counts; `Main` clears only the
/// main-timeline counts; `Thread(id)` clears just that thread unless the
/// acknowledged event is the thread root. `None` denotes a non-receipt reset.
/// The reset is one write under the user's notification counter lock, stamped
/// with a count taken under it, so stamps reach the database in count order.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn reset_notification_counts_for_thread(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	acknowledged: Option<&EventId>,
	thread: &ReceiptThread,
) {
	if matches!(thread, ReceiptThread::Thread(root) if acknowledged == Some(root)) {
		return;
	}

	let counters = self
		.lock_counters([(room_id.to_owned(), user_id.to_owned())])
		.await;

	let stamp = self.services.globals.next_count();
	let reset = Reset { user_id, room_id, thread, stamp: *stamp };

	self.stage_reset(self.db.db.txn(), &counters, reset)
		.await
		.execute();

	drop(counters);
	self.clear_covered_pushes(reset);
}

/// Stages a reset into a write whose caller holds the user's notification
/// counter lock.
///
/// The counts zero and the stamp moves in that write, so they commit with
/// whatever else it carries; an unthreaded reset also deletes every thread's
/// counts and stamp. A thread key that fails to read is skipped, as a prefix
/// delete skips it.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self, txn, counters))]
pub async fn stage_reset(
	&self,
	txn: Txn,
	counters: &Counters,
	reset @ Reset { user_id, room_id, thread, .. }: Reset<'_>,
) -> Txn {
	debug_assert!(counters.covers(room_id, user_id), "the reset holds its counters");

	match thread {
		| ReceiptThread::Main => self.stage_room_reset(txn, reset),
		| ReceiptThread::Thread(root) => self.stage_thread_reset(txn, reset, root),
		| _ =>
			self.stage_thread_sweeps(self.stage_room_reset(txn, reset), user_id, room_id)
				.await,
	}
}

#[implement(super::Service)]
fn stage_room_reset(
	&self,
	mut txn: Txn,
	Reset { user_id, room_id, stamp, .. }: Reset<'_>,
) -> Txn {
	txn.put(&self.db.userroomid_notificationcount, (user_id, room_id), 0_u64);
	txn.put(&self.db.userroomid_highlightcount, (user_id, room_id), 0_u64);
	txn.put(&self.db.roomuserid_lastnotificationread, (room_id, user_id), stamp);
	txn
}

#[implement(super::Service)]
fn stage_thread_reset(
	&self,
	mut txn: Txn,
	Reset { user_id, room_id, stamp, .. }: Reset<'_>,
	root: &EventId,
) -> Txn {
	txn.put(&self.db.userroomid_notificationcount, (user_id, room_id, root), 0_u64);
	txn.put(&self.db.userroomid_highlightcount, (user_id, room_id, root), 0_u64);
	txn.put(&self.db.roomuserid_lastnotificationread, (room_id, user_id, root), stamp);
	txn
}

/// Stages the deletion of every thread's counts and stamp for this user and
/// room.
///
/// The `Interfix` prefix excludes the main rows.
#[implement(super::Service)]
async fn stage_thread_sweeps(&self, txn: Txn, user_id: &UserId, room_id: &RoomId) -> Txn {
	let userroom_prefix = (user_id, room_id, Interfix);
	let roomuser_prefix = (room_id, user_id, Interfix);

	let txn = stage_sweep(txn, &self.db.userroomid_notificationcount, &userroom_prefix).await;
	let txn = stage_sweep(txn, &self.db.userroomid_highlightcount, &userroom_prefix).await;

	stage_sweep(txn, &self.db.roomuserid_lastnotificationread, &roomuser_prefix).await
}

async fn stage_sweep<P>(txn: Txn, map: &Arc<Map>, prefix: &P) -> Txn
where
	P: Serialize + Debug + Sync,
{
	map.keys_prefix_raw(prefix)
		.ignore_err()
		.ready_fold(txn, |mut txn, key| {
			txn.del_raw(map, key);
			txn
		})
		.await
}

/// Drops the suppressed pushes a committed reset covers: those of the room
/// older than its stamp.
///
/// A self-membership event at the stamp keeps its alert. A thread reset drops
/// none, since the queue is kept per room.
#[implement(super::Service)]
pub fn clear_covered_pushes(&self, Reset { user_id, room_id, thread, stamp }: Reset<'_>) {
	if matches!(thread, ReceiptThread::Thread(_)) {
		return;
	}

	let removed = self.clear_suppressed_room(user_id, room_id, PduCount::Normal(stamp));

	if removed > 0 {
		trace!(?user_id, ?room_id, removed, "Cleared suppressed push events after read");
	}
}

/// Marks a receipt's thread scope read up to the receipt's event.
///
/// The counts keep the notified events after `read_up_to`, the receipt
/// event's PDU count, instead of dropping to zero: a user who read part of a
/// room still has the rest unread. Each scope's count can only go down; it
/// becomes the smaller of its stored value and the events counted after the
/// receipt, so a later receipt already stored for a scope still holds. An
/// unknown position (`None`) resets the scope.
///
/// A thread receipt acknowledging the thread's own root changes nothing.
///
/// `Unthreaded` covers the main timeline and every thread, `Main` the main
/// timeline, and `Thread(root)` that thread. The last-read stamps gate sync
/// output, so they take a new count like a reset's; callers dispatch the badge
/// refresh. An event still unread here sits behind that stamp, so a redaction
/// of it leaves it counted until the next read.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn read_notification_counts(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	acknowledged: Option<&EventId>,
	thread: &ReceiptThread,
	read_up_to: Option<u64>,
) {
	// The root sits before its replies, so a receipt on it reads none of them.
	if matches!(thread, ReceiptThread::Thread(root) if acknowledged == Some(root)) {
		return;
	}

	let Some(read_up_to) = read_up_to else {
		self.reset_notification_counts_for_thread(user_id, room_id, acknowledged, thread)
			.await;

		return;
	};

	// The append records and counts an event in one write under both classes, so
	// the recount sees each event either both recorded and counted or neither.
	let pair = (room_id.to_owned(), user_id.to_owned());
	let counters = self
		.lock_counter_classes([pair.clone()], [pair])
		.await;

	let unread = self
		.unread_after(user_id, room_id, read_up_to)
		.await;

	let stamp = self.services.globals.next_count();
	let reset = Reset { user_id, room_id, thread, stamp: *stamp };
	let after = |root: &EventId| {
		unread
			.threads
			.get(root)
			.copied()
			.unwrap_or_default()
	};

	let txn = self.db.db.txn();
	let txn = match thread {
		| ReceiptThread::Main =>
			self.stage_read_counts(txn, &counters, reset, None, unread.main)
				.await,
		| ReceiptThread::Thread(root) =>
			self.stage_read_counts(txn, &counters, reset, Some(root), after(root))
				.await,
		| _ => {
			let mut txn = self
				.stage_read_counts(txn, &counters, reset, None, unread.main)
				.await;

			for root in self
				.thread_notification_counts(user_id, room_id)
				.await
				.into_keys()
			{
				txn = self
					.stage_read_counts(txn, &counters, reset, Some(&root), after(&root))
					.await;
			}

			txn
		},
	};

	txn.execute();
	drop(counters);

	self.clear_read_pushes(user_id, room_id, thread, read_up_to)
		.await;
}

/// Stages one scope's counts lowered to `after`, the notified events past the
/// receipt, and its last-read stamp.
///
/// The scope is `thread_root`'s thread, or the main timeline without one. The
/// stamp makes sync send the new counts, zero included.
#[implement(super::Service)]
async fn stage_read_counts(
	&self,
	mut txn: Txn,
	counters: &Counters,
	Reset { user_id, room_id, stamp, .. }: Reset<'_>,
	thread_root: Option<&EventId>,
	after: (u64, u64),
) -> Txn {
	debug_assert!(counters.covers(room_id, user_id), "the read holds its counters");

	let (notifications, highlights) =
		(&self.db.userroomid_notificationcount, &self.db.userroomid_highlightcount);

	let key = counter_key(user_id, room_id, thread_root);
	let (notified, highlighted) = join(notifications.get(&key), highlights.get(&key)).await;
	let notified = counted_value(notified).min(after.0);
	let highlighted = counted_value(highlighted).min(after.1);

	match thread_root {
		| None => {
			txn.put(notifications, (user_id, room_id), notified);
			txn.put(highlights, (user_id, room_id), highlighted);
			txn.put(&self.db.roomuserid_lastnotificationread, (room_id, user_id), stamp);
		},
		| Some(root) => {
			txn.put(notifications, (user_id, room_id, root), notified);
			txn.put(highlights, (user_id, room_id, root), highlighted);
			txn.put(&self.db.roomuserid_lastnotificationread, (room_id, user_id, root), stamp);
		},
	}

	txn
}

/// Drops the deferred pushes a receipt reads: those at or before its event,
/// in its scope. An unthreaded receipt covers the whole room, a main receipt
/// the main timeline, and a thread receipt that thread; pushes past the
/// receipt or in another scope are still unread and stay queued.
#[implement(super::Service)]
async fn clear_read_pushes(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	thread: &ReceiptThread,
	read_up_to: u64,
) {
	let mut read = Vec::new();
	for pdu_id in self.suppressed_room_pdus(user_id, room_id) {
		if matches!(pdu_id.pdu_count(), Count::Normal(count) if count > read_up_to) {
			continue;
		}

		let in_scope = match thread {
			| ReceiptThread::Main => self.thread_of(&pdu_id).await.is_none(),
			| ReceiptThread::Thread(root) => self.thread_of(&pdu_id).await.as_ref() == Some(root),
			| _ => true,
		};

		if in_scope {
			read.push(pdu_id);
		}
	}

	let removed = self.clear_suppressed_room_pdus(user_id, room_id, &read);
	if removed > 0 {
		trace!(?user_id, ?room_id, removed, "Cleared suppressed push events after read");
	}
}

/// The thread an event belongs to; `None` for the main timeline, or when its
/// PDU is gone.
#[implement(super::Service)]
async fn thread_of(&self, pdu_id: &RawPduId) -> Option<OwnedEventId> {
	let pdu = self
		.services
		.timeline
		.get_pdu_from_id(pdu_id)
		.await
		.ok()?;

	self.services.threads.get_thread_id(&pdu).await
}

/// Counts the user's notified events in the room after PDU count
/// `read_up_to`, by thread scope.
///
/// Every notified event is recorded for `/notifications` with its push
/// actions, keyed by user and PDU count, so the events after a position are a
/// forward scan from it. An event whose PDU is gone counts in the main
/// timeline. The room missing a short id yields nothing unread.
#[implement(super::Service)]
async fn unread_after(&self, user_id: &UserId, room_id: &RoomId, read_up_to: u64) -> Unread {
	let Ok(shortroomid) = self.services.short.get_shortroomid(room_id).await else {
		return Unread::default();
	};

	let notified: Vec<(u64, Notified)> = self
		.get_notifications_after(user_id, read_up_to)
		.ready_filter(|(_, notified)| notified.sroomid == shortroomid)
		.collect()
		.await;

	let mut unread = Unread::default();
	for (count, notified) in notified {
		let pdu_id = PduId { shortroomid, count: count.into() };
		let thread = self.thread_of(&pdu_id.into()).await;
		let counts = match thread {
			| Some(root) => unread.threads.entry(root).or_default(),
			| None => &mut unread.main,
		};

		let raises = |raises: fn(&Action) -> bool| u64::from(notified.actions.iter().any(raises));
		counts.0 = counts
			.0
			.saturating_add(raises(Action::should_notify));
		counts.1 = counts
			.1
			.saturating_add(raises(Action::is_highlight));
	}

	unread
}

/// The room's unread notification count, main timeline and threads together.
#[implement(super::Service)]
pub async fn room_notification_count(&self, user_id: &UserId, room_id: &RoomId) -> u64 {
	let (main, threads) = join(
		self.notification_count(user_id, room_id),
		self.thread_notification_counts(user_id, room_id),
	)
	.await;

	threads
		.values()
		.fold(main, |total, &(notifications, _)| total.saturating_add(notifications))
}

#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self), ret(level = "trace"))]
pub async fn notification_count(&self, user_id: &UserId, room_id: &RoomId) -> u64 {
	let key = (user_id, room_id);
	self.db
		.userroomid_notificationcount
		.qry(&key)
		.await
		.deserialized()
		.unwrap_or(0)
}

/// Return the user's account-wide unread notification count.
///
/// Joined main and thread rows contribute to a saturating total. A row whose
/// key or count cannot be read is logged and contributes nothing.
#[implement(super::Service)]
#[tracing::instrument(level = "trace", skip(self), ret)]
pub async fn global_notification_count(&self, user_id: &UserId) -> u64 {
	self.joined_notification_count(user_id, false)
		.await
}

/// Return the user's account-wide unread count without thread replies.
///
/// Joined main rows contribute to a saturating total.
#[implement(super::Service)]
#[tracing::instrument(level = "trace", skip(self), ret)]
pub async fn global_main_notification_count(&self, user_id: &UserId) -> u64 {
	self.joined_notification_count(user_id, true)
		.await
}

#[implement(super::Service)]
async fn joined_notification_count(&self, user_id: &UserId, main_only: bool) -> u64 {
	self.db
		.userroomid_notificationcount
		.stream_prefix_raw(&(user_id, Interfix))
		.ignore_err()
		.ready_filter_map(|(key, count)| {
			if main_only && is_thread_key(key) {
				return None;
			}

			let count = u64_from_bytes(count)
				.inspect_err(|error| warn_unreadable(key, error))
				.ok()?;

			count.gt(&0).then(|| (KeyBuf::from(key), count))
		})
		.broad_filter_map(async |(key, count)| {
			let (_, room_id, _): (Ignore, &RoomId, IgnoreAll) = deserialize_key(&key)
				.inspect_err(|error| warn_unreadable(&key, error))
				.ok()?;

			self.services
				.state_cache
				.is_joined(user_id, room_id)
				.await
				.then_some(count)
		})
		.ready_fold(0_u64, u64::saturating_add)
		.await
}

/// Whether a count row is `(user, room, root)` rather than `(user, room)`.
/// `SEP` is never a UTF-8 byte, so it only occurs between key parts.
pub(super) fn is_thread_key(key: &[u8]) -> bool {
	key.iter()
		.filter(|&&byte| byte == SEP)
		.nth(1)
		.is_some()
}

fn warn_unreadable(key: &[u8], error: &Error) {
	// Stock release builds strip `debug_warn!`, and nothing else would show this row.
	warn!(key = %escape_bytes(key), %error, "Skipping unreadable notification count.");
}

#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self), ret(level = "trace"))]
pub async fn highlight_count(&self, user_id: &UserId, room_id: &RoomId) -> u64 {
	let key = (user_id, room_id);
	self.db
		.userroomid_highlightcount
		.qry(&key)
		.await
		.deserialized()
		.unwrap_or(0)
}

/// Per-thread `(notification, highlight)` counts for one room and user.
/// `Interfix` excludes the legacy 2-tuple main row from the scan; only
/// 3-tuple `(user, room, root)` rows match.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn thread_notification_counts(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
) -> ThreadCounts {
	let prefix = (user_id, room_id, Interfix);
	let notifications = self
		.db
		.userroomid_notificationcount
		.stream_prefix(&prefix)
		.ignore_err()
		.map(notification_kv);

	let highlights = self
		.db
		.userroomid_highlightcount
		.stream_prefix(&prefix)
		.ignore_err()
		.map(highlight_kv);

	select(notifications, highlights)
		.ready_fold(ThreadCounts::default(), merge_thread_count)
		.await
}

fn notification_kv(
	(key, notifications): ((&UserId, &RoomId, OwnedEventId), u64),
) -> (OwnedEventId, (u64, u64)) {
	(key.2, (notifications, 0))
}

fn highlight_kv(
	(key, highlights): ((&UserId, &RoomId, OwnedEventId), u64),
) -> (OwnedEventId, (u64, u64)) {
	(key.2, (0, highlights))
}

fn merge_thread_count(
	mut counts: ThreadCounts,
	(root, (notifications, highlights)): (OwnedEventId, (u64, u64)),
) -> ThreadCounts {
	let entry = counts.entry(root).or_default();
	entry.0 = entry.0.saturating_add(notifications);
	entry.1 = entry.1.saturating_add(highlights);
	counts
}

/// Whether the user has read past one notified event.
///
/// The room's main watermark covers every notification up to it, and a
/// notification in a thread is also read once that thread's watermark passes
/// it. `count` is the event's position, comparable with both.
#[implement(super::Service)]
#[tracing::instrument(
	level = "debug",
	skip(self, event),
	fields(
		event_id = %event.event_id(),
	),
)]
pub async fn notification_read<E>(&self, user_id: &UserId, event: &E, count: u64) -> bool
where
	E: Event,
{
	let room_id = event.room_id();
	let read_past = |last_read: Result<u64>| last_read.is_ok_and(|last_read| last_read >= count);

	let main_read = self
		.last_notification_read(user_id, room_id)
		.await;

	if read_past(main_read) {
		return true;
	}

	let Some(thread_root) = self.services.threads.get_thread_id(event).await else {
		return false;
	};

	let thread_read = self
		.last_thread_notification_read(user_id, room_id, &thread_root)
		.await;

	read_past(thread_read)
}

#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self), ret(level = "trace"))]
pub async fn last_notification_read(&self, user_id: &UserId, room_id: &RoomId) -> Result<u64> {
	let key = (room_id, user_id);
	self.db
		.roomuserid_lastnotificationread
		.qry(&key)
		.await
		.deserialized()
}

/// Read the last notification watermark for one thread.
///
/// Uses the same room, user and thread key as thread count resets.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self), ret(level = "trace"))]
pub async fn last_thread_notification_read(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	thread_root: &EventId,
) -> Result<u64> {
	let key = (room_id, user_id, thread_root);

	self.db
		.roomuserid_lastnotificationread
		.qry(&key)
		.await
		.deserialized()
}

/// Per-thread last-read counts for one room and user. `Interfix` keeps the
/// scan to 3-tuple `(room, user, root)` rows; the legacy 2-tuple main row
/// is excluded by construction and lives behind `last_notification_read`.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn thread_last_notification_reads(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
) -> ThreadLastReads {
	let prefix = (room_id, user_id, Interfix);
	self.db
		.roomuserid_lastnotificationread
		.stream_prefix(&prefix)
		.ignore_err()
		.map(|((_, _, root), count): ((Ignore, Ignore, OwnedEventId), u64)| (root, count))
		.collect()
		.await
}

#[implement(super::Service)]
pub async fn delete_room_notification_read(&self, room_id: &RoomId) -> Result {
	let key = (room_id, Interfix);
	self.db
		.roomuserid_lastnotificationread
		.keys_prefix_raw(&key)
		.ignore_err()
		.ready_for_each(|key| {
			trace!("Removing key: {key:?}");
			self.db
				.roomuserid_lastnotificationread
				.remove(key);
		})
		.await;

	Ok(())
}
