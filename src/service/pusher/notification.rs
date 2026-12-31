use std::{collections::BTreeMap, fmt::Debug};

use futures::{
	StreamExt,
	future::{join, join3},
	stream::select,
};
use ruma::{EventId, OwnedEventId, RoomId, UserId, events::receipt::ReceiptThread};
use serde::Serialize;
use tuwunel_core::{
	Result, implement,
	matrix::pdu::{Count, PduId, RawPduId},
	trace,
	utils::{
		stream::{BroadbandExt, ReadyExt, TryIgnore},
		u64_from_u8,
	},
};
use tuwunel_database::{
	Deserialized, Ignore, IgnoreAll, Interfix, KeyBuf, SEP,
	deserialize_from_slice as deserialize_key,
};

use super::{Notified, append::notify_and_highlight};

/// Per-thread unread counts: `(notification, highlight)` keyed by thread root.
type ThreadCounts = BTreeMap<OwnedEventId, (u64, u64)>;

/// Notified events past a read position: `(notification, highlight)` for the
/// main timeline and for each thread.
#[derive(Debug, Default)]
struct Unread {
	main: (u64, u64),
	threads: ThreadCounts,
}

/// Per-thread last-read counts keyed by thread root. Used by sync v3 to
/// gate emission of `unread_thread_notifications` to threads whose read
/// cursor advanced within the sync window.
type ThreadLastReads = BTreeMap<OwnedEventId, u64>;

/// Reset the room's main-timeline notification counts.
///
/// The last-read stamp gates sync output; callers dispatch the badge refresh
/// after every reset.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn reset_notification_counts(&self, user_id: &UserId, room_id: &RoomId) {
	let count = self.services.globals.next_count();

	let userroom_id = (user_id, room_id);

	self.reset_notification_count(room_id, user_id, userroom_id)
		.await;

	self.db
		.userroomid_highlightcount
		.put(userroom_id, 0_u64);

	let roomuser_id = (room_id, user_id);
	self.db
		.roomuserid_lastnotificationread
		.put(roomuser_id, *count);

	let removed = self.clear_suppressed_room(user_id, room_id);
	if removed > 0 {
		trace!(?user_id, ?room_id, removed, "Cleared suppressed push events after read");
	}
}

#[implement(super::Service)]
async fn reset_notification_count<K>(&self, room_id: &RoomId, user_id: &UserId, key: K)
where
	K: Serialize + Debug + Send + Sync,
{
	// The increment path is a read-modify-write under this lock; an unlocked
	// zero could land inside it and be overwritten by the stale sum.
	let _lock = self
		.notification_increment_mutex
		.lock(&(room_id.to_owned(), user_id.to_owned()))
		.await;

	self.db
		.userroomid_notificationcount
		.put(key, 0_u64);
}

/// Reset counts for a single thread within a room.
///
/// The last-read stamp gates sync output.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn reset_thread_notification_counts(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	thread_root: &EventId,
) {
	let count = self.services.globals.next_count();

	let userroom_thread = (user_id, room_id, thread_root);

	self.reset_notification_count(room_id, user_id, userroom_thread)
		.await;

	self.db
		.userroomid_highlightcount
		.put(userroom_thread, 0_u64);

	let roomuser_thread = (room_id, user_id, thread_root);
	self.db
		.roomuserid_lastnotificationread
		.put(roomuser_thread, *count);
}

/// Clear all per-thread notification state for this user and room.
///
/// The `Interfix` prefix excludes the main row. The notification-count sweep
/// runs under the increment mutex so a concurrent read-modify-write cannot
/// resurrect a cleared row.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn clear_all_thread_notification_counts(&self, user_id: &UserId, room_id: &RoomId) {
	let userroom_prefix = (user_id, room_id, Interfix);
	let roomuser_prefix = (room_id, user_id, Interfix);

	let highlights = self
		.db
		.userroomid_highlightcount
		.del_prefix(&userroom_prefix);

	let last_reads = self
		.db
		.roomuserid_lastnotificationread
		.del_prefix(&roomuser_prefix);

	let notifications = async {
		let _lock = self
			.notification_increment_mutex
			.lock(&(room_id.to_owned(), user_id.to_owned()))
			.await;

		self.db
			.userroomid_notificationcount
			.del_prefix(&userroom_prefix)
			.await;
	};

	join3(notifications, highlights, last_reads).await;
}

/// Dispatcher: route a receipt's `ReceiptThread` to the matching reset path.
///
/// `Unthreaded` clears all room and thread counts; `Main` clears only the
/// main-timeline counts; `Thread(id)` clears just that thread.
#[implement(super::Service)]
pub async fn reset_notification_counts_for_thread(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	thread: &ReceiptThread,
) {
	match thread {
		| ReceiptThread::Main =>
			self.reset_notification_counts(user_id, room_id)
				.await,
		| ReceiptThread::Thread(root) =>
			self.reset_thread_notification_counts(user_id, room_id, root)
				.await,
		| _ => {
			self.reset_notification_counts(user_id, room_id)
				.await;

			self.clear_all_thread_notification_counts(user_id, room_id)
				.await;
		},
	}
}

/// Marks a receipt's thread scope read up to the receipt's event.
///
/// The counts keep the notified events after `read_up_to`, the receipt
/// event's PDU count, instead of dropping to zero: a user who read part of a
/// room still has the rest unread. Each scope's count can only go down; it
/// becomes the smaller of its stored value and the events counted after the
/// receipt, so a later receipt already stored for a scope still holds. An
/// unknown position (`None`) clears the scope, as before.
///
/// `Unthreaded` covers the main timeline and every thread, `Main` the main
/// timeline, and `Thread(root)` that thread. The last-read stamps gate sync
/// output; callers dispatch the badge refresh.
#[implement(super::Service)]
#[tracing::instrument(level = "debug", skip(self))]
pub async fn read_notification_counts(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	thread: &ReceiptThread,
	read_up_to: Option<u64>,
) {
	let Some(read_up_to) = read_up_to else {
		self.reset_notification_counts_for_thread(user_id, room_id, thread)
			.await;

		return;
	};

	// The same locks as the append path, which records and counts an event
	// under them: the recount sees each event either both recorded and counted
	// or neither.
	let key = (room_id.to_owned(), user_id.to_owned());
	let _notification = self.notification_increment_mutex.lock(&key).await;
	let _highlight = self.highlight_increment_mutex.lock(&key).await;

	let unread = self
		.unread_after(user_id, room_id, read_up_to)
		.await;

	match thread {
		| ReceiptThread::Main =>
			self.lower_main_counts(user_id, room_id, unread.main)
				.await,
		| ReceiptThread::Thread(root) => {
			let after = unread
				.threads
				.get(root)
				.copied()
				.unwrap_or_default();
			self.lower_thread_counts(user_id, room_id, root, after)
				.await;
		},
		| _ => {
			self.lower_main_counts(user_id, room_id, unread.main)
				.await;

			for root in self
				.thread_notification_counts(user_id, room_id)
				.await
				.into_keys()
			{
				let after = unread
					.threads
					.get(&root)
					.copied()
					.unwrap_or_default();
				self.lower_thread_counts(user_id, room_id, &root, after)
					.await;
			}
		},
	}

	self.clear_read_pushes(user_id, room_id, thread, read_up_to)
		.await;
}

/// Lowers the main-timeline counts to `after`, the notified events past the
/// receipt, and stamps the read for sync. The caller holds the count locks.
#[implement(super::Service)]
async fn lower_main_counts(&self, user_id: &UserId, room_id: &RoomId, after: (u64, u64)) {
	let userroom_id = (user_id, room_id);
	let (notifications, highlights) = join(
		self.db
			.userroomid_notificationcount
			.qry(&userroom_id),
		self.db
			.userroomid_highlightcount
			.qry(&userroom_id),
	)
	.await;

	let notifications: u64 = notifications.deserialized().unwrap_or(0);
	let highlights: u64 = highlights.deserialized().unwrap_or(0);

	self.db
		.userroomid_notificationcount
		.put(userroom_id, notifications.min(after.0));

	self.db
		.userroomid_highlightcount
		.put(userroom_id, highlights.min(after.1));

	let count = self.services.globals.next_count();
	self.db
		.roomuserid_lastnotificationread
		.put((room_id, user_id), *count);
}

/// Lowers one thread's counts to `after`, the notified events past the
/// receipt, and stamps the read so sync sends the new counts, zero included,
/// as a thread receipt's reset does. The caller holds the count locks.
#[implement(super::Service)]
async fn lower_thread_counts(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	root: &EventId,
	after: (u64, u64),
) {
	let userroom_thread = (user_id, room_id, root);
	let (notifications, highlights) = join(
		self.db
			.userroomid_notificationcount
			.qry(&userroom_thread),
		self.db
			.userroomid_highlightcount
			.qry(&userroom_thread),
	)
	.await;

	let notifications = notifications
		.deserialized()
		.unwrap_or(0_u64)
		.min(after.0);

	let highlights = highlights
		.deserialized()
		.unwrap_or(0_u64)
		.min(after.1);

	self.db
		.userroomid_notificationcount
		.put(userroom_thread, notifications);

	self.db
		.userroomid_highlightcount
		.put(userroom_thread, highlights);

	let count = self.services.globals.next_count();
	self.db
		.roomuserid_lastnotificationread
		.put((room_id, user_id, root), *count);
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
		let id: PduId = pdu_id.into();
		if matches!(id.count, Count::Normal(count) if count > read_up_to) {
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

		let (notify, highlight) = notify_and_highlight(&notified.actions);
		let counts = match thread {
			| Some(root) => unread.threads.entry(root).or_default(),
			| None => &mut unread.main,
		};

		counts.0 = counts.0.saturating_add(u64::from(notify));
		counts.1 = counts.1.saturating_add(u64::from(highlight));
	}

	unread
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

/// Return the user's account-wide unread notification count.
///
/// Joined main and thread rows contribute to a saturating total.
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
			let count = u64_from_u8(count);

			(count > 0 && !(main_only && is_thread_key(key))).then(|| (KeyBuf::from(key), count))
		})
		.broad_filter_map(async |(key, count)| {
			let (_, room_id, _): (Ignore, &RoomId, IgnoreAll) =
				deserialize_key(&key).expect("notification count key");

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
