//! Deferred push suppression queues.
//!
//! Stores suppressed push events in memory until they can be flushed. This is
//! intentionally in-memory only: suppressed events are discarded on restart.

use std::{
	collections::{HashMap, HashSet, VecDeque},
	sync::{Mutex, MutexGuard},
	time::{Duration, Instant},
};

use ruma::{OwnedRoomId, OwnedUserId, RoomId, UserId};
use tuwunel_core::{
	Error, debug, implement, trace,
	utils::{self, MutexExt},
};
use tuwunel_matrix::pdu::{PduCount, RawPduId};

const SUPPRESSED_MAX_EVENTS_PER_ROOM: usize = 512;
const SUPPRESSED_MAX_EVENTS_PER_PUSHKEY: usize = 4096;
const SUPPRESSED_MAX_ROOMS_PER_PUSHKEY: usize = 256;

/// The PDUs suppressed for one pusher, grouped by room.
///
/// The PDUs of one room are listed in the order they were withheld in and the
/// rooms themselves are unordered; the flush admits a room's PDUs in that
/// order but sends a few at a time, so delivery order is not promised.
pub type SuppressedRooms = Vec<(OwnedRoomId, Vec<RawPduId>)>;

/// The suppressed PDUs of every pusher a user owns, keyed by pushkey.
///
/// This is the shape a whole-user flush drains.
pub type SuppressedPushes = Vec<(String, SuppressedRooms)>;

type Queues = HashMap<OwnedUserId, HashMap<String, PushkeyQueue>>;

#[derive(Default)]
pub(super) struct SuppressedQueue {
	inner: Mutex<Queues>,
}

#[derive(Default)]
struct PushkeyQueue {
	rooms: HashMap<OwnedRoomId, VecDeque<SuppressedEvent>>,
	total_events: usize,

	/// Until when no flush sends the queue, as the push service asked with a
	/// `Retry-After`.
	held_until: Option<Instant>,
}

#[derive(Clone, Debug)]
struct SuppressedEvent {
	pdu_id: RawPduId,
	_inserted_at_ms: u64,
}

impl SuppressedQueue {
	fn drain_room(queue: VecDeque<SuppressedEvent>) -> Vec<RawPduId> {
		queue
			.into_iter()
			.map(|event| event.pdu_id)
			.collect()
	}

	fn drop_one_front(queue: &mut VecDeque<SuppressedEvent>, total_events: &mut usize) -> bool {
		if queue.pop_front().is_some() {
			*total_events = total_events.saturating_sub(1);
			return true;
		}

		false
	}
}

/// Enqueue a PDU for later push delivery when suppression is active.
#[implement(super::Service)]
pub fn queue_suppressed_push(
	&self,
	user_id: &UserId,
	pushkey: &str,
	room_id: &RoomId,
	pdu_id: RawPduId,
) -> bool {
	self.queue_suppressed(user_id, pushkey, room_id, pdu_id, None)
}

/// Puts back a PDU a flush failed to push, holding the pushkey's queue back
/// for as long as the push service asked to wait.
///
/// The wait is capped at `sending.retry_backoff_limit`, as the sender's own
/// hold is, and set under the same lock as the PDU, so no flush takes one
/// without the other. It returns whether the PDU was queued again.
#[implement(super::Service)]
pub fn requeue_suppressed_push(
	&self,
	user_id: &UserId,
	pushkey: &str,
	room_id: &RoomId,
	pdu_id: RawPduId,
	error: &Error,
) -> bool {
	let limit = Duration::from_secs(self.services.config.sending.retry_backoff_limit);
	let held_until = error
		.retry_after()
		.and_then(|wait| Instant::now().checked_add(wait.min(limit)));

	self.queue_suppressed(user_id, pushkey, room_id, pdu_id, held_until)
}

/// Enqueues a PDU, holding the pushkey's queue until `held_until` when given.
///
/// A longer hold already in place stays.
#[implement(super::Service)]
fn queue_suppressed(
	&self,
	user_id: &UserId,
	pushkey: &str,
	room_id: &RoomId,
	pdu_id: RawPduId,
	held_until: Option<Instant>,
) -> bool {
	let mut inner = self.suppressed.lock();
	let user_entry = inner.entry(user_id.to_owned()).or_default();
	let push_entry = user_entry.entry(pushkey.to_owned()).or_default();

	push_entry.held_until = push_entry.held_until.max(held_until);

	if !push_entry.rooms.contains_key(room_id)
		&& push_entry.rooms.len() >= SUPPRESSED_MAX_ROOMS_PER_PUSHKEY
	{
		debug!(
			?user_id,
			?room_id,
			pushkey,
			max_rooms = SUPPRESSED_MAX_ROOMS_PER_PUSHKEY,
			"Suppressed push queue full (rooms); dropping event"
		);
		return false;
	}

	let queue = push_entry
		.rooms
		.entry(room_id.to_owned())
		.or_default();

	if queue
		.back()
		.is_some_and(|event| event.pdu_id == pdu_id)
	{
		trace!(?user_id, ?room_id, pushkey, "Suppressed push event is duplicate; skipping");
		return false;
	}

	if push_entry.total_events >= SUPPRESSED_MAX_EVENTS_PER_PUSHKEY && queue.is_empty() {
		debug!(
			?user_id,
			?room_id,
			pushkey,
			max_events = SUPPRESSED_MAX_EVENTS_PER_PUSHKEY,
			"Suppressed push queue full (total); dropping event"
		);
		return false;
	}

	while queue.len() >= SUPPRESSED_MAX_EVENTS_PER_ROOM
		|| push_entry.total_events >= SUPPRESSED_MAX_EVENTS_PER_PUSHKEY
	{
		if !SuppressedQueue::drop_one_front(queue, &mut push_entry.total_events) {
			break;
		}
	}

	queue.push_back(SuppressedEvent {
		pdu_id,
		_inserted_at_ms: utils::millis_since_unix_epoch(),
	});
	push_entry.total_events = push_entry.total_events.saturating_add(1);

	true
}

/// Whether a pushkey's queue is held back from flushes now.
///
/// A pushkey with nothing queued, or whose hold has lapsed, is not held.
#[implement(super::Service)]
pub fn suppressed_held(&self, user_id: &UserId, pushkey: &str) -> bool {
	self.suppressed
		.lock()
		.get(user_id)
		.and_then(|user| user.get(pushkey))
		.is_some_and(|queue| queue.held(Instant::now()))
}

/// Take the queue lock, adopting a poisoned one.
///
/// Every write moves a pushkey's total in step with its queues, so a poisoned
/// lock still guards totals that match. The queues are only a best-effort
/// buffer that a restart discards.
#[implement(SuppressedQueue)]
#[inline]
fn lock(&self) -> MutexGuard<'_, Queues> { self.inner.lock_adopting() }

/// Take and remove all suppressed PDUs for a given user + pushkey.
///
/// A held queue stays where it is, and nothing is taken.
#[implement(super::Service)]
pub fn take_suppressed_for_pushkey(&self, user_id: &UserId, pushkey: &str) -> SuppressedRooms {
	let mut inner = self.suppressed.lock();
	let Some(user_entry) = inner.get_mut(user_id) else {
		return Vec::new();
	};

	if user_entry
		.get(pushkey)
		.is_some_and(|queue| queue.held(Instant::now()))
	{
		return Vec::new();
	}

	let Some(push_entry) = user_entry.remove(pushkey) else {
		return Vec::new();
	};

	if user_entry.is_empty() {
		inner.remove(user_id);
	}

	push_entry
		.rooms
		.into_iter()
		.map(|(room_id, queue)| (room_id, SuppressedQueue::drain_room(queue)))
		.collect()
}

/// Take and remove all suppressed PDUs for a given user across all pushkeys.
///
/// A held pushkey's queue stays where it is.
#[implement(super::Service)]
pub fn take_suppressed_for_user(&self, user_id: &UserId) -> SuppressedPushes {
	let mut inner = self.suppressed.lock();
	let Some(user_entry) = inner.get_mut(user_id) else {
		return Vec::new();
	};

	let now = Instant::now();
	let ready: SuppressedPushes = user_entry
		.extract_if(|_, queue| !queue.held(now))
		.map(|(pushkey, queue)| {
			let rooms = queue
				.rooms
				.into_iter()
				.map(|(room_id, q)| (room_id, SuppressedQueue::drain_room(q)))
				.collect();
			(pushkey, rooms)
		})
		.collect();

	if user_entry.is_empty() {
		inner.remove(user_id);
	}

	ready
}

/// Clear a room's suppressed PDUs older than `before`, across all pushkeys.
///
/// A PDU at or past the bound stays queued, so a reset clears only what it
/// covers.
#[implement(super::Service)]
pub fn clear_suppressed_room(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	before: PduCount,
) -> usize {
	self.suppressed
		.clear_room(user_id, room_id, |pdu_id| pdu_id.pdu_count() < before)
}

/// The room's suppressed PDUs, across all pushkeys, each once.
#[implement(super::Service)]
pub fn suppressed_room_pdus(&self, user_id: &UserId, room_id: &RoomId) -> Vec<RawPduId> {
	let inner = self.suppressed.lock();
	let mut seen = HashSet::new();

	inner
		.get(user_id)
		.into_iter()
		.flat_map(HashMap::values)
		.filter_map(|push_entry| push_entry.rooms.get(room_id))
		.flatten()
		.map(|event| event.pdu_id)
		.filter(|pdu_id| seen.insert(*pdu_id))
		.collect()
}

/// Clear the given suppressed PDUs of a room, across all pushkeys, keeping the
/// rest.
#[implement(super::Service)]
pub fn clear_suppressed_room_pdus(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	read: &[RawPduId],
) -> usize {
	self.suppressed
		.clear_room(user_id, room_id, |pdu_id| read.contains(pdu_id))
}

/// Removes the room's PDUs that `covered` selects from every pushkey.
///
/// A pushkey left with no room is pruned, and the count returned is of the
/// PDUs removed.
#[implement(SuppressedQueue)]
fn clear_room(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	covered: impl Fn(&RawPduId) -> bool,
) -> usize {
	let mut inner = self.lock();
	let Some(user_entry) = inner.get_mut(user_id) else {
		return 0;
	};

	let mut removed: usize = 0;
	user_entry.retain(|_, push_entry| {
		removed = removed.saturating_add(push_entry.clear_room(room_id, &covered));
		!push_entry.rooms.is_empty()
	});

	if user_entry.is_empty() {
		inner.remove(user_id);
	}

	removed
}

#[implement(PushkeyQueue)]
#[inline]
fn held(&self, now: Instant) -> bool { self.held_until.is_some_and(|until| until > now) }

/// The pushkey-wide total drops with the room's queue, since it caps every
/// room's queue for the pushkey together.
#[implement(PushkeyQueue)]
fn clear_room(&mut self, room_id: &RoomId, covered: impl Fn(&RawPduId) -> bool) -> usize {
	let Some(queue) = self.rooms.get_mut(room_id) else {
		return 0;
	};

	let held = queue.len();

	queue.retain(|event| !covered(&event.pdu_id));

	let removed = held.saturating_sub(queue.len());

	if queue.is_empty() {
		self.rooms.remove(room_id);
	}

	self.total_events = self.total_events.saturating_sub(removed);
	removed
}

/// Clear suppressed PDUs for a specific pushkey.
#[implement(super::Service)]
pub fn clear_suppressed_pushkey(&self, user_id: &UserId, pushkey: &str) -> usize {
	let mut inner = self.suppressed.lock();
	let Some(user_entry) = inner.get_mut(user_id) else {
		return 0;
	};

	let removed = user_entry
		.remove(pushkey)
		.map(|queue| queue.total_events)
		.unwrap_or(0);

	if user_entry.is_empty() {
		inner.remove(user_id);
	}

	removed
}

/// Snapshot the suppressed events for one pusher without draining them.
///
/// Ownership lets callers inspect the snapshot without holding the queue lock.
#[implement(super::Service)]
pub fn suppressed_for_pushkey(
	&self,
	user_id: &UserId,
	pushkey: &str,
) -> impl Iterator<Item = (OwnedRoomId, RawPduId)> + use<> {
	self.suppressed
		.lock()
		.get(user_id)
		.and_then(|user| user.get(pushkey))
		.into_iter()
		.flat_map(|queue| queue.rooms.iter())
		.flat_map(|(room, events)| {
			events
				.iter()
				.map(move |event| (room.clone(), event.pdu_id))
		})
		.collect::<Vec<_>>()
		.into_iter()
}

#[cfg(test)]
mod tests {
	use ruma::{RoomId, UserId};
	use tuwunel_matrix::pdu::{Count, PduId, RawPduId};

	use super::{SuppressedEvent, SuppressedQueue};

	const ROOM: &str = "!room:example.org";
	const OTHER_ROOM: &str = "!other:example.org";
	const USER: &str = "@reader:example.org";

	fn pdu_id(count: u64) -> RawPduId {
		PduId {
			shortroomid: 7,
			count: Count::Normal(count),
		}
		.into()
	}

	fn queued(pushkeys: &[&str], rooms: &[(&str, &[u64])]) -> SuppressedQueue {
		let queue = SuppressedQueue::default();
		{
			let mut inner = queue.lock();
			let user_entry = inner
				.entry(UserId::parse(USER).unwrap())
				.or_default();

			for pushkey in pushkeys {
				let push_entry = user_entry
					.entry((*pushkey).to_owned())
					.or_default();
				for (room, counts) in rooms {
					let events = counts.iter().map(|&count| SuppressedEvent {
						pdu_id: pdu_id(count),
						_inserted_at_ms: 0,
					});

					push_entry
						.rooms
						.entry(RoomId::parse(*room).unwrap())
						.or_default()
						.extend(events);

					push_entry.total_events = push_entry
						.total_events
						.saturating_add(counts.len());
				}
			}
		}

		queue
	}

	fn remaining(queue: &SuppressedQueue, pushkey: &str, room: &str) -> Vec<RawPduId> {
		queue
			.lock()
			.get(&UserId::parse(USER).unwrap())
			.and_then(|user_entry| user_entry.get(pushkey))
			.and_then(|push_entry| {
				push_entry
					.rooms
					.get(&RoomId::parse(room).unwrap())
			})
			.map(|events| events.iter().map(|event| event.pdu_id).collect())
			.unwrap_or_default()
	}

	/// A read drops only the pushes it covers, on every pushkey; the rest of
	/// the room, and other rooms, stay queued.
	#[test]
	fn partial_read_keeps_later_pushes() {
		let queue = queued(&["phone", "laptop"], &[(ROOM, &[10, 20, 30]), (OTHER_ROOM, &[15])]);
		let user = UserId::parse(USER).unwrap();
		let room = RoomId::parse(ROOM).unwrap();

		let read = [pdu_id(10), pdu_id(20)];
		let removed = queue.clear_room(&user, &room, |id| read.contains(id));

		assert_eq!(removed, 4);
		for pushkey in ["phone", "laptop"] {
			assert_eq!(remaining(&queue, pushkey, ROOM), vec![pdu_id(30)]);
			assert_eq!(remaining(&queue, pushkey, OTHER_ROOM), vec![pdu_id(15)]);
		}
	}

	/// A full read leaves nothing of the room, and no empty entries behind.
	#[test]
	fn full_read_clears_the_room() {
		let queue = queued(&["phone"], &[(ROOM, &[10, 20])]);
		let user = UserId::parse(USER).unwrap();
		let room = RoomId::parse(ROOM).unwrap();

		assert_eq!(queue.clear_room(&user, &room, |_| true), 2);
		assert!(queue.lock().is_empty());
	}
}
