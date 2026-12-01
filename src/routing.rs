//! Channel-addressed documents and interest-filtered change streams.
//!
//! Every document that fans out to clients carries its route in `_id`
//! (`{appId}:r:{code}`, `{appId}:p:{uid}`, `{appId}:b:{board}:{period}:{uid}`).
//! `documentKey._id` is present on every change event (inserts, updates,
//! deletes) and MongoDB evaluates predicates on it inside the oplog scan, before
//! it performs any `updateLookup` or pre-image fetch. Each node therefore asks
//! MongoDB only for the rooms, boards, and apps its own players watch: per-node
//! cost (database reads, network, decoding) tracks local interest instead of
//! global write volume.
//!
//! Insert-only collections (`messages`, `signals`, `ephemeral`) are filtered on
//! `fullDocument` fields, which MongoDB also pushes into the oplog scan for
//! inserts. Low-volume control collections (`room_hooks`, `room_rules`, `profiles`) are
//! watched by every node, because every node caches what they hold.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use bson::{Bson, Document, doc};
use mongodb::change_stream::event::ResumeToken;

pub const ROOMS: &str = "rooms";
pub const PRESENCE: &str = "presence";
pub const SCORES: &str = "scores";
pub const MESSAGES: &str = "messages";
pub const SIGNALS: &str = "signals";
pub const EPHEMERAL: &str = "ephemeral";
pub const ROOM_HOOKS: &str = "room_hooks";
pub const ROOM_RULES: &str = "room_rules";
pub const PROFILES: &str = "profiles";

const WATCHED_OPS: [&str; 4] = ["insert", "update", "replace", "delete"];

/// Escapes `:` and `%` so composite keys stay injective and prefix ranges stay exact.
fn esc(part: &str) -> Cow<'_, str> {
    if part.contains([':', '%']) {
        Cow::Owned(part.replace('%', "%25").replace(':', "%3A"))
    } else {
        Cow::Borrowed(part)
    }
}

fn unesc(part: &str) -> String {
    part.replace("%3A", ":").replace("%25", "%")
}

pub fn room_id(app_id: &str, code: &str) -> String {
    format!("{}:r:{}", esc(app_id), esc(code))
}

pub fn presence_id(app_id: &str, uid: &str) -> String {
    format!("{}:p:{}", esc(app_id), esc(uid))
}

pub fn profile_id(app_id: &str, uid: &str) -> String {
    format!("{}:u:{}", esc(app_id), esc(uid))
}

pub fn score_id(app_id: &str, board: &str, period: &str, uid: &str) -> String {
    format!(
        "{}:b:{}:{}:{}",
        esc(app_id),
        esc(board),
        esc(period),
        esc(uid)
    )
}

/// `(appId, uid)` from a presence `_id`; lets TTL deletes (which carry no
/// document) still be routed to the right app.
pub fn parse_presence_id(id: &str) -> Option<(String, String)> {
    let mut parts = id.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(app), Some("p"), Some(uid), None) => Some((unesc(app), unesc(uid))),
        _ => None,
    }
}

/// Every key starting with `prefix` (which always ends in `:`): `[prefix, prefix with ':' → ';')`.
fn prefix_range(prefix: String) -> Document {
    let mut upper = prefix.clone();
    upper.pop();
    upper.push(';');
    doc! { "documentKey._id": { "$gte": prefix, "$lt": upper } }
}

/// What one app's local subscribers need from the change stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppInterest {
    pub all_rooms: bool,
    pub rooms: BTreeSet<String>,
    pub presence: bool,
    pub all_boards: bool,
    pub boards: BTreeSet<String>,
    pub all_channels: bool,
    pub channels: BTreeSet<String>,
    pub users: bool,
}

impl AppInterest {
    fn add_channel(&mut self, channel: &str) {
        if let Some(code) = channel.strip_prefix("room:") {
            // Room channels carry room docs, room chat, relayed broadcasts, and presence.
            self.rooms.insert(code.to_string());
            self.channels.insert(channel.to_string());
            self.presence = true;
        } else if channel.starts_with("lobby:") {
            self.all_rooms = true;
            self.channels.insert(channel.to_string());
        } else if let Some(board) = channel.strip_prefix("board:") {
            self.boards.insert(board.to_string());
        } else if channel == "presence" {
            self.presence = true;
        } else if channel == "profiles" {
            // Every node already watches all profile changes (see `routes`).
        } else if channel.starts_with("user:") {
            self.users = true;
        } else {
            self.channels.insert(channel.to_string());
        }
    }

    fn covers(&self, other: &Self) -> bool {
        fn set_covers(
            all: bool,
            mine: &BTreeSet<String>,
            o_all: bool,
            o: &BTreeSet<String>,
        ) -> bool {
            all || (!o_all && o.is_subset(mine))
        }
        set_covers(self.all_rooms, &self.rooms, other.all_rooms, &other.rooms)
            && set_covers(
                self.all_boards,
                &self.boards,
                other.all_boards,
                &other.boards,
            )
            && set_covers(
                self.all_channels,
                &self.channels,
                other.all_channels,
                &other.channels,
            )
            && (self.presence || !other.presence)
            && (self.users || !other.users)
    }

    fn merge(&mut self, other: &Self) {
        self.all_rooms |= other.all_rooms;
        self.all_boards |= other.all_boards;
        self.all_channels |= other.all_channels;
        self.presence |= other.presence;
        self.users |= other.users;
        self.rooms.extend(other.rooms.iter().cloned());
        self.boards.extend(other.boards.iter().cloned());
        self.channels.extend(other.channels.iter().cloned());
    }

    fn normalize(&mut self) {
        if self.all_rooms {
            self.rooms.clear();
        }
        if self.all_boards {
            self.boards.clear();
        }
        if self.all_channels {
            self.channels.clear();
        }
    }
}

/// The change-stream subscription of one node: either everything, or exactly the
/// apps, rooms, boards, and channels it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamFilter {
    All,
    Interest(BTreeMap<String, AppInterest>),
}

impl StreamFilter {
    /// Builds a bounded filter from `(appId, channel)` interest keys. Past
    /// `max_keys` exact keys per kind, that kind widens to whole apps; past
    /// `max_keys` apps, the node watches everything. The filter is always a
    /// superset of what subscribers need, so widening only costs efficiency.
    pub fn from_channels<'a>(
        keys: impl IntoIterator<Item = (&'a str, &'a str)>,
        max_keys: usize,
    ) -> Self {
        let mut apps: BTreeMap<String, AppInterest> = BTreeMap::new();
        for (app, channel) in keys {
            apps.entry(app.to_string())
                .or_default()
                .add_channel(channel);
        }
        Self::Interest(apps).bounded(max_keys)
    }

    fn bounded(self, max_keys: usize) -> Self {
        let Self::Interest(mut apps) = self else {
            return self;
        };
        if apps.len() > max_keys {
            return Self::All;
        }
        let total = |f: fn(&AppInterest) -> usize| apps.values().map(f).sum::<usize>();
        let widen_rooms = total(|a| a.rooms.len()) > max_keys;
        let widen_boards = total(|a| a.boards.len()) > max_keys;
        let widen_channels = total(|a| a.channels.len()) > max_keys;
        for app in apps.values_mut() {
            app.all_rooms |= widen_rooms && !app.rooms.is_empty();
            app.all_boards |= widen_boards && !app.boards.is_empty();
            app.all_channels |= widen_channels && !app.channels.is_empty();
            app.normalize();
        }
        Self::Interest(apps)
    }

    pub fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::All, _) => true,
            (Self::Interest(_), Self::All) => false,
            (Self::Interest(mine), Self::Interest(theirs)) => theirs
                .iter()
                .all(|(app, want)| mine.get(app).is_some_and(|have| have.covers(want))),
        }
    }

    pub fn union(&self, other: &Self, max_keys: usize) -> Self {
        match (self, other) {
            (Self::Interest(a), Self::Interest(b)) => {
                let mut apps = a.clone();
                for (app, want) in b {
                    apps.entry(app.clone()).or_default().merge(want);
                }
                Self::Interest(apps).bounded(max_keys)
            }
            _ => Self::All,
        }
    }

    /// Exact keys this filter sends to MongoDB (a gauge for operators).
    pub fn key_count(&self) -> usize {
        match self {
            Self::All => 0,
            Self::Interest(apps) => apps
                .values()
                .map(|a| a.rooms.len() + a.boards.len() + a.channels.len() + 1)
                .sum(),
        }
    }

    /// The part of this filter one feed needs, so interest that only matters to
    /// the other feed never forces this one to rebuild.
    pub fn for_feed(&self, feed: Feed) -> Self {
        let (Self::Interest(apps), Feed::Rooms) = (self, feed) else {
            return self.clone();
        };
        Self::Interest(
            apps.iter()
                .filter(|(_, a)| a.all_rooms || !a.rooms.is_empty())
                .map(|(app, a)| {
                    let rooms_only = AppInterest {
                        all_rooms: a.all_rooms,
                        rooms: a.rooms.clone(),
                        ..AppInterest::default()
                    };
                    (app.clone(), rooms_only)
                })
                .collect(),
        )
    }

    /// The `$changeStream` pipeline for one feed. `anchor` is the event being
    /// resumed after: MongoDB refuses to resume if the filter would exclude it.
    pub fn pipeline(&self, feed: Feed, anchor: Option<&Anchor>) -> Vec<Document> {
        let anchor = anchor.map(|a| doc! { "ns.coll": &a.coll, "documentKey._id": a.id.clone() });

        // Stage 1 never references fullDocument, so MongoDB evaluates it in the
        // oplog scan, before post-image or updateLookup reads.
        let mut stages = vec![doc! { "$match": { "$or": [
            { "operationType": "invalidate" },
            { "operationType": { "$in": WATCHED_OPS.to_vec() }, "$or": self.routes(feed, anchor.clone()) },
        ] } }];

        match feed {
            Feed::Rooms => {
                // Dispatch only diffs membership from the pre-image.
                stages.push(
                    doc! { "$unset": ["updateDescription", "fullDocumentBeforeChange.state"] },
                );
            }
            Feed::Activity => {
                // Presence heartbeats only extend the lease; `rev` changes only when
                // a visible field does, so renewals never leave the database.
                stages.push(doc! { "$match": { "$nor": [{
                    "ns.coll": PRESENCE,
                    "operationType": "update",
                    "updateDescription.updatedFields.rev": { "$exists": false },
                }] } });
                if let Some(inserts) = self.insert_routes(anchor) {
                    stages.push(doc! { "$match": { "$or": inserts } });
                }
                stages.push(doc! { "$unset": "updateDescription" });
            }
        }
        stages
    }

    /// Stage-1 branches: collection plus `documentKey._id` routes.
    fn routes(&self, feed: Feed, anchor: Option<Document>) -> Vec<Document> {
        let mut branches = Vec::new();
        match (self, feed) {
            (Self::All, Feed::Rooms) => branches.push(doc! { "ns.coll": ROOMS }),
            (Self::All, Feed::Activity) => branches.push(doc! {
                "ns.coll": { "$in": [PRESENCE, SCORES, MESSAGES, SIGNALS, EPHEMERAL, ROOM_HOOKS, ROOM_RULES, PROFILES] }
            }),
            (Self::Interest(apps), Feed::Rooms) => {
                let mut room_ids = Vec::new();
                for (app, want) in apps {
                    if want.all_rooms {
                        branches.push(with_coll(ROOMS, prefix_range(format!("{}:r:", esc(app)))));
                    } else {
                        room_ids.extend(want.rooms.iter().map(|c| room_id(app, c)));
                    }
                }
                if !room_ids.is_empty() {
                    branches
                        .push(doc! { "ns.coll": ROOMS, "documentKey._id": { "$in": room_ids } });
                }
            }
            (Self::Interest(apps), Feed::Activity) => {
                branches.push(doc! { "ns.coll": { "$in": [ROOM_HOOKS, ROOM_RULES, PROFILES] } });
                branches.push(doc! {
                    "ns.coll": { "$in": [MESSAGES, SIGNALS, EPHEMERAL] },
                    "operationType": "insert",
                });
                for (app, want) in apps {
                    let app = esc(app);
                    if want.presence {
                        branches.push(with_coll(PRESENCE, prefix_range(format!("{app}:p:"))));
                    }
                    if want.all_boards {
                        branches.push(with_coll(SCORES, prefix_range(format!("{app}:b:"))));
                    }
                    for board in &want.boards {
                        branches.push(with_coll(
                            SCORES,
                            prefix_range(format!("{app}:b:{}:", esc(board))),
                        ));
                    }
                }
            }
        }
        branches.extend(anchor);
        if branches.is_empty() {
            // `$or` must be non-empty; this branch matches nothing.
            branches.push(doc! { "ns.coll": { "$in": Vec::<&str>::new() } });
        }
        branches
    }

    /// Precise routes for insert-only collections, evaluated on `fullDocument`
    /// (which MongoDB also pushes into the oplog scan for inserts).
    fn insert_routes(&self, anchor: Option<Document>) -> Option<Vec<Document>> {
        let Self::Interest(apps) = self else {
            return None;
        };
        let mut routes = vec![doc! { "ns.coll": { "$nin": [MESSAGES, SIGNALS, EPHEMERAL] } }];
        for (app, want) in apps {
            if want.all_channels {
                routes.push(doc! { "ns.coll": MESSAGES, "fullDocument.appId": app });
            } else if !want.channels.is_empty() {
                routes.push(doc! {
                    "ns.coll": MESSAGES,
                    "fullDocument.appId": app,
                    "fullDocument.channel": { "$in": want.channels.iter().collect::<Vec<_>>() },
                });
            }
            if want.all_rooms {
                routes.push(doc! { "ns.coll": EPHEMERAL, "fullDocument.appId": app });
            } else if !want.rooms.is_empty() {
                routes.push(doc! {
                    "ns.coll": EPHEMERAL,
                    "fullDocument.appId": app,
                    "fullDocument.roomCode": { "$in": want.rooms.iter().collect::<Vec<_>>() },
                });
            }
            if want.users {
                routes.push(doc! { "ns.coll": SIGNALS, "fullDocument.appId": app });
            }
        }
        routes.extend(anchor);
        Some(routes)
    }
}

fn with_coll(coll: &str, mut route: Document) -> Document {
    route.insert("ns.coll", coll);
    route
}

/// Each node runs two change streams. Rooms carry exact per-event post-images
/// (the collection already stores pre-images for kick detection, so this costs
/// no extra write and no lookup read); everything else uses `updateLookup`,
/// which is cheap because those updates are rare once lease renewals are
/// filtered out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feed {
    Rooms,
    Activity,
}

impl Feed {
    pub const ALL: [Feed; 2] = [Feed::Rooms, Feed::Activity];

    pub fn index(self) -> usize {
        self as usize
    }

    pub fn name(self) -> &'static str {
        match self {
            Feed::Rooms => "rooms",
            Feed::Activity => "activity",
        }
    }
}

/// The change event a resumed stream starts after.
#[derive(Clone, Debug, PartialEq)]
pub struct Anchor {
    pub coll: String,
    pub id: Bson,
}

/// Where the change stream is: the resume token after the last processed event,
/// the anchor event that token belongs to (if any), and how many events this
/// process has dispatched so far.
#[derive(Clone, Debug, Default)]
pub struct StreamCursor {
    pub pos: Option<ResumeToken>,
    pub anchor: Option<Anchor>,
    pub seq: u64,
}

/// Bridges hub subscriptions and the change-stream watcher. When a channel gains
/// its first local subscriber, the tracker records the stream position at that
/// instant; the watcher widens its filter and resumes from there, so events for
/// the new channel that the old filter skipped are replayed, never lost.
#[derive(Default)]
pub struct InterestTracker {
    cursor: Mutex<StreamCursor>,
    pending: Mutex<Option<StreamCursor>>,
    dirty: AtomicBool,
}

impl InterestTracker {
    pub fn note_added(&self) {
        // Lock order is always pending → cursor, so a snapshot can never be read
        // before a `rebase` and recorded after it.
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if pending.is_none() {
            // Keep the earliest snapshot: it bounds every addition since the last rebuild.
            *pending = Some(self.cursor());
        }
        self.dirty.store(true, Ordering::Release);
    }

    /// Called when the feed decides to resume from `start`. A rebuild moves the
    /// stream *back* to an earlier position, so the published cursor and any
    /// pending snapshot move back with it: a snapshot must never be ahead of the
    /// replay that will serve it, or events in between could be skipped or
    /// delivered out of order.
    pub fn rebase(&self, start: StreamCursor) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(snapshot) = pending.as_mut() {
            *snapshot = start.clone();
        }
        *self.cursor.lock().unwrap_or_else(|e| e.into_inner()) = start;
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    pub fn take_pending(&self) -> Option<StreamCursor> {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        self.dirty.store(false, Ordering::Release);
        pending.take()
    }

    pub fn cursor(&self) -> StreamCursor {
        self.cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_cursor(&self, cursor: StreamCursor) {
        *self.cursor.lock().unwrap_or_else(|e| e.into_inner()) = cursor;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_injective_and_parseable() {
        assert_eq!(room_id("app", "ABCDE"), "app:r:ABCDE");
        assert_ne!(
            score_id("a", "x:y", "never", "u"),
            score_id("a", "x", "y:never", "u")
        );
        let id = presence_id("a:1", "u%2");
        assert_eq!(parse_presence_id(&id), Some(("a:1".into(), "u%2".into())));
        assert_eq!(parse_presence_id("app:r:ABCDE"), None);
    }

    #[test]
    fn prefix_ranges_contain_exactly_their_keys() {
        let range = prefix_range("app:b:weekly:".into());
        let r = range.get_document("documentKey._id").unwrap();
        let (lo, hi) = (r.get_str("$gte").unwrap(), r.get_str("$lt").unwrap());
        let inside = score_id("app", "weekly", "2026-W49", "u");
        let outside = score_id("app", "weekly2", "never", "u");
        assert!(lo <= inside.as_str() && inside.as_str() < hi);
        assert!(!(lo <= outside.as_str() && outside.as_str() < hi));
    }

    #[test]
    fn filters_map_channels_and_widen_under_pressure() {
        let f = StreamFilter::from_channels(
            [("a", "room:AAAAA"), ("a", "board:top"), ("b", "lobby:duel")],
            100,
        );
        let StreamFilter::Interest(apps) = &f else {
            panic!("expected interest")
        };
        assert!(apps["a"].rooms.contains("AAAAA") && apps["a"].presence);
        assert!(apps["b"].all_rooms && !apps["b"].presence);

        let more = StreamFilter::from_channels([("a", "room:BBBBB")], 100);
        assert!(!f.covers(&more));
        let merged = f.union(&more, 100);
        assert!(merged.covers(&f) && merged.covers(&more));

        let rooms: Vec<String> = (0..5).map(|i| format!("room:R{i}")).collect();
        let wide = StreamFilter::from_channels(rooms.iter().map(|c| ("a", c.as_str())), 3);
        let StreamFilter::Interest(apps) = &wide else {
            panic!("expected interest")
        };
        assert!(apps["a"].all_rooms && apps["a"].rooms.is_empty());
        assert!(StreamFilter::All.covers(&wide) && !wide.covers(&StreamFilter::All));
    }
}
