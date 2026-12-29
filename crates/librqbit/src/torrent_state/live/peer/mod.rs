pub mod stats;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, atomic::Ordering};
use std::time::{Duration, Instant};

use librqbit_core::constants::CHUNK_SIZE;
use librqbit_core::hash_id::Id20;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::{Message, Request};

use tokio::sync::{
    Notify,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tracing::debug;

use crate::peer_connection::WriterRequest;
use crate::stream_connect::ConnectionKind;
use crate::type_aliases::{BF, PeerHandle};

use super::PeerStates;

pub(crate) type InflightRequest = ChunkInfo;
pub(crate) type PeerRx = UnboundedReceiver<WriterRequest>;
pub(crate) type PeerTx = UnboundedSender<WriterRequest>;

#[derive(Debug)]
pub(crate) struct Peer {
    pub addr: SocketAddr,
    state: PeerState,
    pub stats: stats::atomic::PeerStats,
    pub outgoing_address: Option<SocketAddr>,
    /// Who can tell the peer to connect to us (BEP 55), if connecting to it fails. Taken when asked.
    pub holepunch_relay: Option<PeerHandle>,
    /// The peer was told to connect to us at the same time as we connect to it.
    pub punching: bool,
    pub last_punch: Option<Instant>,
    /// It alone sent a piece that failed the hash check: never talk to it again.
    pub banned: bool,
}

impl Peer {
    pub fn new_live_for_incoming_connection(
        addr: SocketAddr,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Self {
        let state = PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind));
        for counter in [&counters.session_stats, &counters.stats] {
            counter.inc(&state);
        }
        Self {
            addr,
            state,
            stats: Default::default(),
            outgoing_address: None,
            holepunch_relay: None,
            punching: false,
            last_punch: None,
            banned: false,
        }
    }

    pub fn new_with_outgoing_address(addr: SocketAddr) -> Self {
        Self {
            addr,
            outgoing_address: Some(addr),
            holepunch_relay: None,
            punching: false,
            last_punch: None,
            banned: false,
            stats: Default::default(),
            state: Default::default(),
        }
    }

    pub(crate) fn reconnect_not_needed_peer(
        &mut self,
        counters: &PeerStates,
    ) -> Option<SocketAddr> {
        if let PeerState::NotNeeded = self.get_state() {
            match self.outgoing_address {
                None => None,
                Some(socket_addr) if self.addr == socket_addr => {
                    self.set_state(PeerState::Queued, counters);
                    Some(socket_addr)
                }
                Some(socket_addr) => {
                    debug!(
                        peer = %self.addr,
                        outgoing_addr = %socket_addr,
                        "peer will by retried on different address",
                    );
                    Some(socket_addr)
                }
            }
        } else {
            None
        }
    }
}

#[derive(Debug, Default)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum PeerState {
    #[default]
    // Will be tried to be connected as soon as possible.
    Queued,
    Connecting(PeerTx),
    Live(LivePeerState),
    // There was an error, and it's waiting for exponential backoff.
    Dead,
    // We don't need to do anything with the peer any longer.
    // The peer has the full torrent, and we have the full torrent, so no need
    // to keep talking to it.
    NotNeeded,
}

impl std::fmt::Display for PeerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl PeerState {
    pub fn name(&self) -> &'static str {
        match self {
            PeerState::Queued => "queued",
            PeerState::Connecting(_) => "connecting",
            PeerState::Live(_) => "live",
            PeerState::Dead => "dead",
            PeerState::NotNeeded => "not needed",
        }
    }

    pub fn take_live_no_counters(self) -> Option<LivePeerState> {
        match self {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IncomingConnectionResult {
    #[error("peer already active")]
    AlreadyActive,
    #[error("peer sent bad data before")]
    Banned,
}

impl Peer {
    pub fn get_state(&self) -> &PeerState {
        &self.state
    }

    pub fn take_state(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(Default::default(), counters)
    }

    pub fn destroy(self, counters: &PeerStates) {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.dec(&self.state);
        }
        if let (Some(addr), PeerState::Live(..)) = (self.outgoing_address, &self.state) {
            counters.live_outgoing_peers.write().remove(&addr);
        }
    }

    pub fn set_state(&mut self, new: PeerState, counters: &PeerStates) -> PeerState {
        for counter in [&counters.session_stats, &counters.stats] {
            counter.incdec(&self.state, &new);
        }
        if let Some(addr) = self.outgoing_address {
            if matches!(&self.state, PeerState::Live(..)) {
                counters.live_outgoing_peers.write().remove(&addr);
            }
            if matches!(&new, PeerState::Live(..))
                && self
                    .stats
                    .counters
                    .outgoing_connections
                    .load(Ordering::Relaxed)
                    > 0
            {
                counters.live_outgoing_peers.write().insert(addr);
            }
        }

        std::mem::replace(&mut self.state, new)
    }

    pub fn get_live(&self) -> Option<&LivePeerState> {
        match &self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn get_live_mut(&mut self) -> Option<&mut LivePeerState> {
        match &mut self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn idle_to_connecting(&mut self, counters: &PeerStates) -> Option<(PeerRx, PeerTx)> {
        match &self.state {
            PeerState::Queued | PeerState::NotNeeded => {
                let (tx, rx) = unbounded_channel();
                let tx_2 = tx.clone();
                self.set_state(PeerState::Connecting(tx), counters);
                Some((rx, tx_2))
            }
            _ => None,
        }
    }

    pub fn incoming_connection(
        &mut self,
        my_id: Id20,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
    ) -> Result<(), IncomingConnectionResult> {
        if self.banned {
            return Err(IncomingConnectionResult::Banned);
        }
        // Both sides connect when a hole is punched, and both must keep the same connection: the
        // one made by the side with the lower id.
        let replaces_ours = self.punching
            && matches!(&self.state, PeerState::Connecting(..))
            && peer_id.0 < my_id.0;
        if !replaces_ours && matches!(&self.state, PeerState::Connecting(..) | PeerState::Live(..))
        {
            return Err(IncomingConnectionResult::AlreadyActive);
        }
        match self.take_state(counters) {
            PeerState::Queued
            | PeerState::Dead
            | PeerState::NotNeeded
            | PeerState::Connecting(..) => {
                self.set_state(
                    PeerState::Live(LivePeerState::new(peer_id, tx, true, connection_kind)),
                    counters,
                );
            }
            PeerState::Live(..) => unreachable!(),
        }
        Ok(())
    }

    pub fn connecting_to_live(
        &mut self,
        peer_id: Id20,
        counters: &PeerStates,
        conn_kind: ConnectionKind,
    ) -> Option<&mut LivePeerState> {
        if let PeerState::Connecting(_) = &self.state {
            let tx = match self.take_state(counters) {
                PeerState::Connecting(tx) => tx,
                _ => unreachable!(),
            };
            self.set_state(
                PeerState::Live(LivePeerState::new(peer_id, tx, false, conn_kind)),
                counters,
            );
            self.get_live_mut()
        } else {
            None
        }
    }

    pub fn set_not_needed(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(PeerState::NotNeeded, counters)
    }
}

const MAX_FRUITLESS_UNCHOKES: u32 = 16;

/// So many in 10 seconds.
#[derive(Debug, Default)]
pub(crate) struct Quota {
    since: Option<Instant>,
    used: u32,
}

impl Quota {
    pub fn take(&mut self, max: u32) -> bool {
        if self
            .since
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(10))
        {
            self.since = Some(Instant::now());
            self.used = 0;
        }
        self.used += 1;
        self.used <= max
    }
}

/// How fast the peer sends, and so how many requests to keep with it: enough for 5 seconds. More
/// would only delay what is asked for next.
#[derive(Debug, Default)]
pub(crate) struct Speed {
    /// The first chunk of the current measurement.
    since: Option<Instant>,
    bytes: u64,
    pub bytes_per_sec: Option<f64>,
}

impl Speed {
    const MIN_WINDOW: usize = 4;
    const WINDOW_SECS: f64 = 5.;
    const MEASURE_FOR: Duration = Duration::from_secs(1);

    fn on_chunk(&mut self, len: u32, now: Instant) {
        let Some(since) = self.since else {
            self.since = Some(now);
            return;
        };
        self.bytes += len as u64;
        let elapsed = now - since;
        if elapsed < Self::MEASURE_FOR {
            return;
        }
        let measured = self.bytes as f64 / elapsed.as_secs_f64();
        self.bytes_per_sec = Some(
            self.bytes_per_sec
                .map_or(measured, |before| (before + measured) / 2.),
        );
        self.since = Some(now);
        self.bytes = 0;
    }

    /// No limit until it is measured: growing from a few requests takes a fast peer with a long
    /// delay twice as long to send its first piece.
    fn request_window(&self) -> usize {
        let Some(speed) = self.bytes_per_sec else {
            return usize::MAX;
        };
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let window = (speed * Self::WINDOW_SECS / CHUNK_SIZE as f64) as usize;
        window.max(Self::MIN_WINDOW)
    }

    /// The time until the next chunk says nothing about the speed.
    fn pause(&mut self) {
        self.since = None;
        self.bytes = 0;
    }
}

#[derive(Debug)]
pub(crate) struct LivePeerState {
    #[allow(dead_code)]
    peer_id: Id20,

    pub client_name: Option<String>,

    pub peer_interested: bool,

    // This is used to track the pieces the peer has.
    pub bitfield: BF,

    // Whether the bitfield above covers the whole torrent, i.e. the peer is a seeder.
    // Cached so that the aggregate seeder counter can be maintained on transitions
    // instead of scanning every peer's bitfield on each stats call. Kept in sync
    // with the bitfield by PeerStates::update_seeder_flag.
    pub seeder: bool,

    // When the peer sends us data this is used to track if we asked for it.
    inflight_requests: HashSet<InflightRequest>,

    // Bounded tolerance for chunks that arrive after we cancel requests.
    // This is intentionally approximate: we track a count instead of storing every
    // canceled chunk, so a peer is not disconnected for racing our cancel messages.
    late_cancelled_request_tolerance: u32,

    // Unchokes since the last chunk that made us send requests again.
    fruitless_unchokes: u32,

    // Since when it could have answered: the first request, or the last chunk that came.
    owes_since: Instant,

    /// When it sent a chunk last, or connected.
    pub last_chunk: Instant,

    pub speed: Speed,

    request_slots_changed: Arc<Notify>,

    // The main channel to send requests to peer.
    pub tx: PeerTx,

    pub connection_kind: ConnectionKind,

    // What the peer asked for and we have not started to send. A cancel takes it out.
    pub upload_requests: HashSet<ChunkInfo>,
    /// The connection is RC4-encrypted (MSE/PE).
    pub encrypted: bool,
    /// Supports ut_holepunch.
    pub holepunch: bool,
    /// Its requests to tell another peer to connect to it.
    pub rendezvous: Quota,
}

impl LivePeerState {
    pub fn new(
        peer_id: Id20,
        tx: PeerTx,
        initial_interested: bool,
        connection_kind: ConnectionKind,
    ) -> Self {
        LivePeerState {
            peer_id,
            client_name: None,
            peer_interested: initial_interested,
            bitfield: BF::default(),
            seeder: false,
            inflight_requests: Default::default(),
            late_cancelled_request_tolerance: 0,
            fruitless_unchokes: 0,
            owes_since: Instant::now(),
            last_chunk: Instant::now(),
            speed: Default::default(),
            request_slots_changed: Default::default(),
            tx,
            connection_kind,
            upload_requests: Default::default(),
            encrypted: false,
            holepunch: false,
            rendezvous: Default::default(),
        }
    }

    pub fn has_full_torrent(&self, total_pieces: usize) -> bool {
        self.bitfield.get(0..total_pieces).is_some_and(|s| s.all())
    }

    pub fn request_slots_changed(&self) -> Arc<Notify> {
        self.request_slots_changed.clone()
    }

    pub fn has_request_slot(&self, max_window: usize) -> bool {
        self.inflight_requests.len() < self.speed.request_window().min(max_window)
    }

    /// Has requests that it had `time` to answer.
    pub fn owes_data(&self, time: Duration) -> bool {
        !self.inflight_requests.is_empty() && self.owes_since.elapsed() >= time
    }

    pub fn add_inflight_request(&mut self, chunk: ChunkInfo) -> bool {
        if self.inflight_requests.is_empty() {
            self.owes_since = Instant::now();
            self.speed.pause();
        }
        self.inflight_requests.insert(chunk)
    }

    pub fn remove_inflight_request(&mut self, chunk: &ChunkInfo) -> RemoveInflightRequestResult {
        if self.inflight_requests.remove(chunk) {
            self.fruitless_unchokes = 0;
            self.owes_since = Instant::now();
            self.last_chunk = self.owes_since;
            self.speed.on_chunk(chunk.size, self.owes_since);
            self.request_slots_changed.notify_waiters();
            return RemoveInflightRequestResult::Expected;
        }

        if self.late_cancelled_request_tolerance > 0 {
            // This may be any unexpected chunk, not necessarily the exact canceled
            // one, but the tolerance is bounded by cancels we sent.
            self.late_cancelled_request_tolerance -= 1;
            RemoveInflightRequestResult::LateCanceled
        } else {
            RemoveInflightRequestResult::Unexpected
        }
    }

    /// A peer forgets our requests when it chokes us (BEP 3). False for a peer that keeps
    /// choking and unchoking without sending anything.
    pub fn resend_inflight_requests(&mut self) -> bool {
        if self.inflight_requests.is_empty() {
            return true;
        }
        self.fruitless_unchokes += 1;
        if self.fruitless_unchokes > MAX_FRUITLESS_UNCHOKES {
            return false;
        }
        self.owes_since = Instant::now();
        self.speed.pause();
        let mut chunks: Vec<_> = self.inflight_requests.iter().collect();
        chunks.sort_unstable_by_key(|c| (c.piece_index.get(), c.offset));
        for c in chunks {
            let _ = self
                .tx
                .send(WriterRequest::Message(Message::Request(Request {
                    index: c.piece_index.get(),
                    begin: c.offset,
                    length: c.size,
                })));
            // a peer that did keep them sends these twice
            self.late_cancelled_request_tolerance += 1;
        }
        true
    }

    pub fn has_no_requests_for(&self, piece: ValidPieceIndex) -> bool {
        !self
            .inflight_requests
            .iter()
            .any(|c| c.piece_index == piece)
    }

    pub fn is_requested(&self, chunk: &ChunkInfo) -> bool {
        self.inflight_requests.contains(chunk)
    }

    pub fn cancel_inflight_request(&mut self, chunk: &ChunkInfo) {
        if self.inflight_requests.remove(chunk) {
            let _ = self
                .tx
                .send(WriterRequest::Message(Message::Cancel(Request {
                    index: chunk.piece_index.get(),
                    begin: chunk.offset,
                    length: chunk.size,
                })));
            self.late_cancelled_request_tolerance += 1;
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn cancel_inflight_requests_for_piece(&mut self, piece: ValidPieceIndex) {
        let tx = &self.tx;
        let late_cancelled_request_tolerance = &mut self.late_cancelled_request_tolerance;
        let before = self.inflight_requests.len();
        self.inflight_requests.retain(|req| {
            if req.piece_index == piece {
                let _ = tx.send(WriterRequest::Message(Message::Cancel(Request {
                    index: piece.get(),
                    begin: req.offset,
                    length: req.size,
                })));
                *late_cancelled_request_tolerance += 1;
                false
            } else {
                true
            }
        });

        if self.inflight_requests.len() != before {
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn inflight_requests(&self) -> impl Iterator<Item = &InflightRequest> {
        self.inflight_requests.iter()
    }

    pub fn inflight_requests_debug(&self) -> &HashSet<InflightRequest> {
        &self.inflight_requests
    }
}

pub(crate) enum RemoveInflightRequestResult {
    Expected,
    LateCanceled,
    Unexpected,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer that sends `chunks_per_sec`, and what is asked for only after `rtt`.
    fn window_after(secs: u64, chunks_per_sec: u32, rtt: Duration) -> usize {
        let mut speed = Speed::default();
        let start = Instant::now();
        let mut free_at = start;
        let mut requested = std::collections::VecDeque::from(vec![start; 128]);
        while let Some(at) = requested.pop_front() {
            free_at = free_at.max(at + rtt) + Duration::from_secs(1) / chunks_per_sec;
            if free_at > start + Duration::from_secs(secs) {
                break;
            }
            speed.on_chunk(CHUNK_SIZE, free_at);
            while requested.len() < speed.request_window().min(128) {
                requested.push_back(free_at);
            }
        }
        speed.request_window()
    }

    #[test]
    fn requests_are_for_five_seconds() {
        let rtt = Duration::from_millis(100);
        assert!((37..=43).contains(&window_after(10, 8, rtt)));
        assert!(window_after(10, 1000, rtt) >= 128);
    }

    #[test]
    fn a_long_delay_does_not_keep_the_window_small() {
        for rtt in [300, 1000, 1500] {
            let window = window_after(12, 1000, Duration::from_millis(rtt));
            assert!(window >= 128, "{window} with {rtt} ms");
        }
    }
}
