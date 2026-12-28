//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - HASHING (all downloaded, its hash being checked)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    time::{Duration, Instant},
};

/// How many of the next pieces a stream needs count as urgent: they may be
/// requested from several peers at once.
pub const URGENT_PIECES: usize = 4;

/// Peers that may download an urgent piece besides its owner.
pub const MAX_HELPERS: usize = 2;

/// A peer joins an urgent piece once it has been in flight as long as the
/// peer needs on average for a whole piece, and at most this long.
pub const HELP_AFTER_MAX: Duration = Duration::from_secs(1);

/// A peer this many times faster than all who download an urgent piece joins them at once, and
/// takes the place of the slowest if there are enough.
const CLEARLY_FASTER: f64 = 3.;

/// At least this long if every chunk was asked for already: most of them are on their way.
const ALL_REQUESTED_HELP_AFTER: Duration = Duration::from_millis(300);

/// How long a peer that chokes us keeps a piece nobody may help with. Other clients choose whom
/// to unchoke every 10 to 30 seconds.
const CHOKED_OWNER_KEEPS: Duration = Duration::from_secs(30);

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    /// Other peers downloading the same (urgent) piece. Chunks from them
    /// count too; whoever completes the piece first finishes it.
    pub helpers: Vec<PeerHandle>,
    pub started: Instant,
    /// Set once a helper joined, even if it left again, and when an earlier owner left some
    /// chunks: they may come from several peers.
    pub shared: bool,
    /// How many times a new owner started it from nothing.
    pub restarts: u32,
    /// Since when its owner chokes us.
    pub choked_since: Option<Instant>,
    /// Every chunk was asked for: a helper is of use only if the piece is late.
    pub all_requested: bool,
}

impl InflightPiece {
    /// The owner or a helper.
    pub fn is_downloaded_by(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.helpers.contains(&peer)
    }

    /// The peer stops downloading the piece, a helper takes it over. False if there is nobody else.
    fn leave(&mut self, peer: PeerHandle) -> bool {
        self.all_requested = false;
        if let Some(i) = self.helpers.iter().position(|h| *h == peer) {
            self.helpers.remove(i);
        } else if !self.helpers.is_empty() {
            self.peer = self.helpers.remove(0);
            self.choked_since = None;
        } else {
            return false;
        }
        true
    }

    /// The slowest of those who download the piece, if the peer is clearly faster than each.
    fn slowest_if_all_slower(
        &self,
        peer: PeerHandle,
        speeds: &HashMap<PeerHandle, f64>,
    ) -> Option<PeerHandle> {
        let slower_than = speeds.get(&peer)? / CLEARLY_FASTER;
        let mut slowest = (self.peer, f64::INFINITY);
        for p in std::iter::once(&self.peer).chain(&self.helpers) {
            let speed = *speeds.get(p)?;
            if speed > slower_than {
                return None;
            }
            if speed < slowest.1 {
                slowest = (*p, speed);
            }
        }
        Some(slowest.0)
    }

    /// Whether the peer may help with the piece or take it over.
    fn is_open_to(&self, peer: PeerHandle, lone_peers: &[PeerHandle]) -> bool {
        !self.is_downloaded_by(peer)
            && !(lone_peers.contains(&peer) && lone_peers.iter().any(|l| self.is_downloaded_by(*l)))
    }
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer, or its place among those who download it.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// The peer joins the download of an urgent piece as a helper.
    Helping(ValidPieceIndex),
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Bytes per second of the peers that sent enough to tell.
    pub speeds: &'a HashMap<PeerHandle, f64>,
    /// Peers that never share a piece with each other.
    pub lone_peers: &'a [PeerHandle],
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// What comes after the priority pieces, if it is selected.
    pub later_pieces: &'a [Range<u32>],
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// Pieces taken out of `inflight` whose hash is being checked: no peer is handed one, as what
    /// it sends would be written over the checked bytes, unchecked.
    hashing: HashSet<ValidPieceIndex>,
    /// Shared pieces that failed their hash check. The bad chunk can't be
    /// pinned on one peer, so they are downloaded by their owner alone from
    /// then on, where the usual disconnect applies.
    no_helpers: HashSet<ValidPieceIndex>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            hashing: HashSet::new(),
            no_helpers: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so that the rest of them is downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        for piece in std::mem::take(&mut self.inflight).into_keys() {
            self.requeue(piece);
        }
        // A hash check that ends after the pause has nowhere to put its result.
        for piece in self.hashing {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Walk the priority pieces in order: reserve the first free one, or
    ///    help with one of the first [`URGENT_PIECES`] if it is taking long or only much slower
    ///    peers are on it
    /// 3. Try to reserve a piece from the queue, what a stream reads later first
    /// 4. Try to steal a piece from a peer that's 3x slower
    /// 5. Help with the piece that has been in flight the longest
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded, in-flight or being hashed
        let help_after = req
            .peer_avg_time
            .unwrap_or(Duration::ZERO)
            .min(HELP_AFTER_MAX);
        let mut needed = 0;
        for piece in &mut req.priority_pieces {
            if self.chunks.is_piece_have(piece) {
                continue;
            }
            let urgent = needed < URGENT_PIECES;
            needed += 1;
            if self.hashing.contains(&piece) || !(req.peer_has_piece)(piece) {
                continue;
            }
            let Some(info) = self.inflight.get_mut(&piece) else {
                return self.reserve_piece(piece, req.peer);
            };
            if !urgent
                || self.no_helpers.contains(&piece)
                || !info.is_open_to(req.peer, req.lone_peers)
            {
                continue;
            }
            let slowest = info.slowest_if_all_slower(req.peer, req.speeds);
            if info.helpers.len() < MAX_HELPERS {
                let help_after = if info.all_requested {
                    help_after.max(ALL_REQUESTED_HELP_AFTER)
                } else {
                    help_after
                };
                if slowest.is_some() && !info.all_requested || info.started.elapsed() >= help_after
                {
                    info.helpers.push(req.peer);
                    info.shared = true;
                    return AcquireResult::Helping(piece);
                }
            } else if let Some(from_peer) = slowest
                && (req.can_steal)(piece)
            {
                info.leave(from_peer);
                info.helpers.push(req.peer);
                return AcquireResult::Stolen { piece, from_peer };
            }
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight). One being
        // hashed is there too if its file was selected again meanwhile (update_only_files).
        let queued = req
            .later_pieces
            .iter()
            .cloned()
            .flatten()
            .filter_map(|i| self.chunks.get_lengths().validate_piece_index(i))
            .filter(|p| self.chunks.is_piece_queued(*p))
            .chain(
                self.chunks
                    .iter_queued_pieces(req.file_priorities, req.file_infos),
            )
            .find(|p| !self.hashing.contains(p) && (req.peer_has_piece)(*p));
        if let Some(piece) = queued {
            return self.reserve_piece(piece, req.peer);
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        // 5. Nothing left to reserve: help with the piece that has been in flight the longest,
        // so that the end of the download doesn't wait for one slow peer.
        self.help_with_oldest(&req)
            .map_or(AcquireResult::NoneAvailable, AcquireResult::Helping)
    }

    fn help_with_oldest<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
    ) -> Option<ValidPieceIndex>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let (piece, info) = self
            .inflight
            .iter_mut()
            .filter(|(p, info)| {
                !self.no_helpers.contains(p)
                    && info.is_open_to(req.peer, req.lone_peers)
                    && info.helpers.len() < MAX_HELPERS
                    && (req.peer_has_piece)(**p)
            })
            .min_by_key(|(_, info)| info.started)?;
        info.helpers.push(req.peer);
        info.shared = true;
        Some(*piece)
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                helpers: Vec::new(),
                shared: self.chunks.has_chunks_of(piece),
                restarts: 0,
                choked_since: None,
                all_requested: false,
                started: Instant::now(),
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Put a piece that was in flight back in the queue with the chunks that are here.
    fn requeue(&mut self, piece: ValidPieceIndex) {
        if self.no_helpers.contains(&piece) {
            // Its next owner fetches all of it, so that a bad hash is its fault.
            self.chunks.mark_piece_broken_if_not_have(piece);
        } else {
            self.chunks.requeue_piece(piece);
        }
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let min_elapsed = req
            .peer_avg_time
            .map(|avg| Duration::from_secs_f64(avg.as_secs_f64() * threshold));

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            // Not one this peer already downloads, as owner or helper: it
            // would request every chunk again.
            .filter(|(_, info)| info.is_open_to(req.peer, req.lone_peers))
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(p, _, elapsed)| {
                let info = &self.inflight[p];
                // More time after every restart, or a slow line would never finish it.
                let more = 1 << info.restarts.min(16);
                min_elapsed.is_some_and(|min| *elapsed >= min * more)
                    // Nobody can help with it, so anyone may take it.
                    || self.no_helpers.contains(p)
                        && info
                            .choked_since
                            .is_some_and(|at| at.elapsed() >= CHOKED_OWNER_KEEPS * more)
            })
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        let alone = self.no_helpers.contains(&piece);
        if alone {
            // The new owner fetches all of it, so that a bad hash is its fault.
            self.chunks.mark_piece_broken_if_not_have(piece);
            self.chunks.reserve_needed_piece(piece);
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        // The old owner's chunks are kept.
        info.shared |= !alone;
        info.restarts += u32::from(alone);
        info.peer = req.peer;
        info.helpers.retain(|h| *h != req.peer);
        info.started = Instant::now();
        info.choked_since = None;
        info.all_requested = false;

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`: until then nobody else
    /// can acquire it.
    /// The flag tells whether helpers took part.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<(Duration, bool)> {
        let inflight = self.inflight.remove(&piece)?;
        self.hashing.insert(piece);
        Some((inflight.started.elapsed(), inflight.shared))
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// The hash of a piece couldn't be checked, e.g. it couldn't be read: whether it's good isn't
    /// known, so it is downloaded again.
    pub fn mark_piece_not_hashed(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// A shared piece failed its hash check: requeue it, without helpers from
    /// now on.
    pub fn mark_shared_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.no_helpers.insert(piece);
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED,
    /// unless a helper is downloading it: then the first helper owns it.
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter_mut()
            .filter_map(|(p, info)| {
                (info.is_downloaded_by(peer) && !info.leave(peer)).then_some(*p)
            })
            .collect();

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            self.requeue(piece);
        }
        count
    }

    /// The peer stops downloading those of its pieces that `may_leave` picks. Returns them.
    pub fn leave_pieces(
        &mut self,
        peer: PeerHandle,
        may_leave: impl Fn(ValidPieceIndex) -> bool,
    ) -> Vec<ValidPieceIndex> {
        let left: Vec<_> = self
            .inflight
            .iter()
            .filter(|(p, info)| info.is_downloaded_by(peer) && may_leave(**p))
            .map(|(p, _)| *p)
            .collect();
        for piece in &left {
            if !self.inflight.get_mut(piece).unwrap().leave(peer) {
                self.inflight.remove(piece);
                self.requeue(*piece);
            }
        }
        left
    }

    /// A peer choked us: it stops helping, and leaves the pieces that a helper can take over.
    /// Returns the pieces it no longer downloads.
    pub fn on_choked_by(&mut self, peer: PeerHandle) -> Vec<ValidPieceIndex> {
        let mut released = Vec::new();
        for (piece, info) in &mut self.inflight {
            if !info.is_downloaded_by(peer) {
                continue;
            }
            if info.leave(peer) {
                released.push(*piece);
            } else {
                info.choked_since.get_or_insert_with(Instant::now);
            }
        }
        released
    }

    pub fn on_all_requested(&mut self, piece: ValidPieceIndex, peer: PeerHandle) {
        if let Some(info) = self.inflight.get_mut(&piece)
            && info.is_downloaded_by(peer)
        {
            info.all_requested = true;
        }
    }

    pub fn on_unchoked_by(&mut self, peer: PeerHandle) {
        for info in self.inflight.values_mut().filter(|i| i.peer == peer) {
            info.choked_since = None;
        }
    }

    // === QUERIES ===

    /// Which of the first [`URGENT_PIECES`] missing ones among `pieces` nobody downloads.
    pub fn untaken_urgent(
        &self,
        pieces: impl Iterator<Item = ValidPieceIndex>,
    ) -> Vec<ValidPieceIndex> {
        pieces
            .filter(|p| !self.chunks.is_piece_have(*p))
            .take(URGENT_PIECES)
            .filter(|p| !self.inflight.contains_key(p) && !self.hashing.contains(p))
            .collect()
    }

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    /// One piece of two chunks.
    fn tracker_with_large_piece() -> (PieceTracker, FileInfos) {
        let lengths = Lengths::new(32768, 32768).unwrap();
        let bf = |b| BF::from_boxed_slice(vec![b; lengths.piece_bitfield_bytes()].into());
        let mut file_infos = make_test_file_infos(1);
        file_infos[0].len = 32768;
        let chunks = ChunkTracker::new(bf(0u8).into_dyn(), bf(0x80), lengths, &file_infos).unwrap();
        (PieceTracker::new(chunks), file_infos)
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_piece_being_hashed() {
        let file_infos = make_test_file_infos(1);
        let file_priorities = make_default_file_priorities(&file_infos);
        let acquire = |tracker: &mut PieceTracker| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                speeds: &HashMap::new(),
                lone_peers: &[],
                priority_pieces: std::iter::empty(),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            })
        };
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let AcquireResult::Reserved(piece) = acquire(&mut tracker) else {
            panic!("expected Reserved");
        };
        assert!(tracker.take_inflight(piece).is_some());

        let mut tracker = PieceTracker::new(tracker.into_chunks());
        let again = acquire(&mut tracker);
        assert!(matches!(again, AcquireResult::Reserved(p) if p == piece));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: priority.into_iter(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    // A piece being hashed isn't handed out again, whether a stream asks for it first or its file
    // is selected again meanwhile: what another peer sent would be written over it unchecked.
    #[test]
    fn test_piece_being_hashed_is_not_acquired() {
        let file_infos = make_test_file_infos(1);
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let acquire = |tracker: &mut PieceTracker, id: u8, streamed: Option<ValidPieceIndex>| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(id),
                peer_avg_time: None,
                speeds: &HashMap::new(),
                lone_peers: &[],
                priority_pieces: streamed.into_iter(),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            })
        };
        let AcquireResult::Reserved(piece) = acquire(&mut tracker, 1, None) else {
            panic!("expected Reserved");
        };

        // Its last chunk is in, its hash is being checked.
        assert!(tracker.take_inflight(piece).is_some());
        let again = acquire(&mut tracker, 2, Some(piece));
        assert!(
            matches!(again, AcquireResult::NoneAvailable),
            "streamed: {again:?}"
        );
        for selected in [HashSet::new(), HashSet::from([0])] {
            tracker.update_only_files(&file_infos, &selected).unwrap();
        }
        let again = acquire(&mut tracker, 2, None);
        assert!(
            matches!(again, AcquireResult::NoneAvailable),
            "selected again: {again:?}"
        );

        // It didn't match: it's there to download again, first for the stream.
        tracker.mark_piece_hash_failed(piece);
        let again = acquire(&mut tracker, 2, Some(piece));
        assert!(matches!(again, AcquireResult::Reserved(p) if p == piece));

        // It couldn't be read: a stream may still ask for it.
        assert!(tracker.take_inflight(piece).is_some());
        tracker.mark_piece_not_hashed(piece);
        let again = acquire(&mut tracker, 1, Some(piece));
        assert!(matches!(again, AcquireResult::Reserved(p) if p == piece));

        // It did: nobody needs it.
        assert!(tracker.take_inflight(piece).is_some());
        tracker.mark_piece_hash_ok(piece);
        let again = acquire(&mut tracker, 1, Some(piece));
        assert!(matches!(again, AcquireResult::NoneAvailable), "{again:?}");
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: std::iter::empty(),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    // Urgent stream pieces with helpers.

    fn acquire(
        tracker: &mut PieceTracker,
        peer: PeerHandle,
        priority: &[u32],
        file_infos: &FileInfos,
    ) -> AcquireResult {
        let file_priorities = make_default_file_priorities(file_infos);
        tracker.acquire_piece(AcquireRequest {
            peer,
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: priority.iter().map(|i| index(*i)),
            later_pieces: &[],
            file_priorities: &file_priorities,
            file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        })
    }

    fn index(i: u32) -> ValidPieceIndex {
        Lengths::new(16384 * 20, 16384)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    #[test]
    fn queued_pieces_go_on_from_the_end_of_the_stream_window() {
        let file_infos = make_test_file_infos(20);
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let mut got = vec![];
        while let AcquireResult::Reserved(p) = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            speeds: &HashMap::new(),
            lone_peers: &[],
            priority_pieces: [10, 11].into_iter().map(index),
            later_pieces: std::slice::from_ref(&(12..20)),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            got.push(p.get());
        }
        assert_eq!(got, (10..20).chain(0..10).collect::<Vec<u32>>());
    }

    #[test]
    fn urgent_pieces_get_helpers_up_to_the_limit() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let urgent = [0];
        assert!(matches!(
            acquire(&mut tracker, peer(1), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p == index(0)
        ));
        for helper in (2..).take(MAX_HELPERS) {
            assert!(matches!(
                acquire(&mut tracker, peer(helper), &urgent, &file_infos),
                AcquireResult::Helping(p) if p == index(0)
            ));
        }
        // Full: the next peer takes another piece.
        assert!(matches!(
            acquire(&mut tracker, peer(9), &urgent, &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.helpers.len(), MAX_HELPERS);
        assert!(info.is_downloaded_by(peer(2)));
        assert!(!info.is_downloaded_by(peer(9)));
    }

    #[test]
    fn a_much_faster_peer_does_not_wait_for_slow_ones_on_an_urgent_piece() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let speeds = [(1, 30.), (2, 10.), (3, 20.), (4, 80.), (5, 90.), (6, 90.)]
            .into_iter()
            .map(|(p, speed)| (peer(p), speed))
            .collect();
        let acquire = |tracker: &mut PieceTracker, p| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(p),
                // long enough for nobody to join a piece that has just begun
                peer_avg_time: Some(Duration::from_secs(10)),
                speeds: &speeds,
                lone_peers: &[],
                priority_pieces: std::iter::once(index(0)),
                later_pieces: &[],
                file_priorities: &make_default_file_priorities(&file_infos),
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            })
        };
        let first = index(0);
        assert!(matches!(acquire(&mut tracker, 1), AcquireResult::Reserved(p) if p == first));
        assert!(matches!(acquire(&mut tracker, 2), AcquireResult::Reserved(p) if p != first));
        assert!(matches!(acquire(&mut tracker, 4), AcquireResult::Reserved(p) if p != first));
        assert!(matches!(acquire(&mut tracker, 5), AcquireResult::Helping(p) if p == first));
        // no longer only slow ones
        assert!(matches!(acquire(&mut tracker, 6), AcquireResult::Reserved(p) if p != first));

        let info = tracker.inflight.get_mut(&first).unwrap();
        info.helpers = vec![peer(2), peer(3)];
        assert!(matches!(acquire(&mut tracker, 4), AcquireResult::Reserved(p) if p != first));
        assert!(matches!(
            acquire(&mut tracker, 5),
            AcquireResult::Stolen { piece, from_peer } if piece == first && from_peer == peer(2)
        ));
        let info = tracker.get_inflight(first).unwrap();
        assert_eq!(
            (info.peer, &info.helpers[..]),
            (peer(1), &[peer(3), peer(5)][..])
        );
    }

    #[test]
    fn help_with_a_fully_requested_piece_comes_a_bit_later() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        tracker.on_all_requested(index(0), peer(1));
        assert!(matches!(
            acquire(&mut tracker, peer(2), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
        std::thread::sleep(ALL_REQUESTED_HELP_AFTER);
        assert!(matches!(
            acquire(&mut tracker, peer(2), &[0], &file_infos),
            AcquireResult::Helping(p) if p == index(0)
        ));
    }

    #[test]
    fn lone_peers_share_with_others_but_not_with_each_other() {
        let file_infos = make_test_file_infos(20);
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let lone_peers = [peer(1), peer(2)];
        let mut acquire = |p, lone_peers| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(p),
                peer_avg_time: Some(Duration::from_nanos(1)),
                speeds: &HashMap::new(),
                lone_peers,
                priority_pieces: std::iter::once(index(0)),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |p| p == index(0),
                can_steal: |_| true,
            })
        };
        assert!(matches!(
            acquire(1, &lone_peers),
            AcquireResult::Reserved(_)
        ));
        assert!(matches!(
            acquire(2, &lone_peers),
            AcquireResult::NoneAvailable
        ));
        assert!(matches!(
            acquire(3, &lone_peers),
            AcquireResult::Stolen { .. } | AcquireResult::Helping(_)
        ));
        assert!(matches!(
            acquire(2, &[]),
            AcquireResult::Stolen { .. } | AcquireResult::Helping(_)
        ));
    }

    #[test]
    fn a_peer_never_helps_with_its_own_piece() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert!(matches!(
            acquire(&mut tracker, peer(1), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
    }

    #[test]
    fn only_the_first_needed_pieces_are_urgent() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        let window: Vec<u32> = (0..10).collect();
        for p in 0..10 {
            assert!(matches!(
                acquire(&mut tracker, peer(1), &window, &file_infos),
                AcquireResult::Reserved(r) if r == index(p)
            ));
        }
        // Every helper slot of the urgent pieces fills before anything else.
        let mut helped = Vec::new();
        for _ in 0..URGENT_PIECES * MAX_HELPERS {
            match acquire(&mut tracker, peer(2), &window, &file_infos) {
                AcquireResult::Helping(p) => helped.push(p.get()),
                // One peer helps once per piece, so fresh peers fill the rest.
                AcquireResult::Reserved(_) => {}
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(helped, (0..).take(URGENT_PIECES).collect::<Vec<u32>>());
        assert!(
            tracker
                .get_inflight(index(URGENT_PIECES.try_into().unwrap()))
                .unwrap()
                .helpers
                .is_empty(),
            "pieces past the urgent ones get no helpers"
        );
    }

    #[test]
    fn a_helper_takes_over_when_the_owner_dies() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 0);
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.peer, peer(2));
        assert!(info.helpers.is_empty());

        // A dead helper just leaves.
        acquire(&mut tracker, peer(3), &[0], &file_infos);
        tracker.release_pieces_owned_by(peer(3));
        assert!(
            !tracker
                .get_inflight(index(0))
                .unwrap()
                .is_downloaded_by(peer(3))
        );
    }

    #[test]
    fn a_shared_piece_failing_its_hash_is_retried_without_helpers() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        let (_, shared) = tracker.take_inflight(index(0)).unwrap();
        assert!(shared);
        tracker.mark_shared_piece_hash_failed(index(0));
        // Requeued: the first peer gets it again, nobody may help with it.
        assert!(matches!(
            acquire(&mut tracker, peer(1), &[0], &file_infos),
            AcquireResult::Reserved(p) if p == index(0)
        ));
        assert!(matches!(
            acquire(&mut tracker, peer(2), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
    }

    #[test]
    fn an_unshared_piece_reports_no_helpers() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert_eq!(tracker.take_inflight(index(0)).map(|(_, s)| s), Some(false));
    }

    #[test]
    fn a_choking_peer_leaves_shared_pieces_to_the_others() {
        let file_infos = make_test_file_infos(2);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(2));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        acquire(&mut tracker, peer(3), &[0], &file_infos);

        assert_eq!(tracker.on_choked_by(peer(3)), [index(0)]);
        assert_eq!(tracker.on_choked_by(peer(1)), [index(0)]);
        let info = tracker.get_inflight(index(0)).unwrap();
        assert_eq!(info.peer, peer(2));
        assert!(info.helpers.is_empty());

        // nobody to leave it to
        assert!(tracker.on_choked_by(peer(2)).is_empty());
        assert_eq!(tracker.get_inflight(index(0)).unwrap().peer, peer(2));

        // nobody can help with it: kept for a while, then anyone may take it
        tracker.take_inflight(index(0));
        tracker.mark_shared_piece_hash_failed(index(0));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert!(tracker.on_choked_by(peer(1)).is_empty());
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut acquire_new = || {
            let r = tracker.acquire_piece(AcquireRequest {
                peer: peer(2),
                peer_avg_time: None,
                speeds: &HashMap::new(),
                lone_peers: &[],
                priority_pieces: std::iter::once(index(0)),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |p| p == index(0),
                can_steal: |_| true,
            });
            let info = tracker.inflight.get_mut(&index(0)).unwrap();
            info.choked_since = Instant::now().checked_sub(CHOKED_OWNER_KEEPS);
            r
        };
        let r = acquire_new();
        assert!(matches!(r, AcquireResult::NoneAvailable), "got {r:?}");
        let r = acquire_new();
        assert!(matches!(r, AcquireResult::Stolen { .. }), "got {r:?}");
    }

    #[test]
    fn a_stolen_piece_counts_as_shared_unless_it_is_fetched_again() {
        let file_infos = make_test_file_infos(1);
        let file_priorities = make_default_file_priorities(&file_infos);
        for alone in [false, true] {
            let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
            acquire(&mut tracker, peer(1), &[0], &file_infos);
            if alone {
                tracker.take_inflight(index(0));
                tracker.mark_shared_piece_hash_failed(index(0));
                acquire(&mut tracker, peer(1), &[0], &file_infos);
            }
            std::thread::sleep(Duration::from_millis(5));
            let r = tracker.acquire_piece(AcquireRequest {
                peer: peer(2),
                peer_avg_time: Some(Duration::from_nanos(1)),
                speeds: &HashMap::new(),
                lone_peers: &[],
                priority_pieces: std::iter::empty(),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            });
            assert!(matches!(r, AcquireResult::Stolen { .. }), "got {r:?}");
            let r = acquire(&mut tracker, peer(3), &[], &file_infos);
            assert!(!matches!(r, AcquireResult::Reserved(_)), "got {r:?}");
            assert_eq!(tracker.take_inflight(index(0)).unwrap().1, !alone);
        }
    }

    fn mark_chunk(tracker: &mut PieceTracker, begin: u32) {
        let data = [0; 16384];
        tracker
            .mark_chunk_downloaded(&Piece::from_data(0, begin, &data[..]))
            .unwrap();
    }

    #[test]
    fn chunks_of_a_peer_that_left_and_of_a_pause_are_kept() {
        let (mut tracker, file_infos) = tracker_with_large_piece();
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert!(!tracker.get_inflight(index(0)).unwrap().shared);
        mark_chunk(&mut tracker, 0);
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 1);
        assert!(tracker.chunks().has_chunks_of(index(0)));

        acquire(&mut tracker, peer(2), &[0], &file_infos);
        assert!(tracker.get_inflight(index(0)).unwrap().shared);
        let mut tracker = PieceTracker::new(tracker.into_chunks());
        assert!(tracker.chunks().has_chunks_of(index(0)));

        // a bad hash is nobody's fault then, and all of the piece is fetched again
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        assert!(tracker.take_inflight(index(0)).unwrap().1);
        tracker.mark_shared_piece_hash_failed(index(0));
        assert!(!tracker.chunks().has_chunks_of(index(0)));

        // now by one peer alone
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        mark_chunk(&mut tracker, 0);
        tracker.release_pieces_owned_by(peer(1));
        assert!(!tracker.chunks().has_chunks_of(index(0)));
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        assert!(!tracker.take_inflight(index(0)).unwrap().1);
    }

    #[test]
    fn a_helper_does_not_steal_the_piece_it_helps_with() {
        let file_infos = make_test_file_infos(1);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let file_priorities = make_default_file_priorities(&file_infos);
        let acquire_fast = |tracker: &mut PieceTracker, who| {
            tracker.acquire_piece(AcquireRequest {
                peer: who,
                peer_avg_time: Some(Duration::from_nanos(1)),
                speeds: &HashMap::new(),
                lone_peers: &[],
                priority_pieces: std::iter::once(index(0)),
                later_pieces: &[],
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            })
        };
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        std::thread::sleep(Duration::from_millis(5));
        // Peer 2 is fast enough to steal, but it is already on the only piece.
        let r = acquire_fast(&mut tracker, peer(2));
        assert!(matches!(r, AcquireResult::NoneAvailable), "got {r:?}");
        // Another peer still may.
        let r = acquire_fast(&mut tracker, peer(3));
        assert!(
            matches!(r, AcquireResult::Stolen { .. } | AcquireResult::Helping(_)),
            "got {r:?}"
        );
    }
}
