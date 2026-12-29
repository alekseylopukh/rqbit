use std::{
    collections::{HashSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
};

use anyhow::Context;
use buffers::ByteBufOwned;
use futures::{Stream, StreamExt, stream::FuturesUnordered};
use itertools::Itertools;
use librqbit_core::torrent_metainfo::TorrentMetaV1Info;
use parking_lot::Mutex;
use tracing::{Instrument, debug, debug_span};

use crate::{
    peer_connection::PeerConnectionOptions, peer_info_reader, spawn_utils::BlockingSpawner,
    stream_connect::StreamConnector,
};
use librqbit_core::hash_id::Id20;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ReadMetainfoResult<Rx> {
    Found {
        info: TorrentMetaV1Info<ByteBufOwned>,
        info_bytes: ByteBufOwned,
        rx: Rx,
        /// The one that sent the metadata, others that answered, the rest.
        seen: Vec<SocketAddr>,
    },
    ChannelClosed {
        #[allow(dead_code)]
        seen: HashSet<SocketAddr>,
    },
}

pub async fn read_metainfo_from_peer_receiver<A: Stream<Item = SocketAddr> + Unpin>(
    peer_id: Id20,
    info_hash: Id20,
    initial_addrs: Vec<SocketAddr>,
    addrs_stream: A,
    peer_connection_options: Option<PeerConnectionOptions>,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
) -> ReadMetainfoResult<A> {
    const MAX_CONNECTIONS: usize = 128;

    let mut waiting: VecDeque<SocketAddr> = initial_addrs.into();
    let mut seen: HashSet<SocketAddr> = waiting.iter().copied().collect();
    let mut addrs = addrs_stream;
    let alive = Arc::new(Mutex::new(Vec::new()));

    let read_info = |addr| {
        let connector = connector.clone();
        let client_name_and_version = client_name_and_version.clone();
        let alive = alive.clone();
        async move {
            peer_info_reader::read_metainfo_from_peer(
                addr,
                peer_id,
                info_hash,
                peer_connection_options,
                // This shouldn't be called anyway as we aren't reading/writing to disk, so it's
                // ok not to use a shared one.
                BlockingSpawner::new(1),
                connector,
                client_name_and_version,
                alive,
            )
            .instrument(debug_span!("read_metainfo_from_peer", ?addr))
            .await
            .map(|(info, info_bytes)| (addr, info, info_bytes))
            .with_context(|| format!("error reading metainfo from {addr}"))
        }
    };

    let mut unordered = FuturesUnordered::new();

    let mut addrs_completed = false;

    loop {
        if addrs_completed && waiting.is_empty() && unordered.is_empty() {
            return ReadMetainfoResult::ChannelClosed { seen };
        }

        tokio::select! {
            done = unordered.next(), if !unordered.is_empty() => {
                match done {
                    Some(Ok((sender, info, info_bytes))) => {
                        let alive = std::mem::take(&mut *alive.lock());
                        let seen = [sender].into_iter().chain(alive).chain(seen).unique().collect();
                        return ReadMetainfoResult::Found { info, info_bytes, seen, rx: addrs };
                    }
                    Some(Err(e)) => {
                        debug!("{:#}", e);
                    },
                    None => unreachable!()
                }
            }

            // one wait for all, so that a torrent's own dialling gets its turns too
            _ = connector.wait_to_dial(), if !waiting.is_empty() && unordered.len() < MAX_CONNECTIONS => {
                unordered.extend(waiting.pop_front().map(&read_info));
            }

            next_addr = addrs.next(), if !addrs_completed => {
                match next_addr {
                    Some(addr) => {
                        if seen.insert(addr) {
                            waiting.push_back(addr);
                        }
                        continue;
                    },
                    None => {
                        addrs_completed = true;
                    },
                }
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use dht::{DhtBuilder, Id20};
    use librqbit_core::peer_id::generate_peer_id;

    use super::*;
    use std::{
        str::FromStr,
        sync::{Arc, Once},
    };

    static LOG_INIT: Once = Once::new();

    fn init_logging() {
        #[allow(unused_must_use)]
        LOG_INIT.call_once(|| {
            // pretty_env_logger::try_init();
        })
    }

    #[tokio::test]
    #[ignore]
    async fn read_metainfo_from_dht() {
        init_logging();

        let info_hash = Id20::from_str("cab507494d02ebb1178b38f2e9d7be299c86b862").unwrap();
        let dht = DhtBuilder::new().await.unwrap();

        let peer_rx = dht.get_peers(info_hash, None, Arc::new(|| false));
        let peer_id = generate_peer_id(b"-xx1234-");
        match read_metainfo_from_peer_receiver(
            peer_id,
            info_hash,
            Vec::new(),
            peer_rx,
            None,
            Arc::new(StreamConnector::new(Default::default()).await.unwrap()),
            crate::client_name_and_version().to_owned(),
        )
        .await
        {
            ReadMetainfoResult::Found { info, .. } => dbg!(info),
            ReadMetainfoResult::ChannelClosed { .. } => todo!("should not have happened"),
        };
    }
}
