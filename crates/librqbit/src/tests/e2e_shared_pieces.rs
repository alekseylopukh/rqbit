use std::{net::Ipv4Addr, num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use bytes::Bytes;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    limits::LimitsConfig, spawn_utils::BlockingSpawner, torrent_state::ManagedTorrentHandle,
};

const SIZE: usize = 24 << 20;

async fn session(dir: &Path, upload_bps: Option<u32>) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.into(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            ratelimits: LimitsConfig {
                upload_bps: upload_bps.and_then(NonZeroU32::new),
                download_bps: None,
            },
            ..Default::default()
        },
    )
    .await
}

struct Swarm {
    dir: TempDir,
    content: Vec<u8>,
    torrent: Bytes,
    seeders: Vec<(Arc<Session>, ManagedTorrentHandle)>,
}

impl Swarm {
    /// Seeders of one file, each with its upload speed.
    async fn new(size: usize, piece_length: u32, upload_bps: &[u32]) -> anyhow::Result<Self> {
        let dir = TempDir::with_prefix("shared_e2e")?;
        let src = dir.path().join("src");
        std::fs::create_dir(&src)?;
        let content: Vec<u8> = (0..size as u32 / 4)
            .flat_map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes())
            .collect();
        std::fs::write(src.join("file.bin"), &content)?;
        let torrent = crate::create_torrent(
            &src.join("file.bin"),
            CreateTorrentOptions {
                piece_length: Some(piece_length),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?
        .as_bytes()?;

        let mut seeders = vec![];
        for upload_bps in upload_bps {
            let session = session(&src, Some(*upload_bps)).await?;
            let handle = session
                .add_torrent(
                    AddTorrent::TorrentFileBytes(torrent.clone()),
                    Some(AddTorrentOptions {
                        output_folder: Some(src.to_str().unwrap().to_owned()),
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .context("into_handle")?;
            timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;
            seeders.push((session, handle));
        }
        Ok(Self {
            dir,
            content,
            torrent,
            seeders,
        })
    }

    async fn client(&self) -> anyhow::Result<(Arc<Session>, ManagedTorrentHandle)> {
        let client = session(&self.dir.path().join("dst"), None).await?;
        let handle = client
            .add_torrent(
                AddTorrent::TorrentFileBytes(self.torrent.clone()),
                Some(AddTorrentOptions {
                    initial_peers: Some(
                        self.seeders
                            .iter()
                            .filter_map(|(s, _)| s.listen_addr())
                            .collect(),
                    ),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle")?;
        handle.wait_until_initialized().await?;
        Ok((client, handle))
    }

    fn sent(&self) -> u64 {
        self.seeders
            .iter()
            .filter_map(|(_, h)| h.live().map(|l| l.get_uploaded_bytes()))
            .sum()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_peers_that_share_pieces_send_little_twice() -> anyhow::Result<()> {
    // one of them is slow, as in a real swarm
    let swarm = Swarm::new(SIZE, 4 << 20, &[2 << 20, 2 << 20, 2 << 20, 256 << 10]).await?;
    let (_client, handle) = swarm.client().await?;
    let mut got = vec![];
    timeout(
        Duration::from_secs(20),
        handle.clone().stream(0).await?.read_to_end(&mut got),
    )
    .await??;
    assert!(got == swarm.content);

    let sent = swarm.sent();
    assert!(sent >= SIZE as u64, "sent {sent} of {SIZE}");
    assert!(sent < SIZE as u64 * 11 / 10, "sent {sent} of {SIZE}");
    Ok(())
}

// A peer has up to 2 MB of requests: after a seek it has to forget those for the old position, but
// not while another stream still reads there, nor when it only moves on in what it reads soon.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_seek_drops_requests_for_the_old_position_only() -> anyhow::Result<()> {
    const PIECE: usize = 256 << 10;
    const FAR: usize = 48 << 20;
    const NEAR: usize = 8 << 20;
    for (to, keep_old_stream) in [(FAR, false), (FAR, true), (NEAR, false)] {
        let swarm = Swarm::new(64 << 20, PIECE as u32, &[1 << 20]).await?;
        let (_client, handle) = swarm.client().await?;
        let mut stream = handle.clone().stream(0).await?;
        let mut byte = [0];
        timeout(Duration::from_secs(10), stream.read_exact(&mut byte)).await??;
        // the seeder's limit lets the first second's worth through at once
        tokio::time::sleep(Duration::from_secs(1)).await;

        let _old = if keep_old_stream {
            Some(handle.clone().stream(0).await?)
        } else {
            None
        };
        let before = swarm.sent();
        stream.seek(std::io::SeekFrom::Start(to as u64)).await?;
        timeout(Duration::from_secs(10), stream.read_exact(&mut byte)).await??;
        assert_eq!(byte[0], swarm.content[to]);
        let sent = swarm.sent() - before;
        if keep_old_stream || to == NEAR {
            assert!(sent > 3 << 19, "the old requests were cancelled: {sent}");
        } else {
            assert!(sent < 1 << 20, "{sent} bytes sent before the piece");
        }
    }
    Ok(())
}
