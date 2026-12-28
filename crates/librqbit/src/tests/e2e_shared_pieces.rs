use std::{net::Ipv4Addr, num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, time::timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    limits::LimitsConfig, spawn_utils::BlockingSpawner,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_peers_that_share_pieces_send_little_twice() -> anyhow::Result<()> {
    let dir = TempDir::with_prefix("shared_e2e")?;
    let src = dir.path().join("src");
    std::fs::create_dir(&src)?;
    let content: Vec<u8> = (0..SIZE as u32 / 4)
        .flat_map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes())
        .collect();
    std::fs::write(src.join("file.bin"), &content)?;
    let torrent = crate::create_torrent(
        &src.join("file.bin"),
        CreateTorrentOptions {
            piece_length: Some(4 << 20),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .as_bytes()?;

    let mut seeders = vec![];
    // one of them is slow, as in a real swarm
    for upload_bps in [2 << 20, 2 << 20, 2 << 20, 256 << 10] {
        let session = session(&src, Some(upload_bps)).await?;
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

    let client = session(&dir.path().join("dst"), None).await?;
    let handle = client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent),
            Some(AddTorrentOptions {
                initial_peers: Some(
                    seeders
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
    let mut got = vec![];
    timeout(
        Duration::from_secs(20),
        handle.clone().stream(0).await?.read_to_end(&mut got),
    )
    .await??;
    assert!(got == content);

    let sent: u64 = seeders
        .iter()
        .filter_map(|(_, h)| h.live().map(|l| l.get_uploaded_bytes()))
        .sum();
    assert!(sent >= SIZE as u64, "sent {sent} of {SIZE}");
    assert!(sent < SIZE as u64 * 11 / 10, "sent {sent} of {SIZE}");
    Ok(())
}
