//! Hole punching (BEP 55) between three real sessions on 127.0.0.1: the client can reach the seeder
//! only by a connection that both make at the same time, which the relay arranges.

use std::{net::Ipv4Addr, num::NonZeroU32, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use bytes::Bytes;
use tempfile::TempDir;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, EncryptionPolicy,
    ListenerMode, ListenerOptions, Session, SessionOptions, limits::LimitsConfig,
    spawn_utils::BlockingSpawner, torrent_state::ManagedTorrentHandle,
};

async fn session(
    dir: &Path,
    download_bps: Option<u32>,
    encryption: EncryptionPolicy,
) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.into(),
        SessionOptions {
            dht: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpAndUtp,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            connect: Some(ConnectionOptions::default()),
            ipv4_only: true,
            disable_local_service_discovery: true,
            ratelimits: LimitsConfig {
                download_bps: download_bps.and_then(NonZeroU32::new),
                upload_bps: None,
            },
            encryption,
            ..Default::default()
        },
    )
    .await
}

async fn add(
    session: &Arc<Session>,
    torrent: &Bytes,
    out: &Path,
    peer: Option<std::net::SocketAddr>,
) -> anyhow::Result<ManagedTorrentHandle> {
    session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.clone()),
            Some(AddTorrentOptions {
                initial_peers: peer.map(|p| vec![p]),
                output_folder: Some(out.to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle")
}

async fn downloads_through_a_punched_hole(encryption: EncryptionPolicy) -> anyhow::Result<()> {
    let dir = TempDir::with_prefix("holepunch_e2e")?;
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src)?;
    let data: Vec<u8> = (0..2_000_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(src.join("file.bin"), &data)?;
    let torrent = crate::create_torrent(
        &src.join("file.bin"),
        CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(2),
    )
    .await?
    .as_bytes()?;

    let seeder = session(dir.path(), None, encryption).await?;
    let seeded = add(&seeder, &torrent, &src, None).await?;
    timeout(Duration::from_secs(20), seeded.wait_until_completed()).await??;
    let seeder_addr = seeder.listen_addr().context("seeder not listening")?;

    // Slow, so that it neither finishes nor gives the client much.
    let relay = session(dir.path(), Some(16384), encryption).await?;
    add(
        &relay,
        &torrent,
        &dir.path().join("relay"),
        Some(seeder_addr),
    )
    .await?;
    let relay_addr = relay.listen_addr().context("relay not listening")?;

    let client = session(dir.path(), None, encryption).await?;
    client.connector.only_punched.set(seeder_addr).unwrap();
    let out = dir.path().join("client");
    let handle = add(&client, &torrent, &out, Some(relay_addr)).await?;
    timeout(Duration::from_secs(20), handle.wait_until_completed())
        .await
        .context("the client never got the file")??;
    assert!(std::fs::read(out.join("file.bin"))? == data);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_hole_is_punched() -> anyhow::Result<()> {
    downloads_through_a_punched_hole(EncryptionPolicy::Disabled).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_hole_is_punched_for_an_encrypted_connection() -> anyhow::Result<()> {
    downloads_through_a_punched_hole(EncryptionPolicy::Prefer).await
}
