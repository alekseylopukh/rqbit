use std::{net::Ipv4Addr, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    spawn_utils::BlockingSpawner,
};

#[tokio::test]
async fn test_a_refused_connection_does_not_hold_up_the_others() -> anyhow::Result<()> {
    let dir = TempDir::with_prefix("incoming_e2e")?;
    let file = dir.path().join("file.bin");
    std::fs::write(&file, [7u8; 40_000])?;
    let torrent = crate::create_torrent(
        &file,
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle")?;
    timeout(Duration::from_secs(10), handle.wait_until_completed()).await??;

    let hello = |info_hash: &[u8; 20]| {
        let mut h = b"\x13BitTorrent protocol".to_vec();
        h.extend([0; 8]);
        h.extend(info_hash);
        h.extend(b"-TS0001-000000000001");
        h
    };
    let addr = session.listen_addr().context("not listening")?;
    let mut good = TcpStream::connect(addr).await?;
    let mut bad = TcpStream::connect(addr).await?;
    sleep(Duration::from_millis(200)).await;
    bad.write_all(&hello(&[1; 20])).await?;
    sleep(Duration::from_millis(200)).await;
    good.write_all(&hello(&handle.info_hash().0)).await?;
    timeout(Duration::from_secs(3), good.read_exact(&mut [0u8; 68]))
        .await
        .context("no answer")??;
    Ok(())
}
