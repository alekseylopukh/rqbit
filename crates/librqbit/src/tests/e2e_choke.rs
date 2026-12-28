use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use super::fake_peer::{
    ClientOpts, FakePeer, Recv, SeederOpts, Wire, peer_id, run, start_client, start_seeder,
};

// A peer drops the requests it has when it chokes us (BEP 3), so they have to be sent again
// after the unchoke. Otherwise the peer has nothing to send and we have no free slots to ask.
#[tokio::test(flavor = "multi_thread")]
async fn test_requests_are_sent_again_after_choke_and_unchoke() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;
        let mut peer =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0001-")).await?;
        peer.bitfield(&[0b1111_0000]).await?;
        peer.unchoke().await?;

        // Collect what is asked, serve none of it.
        let mut dropped = HashSet::new();
        while let Recv::Msg(m) = peer.recv(Duration::from_secs(1)).await {
            if let Wire::Request(piece, begin, len) = m {
                dropped.insert((piece, begin, len));
            }
        }
        assert!(!dropped.is_empty(), "the client asked for something");
        peer.send(0, &[]).await?;
        peer.unchoke().await?;

        let deadline = Instant::now() + Duration::from_secs(8);
        while !client.handle.stats().finished && Instant::now() < deadline {
            if let Recv::Msg(Wire::Request(piece, begin, len)) =
                peer.recv(Duration::from_millis(100)).await
            {
                peer.piece(piece, begin, seed.block(piece, begin, len))
                    .await?;
            }
        }
        assert!(
            client.handle.stats().finished,
            "all pieces arrive after the unchoke"
        );
        Ok(())
    })
    .await
}

// A peer that chokes us has nothing to say until its turn for us comes. One that has our
// requests and doesn't answer them is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn test_silent_peer_is_kept_only_if_it_owes_nothing() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;
        let mut choking =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0001-")).await?;
        choking.bitfield(&[0b1111_0000]).await?;
        let mut stuck =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0002-")).await?;
        stuck.bitfield(&[0b1111_0000]).await?;
        stuck.unchoke().await?;

        let ((_, choking_closed), (_, stuck_closed)) = tokio::join!(
            choking.collect(Duration::from_secs(25)),
            stuck.collect(Duration::from_secs(25))
        );
        assert!(!choking_closed, "a choking peer is kept");
        assert!(
            stuck_closed,
            "a peer that doesn't answer requests is dropped"
        );
        Ok(())
    })
    .await
}
