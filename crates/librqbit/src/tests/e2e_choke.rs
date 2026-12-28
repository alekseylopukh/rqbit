use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use super::fake_peer::{
    ClientOpts, FakePeer, PIECES, Recv, SeederOpts, Wire, peer_id, run, start_client, start_seeder,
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

        let mut haves = HashSet::new();
        let deadline = Instant::now() + Duration::from_secs(8);
        while haves.len() < PIECES as usize {
            let left = deadline.saturating_duration_since(Instant::now());
            match peer.recv(left).await {
                Recv::Msg(Wire::Request(piece, begin, len)) => {
                    peer.piece(piece, begin, seed.block(piece, begin, len))
                        .await?;
                }
                Recv::Msg(Wire::Have(piece)) => {
                    haves.insert(piece);
                }
                Recv::Msg(_) => {}
                Recv::Timeout | Recv::Closed => break,
            }
        }
        assert_eq!(
            haves.len(),
            PIECES as usize,
            "all pieces arrive after the unchoke"
        );
        Ok(())
    })
    .await
}
