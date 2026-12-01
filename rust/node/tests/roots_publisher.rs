use data_seeds::roots::{Publisher, SEEDS_PROTOCOL};
use futures::{SinkExt, StreamExt};
use std::{io, time::Duration};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn interrupted_delivery(cancel: bool) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (received, wait_received) = oneshot::channel();
    let (release, wait_release) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = accept_hdr_async(stream, |req: &Request, mut res: Response| {
            assert_eq!(req.headers()["authorization"], "Bearer example");
            res.headers_mut().insert(
                "definition-version",
                req.headers()["definition-version"].clone(),
            );
            res.headers_mut()
                .insert("sec-websocket-protocol", SEEDS_PROTOCOL.parse().unwrap());
            Ok(res)
        })
        .await?;
        assert_eq!(
            ws.next().await.transpose()?.unwrap(),
            Message::binary(vec![0, 0, 0, 1, 42])
        );
        if cancel {
            received.send(()).unwrap();
            wait_release.await?;
        } else {
            ws.send(Message::binary(vec![0])).await?;
        }
        Result::Ok(())
    });
    let mut writer = Publisher::connect(
        &format!("ws://{address}/branch/seeds"),
        1,
        data_seeds::seed::log::http()?.definition(),
        Some("example"),
        Duration::from_secs(5),
    )
    .await?;
    assert!(writer.publish(&[] as &[&[u8]]).await.is_err());
    if cancel {
        tokio::select! {
            result = writer.publish(&[[42]]) => panic!("publish completed before ACK: {result:?}"),
            ready = wait_received => ready?,
        }
        release.send(()).unwrap();
    } else {
        assert!(writer.publish(&[[42]]).await.is_err());
    }
    let error = writer.publish(&[[43]]).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::NotConnected
    );
    server.await??;
    Ok(())
}

#[tokio::test]
async fn invalid_ack_retires_connection() -> Result<()> {
    interrupted_delivery(false).await
}

#[tokio::test]
async fn cancelled_publish_retires_connection() -> Result<()> {
    interrupted_delivery(true).await
}

#[tokio::test]
async fn buffered_failure_recovers_in_flight_and_queued_records() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (received, first_batch) = oneshot::channel();
    let (release, drop_ack) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut ws = accept_hdr_async(stream, |req: &Request, mut res: Response| {
            res.headers_mut().insert(
                "definition-version",
                req.headers()["definition-version"].clone(),
            );
            res.headers_mut()
                .insert("sec-websocket-protocol", SEEDS_PROTOCOL.parse().unwrap());
            Ok(res)
        })
        .await?;
        // A single PIL is sent on the timer, even without a flush or another write.
        assert_eq!(
            ws.next().await.transpose()?.unwrap(),
            Message::binary(vec![0, 0, 0, 1, 1])
        );
        received.send(()).unwrap();
        drop_ack.await?;
        Result::Ok(())
    });
    let delivery = Publisher::connect(
        &format!("ws://{address}/branch/seeds"),
        1,
        data_seeds::seed::log::http()?.definition(),
        None,
        Duration::from_secs(5),
    )
    .await?
    .buffered();
    delivery.write(&[1]).await?;
    tokio::time::timeout(Duration::from_secs(2), first_batch).await??;
    for i in 2..=64 {
        delivery.write(&[i]).await?;
    }
    release.send(()).unwrap();
    assert!(delivery.flush().await.is_err());
    let error = delivery.close().await.unwrap_err();
    assert_eq!(
        error.unacknowledged,
        (1..=64).map(|i| vec![i]).collect::<Vec<_>>()
    );
    server.await??;
    Ok(())
}

#[tokio::test]
async fn connection_rejects_mismatched_definition_before_delivery() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let _ = accept_hdr_async(stream, |_: &Request, mut res: Response| {
            res.headers_mut()
                .insert("definition-version", "other".parse().unwrap());
            res.headers_mut()
                .insert("sec-websocket-protocol", SEEDS_PROTOCOL.parse().unwrap());
            Ok(res)
        })
        .await?;
        Result::Ok(())
    });
    let logger = data_seeds::seed::log::database()?;
    let result = Publisher::connect(
        &format!("ws://{address}/branch/seeds"),
        1,
        logger.definition(),
        None,
        Duration::from_secs(5),
    )
    .await;
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("different Definition")
    );
    server.await??;
    let result = Publisher::connect(
        "ws://192.0.2.1/branch/seeds",
        1,
        logger.definition(),
        Some("example"),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(
        result.err().unwrap().to_string(),
        "Remote Roots connections require wss"
    );
    Ok(())
}
