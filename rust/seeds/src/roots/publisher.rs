use super::{DURABLE_ACK, MAX_BATCH_BYTES, MAX_BATCH_RECORDS, MAX_PIL_BYTES, SEEDS_PROTOCOL};
use futures_util::{SinkExt, StreamExt};
use std::{io, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, client::IntoClientRequest, protocol::WebSocketConfig},
};

/// One persistent Roots connection for a registered branch. One call to
/// `publish` sends one batch and waits for its durable acknowledgement.
pub struct Publisher {
    socket: Option<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    deadline: Duration,
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

impl Publisher {
    /// Connect to the registered seeds URL with the local encoder Definition.
    /// Remote connections use WSS and system trust. Loopback also supports WS.
    pub async fn connect(
        endpoint: &str,
        branch: u16,
        definition: &crate::SeedDefinition,
        token: Option<&str>,
        deadline: Duration,
    ) -> Result<Self> {
        if branch == 0 || definition.digest().is_empty() || deadline.is_zero() {
            return Err("Roots requires a branch, Definition digest and positive timeout".into());
        }
        let mut request = endpoint.into_client_request()?;
        let uri = request.uri();
        let host = uri.host().unwrap_or_default().trim_matches(['[', ']']);
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if uri.scheme_str() != Some("wss") && !(uri.scheme_str() == Some("ws") && loopback) {
            return Err("Remote Roots connections require wss".into());
        }
        let digest: String = definition
            .digest()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let headers = request.headers_mut();
        if let Some(token) = token {
            let mut value = format!("Bearer {token}")
                .parse::<tokio_tungstenite::tungstenite::http::HeaderValue>()?;
            value.set_sensitive(true);
            headers.insert("authorization", value);
        }
        headers.insert("trunk-branch", branch.into());
        headers.insert("definition-version", digest.parse()?);
        headers.insert("sec-websocket-protocol", SEEDS_PROTOCOL.parse()?);
        let config = WebSocketConfig::default()
            .max_message_size(Some(1024))
            .max_frame_size(Some(1024));
        let (socket, response) = timeout(
            deadline,
            connect_async_with_config(request, Some(config), true),
        )
        .await??;
        let headers = response.headers();
        if headers.get("definition-version").map(|v| v.as_bytes()) != Some(digest.as_bytes())
            || headers.get("sec-websocket-protocol").map(|v| v.as_bytes())
                != Some(SEEDS_PROTOCOL.as_bytes())
        {
            return Err("Roots returned a different Definition or protocol".into());
        }
        Ok(Self {
            socket: Some(socket),
            deadline,
        })
    }

    /// The caller retains its PILs. If I/O fails or the future is cancelled
    /// after sending begins, delivery is uncertain and the connection is retired.
    pub async fn publish(&mut self, records: &[impl AsRef<[u8]>]) -> Result<()> {
        let wire = frame(records)?;
        let mut socket = self.socket.take().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "Roots publisher requires reconnection",
            )
        })?;
        timeout(self.deadline, async {
            socket.send(Message::Binary(wire.into())).await?;
            while let Some(message) = socket.next().await {
                match message? {
                    Message::Binary(bytes) if bytes.as_ref() == DURABLE_ACK => {
                        return Result::Ok(());
                    }
                    Message::Ping(_) => socket.flush().await?,
                    Message::Pong(_) => {}
                    Message::Close(Some(frame)) => {
                        return Err(format!(
                            "Roots closed before acknowledgement: {} {}",
                            frame.code, frame.reason
                        )
                        .into());
                    }
                    _ => return Err("Missing Roots batch acknowledgement".into()),
                }
            }
            Err("Roots disconnected before acknowledgement".into())
        })
        .await??;
        self.socket = Some(socket);
        Ok(())
    }
}

fn frame(records: &[impl AsRef<[u8]>]) -> Result<Vec<u8>> {
    if records.is_empty() || records.len() > MAX_BATCH_RECORDS {
        return Err("Invalid Roots batch count".into());
    }
    let mut size = 0;
    for record in records {
        let len = record.as_ref().len();
        if len == 0 || len > MAX_PIL_BYTES || size + 4 + len > MAX_BATCH_BYTES {
            return Err("Invalid Roots PIL or batch size".into());
        }
        size += 4 + len;
    }
    let mut wire = Vec::with_capacity(size);
    for record in records {
        let bytes = record.as_ref();
        wire.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        wire.extend_from_slice(bytes);
    }
    Ok(wire)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_limits_include_length_prefixes() {
        assert_eq!(
            frame(&[&[7, 8][..], &[9]]).unwrap(),
            [0, 0, 0, 2, 7, 8, 0, 0, 0, 1, 9]
        );
        assert!(frame(&[] as &[&[u8]]).is_err());
        assert!(frame(&[&[] as &[u8]]).is_err());
        assert!(frame(&vec![[1]; MAX_BATCH_RECORDS]).is_ok());
        assert!(frame(&vec![[1]; MAX_BATCH_RECORDS + 1]).is_err());
        let max = vec![0; MAX_PIL_BYTES + 1];
        assert!(frame(&[&max]).is_err());
        let record = &max[..MAX_PIL_BYTES];
        assert_eq!(
            frame(&[record, record, record, &record[..record.len() - 16]])
                .unwrap()
                .len(),
            MAX_BATCH_BYTES
        );
        assert!(frame(&[record; 4]).is_err());
    }
}
