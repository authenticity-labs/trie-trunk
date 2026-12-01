//! TLS and QUIC terminate here. All protocols dispatch to the same router.
use super::{Origin, api};
use crate::{Node, Result};
use axum::{Router, body::Body};
use bytes::Buf;
use futures::StreamExt;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto::Builder,
    service::TowerToHyperService,
};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};
use tower::ServiceExt;

pub struct Listeners<'a> {
    pub http: Option<SocketAddr>,
    pub unix: Option<&'a Path>,
    pub https: Vec<SocketAddr>,
    pub quic: Vec<SocketAddr>,
    pub cert: Option<&'a Path>,
    pub key: Option<&'a Path>,
    pub ca: Option<&'a Path>,
}

pub(super) struct SocketFile {
    path: PathBuf,
    identity: (u64, u64),
}
impl Drop for SocketFile {
    fn drop(&mut self) {
        if self
            .path
            .symlink_metadata()
            .and_then(|m| crate::platform::identity_at(&self.path, &m))
            .is_ok_and(|id| id == self.identity)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn identity(cert: &Path, key: &Path, ca: Option<&Path>) -> Result<rustls::ServerConfig> {
    let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?;
    let builder = if let Some(ca) = ca {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(ca)? {
            roots.add(cert?)?;
        }
        builder.with_client_cert_verifier(
            rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                Arc::new(rustls::crypto::ring::default_provider()),
            )
            .build()?,
        )
    } else {
        builder.with_no_client_auth()
    };
    Ok(builder.with_single_cert(
        CertificateDer::pem_file_iter(cert)?.collect::<std::result::Result<Vec<_>, _>>()?,
        PrivateKeyDer::from_pem_file(key)?,
    )?)
}

impl Origin {
    pub fn listen(
        node: Arc<Node>,
        cache: String,
        token: Option<String>,
        cfg: Listeners<'_>,
    ) -> Result<Self> {
        if cfg.http.is_some_and(|a| !a.ip().is_loopback()) {
            return Err("Plain HTTP must bind a loopback IP".into());
        }
        let secure = !cfg.https.is_empty() || !cfg.quic.is_empty();
        if secure && token.as_ref().is_none_or(String::is_empty) && cfg.ca.is_none() {
            return Err("TLS requires a client CA or a bearer token".into());
        }
        let tls = if secure {
            Some(identity(
                cfg.cert.ok_or("Missing TLS certificate")?,
                cfg.key.ok_or("Missing TLS key")?,
                cfg.ca,
            )?)
        } else {
            None
        };
        let limits = crate::policy::concurrency::Concurrency::load(&node)?;
        let router = api(node, cache, token, &limits)?;
        let runtime = limits.runtime()?;
        let mut socket_file = None;
        let mut addresses = Vec::new();
        runtime.block_on(async {
            if let Some(addr) = cfg.http {
                let listener = tokio::net::TcpListener::bind(addr).await?;
                addresses.push(listener.local_addr()?);
                let service = router.clone().layer(axum::Extension(super::Loopback));
                tokio::spawn(async move {
                    if let Err(e) = axum::serve(listener, service).await {
                        eprintln!("HTTP listener failed: {e}");
                    }
                });
            }
            if let Some(path) = cfg.unix {
                #[cfg(unix)]
                let listener = tokio::net::UnixListener::bind(path)?;
                #[cfg(windows)]
                let listener = crate::platform::HttpSocket(uds_compat::UnixListener::bind(path)?);
                socket_file = Some(SocketFile {
                    path: path.into(),
                    identity: crate::platform::identity_at(path, &path.symlink_metadata()?)?,
                });
                crate::platform::protect_socket(path)?;
                let service = router.clone();
                tokio::spawn(async move {
                    if let Err(e) = axum::serve(listener, service).await {
                        eprintln!("Unix HTTP listener failed: {e}");
                    }
                });
            }
            if let Some(tls) = tls {
                let mut tcp_tls = tls.clone();
                tcp_tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
                let acceptor = TlsAcceptor::from(Arc::new(tcp_tls));
                for addr in cfg.https {
                    let listener = tokio::net::TcpListener::bind(addr).await?;
                    addresses.push(listener.local_addr()?);
                    let (service, acceptor) = (router.clone(), acceptor.clone());
                    tokio::spawn(async move {
                        let slots = Arc::new(tokio::sync::Semaphore::new(limits.secure_connections));
                        while let Ok((socket, _)) = listener.accept().await {
                            let Ok(slot) = slots.clone().try_acquire_owned() else {
                                continue;
                            };
                            let (service, acceptor) = (service.clone(), acceptor.clone());
                            tokio::spawn(async move {
                                let _slot = slot;
                                if let Ok(Ok(io)) = tokio::time::timeout(
                                    Duration::from_secs(10),
                                    acceptor.accept(socket),
                                )
                                .await
                                {
                                    let mut connection = Builder::new(TokioExecutor::new());
                                    connection
                                        .http1()
                                        .timer(TokioTimer::new())
                                        .header_read_timeout(Duration::from_secs(15));
                                    let _ = connection
                                        .serve_connection_with_upgrades(
                                            TokioIo::new(io),
                                            TowerToHyperService::new(service),
                                        )
                                        .await;
                                }
                            });
                        }
                    });
                }
                let mut udp_tls = tls;
                udp_tls.alpn_protocols = vec![b"h3".to_vec()];
                for addr in cfg.quic {
                    let config = quinn::ServerConfig::with_crypto(Arc::new(
                        quinn::crypto::rustls::QuicServerConfig::try_from(udp_tls.clone())?,
                    ));
                    let endpoint = quinn::Endpoint::server(config, addr)?;
                    addresses.push(endpoint.local_addr()?);
                    let service = router.clone();
                    tokio::spawn(async move {
                        let slots = Arc::new(tokio::sync::Semaphore::new(limits.secure_connections));
                        while let Some(incoming) = endpoint.accept().await {
                            let Ok(slot) = slots.clone().try_acquire_owned() else {
                                incoming.refuse();
                                continue;
                            };
                            let app = service.clone();
                            tokio::spawn(async move {
                                let _slot = slot;
                                if let Ok(connection) = incoming.await {
                                    let _ = serve_quic(connection, app).await;
                                }
                            });
                        }
                    });
                }
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        Ok(Self {
            _runtime: runtime,
            addresses,
            _socket: socket_file,
        })
    }
}

async fn serve_quic(connection: quinn::Connection, router: Router) -> Result<()> {
    let mut http = h3::server::Connection::new(h3_quinn::Connection::new(connection)).await?;
    while let Some(incoming) = http.accept().await? {
        let router = router.clone();
        tokio::spawn(async move {
            let (request, stream) = incoming.resolve_request().await?;
            let (mut send, recv) = stream.split();
            let chunks = futures::stream::try_unfold(recv, |mut recv| async move {
                let chunk = recv
                    .recv_data()
                    .await?
                    .map(|mut chunk| chunk.copy_to_bytes(chunk.remaining()));
                Ok::<_, h3::error::StreamError>(chunk.map(|data| (data, recv)))
            });
            let response = router
                .oneshot(request.map(|_| Body::from_stream(chunks)))
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            send.send_response(axum::http::Response::from_parts(parts, ()))
                .await?;
            let mut chunks = body.into_data_stream();
            while let Some(data) = chunks.next().await {
                send.send_data(data?).await?;
            }
            send.finish().await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        });
    }
    Ok(())
}
