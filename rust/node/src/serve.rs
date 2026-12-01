//! Process lifetime for the registered node's local control socket.
#[cfg(unix)]
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};
use std::{
    io::{self, BufRead, Read, Write},
    path::PathBuf,
    sync::Arc,
};
use trunk_node::{Node, Result, service::Service};

#[derive(clap::Parser)]
#[command(name = "trunk serve", disable_version_flag = true)]
struct Options {
    #[arg(long)]
    dir: Option<PathBuf>,
    /// TLS and HTTP/3 service port on the configured TRUNK_HOST.
    #[arg(long, requires = "env")]
    serve_port: Option<u16>,
    /// Additional TLS Roots port on the same host.
    #[arg(long, requires = "serve_port")]
    roots_port: Option<u16>,
    /// Read deployment settings from this file.
    #[arg(long)]
    env: Option<PathBuf>,
    /// Serve the registered API over the local Unix socket.
    #[arg(long)]
    socket: Option<PathBuf>,
    /// TLS endpoint for HTTP/1.1, HTTP/2, and Roots WebSockets. Repeatable.
    #[arg(long)]
    https: Vec<std::net::SocketAddr>,
    /// TLS endpoint for HTTP/3 over UDP. Repeatable.
    #[arg(long)]
    quic: Vec<std::net::SocketAddr>,
    #[arg(long)]
    cert: Option<PathBuf>,
    #[arg(long)]
    key: Option<PathBuf>,
    #[arg(long)]
    client_ca: Option<PathBuf>,
    /// Select storage for an explicitly configured service directory.
    #[arg(long,value_parser=["pack","browse"])]
    storage: Option<String>,
    #[arg(long, required_unless_present_any = ["postgres","http_address","socket","https","quic","serve_port"])]
    control_socket: Option<PathBuf>,
    #[arg(long, requires = "control_socket")]
    stdio: bool,
    /// Trusted reverse-proxy HTTP origin on a loopback address.
    #[arg(long)]
    http_address: Option<std::net::SocketAddr>,
    #[arg(long)]
    cache: Option<String>,
    /// Initialize a fresh Beds directory from this origin, or reuse it on restart.
    #[arg(long, requires = "cache")]
    origin: Option<String>,
    /// Read-only PostgreSQL listener (IP:port).
    #[arg(long)]
    postgres: Option<String>,
    #[arg(long, requires_all = ["postgres", "postgres_key"])]
    postgres_cert: Option<String>,
    #[arg(long, requires_all = ["postgres", "postgres_cert"])]
    postgres_key: Option<String>,
}

fn password(settings: &crate::serve_env::Settings) -> Result<String> {
    let value = settings.get("TRUNK_PG_PASSWORD")?;
    let file = settings.get("TRUNK_PG_PASSWORD_FILE")?;
    match (value, file) {
        (Some(_), Some(_)) => {
            Err("Set only one of TRUNK_PG_PASSWORD and TRUNK_PG_PASSWORD_FILE".into())
        }
        (Some(value), None) => Ok(value),
        (None, Some(file)) => {
            let mut secret = std::fs::read_to_string(file)?;
            if secret.ends_with('\n') {
                secret.pop();
                if secret.ends_with('\r') {
                    secret.pop();
                }
            }
            Ok(secret)
        }
        _ => Err("PostgreSQL requires TRUNK_PG_PASSWORD or TRUNK_PG_PASSWORD_FILE".into()),
    }
}

pub fn run(args: &[String]) -> Result<()> {
    use clap::Parser;
    let mut options = match args {
        [root, socket] if !root.starts_with('-') && !socket.starts_with('-') => Options {
            dir: Some(root.into()),
            serve_port: None,
            roots_port: None,
            env: None,
            socket: None,
            https: Vec::new(),
            quic: Vec::new(),
            cert: None,
            key: None,
            client_ca: None,
            storage: None,
            control_socket: Some(socket.into()),
            stdio: true,
            http_address: None,
            cache: None,
            origin: None,
            postgres: None,
            postgres_cert: None,
            postgres_key: None,
        },
        _ => match Options::try_parse_from(
            std::iter::once("trunk serve").chain(args.iter().map(String::as_str)),
        ) {
            Ok(opts) => opts,
            Err(e) if e.kind() == clap::error::ErrorKind::DisplayHelp => {
                e.print()?;
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        },
    };
    let settings = crate::serve_env::Settings::read(options.env.as_deref())?;
    let dir = options
        .dir
        .or(settings.get("TRUNK_DIR")?.map(PathBuf::from))
        .ok_or("Select a node directory with --dir or TRUNK_DIR")?;
    if let Some(port) = options.serve_port {
        let host = settings
            .get("TRUNK_HOST")?
            .unwrap_or_else(|| "127.0.0.1".into())
            .parse::<std::net::IpAddr>()?;
        options.https.push((host, port).into());
        options.quic.push((host, port).into());
        if let Some(roots) = options.roots_port {
            options.https.push((host, roots).into());
        }
        options
            .socket
            .get_or_insert_with(|| dir.join(".trunk/search.sock"));
    }
    let network = options.http_address.is_some()
        || options.socket.is_some()
        || !options.quic.is_empty()
        || !options.https.is_empty();
    let budget = settings
        .get("TRUNK_NATIVE_MEMORY_BYTES")?
        .map(|s| s.parse::<usize>())
        .transpose()?;
    if budget == Some(0) {
        return Err("Memory budget must be positive".into());
    }
    let token = settings.get("TRUNK_ORIGIN_TOKEN")?;
    let bound_url = settings.get("TRUNK_ORIGIN_URL")?;
    if let Some(url) = &options.origin {
        if options.storage.as_deref() == Some("pack") {
            return Err("--origin requires Beds storage".into());
        }
        if bound_url.as_ref().is_some_and(|bound| bound != url) {
            return Err("--origin does not match TRUNK_ORIGIN_URL".into());
        }
        Node::bootstrap_beds(&dir, options.cache.as_deref().ok_or("Select a replica cache")?, url, token.as_deref())?;
        options.storage = Some("browse".into());
    }
    let config_path = dir.join(".trunk/node.json");
    let mut node = if options.storage.is_some() || budget.is_some() {
        let saved = if config_path.try_exists()? {
            Some(serde_json::from_reader::<_, trunk_node::Configuration>(
                std::fs::File::open(config_path)?,
            )?)
        } else {
            None
        };
        let mode = match options.storage.as_deref() {
            Some("pack") => Some(trunk_node::Storage::Pack),
            Some("browse") => Some(trunk_node::Storage::Browse),
            _ => None,
        };
        if saved
            .as_ref()
            .is_some_and(|s| mode.is_some_and(|m| m != s.storage))
        {
            return Err("Storage setting differs from installed node".into());
        }
        let config = match saved {
            Some(c) => c,
            None => trunk_node::Configuration {
                name: "Trunk".into(),
                storage: mode.ok_or("Select the service storage representation")?,
            },
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as u64;
        Node::open_with(&dir, config, budget.unwrap_or(1 << 30), now)?
    } else {
        Node::open(&dir)?
    };
    if let Some(token) = token {
        let url = options.origin.or(bound_url).ok_or("TRUNK_ORIGIN_TOKEN requires an origin URL")?;
        node.authorize_origin(&url, &token)?;
    }
    let node = Arc::new(node);
    // Install signal handlers before exposing the socket so an immediate stop
    // takes the same cleanup path as a normal shutdown.
    #[cfg(unix)]
    let signals = if options.stdio {
        None
    } else {
        Some(Signals::new([SIGINT, SIGTERM])?)
    };
    #[cfg(windows)]
    let stop = if options.stdio { None } else {
        let (signal, stop) = std::sync::mpsc::channel();
        ctrlc::set_handler(move || { let _ = signal.send(()); })?;
        Some(stop)
    };
    let _postgres = if let Some(address) = options.postgres.or(settings.get("TRUNK_POSTGRES")?) {
        let service = trunk_node::postgres::Service::start(
            node.clone(),
            &address,
            password(&settings)?,
            options
                .postgres_cert
                .or(settings.get("TRUNK_POSTGRES_CERT")?)
                .as_deref()
                .unwrap_or(""),
            options
                .postgres_key
                .or(settings.get("TRUNK_POSTGRES_KEY")?)
                .as_deref()
                .unwrap_or(""),
            node.database_utc_offsets()?,
        )?;
        eprintln!("PostgreSQL listening on {}", service.address);
        Some(service)
    } else {
        None
    };
    let control_socket = options
        .control_socket
        .unwrap_or_else(|| dir.join(".trunk/control.sock"));
    let interval = match settings.get("TRUNK_FLUSH")? {
        Some(s) => data_seeds::cast::duration(&s, "ns")?
            .uint()?
            .try_into()
            .map(std::time::Duration::from_nanos)?,
        None => std::time::Duration::from_secs(30),
    };
    let _control = Service::start_with_interval(node.clone(), &control_socket, interval)?;
    let _http = if network {
        let cert = options
            .cert
            .or(settings.get("TRUNK_CERT")?.map(PathBuf::from));
        let key = options
            .key
            .or(settings.get("TRUNK_KEY")?.map(PathBuf::from));
        let ca = options
            .client_ca
            .or(settings.get("TRUNK_CLIENT_CA")?.map(PathBuf::from));
        let service = trunk_node::http::Origin::listen(
            node.clone(),
            options
                .cache
                .or(settings.get("TRUNK_CACHE")?)
                .ok_or("Select a cache")?,
            settings.get("TRUNK_TOKEN")?,
            trunk_node::http::Listeners {
                http: options.http_address,
                unix: options.socket.as_deref(),
                https: options.https,
                quic: options.quic,
                cert: cert.as_deref(),
                key: key.as_deref(),
                ca: ca.as_deref(),
            },
        )?;
        for address in &service.addresses {
            eprintln!("Trunk listening on {address}");
        }
        Some(service)
    } else {
        None
    };
    #[cfg(windows)]
    if let Some(stop) = stop { stop.recv()?; return Ok(()); }
    #[cfg(unix)]
    if let Some(mut signals) = signals {
        signals.forever().next();
        return Ok(());
    }
    control(&node, io::stdin().lock(), io::stdout().lock())
}

fn control(node: &Node, mut input: impl BufRead, mut output: impl Write) -> Result<()> {
    let mut line = String::new();
    loop {
        line.clear();
        let bytes = (&mut input).take(4097).read_line(&mut line)?;
        if bytes == 0 {
            return Ok(());
        }
        if bytes > 4096 {
            return Err("Control request exceeds 4096 bytes".into());
        }
        let response = match line.trim() {
            "status" => serde_json::json!({"ok":true,"configuration":node.configuration()}),
            "close" => return Ok(()),
            _ => serde_json::json!({"ok":false,"error":"Unknown lifecycle action"}),
        };
        writeln!(output, "{response}")?;
        output.flush()?;
    }
}
