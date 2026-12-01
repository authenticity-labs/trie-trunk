use std::{
    fs,
    sync::atomic::{AtomicUsize, Ordering},
};
use trunk_node::{Node, Storage};
static NEXT: AtomicUsize = AtomicUsize::new(0);
struct Directory(std::path::PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "trunk-node-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn install_reopen_and_single_owner() {
    let tmp = Directory::new();
    let path = tmp.0.join("local");
    let node = Node::install(&path, "Personal").unwrap();
    assert_eq!(node.configuration().storage, Storage::Browse);
    let original = fs::read(path.join("trunk.trie")).unwrap();
    assert!(Node::open(&path).is_err());
    assert!(Node::install(&path, "Replacement").is_err());
    assert_eq!(fs::read(path.join("trunk.trie")).unwrap(), original);
    let c = node
        .ports()
        .inspect(b"{\"message\":\"test\"}".as_slice(), Default::default())
        .unwrap();
    assert_eq!(c.records, 1);
    drop(node);
    let reopened = Node::open(&path).unwrap();
    assert_eq!(reopened.configuration().name, "Personal");
    assert!(!path.join("local.packs").exists());
}

#[test]
fn failed_install_does_not_touch_existing_directory() {
    let tmp = Directory::new();
    fs::write(tmp.0.join("precious"), b"preserve").unwrap();
    assert!(Node::install(&tmp.0, "Local").is_err());
    assert_eq!(fs::read(tmp.0.join("precious")).unwrap(), b"preserve");
    let path = tmp.0.join("bad");
    assert!(Node::install(&path, "\n").is_err());
    assert!(!path.exists());
}

#[test]
fn process_exit_releases_ownership() {
    use std::{
        io::{BufRead, BufReader, Write},
        process::{Command, Stdio},
    };
    let tmp = Directory::new();
    let path = tmp.0.join("local");
    drop(Node::install(&path, "Personal").unwrap());
    let mut process = Command::new(env!("CARGO_BIN_EXE_trunk"))
        .arg("serve")
        .arg(&path)
        .arg(tmp.0.join("node.sock"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    process
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"status\n")
        .unwrap();
    let mut line = String::new();
    BufReader::new(process.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&line).unwrap()["ok"],
        true
    );
    assert!(Node::open(&path).is_err());
    process.kill().unwrap();
    process.wait().unwrap();
    assert!(Node::open(&path).is_ok());
}

#[test]
fn daemon_serves_without_stdin_and_releases_socket_on_termination() {
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream,
        process::{Child, Command, Stdio},
        time::{Duration, Instant},
    };

    struct Daemon(Child);
    impl Drop for Daemon {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let tmp = Directory::new();
    let root = tmp.0.join("registered");
    let socket = tmp.0.join("node.sock");
    drop(Node::install_with(&root, "Daemon", Storage::Pack).unwrap());
    for signal in ["-TERM", "-INT"] {
        let mut daemon = Daemon(
            Command::new(env!("CARGO_BIN_EXE_trunk"))
                .arg("serve")
                .arg("--dir")
                .arg(&root)
                .arg("--control-socket")
                .arg(&socket)
                .stdin(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut stream = loop {
            if let Ok(stream) = UnixStream::connect(&socket) {
                break stream;
            }
            assert!(daemon.0.try_wait().unwrap().is_none());
            assert!(
                Instant::now() < deadline,
                "control socket startup timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let request = br#"{"op":"status"}"#;
        stream
            .write_all(&(request.len() as u32).to_le_bytes())
            .unwrap();
        stream.write_all(request).unwrap();
        let mut length = [0; 4];
        stream.read_exact(&mut length).unwrap();
        let mut data = vec![0; u32::from_le_bytes(length) as usize];
        stream.read_exact(&mut data).unwrap();
        let reply: serde_json::Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(reply["value"]["storage"], "packs");
        assert!(
            Command::new("kill")
                .arg(signal)
                .arg(daemon.0.id().to_string())
                .status()
                .unwrap()
                .success()
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = daemon.0.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            assert!(Instant::now() < deadline, "daemon did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!socket.exists());
    }
}
