//! Archives in the shape GitHub sends, and a loopback server that sends them.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use tar::{EntryType, Header};

pub struct Archive {
    commit: String,
    tar: tar::Builder<Vec<u8>>,
}

impl Archive {
    /// An archive that names `commit` in its global header, as `git archive` does.
    pub fn of(commit: &str) -> Self {
        Self::with_header(commit, &format!("52 comment={commit}\n"))
    }

    pub fn with_header(commit: &str, records: &str) -> Self {
        let mut archive = Self::without_header(commit);
        archive.append(
            EntryType::XGlobalHeader,
            "pax_global_header",
            0o666,
            "",
            records.as_bytes(),
        );
        archive.folder("")
    }

    pub fn without_header(commit: &str) -> Self {
        Self {
            commit: commit.into(),
            tar: tar::Builder::new(Vec::new()),
        }
    }

    pub fn file(self, path: &str, bytes: &[u8]) -> Self {
        self.entry(EntryType::Regular, path, 0o664, "", bytes)
    }

    pub fn executable(self, path: &str, bytes: &[u8]) -> Self {
        self.entry(EntryType::Regular, path, 0o775, "", bytes)
    }

    pub fn folder(self, path: &str) -> Self {
        let path = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        self.entry(EntryType::Directory, &path, 0o775, "", b"")
    }

    pub fn entry(
        mut self,
        kind: EntryType,
        path: &str,
        mode: u32,
        link: &str,
        bytes: &[u8],
    ) -> Self {
        let path = format!("demo-{}/{path}", self.commit);
        self.append(kind, &path, mode, link, bytes);
        self
    }

    /// Writes the name fields as Git does: a long path is split into prefix and
    /// name where possible, and otherwise moves to an extended header.
    fn append(&mut self, kind: EntryType, path: &str, mode: u32, link: &str, bytes: &[u8]) {
        let mut header = Header::new_ustar();
        let fields = header.as_ustar_mut().unwrap();
        let split = path[..path.len().min(155)]
            .rfind('/')
            .filter(|&slash| slash > 0 && path.len() - slash - 1 <= 100);
        if path.len() <= 100 {
            fields.name[..path.len()].copy_from_slice(path.as_bytes());
        } else if let Some(slash) = split {
            let name = &path[slash + 1..];
            fields.prefix[..slash].copy_from_slice(&path.as_bytes()[..slash]);
            fields.name[..name.len()].copy_from_slice(name.as_bytes());
        } else {
            self.tar
                .append_pax_extensions([("path", path.as_bytes())])
                .unwrap();
            fields.name[..8].copy_from_slice(b"any.data");
        }
        fields.linkname[..link.len()].copy_from_slice(link.as_bytes());
        header.set_entry_type(kind);
        header.set_mode(mode);
        header.set_size(bytes.len() as u64);
        header.set_mtime(0);
        header.set_uid(0);
        header.set_gid(0);
        header.set_cksum();
        self.tar.append(&header, bytes).unwrap();
    }

    pub fn gzip(self) -> Vec<u8> {
        gzip(&self.tar.into_inner().unwrap())
    }
}

pub fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(bytes).unwrap();
    gzip.finish().unwrap()
}

#[derive(Clone)]
pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
    pub location: Option<String>,
    /// Bytes promised in the reply's length and never sent.
    pub missing: usize,
    /// Whether the server keeps the connection open instead of ending it there.
    pub stalls: bool,
}

impl Reply {
    pub fn status(status: u16) -> Self {
        Self {
            status,
            body: Vec::new(),
            location: None,
            missing: 0,
            stalls: false,
        }
    }

    pub fn archive(body: Vec<u8>) -> Self {
        Self {
            body,
            ..Self::status(200)
        }
    }
}

pub struct Server {
    pub url: String,
}

impl Server {
    /// Serves each archive for its own commit and answers 404 to anything else.
    pub fn archives(archives: impl IntoIterator<Item = Archive>) -> Self {
        let bodies: BTreeMap<_, _> = archives
            .into_iter()
            .map(|archive| (archive.commit.clone(), archive.gzip()))
            .collect();
        Self::start(move |target| {
            target
                .split_once("/example-org/demo/tar.gz/")
                .and_then(|(_, commit)| bodies.get(commit))
                .map_or(Reply::status(404), |body| Reply::archive(body.clone()))
        })
    }

    pub fn start(reply: impl Fn(&str) -> Reply + Send + Sync + 'static) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let reply = Arc::new(reply);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let reply = Arc::clone(&reply);
                std::thread::spawn(move || answer(stream, &*reply));
            }
        });
        Self { url }
    }
}

fn answer(stream: TcpStream, reply: &dyn Fn(&str) -> Reply) {
    let mut stream = BufReader::new(stream);
    let mut request = String::new();
    while !request.ends_with("\r\n\r\n") {
        if stream.read_line(&mut request).unwrap_or(0) == 0 {
            return;
        }
    }
    assert!(!request.to_ascii_lowercase().contains("\nauthorization:"));
    let target = request
        .strip_prefix("GET ")
        .and_then(|rest| rest.split(' ').next())
        .unwrap();
    let reply = reply(target);
    let mut head = format!(
        "HTTP/1.1 {} Reply\r\nContent-Length: {}\r\nConnection: close\r\n",
        reply.status,
        reply.body.len() + reply.missing
    );
    if let Some(location) = reply.location {
        head.push_str(&format!("Location: {location}\r\n"));
    }
    head.push_str("\r\n");
    // The client may hang up early, for example at its size limit.
    let _ = stream.get_mut().write_all(head.as_bytes());
    let _ = stream.get_mut().write_all(&reply.body);
    if reply.stalls {
        let _ = stream.read(&mut [0]);
    }
}

/// An address that nothing listens on.
pub fn refusing_address() -> String {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

/// Runs one test of the calling crate again in its own process. The environment is
/// shared by every test in a process, so a test can't change it for itself.
pub fn rerun_test(test: &str, vars: &[(&str, &str)]) {
    let mut command =
        std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap());
    for proxy in ["ALL_PROXY", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY"] {
        command.env_remove(proxy).env_remove(proxy.to_lowercase());
    }
    let output = command
        .env_remove("REQUEST_METHOD")
        .envs(vars.iter().copied())
        .args(["--exact", test, "--nocapture"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "{test}: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
