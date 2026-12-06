//! Make a cluster CA and node certificates, for clusters without a PKI of their own.
//!
//! ```text
//! cargo run -p quorumfs --example gen-certs --features certs -- <dir> [nodes]
//! ```
//!
//! The first run makes a CA in `<dir>` (`ca.crt`, `ca.key`), then issues `nodes` node
//! certificates (`node-1.crt` and `node-1.key`, and so on; 3 by default). Later runs load
//! the CA from `<dir>` and issue more, numbered after the ones already there. Every node
//! loads its pair and the CA certificate with `TlsConfig::from_pem`.
//!
//! Keep `ca.key` secret, in a secret store say, and off the nodes: anyone holding it can
//! join the cluster's data plane. A node that issues its own certificate at startup with
//! `ClusterCa::node_tls` needs the key, so prefer issuing ahead of time, as here.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use quorumfs::{ClusterCa, TlsConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next().map(PathBuf::from) else {
        eprintln!("usage: gen-certs <dir> [nodes]");
        std::process::exit(2);
    };
    let nodes: u32 = args.next().map_or(Ok(3), |n| n.parse())?;
    fs::create_dir_all(&dir)?;

    let (cert, key) = (dir.join("ca.crt"), dir.join("ca.key"));
    let ca = if cert.exists() && key.exists() {
        println!("loading the CA from {}", dir.display());
        ClusterCa::from_pem(fs::read_to_string(&cert)?, fs::read_to_string(&key)?)?
    } else {
        let ca = ClusterCa::new()?;
        write(&cert, ca.cert_pem(), false)?;
        write(&key, ca.key_pem(), true)?;
        println!("made a CA: {} and {}", cert.display(), key.display());
        ca
    };

    let first = (1..)
        .find(|i| !dir.join(format!("node-{i}.crt")).exists())
        .unwrap_or(1);
    for i in first..first + nodes {
        let node = ca.issue()?;
        // Check the files load as a node will load them.
        TlsConfig::from_pem(&node.cert_pem, &node.key_pem, &node.ca_pem)?;
        let (cert, key) = (
            dir.join(format!("node-{i}.crt")),
            dir.join(format!("node-{i}.key")),
        );
        write(&cert, &node.cert_pem, false)?;
        write(&key, &node.key_pem, true)?;
        println!("issued {} and {}", cert.display(), key.display());
    }
    Ok(())
}

/// Write `contents` to `path`; a secret is readable by its owner only, on Unix.
fn write(path: &Path, contents: &str, secret: bool) -> std::io::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    if secret {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = secret;
    options.open(path)?.write_all(contents.as_bytes())
}
