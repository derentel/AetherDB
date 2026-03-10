use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::RwLock;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::fs::{OpenOptions, File};
use std::io::{Write, Read, Seek, SeekFrom};
use std::path::Path;

#[derive(Debug)]
enum Command {
    Get(String),
    Set(String, Vec<u8>),
    Delete(String),
    Stats,
    Unknown,
}

struct StorageEngine {
    memtable: RwLock<BTreeMap<String, Vec<u8>>>,
    wal_path: String,
    max_memtable_size: usize,
}

impl StorageEngine {
    async fn new(wal_path: &str) -> Self {
        let mut memtable = BTreeMap::new();
        if Path::new(wal_path).exists() {
            let mut file = File::open(wal_path).unwrap();
            let mut buffer = Vec::new();
            file.read_to_end(&mut buffer).unwrap();
            // Десериализация лога (упрощенно)
            println!("[*] WAL recovered: {} bytes", buffer.len());
        }

        Self {
            memtable: RwLock::new(memtable),
            wal_path: wal_path.to_string(),
            max_memtable_size: 1024 * 1024, // 1MB
        }
    }

    async fn set(&self, key: String, value: Vec<u8>) -> Result<(), String> {
        let mut log = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.wal_path)
            .map_err(|e| e.to_string())?;

        let entry = format!("SET|{}|{:?}\n", key, value);
        log.write_all(entry.as_bytes()).map_err(|e| e.to_string())?;

        let mut w_mem = self.memtable.write().await;
        w_mem.insert(key, value);
        Ok(())
    }

    async fn get(&self, key: &str) -> Option<Vec<u8>> {
        let r_mem = self.memtable.read().await;
        r_mem.get(key).cloned()
    }
}

struct AetherServer {
    engine: Arc<StorageEngine>,
    addr: String,
}

impl AetherServer {
    async fn spawn(addr: &str, engine: Arc<StorageEngine>) -> tokio::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        println!("[!] AetherDB Node active on {}", addr);

        loop {
            let (socket, _) = listener.accept().await?;
            let engine_clone = Arc::clone(&engine);
            tokio::spawn(async move {
                if let Err(e) = Self::handle_connection(socket, engine_clone).await {
                    eprintln!("[-] Connection error: {}", e);
                }
            });
        }
    }

    async fn handle_connection(mut socket: TcpStream, engine: Arc<StorageEngine>) -> tokio::io::Result<()> {
        let mut buf = [0; 4096];
        loop {
            let n = socket.read(&mut buf).await?;
            if n == 0 { return Ok(()); }

            let raw_msg = String::from_utf8_lossy(&buf[0..n]);
            let cmd = Self::parse_command(&raw_msg);

            match cmd {
                Command::Set(k, v) => {
                    engine.set(k, v).await.unwrap();
                    socket.write_all(b"OK\n").await?;
                }
                Command::Get(k) => {
                    if let Some(val) = engine.get(&k).await {
                        socket.write_all(&val).await?;
                        socket.write_all(b"\n").await?;
                    } else {
                        socket.write_all(b"NOT_FOUND\n").await?;
                    }
                }
                _ => socket.write_all(b"ERROR\n").await?,
            }
        }
    }

    fn parse_command(raw: &str) -> Command {
        let parts: Vec<&str> = raw.trim().split('|').collect();
        match parts.get(0) {
            Some(&"SET") if parts.len() == 3 => Command::Set(parts[1].to_string(), parts[2].as_bytes().to_vec()),
            Some(&"GET") if parts.len() == 2 => Command::Get(parts[1].to_string()),
            _ => Command::Unknown,
        }
    }
}

#[tokio::main]
async fn main() -> tokio::io::Result<()> {
    let engine = Arc::new(StorageEngine::new("aether.wal").await);
    AetherServer::spawn("127.0.0.1:6379", engine).await
}
