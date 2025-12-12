// src/wal.rs
use crate::book::{Order, OrderId};
use serde::{Serialize, Deserialize};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use parking_lot::Mutex;
use tokio::sync::{Notify};
use std::time::Duration;
use anyhow::Result;

#[derive(Serialize, Deserialize, Debug)]
pub enum WalRecord {
    Order(Order),
    Cancel(OrderId),
    SnapshotMarker(u64),
}

pub struct WAL {
    file: Mutex<File>,
    buffer: Mutex<Vec<Vec<u8>>>, // queued encoded records
    notify: Notify,
    stop: Mutex<bool>,
}

impl WAL {
    pub fn open(path: &Path) -> Result<Arc<Self>> {
        let file = OpenOptions::new().create(true).append(true).read(true).open(path)?;
        let wal = Arc::new(WAL {
            file: Mutex::new(file),
            buffer: Mutex::new(Vec::new()),
            notify: Notify::new(),
            stop: Mutex::new(false),
        });
        // spawn flusher
        {
            let wal_clone = wal.clone();
            tokio::spawn(async move {
                wal_clone.run_flusher().await;
            });
        }
        Ok(wal)
    }

    pub fn append_order(&self, o: Order) -> Result<()> {
        let rec = WalRecord::Order(o);
        let b = bincode::serialize(&rec)?;
        let mut buf = Vec::with_capacity(b.len() + 8);
        // prefix length for simpler replay
        let len = (b.len() as u64).to_le_bytes();
        buf.extend_from_slice(&len);
        buf.extend_from_slice(&b);
        {
            let mut q = self.buffer.lock();
            q.push(buf);
        }
        self.notify.notify_one();
        Ok(())
    }

    pub fn append_cancel(&self, id: OrderId) -> Result<()> {
        let rec = WalRecord::Cancel(id);
        let b = bincode::serialize(&rec)?;
        let mut buf = Vec::with_capacity(b.len() + 8);
        let len = (b.len() as u64).to_le_bytes();
        buf.extend_from_slice(&len);
        buf.extend_from_slice(&b);
        {
            let mut q = self.buffer.lock();
            q.push(buf);
        }
        self.notify.notify_one();
        Ok(())
    }

    pub fn append_snapshot_marker(&self, seq: u64) -> Result<()> {
        let rec = WalRecord::SnapshotMarker(seq);
        let b = bincode::serialize(&rec)?;
        let mut buf = Vec::with_capacity(b.len() + 8);
        let len = (b.len() as u64).to_le_bytes();
        buf.extend_from_slice(&len);
        buf.extend_from_slice(&b);
        {
            let mut q = self.buffer.lock();
            q.push(buf);
        }
        self.notify.notify_one();
        Ok(())
    }

    async fn run_flusher(self: Arc<Self>) {
        let batch_max = 1024usize;
        let batch_wait = Duration::from_millis(5); // flush every 5ms or when batch fills
        loop {
            // wait for notify or timeout
            tokio::select! {
                _ = self.notify.notified() => {},
                _ = tokio::time::sleep(batch_wait) => {},
            }
            // take buffer
            let mut to_flush = Vec::new();
            {
                let mut q = self.buffer.lock();
                if q.is_empty() {
                    // stop check
                    if *self.stop.lock() { break; }
                    continue;
                }
                // take up to batch_max
                while !q.is_empty() && to_flush.len() < batch_max {
                    if let Some(x) = q.pop() {
                        to_flush.push(x);
                    }
                }
            }
            if to_flush.is_empty() { continue; }
            // coalesce and write
            let mut merged = Vec::new();
            for chunk in to_flush.iter() {
                merged.extend_from_slice(&chunk);
            }
            // write to file
            {
                let mut f = self.file.lock();
                if let Err(e) = f.write_all(&merged) {
                    tracing::error!("WAL write error: {:?}", e);
                    // in production, implement backoff/stop or alerts
                }
                // group commit
                if let Err(e) = f.sync_data() {
                    tracing::error!("WAL sync error: {:?}", e);
                }
            }
        }
    }

    #[allow(dead_code)]
    pub fn close(&self) {
        *self.stop.lock() = true;
        self.notify.notify_one();
    }

    // replay WAL for recovery
    #[allow(dead_code)]
    pub fn replay(path: &Path) -> Result<Vec<WalRecord>> {
        let mut f = File::open(path)?;
        let mut records = Vec::new();
        loop {
            let mut lenb = [0u8; 8];
            if let Err(_) = f.read_exact(&mut lenb) { break; }
            let len = u64::from_le_bytes(lenb) as usize;
            let mut buf = vec![0u8; len];
            f.read_exact(&mut buf)?;
            let rec: WalRecord = bincode::deserialize(&buf)?;
            records.push(rec);
        }
        Ok(records)
    }
}
