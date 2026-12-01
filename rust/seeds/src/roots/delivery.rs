//! Bounded background delivery for applications that produce one PIL at a time.
use super::{MAX_BATCH_BYTES, MAX_PIL_BYTES, Publisher};
use std::{fmt, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

const QUEUE_RECORDS: usize = 256;
const BATCH_RECORDS: usize = 32;
const BATCH_DELAY: Duration = Duration::from_millis(10);

struct Record {
    bytes: Vec<u8>,
    _bytes: OwnedSemaphorePermit,
    _slot: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Record {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

enum Request {
    Record(Record),
    Flush(oneshot::Sender<()>),
}

/// The first batch may have reached disk even if its acknowledgement was lost.
/// Later queued PILs follow in admission order.
#[derive(Debug)]
pub struct DeliveryError {
    pub cause: Box<dyn std::error::Error + Send + Sync>,
    pub unacknowledged: Vec<Vec<u8>>,
}

impl fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Roots delivery failed with {} unacknowledged PILs: {}",
            self.unacknowledged.len(),
            self.cause
        )
    }
}

impl std::error::Error for DeliveryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

pub struct Delivery {
    queue: mpsc::Sender<Request>,
    bytes: Arc<Semaphore>,
    slots: Arc<Semaphore>,
    worker: JoinHandle<Result<(), DeliveryError>>,
}

impl Publisher {
    /// Collect up to 32 PILs per batch, waiting at most 10 ms for more.
    pub fn buffered(self) -> Delivery {
        let (queue, receiver) = mpsc::channel(QUEUE_RECORDS);
        Delivery {
            queue,
            bytes: Arc::new(Semaphore::new(MAX_BATCH_BYTES)),
            slots: Arc::new(Semaphore::new(QUEUE_RECORDS)),
            worker: tokio::spawn(deliver(self, receiver)),
        }
    }
}

type ResultBox<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
impl Delivery {
    /// Enqueue one PIL. Capacity includes the batch awaiting its acknowledgement.
    /// Independent tasks may share this producer. Flush waits for durability.
    pub async fn write(&self, bytes: &[u8]) -> ResultBox<()> {
        if bytes.is_empty() || bytes.len() > MAX_PIL_BYTES {
            return Err("Invalid Roots PIL size".into());
        }
        let slot = self.slots.clone().acquire_owned().await?;
        let charge = self
            .bytes
            .clone()
            .acquire_many_owned((bytes.len() + 4) as u32)
            .await?;
        self.queue
            .send(Request::Record(Record {
                bytes: bytes.to_vec(),
                _bytes: charge,
                _slot: slot,
            }))
            .await
            .map_err(|_| "Roots delivery stopped")?;
        Ok(())
    }

    /// Wait for durable acknowledgement of every record enqueued before this call.
    pub async fn flush(&self) -> ResultBox<()> {
        let (reply, ack) = oneshot::channel();
        self.queue
            .send(Request::Flush(reply))
            .await
            .map_err(|_| "Roots delivery stopped")?;
        ack.await
            .map_err(|_| "Roots delivery stopped before acknowledgement".into())
    }

    /// Drain and join the writer. On delivery failure the caller can recover the PILs.
    pub async fn close(self) -> Result<(), DeliveryError> {
        drop(self.queue);
        self.worker.await.map_err(|cause| DeliveryError {
            cause: Box::new(cause),
            unacknowledged: Vec::new(),
        })?
    }
}

async fn deliver(
    mut publisher: Publisher,
    mut queue: mpsc::Receiver<Request>,
) -> Result<(), DeliveryError> {
    let mut batch = Vec::with_capacity(BATCH_RECORDS);
    while let Some(first) = queue.recv().await {
        match first {
            Request::Flush(reply) => {
                let _ = reply.send(());
                continue;
            }
            Request::Record(record) => batch.push(record),
        }
        let deadline = Instant::now() + BATCH_DELAY;
        let mut flush = None;
        while batch.len() < BATCH_RECORDS {
            match timeout_at(deadline, queue.recv()).await {
                Ok(Some(Request::Record(record))) => batch.push(record),
                Ok(Some(Request::Flush(reply))) => {
                    flush = Some(reply);
                    break;
                }
                _ => break,
            }
        }
        if let Err(cause) = publisher.publish(&batch).await {
            queue.close();
            drop(flush);
            let mut unacknowledged: Vec<_> = batch.drain(..).map(|record| record.bytes).collect();
            while let Some(request) = queue.recv().await {
                if let Request::Record(record) = request {
                    unacknowledged.push(record.bytes);
                }
            }
            return Err(DeliveryError {
                cause,
                unacknowledged,
            });
        }
        batch.clear();
        if let Some(reply) = flush {
            let _ = reply.send(());
        }
    }
    Ok(())
}
