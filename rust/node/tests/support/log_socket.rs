use data_seeds::roots::Publisher;
use std::{net::SocketAddr, time::Duration};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub fn post(
    runtime: &tokio::runtime::Runtime,
    addr: SocketAddr,
    path: &str,
    branch: u16,
    definition: &data_seeds::SeedDefinition,
    records: Vec<Vec<u8>>,
) -> Result<()> {
    runtime.block_on(async {
        let producer = Publisher::connect(
            &format!("ws://{addr}/{path}/seeds"),
            branch,
            definition,
            Some("test"),
            Duration::from_secs(10),
        )
        .await?
        .buffered();
        for record in records {
            producer.write(&record).await?;
        }
        producer.flush().await?;
        producer.close().await?;
        Ok(())
    })
}
