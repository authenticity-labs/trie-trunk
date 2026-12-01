//! Wire contract for delivery of encoded PILs to a registered Roots branch.
pub const SEEDS_PROTOCOL: &str = "trunk.seeds.v1";
pub const MAX_BATCH_BYTES: usize = 4 << 20;
pub const MAX_BATCH_RECORDS: usize = 1024;
pub const MAX_PIL_BYTES: usize = 1 << 20;
pub const DURABLE_ACK: &[u8] = &[1];

#[cfg(all(feature = "roots-client", not(target_family = "wasm")))]
mod publisher;
#[cfg(all(feature = "roots-client", not(target_family = "wasm")))]
pub use publisher::Publisher;

#[cfg(all(feature = "roots-client", not(target_family = "wasm")))]
mod delivery;
#[cfg(all(feature = "roots-client", not(target_family = "wasm")))]
pub use delivery::{Delivery, DeliveryError};
