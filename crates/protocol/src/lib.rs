//! Wire types shared by the services and the wasm frontend. Must stay wasm-safe.
pub mod dto;
pub mod gateway;
pub mod id;
pub mod permissions;

pub use id::Id;
pub use permissions::Permissions;
