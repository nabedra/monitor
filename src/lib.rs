pub mod collect;
pub mod config;
pub mod model;
pub mod sink;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;
