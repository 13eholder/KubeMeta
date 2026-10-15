mod allocator;
mod config;
mod error;
mod meta_store;
mod metadata;
mod model;
mod service;

pub use config::{CONFIG_FILE, Config};
pub use error::{ConfigError, ConfigLoadError, UrlError};

pub fn run() {
    println!("kubemeta scheduler");
}
