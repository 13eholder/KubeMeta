pub(crate) use kv::KvStore;

mod kv;

#[cfg(test)]
#[path = "../tests/unit/service.rs"]
mod tests;
