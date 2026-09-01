use bytes::Bytes;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WatchCommand {
    Create(WatchCreateCommand),
    Cancel { watch_id: i64 },
    Progress,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WatchCreateCommand {
    pub(crate) key: Bytes,
    pub(crate) range_end: Bytes,
    pub(crate) start_revision: i64,
    pub(crate) progress_notify: bool,
    pub(crate) prev_kv: bool,
}
