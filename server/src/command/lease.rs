#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseCommand {
    Grant(LeaseGrantCommand),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LeaseGrantCommand {
    pub(crate) ttl: i64,
    pub(crate) id: i64,
}
