use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Mutex;

use crate::error::{CorruptState, OperationError, RequestError};
use crate::meta_store::AllocatorRecord;
use crate::metadata::Metadata;
use crate::model::{IdRange, IssuedId, MetaId};

pub(crate) struct Allocator {
    metadata: Arc<Metadata>,
    state: Mutex<AllocatorState>,
    issued_end: AtomicU64,
}

struct AllocatorState {
    next: u64,
}

impl Allocator {
    pub(crate) fn new(
        metadata: Arc<Metadata>,
        persisted: AllocatorRecord,
    ) -> Result<Arc<Self>, CorruptState> {
        if persisted.issued_end == 0 {
            return Err(CorruptState::new(
                "allocator record requires issued_end >= 1",
            ));
        }
        let allocator = Self {
            metadata,
            state: Mutex::new(AllocatorState {
                next: persisted.issued_end,
            }),
            issued_end: AtomicU64::new(persisted.issued_end),
        };
        Ok(Arc::new(allocator))
    }

    pub(crate) async fn allocate(
        self: &Arc<Self>,
        count: NonZeroU32,
    ) -> Result<IdRange, OperationError> {
        let allocator = Arc::clone(self);
        let task = tokio::spawn(async move { allocator.allocate_committed(count).await });
        match task.await {
            Ok(result) => result,
            Err(source) if source.is_panic() => std::panic::resume_unwind(source.into_panic()),
            Err(source) => panic!("allocator commit task was cancelled: {source}"),
        }
    }

    pub(crate) fn require_issued(&self, id: MetaId) -> Result<IssuedId, RequestError> {
        if id.get() < self.issued_end.load(Ordering::Acquire) {
            return Ok(IssuedId::new(id));
        }
        Err(RequestError::InvalidArgument {
            field: "id",
            reason: format!("metadata id {} has not been issued", id.get()),
        })
    }

    async fn allocate_committed(&self, count: NonZeroU32) -> Result<IdRange, OperationError> {
        let mut state = self.state.lock().await;
        let count64 = u64::from(count.get());
        let Some(end) = state.next.checked_add(count64) else {
            return Err(OperationError::Request(RequestError::IdExhausted));
        };
        let first = MetaId::try_from(state.next).expect("allocated ids are valid metadata ids");
        if let Err(source) = self
            .metadata
            .persist_allocator(AllocatorRecord { issued_end: end })
            .await
        {
            return Err(OperationError::Fatal(source));
        }
        state.next = end;
        self.issued_end.store(end, Ordering::Release);
        Ok(IdRange::new(first, count))
    }
}

#[cfg(test)]
#[path = "../tests/unit/allocator.rs"]
mod tests;
