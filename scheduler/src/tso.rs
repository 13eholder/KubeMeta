use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;

use tokio::sync::{Mutex, oneshot};

use crate::error::{CorruptState, OperationError};
use crate::meta_store::TsoRecord;
use crate::metadata::Metadata;

const TSO_WINDOW: i64 = 1_000;

pub(crate) struct TsoAllocator {
    metadata: Arc<Metadata>,
    state: Mutex<TsoState>,
}

struct TsoState {
    current_revision: i64,
    reserved_end: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TsoAllocation {
    pub(crate) first_revision: i64,
    pub(crate) count: NonZeroU32,
    pub(crate) current_revision: i64,
}

impl TsoAllocator {
    pub(crate) fn new(
        metadata: Arc<Metadata>,
        persisted: TsoRecord,
    ) -> Result<Arc<TsoAllocator>, CorruptState> {
        if persisted.reserved_end < 1 {
            return Err(CorruptState::new("TSO reserved_end must be positive"));
        }
        Ok(Arc::new(Self {
            metadata,
            state: Mutex::new(TsoState {
                current_revision: persisted.reserved_end,
                reserved_end: persisted.reserved_end,
            }),
        }))
    }

    pub(crate) async fn allocate(
        self: &Arc<Self>,
        count: NonZeroU32,
        min_revision: i64,
    ) -> Result<TsoAllocation, OperationError> {
        let allocator = Arc::clone(self);
        run_supervised(Arc::clone(&self.metadata), async move {
            allocator.allocate_committed(count, min_revision).await
        })
        .await
    }

    pub(crate) async fn peek(
        self: &Arc<Self>,
        min_revision: i64,
    ) -> Result<i64, OperationError> {
        let allocator = Arc::clone(self);
        run_supervised(Arc::clone(&self.metadata), async move {
            allocator.peek_committed(min_revision).await
        })
        .await
    }

    async fn allocate_committed(
        &self,
        count: NonZeroU32,
        min_revision: i64,
    ) -> Result<TsoAllocation, OperationError> {
        let mut state = self.state.lock().await;
        self.metadata
            .ensure_serving()
            .map_err(OperationError::Fatal)?;
        let base = state.current_revision.max(min_revision);
        let current_revision = base
            .checked_add(i64::from(count.get()))
            .expect("TSO allocation exceeds i64::MAX");
        let first_revision = base
            .checked_add(1)
            .expect("TSO allocation first revision exceeds i64::MAX");
        self.ensure_reserved(&mut state, current_revision).await?;
        state.current_revision = current_revision;
        Ok(TsoAllocation {
            first_revision,
            count,
            current_revision,
        })
    }

    async fn peek_committed(&self, min_revision: i64) -> Result<i64, OperationError> {
        let mut state = self.state.lock().await;
        self.metadata
            .ensure_serving()
            .map_err(OperationError::Fatal)?;
        let current_revision = state.current_revision.max(min_revision);
        self.ensure_reserved(&mut state, current_revision).await?;
        state.current_revision = current_revision;
        Ok(current_revision)
    }

    async fn ensure_reserved(
        &self,
        state: &mut TsoState,
        current_revision: i64,
    ) -> Result<(), OperationError> {
        if current_revision <= state.reserved_end {
            return Ok(());
        }
        let reserved_end = (i128::from(current_revision) + i128::from(TSO_WINDOW))
            .min(i128::from(i64::MAX)) as i64;
        self.metadata
            .persist_tso(TsoRecord { reserved_end })
            .await
            .map_err(OperationError::Fatal)?;
        state.reserved_end = reserved_end;
        Ok(())
    }
}

async fn run_supervised<T, F>(
    metadata: Arc<Metadata>,
    operation: F,
) -> Result<T, OperationError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, OperationError>> + Send + 'static,
{
    let (response, result) = oneshot::channel();
    let task = tokio::spawn(operation);
    tokio::spawn(async move {
        let result = match task.await {
            Ok(result) => result,
            Err(source) => Err(OperationError::Fatal(
                metadata.report_tso_task_failure(source),
            )),
        };
        let _ = response.send(result);
    });
    result.await.expect("TSO task supervisor dropped its response")
}

#[cfg(test)]
#[path = "../tests/unit/tso.rs"]
mod tests;
