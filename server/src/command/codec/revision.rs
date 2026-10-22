use std::num::NonZeroU32;

use kubemeta_proto::kubemeta as native;

use crate::command::{ControlDecodeError, TsoRange};

use super::envelope;

pub(crate) fn encode_tso_allocate(
    cluster_id: u64,
    count: NonZeroU32,
    min_revision: i64,
) -> Result<native::TsoRequest, ControlDecodeError> {
    validate_min_revision(min_revision)?;
    Ok(native::TsoRequest {
        header: Some(native::RequestHeader { cluster_id }),
        count: count.get(),
        peek: false,
        min_revision,
    })
}

pub(crate) fn encode_tso_peek(
    cluster_id: u64,
    min_revision: i64,
) -> Result<native::TsoRequest, ControlDecodeError> {
    validate_min_revision(min_revision)?;
    Ok(native::TsoRequest {
        header: Some(native::RequestHeader { cluster_id }),
        count: 0,
        peek: true,
        min_revision,
    })
}

pub(crate) fn decode_tso_allocation(
    response: native::TsoResponse,
    cluster_id: u64,
    count: NonZeroU32,
    min_revision: i64,
) -> Result<TsoRange, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    if response.count != count.get() {
        return Err(ControlDecodeError::Protocol(
            "TSO allocation count does not match the request",
        ));
    }
    let minimum = min_revision.max(1);
    if response.first_revision <= minimum {
        return Err(ControlDecodeError::Protocol(
            "TSO allocation first revision does not exceed the minimum",
        ));
    }
    let Some(current_revision) = response
        .first_revision
        .checked_add(i64::from(count.get() - 1))
    else {
        return Err(ControlDecodeError::Protocol(
            "TSO allocation range overflows",
        ));
    };
    if current_revision <= 0 {
        return Err(ControlDecodeError::Protocol(
            "TSO allocation range is not positive",
        ));
    }
    if response.current_revision != current_revision {
        return Err(ControlDecodeError::Protocol(
            "TSO allocation current revision does not match the range end",
        ));
    }
    Ok(TsoRange {
        first_revision: response.first_revision,
        count,
        current_revision,
    })
}

pub(crate) fn decode_tso_peek(
    response: native::TsoResponse,
    cluster_id: u64,
    min_revision: i64,
) -> Result<i64, ControlDecodeError> {
    envelope(response.header, cluster_id)?;
    if response.first_revision != 0 {
        return Err(ControlDecodeError::Protocol(
            "TSO peek response first revision must be zero",
        ));
    }
    if response.count != 0 {
        return Err(ControlDecodeError::Protocol(
            "TSO peek response count must be zero",
        ));
    }
    if response.current_revision < min_revision.max(1) {
        return Err(ControlDecodeError::Protocol(
            "TSO peek current revision is below the minimum",
        ));
    }
    Ok(response.current_revision)
}

fn validate_min_revision(min_revision: i64) -> Result<(), ControlDecodeError> {
    if min_revision < 0 {
        return Err(ControlDecodeError::Protocol(
            "minimum TSO revision must be non-negative",
        ));
    }
    Ok(())
}
#[cfg(test)]
#[path = "../../../tests/unit/command/codec/revision.rs"]
mod tests;
