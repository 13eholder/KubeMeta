use std::time::Duration;

use bytes::Bytes;
use openraft::storage::RaftStateMachine;
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use tokio::time::Instant;

use super::*;
use crate::command::{
    CommandMeta, PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnCommand, TxnFailure,
    TxnOption, TxnSuccess,
};
use crate::node::test_support::{configs, raft_group};
use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
use crate::peer::Peer;

/// 屏障按完整 LogId 比较：旧 leader 的高 index 视图仍须 fail-fast。
#[tokio::test]
#[should_panic(expected = "read execution ended without a result")]
async fn test_read_barrier_rejects_stale_leader_view() {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let mut group = raft_group().await;
    let live = Peer::new(1, 1, Arc::clone(&ctx), group.clone(), fixture.client());
    live.start().await.unwrap();
    let route = CommandMeta {
        region_id: 1,
        epoch: RegionEpoch::initial(),
    };
    let key = Bytes::from_static(b"/registry/pods/default/p");
    // 先经真实路径提交一条日志，屏障水位必然为 Some。
    live.txn(
        route,
        Instant::now() + Duration::from_secs(60),
        TxnCommand {
            key: key.clone(),
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"v"),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        },
    )
    .await
    .unwrap();

    // 仅在本模块测试中替换私有 reader，构造旧 leader 的高 index 视图。
    let mut stale = StateMachine::new();
    group.view_reader = stale.reader();
    stale
        .apply(vec![Entry {
            log_id: LogId::new(CommittedLeaderId::new(0, 1), 1_000),
            payload: EntryPayload::Blank,
        }])
        .await
        .unwrap();

    let peer = Peer::new(1, 1, ctx, group, fixture.client());
    peer.range(
        route,
        Instant::now() + Duration::from_secs(60),
        RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap(),
    )
    .await
    .unwrap();
}
