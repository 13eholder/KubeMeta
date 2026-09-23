//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`] 一起经 [`GlobalCtx`] 共享，发布后
//! 不再修改。构造与资源添加分离：空节点经 [`NodeStorage::create_peer`]
//! 创建执行句柄、[`NodeStorage::add_peer`] 登记；[`bootstrap`] 消费已
//! 完成的描述装配整节点，create_peer 失败直接返回错误。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;

use crate::BindError;
use crate::command::{CommandMeta, KeyRange, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::config::Config;
use crate::peer::Peer;
use crate::raft::{NetworkFactory, Raft, RaftLogStore, SharedStorage, StateMachine, ViewReader};
use crate::router::Router;

/// 节点级共享上下文：唯一 [`Config`] 与 [`StoreMeta`] 经 Arc 供各组件
/// 按需读取；发布后不可变，组件不缓存配置字段。
pub(crate) struct GlobalCtx {
    pub(crate) config: Config,
    pub(crate) store_meta: StoreMeta,
}

/// 节点元数据：cluster/store 身份与本 Store 承载的 Region 描述集合；
/// 一个 Store 对同一 Region 至多承载一个副本。regions 私有，描述仅经
/// [`StoreMeta::add_region`] 添加。
pub(crate) struct StoreMeta {
    pub(crate) cluster_id: u64,
    pub(crate) store_id: u64,
    regions: BTreeMap<u64, RegionMeta>,
}

/// 单个 Region 的描述；key_range 只接受有限非空区间。
pub(crate) struct RegionMeta {
    pub(crate) key_range: KeyRange,
}

impl RegionMeta {
    /// 有限区间描述；形状与重叠合法性由 [`StoreMeta::add_region`] 校验。
    pub(crate) fn interval(start: Bytes, end: Bytes) -> Self {
        Self {
            key_range: KeyRange::Interval {
                start,
                end: Some(end),
            },
        }
    }
}

impl StoreMeta {
    /// 只建立身份与空 Region map；描述经 [`StoreMeta::add_region`] 逐项添加。
    pub(crate) fn new(cluster_id: u64, store_id: u64) -> Self {
        Self {
            cluster_id,
            store_id,
            regions: BTreeMap::new(),
        }
    }

    /// 描述唯一添加入口：ID 非法、范围非法或与已有描述重叠即 fail-fast；
    /// 全部校验先于写入，panic 不改变已有描述。
    pub(crate) fn add_region(&mut self, region_id: u64, region: RegionMeta) {
        assert!(
            region_id != 0 && region_id != u64::MAX,
            "region id must not be 0 or u64::MAX, got {region_id}"
        );
        assert!(
            !self.regions.contains_key(&region_id),
            "region {region_id} already described"
        );
        let (start, end) = region_bounds(region_id, &region.key_range);
        for (existing_id, existing) in &self.regions {
            let (other_start, other_end) = region_bounds(*existing_id, &existing.key_range);
            assert!(
                start >= other_end || other_start >= end,
                "region {region_id} range [{start:?}, {end:?}) overlaps region {existing_id} range [{other_start:?}, {other_end:?})"
            );
        }
        self.regions.insert(region_id, region);
    }

    /// 只读访问；描述不变量在 add_region 建立，调用方不重验。
    pub(crate) fn regions(&self) -> &BTreeMap<u64, RegionMeta> {
        &self.regions
    }
}

/// Region 描述的合法边界：仅有限非空区间；Point 与无界上限不属于
/// Region 描述，非法形状直接 fail-fast。
fn region_bounds(region_id: u64, range: &KeyRange) -> (&Bytes, &Bytes) {
    let KeyRange::Interval {
        start,
        end: Some(end),
    } = range
    else {
        panic!("region {region_id} key range must be a bounded interval");
    };
    assert!(
        start < end,
        "region {region_id} key range [{start:?}, {end:?}) must be non-empty"
    );
    (start, end)
}

pub(crate) struct NodeStorage {
    /// 节点级共享存储；Region 日志存储均从该句柄创建。
    storage: SharedStorage,
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
}

impl NodeStorage {
    /// 空节点：不创建 Raft/Peer、不登记 Region；执行句柄经
    /// [`NodeStorage::create_peer`] 创建、[`NodeStorage::add_peer`] 登记。
    pub(crate) fn new(ctx: Arc<GlobalCtx>, storage: SharedStorage) -> Self {
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
        }
    }

    /// 只创建已描述 Region 的本地执行句柄：构造真实 Raft 并完成
    /// 单 voter 初始化与线性读就绪，不登记进 Router；未描述的 Region ID
    /// 违反装配前提，直接 fail-fast，Raft 创建/就绪失败返回带来源的错误，
    /// 已创建资源随句柄释放。
    pub(crate) async fn create_peer(&self, region_id: u64) -> Result<Peer, BindError> {
        assert!(
            self.ctx.store_meta.regions().contains_key(&region_id),
            "region {region_id} is not described in shared store meta"
        );
        let log_store = self.storage.log_store(region_id);
        let (raft, view_reader) = build_raft(self.ctx.store_meta.store_id, log_store).await?;
        Ok(Peer::new(
            region_id,
            Arc::clone(&self.ctx),
            raft,
            view_reader,
        ))
    }

    /// 只登记已创建的句柄；同 Region 重复登记直接 fail-fast，不覆盖旧实例。
    /// 借用不转移所有权，调用方仍持原句柄。
    pub(crate) fn add_peer(&self, peer: &Peer) {
        self.router.register(peer.clone())
    }

    pub(crate) fn store_meta(&self) -> &StoreMeta {
        &self.ctx.store_meta
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, crate::peer::PeerError> {
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, crate::peer::PeerError> {
        self.router.range(meta, command).await
    }
}

/// 从唯一 Config 读取目录创建共享存储，消费共享前已完成的 Region
/// 描述：逐项 create_peer 后 add_peer，全部登记完成才返回；任一步真实
/// 失败直接返回错误，已持有句柄随局部变量释放。
pub(crate) async fn bootstrap(ctx: Arc<GlobalCtx>) -> Result<NodeStorage, BindError> {
    let data_dir = &ctx.config.storage.data_dir;
    let snap_dir = &ctx.config.storage.snap_dir;
    std::fs::create_dir_all(data_dir)?;
    std::fs::create_dir_all(snap_dir)?;
    let storage = SharedStorage::open(data_dir)?;
    let node = NodeStorage::new(Arc::clone(&ctx), storage);
    for &region_id in ctx.store_meta.regions().keys() {
        let peer = node.create_peer(region_id).await?;
        node.add_peer(&peer);
    }
    Ok(node)
}

/// 构造真实 Raft 实例：`Raft::new` 消耗 log_store 与状态机所有权；
/// fresh-start 下无条件 initialize 单成员并等待单 voter Leader 与
/// 线性读水位，pristine 目录由外部启动保证。任一步失败直接返回错误，
/// 已创建资源随句柄释放。
async fn build_raft(
    store_id: u64,
    log_store: RaftLogStore,
) -> Result<(Raft, ViewReader), BindError> {
    let (state_machine, view_reader) = StateMachine::new();
    // 关闭阈值触发，防止写满默认 5000 条后
    // 调用未实现的 get_snapshot_builder 带崩 Raft；Snapshot 轮恢复 LogsSinceLast。
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..openraft::Config::default()
    }
    .validate()?;
    let raft = Raft::new(
        store_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await?;
    ready(&raft, store_id).await?;
    Ok((raft, view_reader))
}

/// 单 voter 就绪：initialize 单成员，等待本机成为 Leader，再确认
/// 线性读应用水位。
async fn ready(raft: &Raft, store_id: u64) -> Result<(), BindError> {
    raft.initialize(BTreeSet::from([store_id])).await?;
    raft.wait(None)
        .current_leader(store_id, "single-voter leader")
        .await?;
    raft.ensure_linearizable().await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::config::Config;

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由打开该路径的存储创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    /// 同 crate 测试共享的完整配置：唯一临时目录、非零身份与默认
    /// 等待期限/容量。
    pub(crate) fn configs() -> Config {
        Config::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            unique_dir("data"),
            unique_dir("snap"),
            1,
            1,
        )
    }

    pub(crate) async fn raft_and_reader() -> (crate::raft::Raft, crate::raft::ViewReader) {
        raft_and_reader_at(1).await
    }

    /// 指定 Region ID 的独立真实 Raft（各自唯一目录）；按需装配多组时
    /// 使用。
    pub(crate) async fn raft_and_reader_at(
        region_id: u64,
    ) -> (crate::raft::Raft, crate::raft::ViewReader) {
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        let log_store = storage.log_store(region_id);
        super::build_raft(region_id, log_store).await.unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::time::Instant;

    use super::*;
    use crate::command::{PutCommand, RangeOption, TxnFailure, TxnOption, TxnResult, TxnSuccess};
    use crate::peer::PeerError;

    fn interval(start: &[u8], end: Option<&[u8]>) -> RegionMeta {
        RegionMeta {
            key_range: KeyRange::Interval {
                start: Bytes::copy_from_slice(start),
                end: end.map(Bytes::copy_from_slice),
            },
        }
    }

    fn route(region_id: u64) -> CommandMeta {
        CommandMeta {
            cluster_id: 1,
            member_id: 1,
            region_id,
        }
    }

    fn far_deadline() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn put_txn(key: Bytes, value: &[u8]) -> TxnCommand {
        TxnCommand {
            key,
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::copy_from_slice(value),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        }
    }

    /// 非法描述必须 fail-fast；捕获 panic 后调用方可继续，描述未被改动。
    fn assert_add_region_panics(meta: &mut StoreMeta, region_id: u64, region: RegionMeta) {
        let attempt = std::panic::AssertUnwindSafe(|| meta.add_region(region_id, region));
        let outcome = std::panic::catch_unwind(attempt);
        assert!(outcome.is_err(), "region {region_id} must fail fast");
    }

    #[tokio::test]
    async fn test_region_descriptors_invalid() {
        let mut meta = StoreMeta::new(1, 1);
        meta.add_region(7, interval(b"a", Some(b"m")));

        // 重复 ID：fail-fast 且不覆盖已有描述。
        assert_add_region_panics(&mut meta, 7, interval(b"n", Some(b"z")));
        // 非法 ID：0 与 u64::MAX。
        assert_add_region_panics(&mut meta, 0, interval(b"n", Some(b"z")));
        assert_add_region_panics(&mut meta, u64::MAX, interval(b"n", Some(b"z")));
        // 非法范围：Point、无界上限、空区间。
        assert_add_region_panics(
            &mut meta,
            8,
            RegionMeta {
                key_range: KeyRange::Point(Bytes::copy_from_slice(b"n")),
            },
        );
        assert_add_region_panics(&mut meta, 8, interval(b"n", None));
        assert_add_region_panics(&mut meta, 8, interval(b"m", Some(b"m")));
        // 重叠：包含、被包含、左跨界、右跨界。
        assert_add_region_panics(&mut meta, 8, interval(b"a", Some(b"z")));
        assert_add_region_panics(&mut meta, 8, interval(b"b", Some(b"c")));
        assert_add_region_panics(&mut meta, 8, interval(b"0", Some(b"b")));
        assert_add_region_panics(&mut meta, 8, interval(b"k", Some(b"n")));

        // 全部 fail-fast 未改动已有描述；相接不重叠的区间仍可添加。
        assert_eq!(meta.regions().len(), 1);
        assert_eq!(
            meta.regions().get(&7).map(|region| &region.key_range),
            Some(&KeyRange::Interval {
                start: Bytes::copy_from_slice(b"a"),
                end: Some(Bytes::copy_from_slice(b"m")),
            })
        );
        meta.add_region(9, interval(b"m", Some(b"z")));
        assert_eq!(meta.regions().len(), 2);

        // 经历失败的同一 StoreMeta 直接共享并装配真实组：
        // log_store 与 Peer 使用同一 Region ID，key 落在该 Region 描述范围内。
        let ctx = Arc::new(GlobalCtx {
            config: test_support::configs(),
            store_meta: meta,
        });
        let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
        let log_store = storage.log_store(7);
        let (raft, view_reader) = build_raft(ctx.store_meta.store_id, log_store)
            .await
            .unwrap();
        let peer = Peer::new(7, Arc::clone(&ctx), raft, view_reader);

        let write = peer
            .txn(
                route(7),
                far_deadline(),
                put_txn(Bytes::copy_from_slice(b"b"), b"v"),
            )
            .await
            .unwrap();
        assert!(matches!(write.result, TxnResult::AppliedPut(_)));

        let read = peer
            .range(
                route(7),
                far_deadline(),
                RangeCommand::new(
                    Bytes::copy_from_slice(b"b"),
                    Bytes::new(),
                    RangeOption::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(read.result.kvs.len(), 1);
        assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));

        // 同一 map 内其他已描述 Region 不属于本实例。
        let mismatch = peer
            .txn(
                route(9),
                far_deadline(),
                put_txn(Bytes::copy_from_slice(b"n"), b"w"),
            )
            .await
            .unwrap_err();
        assert_eq!(mismatch, PeerError::RegionMismatch);
    }

    /// 构造/创建/登记分离：空节点与已创建未登记均不可路由，
    /// 登记后真实写读成功。
    #[tokio::test]
    async fn test_peer_registration_visibility() {
        let config = test_support::configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta.add_region(
            1,
            RegionMeta::interval(
                Bytes::from_static(b"/registry/"),
                Bytes::from_static(b"/registry0"),
            ),
        );
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
        let node = NodeStorage::new(Arc::clone(&ctx), storage);

        // 未描述的 Region 不能创建：fail-fast 发生在创建 Raft/触碰 DB 之前，
        // 捕获 panic 后同一节点仍可继续装配。
        let mut attempt = std::pin::pin!(node.create_peer(2));
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            std::future::Future::poll(attempt.as_mut(), &mut context)
        }));
        assert!(outcome.is_err(), "undescribed region must fail fast");

        let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
        // 元数据已描述但节点为空：请求不可达。
        assert_eq!(
            node.txn(route(1), command.clone()).await.unwrap_err(),
            PeerError::Unavailable
        );
        // 已创建未登记：仍不可达。
        let peer = node.create_peer(1).await.unwrap();
        assert_eq!(
            node.txn(route(1), command.clone()).await.unwrap_err(),
            PeerError::Unavailable
        );
        // 登记后真实写读成功。
        node.add_peer(&peer);
        let write = node.txn(route(1), command).await.unwrap();
        assert!(matches!(write.result, TxnResult::AppliedPut(_)));
        let read = node
            .range(
                route(1),
                RangeCommand::new(
                    Bytes::copy_from_slice(b"/registry/pods/default/p"),
                    Bytes::new(),
                    RangeOption::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(read.result.kvs.len(), 1);
        assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    }

    /// 两组隔离：同一 StoreMeta 两个不重叠 Region 共享一个上下文与
    /// DB，空节点逐项 create_peer/add_peer；两组 revision 各自独立，
    /// 错投在 admission 前拒绝且无副作用。
    #[tokio::test]
    async fn test_multiple_regions_isolated() {
        let config = test_support::configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta.add_region(
            1,
            RegionMeta::interval(
                Bytes::from_static(b"/registry/pods/"),
                Bytes::from_static(b"/registry/pods0"),
            ),
        );
        store_meta.add_region(
            2,
            RegionMeta::interval(
                Bytes::from_static(b"/registry/services/"),
                Bytes::from_static(b"/registry/services0"),
            ),
        );
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
        let node = NodeStorage::new(Arc::clone(&ctx), storage);

        // 逐项创建/登记：两组 Raft/状态机/视图独立，日志存储共享同一 DB。
        let peer1 = node.create_peer(1).await.unwrap();
        node.add_peer(&peer1);
        let peer2 = node.create_peer(2).await.unwrap();
        node.add_peer(&peer2);

        // 两组首笔 revision 均为 1，交叉写各自 +1：共享 revision 会得到 2 与 4。
        let a1 = node
            .txn(
                route(1),
                put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"va"),
            )
            .await
            .unwrap();
        assert!(matches!(a1.result, TxnResult::AppliedPut(_)));
        assert_eq!(a1.revision, 1);
        let b1 = node
            .txn(
                route(2),
                put_txn(
                    Bytes::copy_from_slice(b"/registry/services/default/s1"),
                    b"vs1",
                ),
            )
            .await
            .unwrap();
        assert_eq!(b1.revision, 1);
        let b2 = node
            .txn(
                route(2),
                put_txn(
                    Bytes::copy_from_slice(b"/registry/services/default/s2"),
                    b"vs2",
                ),
            )
            .await
            .unwrap();
        assert_eq!(b2.revision, 2);
        let a2 = node
            .txn(
                route(1),
                put_txn(Bytes::copy_from_slice(b"/registry/pods/default/b"), b"vb"),
            )
            .await
            .unwrap();
        assert_eq!(a2.revision, 2);

        // 错投：路由与 key 属于不同 Region，在 admission 前拒绝。
        assert_eq!(
            node.txn(
                route(1),
                put_txn(
                    Bytes::copy_from_slice(b"/registry/services/default/x"),
                    b"x",
                ),
            )
            .await
            .unwrap_err(),
            PeerError::KeyOutOfRegion
        );
        assert_eq!(
            node.txn(
                route(2),
                put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"x"),
            )
            .await
            .unwrap_err(),
            PeerError::KeyOutOfRegion
        );
        // 未描述 Region：精确匹配 miss。
        assert_eq!(
            node.txn(
                route(9),
                put_txn(Bytes::copy_from_slice(b"/registry/pods/default/c"), b"x"),
            )
            .await
            .unwrap_err(),
            PeerError::Unavailable
        );

        // 各组只看到自己的 key、自己的 revision：错投与 miss 无副作用。
        let pods = node
            .range(
                route(1),
                RangeCommand::new(
                    Bytes::copy_from_slice(b"/registry/pods/"),
                    Bytes::copy_from_slice(b"/registry/pods0"),
                    RangeOption::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pods.revision, 2);
        assert_eq!(pods.result.kvs.len(), 2);
        assert_eq!(
            pods.result.kvs[0].key.as_ref(),
            b"/registry/pods/default/a".as_slice()
        );
        assert_eq!(pods.result.kvs[0].value.as_deref(), Some(b"va".as_slice()));
        assert_eq!(
            pods.result.kvs[1].key.as_ref(),
            b"/registry/pods/default/b".as_slice()
        );
        assert_eq!(pods.result.kvs[1].value.as_deref(), Some(b"vb".as_slice()));
        let services = node
            .range(
                route(2),
                RangeCommand::new(
                    Bytes::copy_from_slice(b"/registry/services/"),
                    Bytes::copy_from_slice(b"/registry/services0"),
                    RangeOption::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(services.revision, 2);
        assert_eq!(services.result.kvs.len(), 2);
        assert_eq!(
            services.result.kvs[0].key.as_ref(),
            b"/registry/services/default/s1".as_slice()
        );
        assert_eq!(
            services.result.kvs[0].value.as_deref(),
            Some(b"vs1".as_slice())
        );
    }
}
