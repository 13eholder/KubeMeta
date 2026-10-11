//! 节点共享上下文与 Region 描述；共享后不可变。

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::command::{KeyRange, RegionEpoch};
use crate::config::Config;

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

/// 单个 Region 的描述；key_range 只接受有限非空区间，epoch 是静态装配
/// 保存的真实初始协议版本。
pub(crate) struct RegionMeta {
    pub(crate) key_range: KeyRange,
    /// 静态装配保存的真实初始协议版本；请求 epoch 与本字段严格相等才可派发。
    pub(crate) epoch: RegionEpoch,
}

impl RegionMeta {
    /// 有限区间描述；形状与重叠合法性由 [`StoreMeta::add_region`] 校验，
    /// epoch 为真实的初始版本。
    pub(crate) fn interval(start: Bytes, end: Bytes) -> Self {
        Self {
            key_range: KeyRange::Interval {
                start,
                end: Some(end),
            },
            epoch: RegionEpoch::initial(),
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

#[cfg(test)]
#[path = "../../tests/unit/node/global_ctx.rs"]
mod tests;
