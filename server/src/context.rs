//! 节点共享上下文与 Region 描述；共享后不可变。

use std::collections::{BTreeMap, BTreeSet};

use crate::command::{Peer, Region};
use crate::config::Config;

/// 节点级共享上下文：唯一 [`Config`] 与 [`StoreMeta`] 经 Arc 共享；发布后不可变。
pub(crate) struct NodeContext {
    pub(crate) config: Config,
    pub(crate) store_meta: StoreMeta,
}

/// 节点元数据：cluster/store 身份与本 Store 承载的 Region 描述集合；
/// 一个 Store 对同一 Region 至多承载一个副本。regions 私有，描述仅经
/// [`StoreMeta::add_region`] 添加。
pub(crate) struct StoreMeta {
    pub(crate) cluster_id: u64,
    pub(crate) store_id: u64,
    regions: BTreeMap<u64, Region>,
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
    pub(crate) fn add_region(&mut self, mut region: Region) {
        let region_id = region.region_id;
        assert!(
            region_id != 0 && region_id != u64::MAX,
            "region id must not be 0 or u64::MAX, got {region_id}"
        );
        assert!(
            !self.regions.contains_key(&region_id),
            "region {region_id} already described"
        );
        let (start, end) = (&region.range.start_key, &region.range.end_key);
        assert!(
            start < end,
            "region {region_id} must have a finite non-empty range"
        );
        for (existing_id, existing) in &self.regions {
            let (other_start, other_end) = (&existing.range.start_key, &existing.range.end_key);
            assert!(
                start >= other_end || other_start >= end,
                "region {region_id} range [{start:?}, {end:?}) overlaps region {existing_id} range [{other_start:?}, {other_end:?})"
            );
        }
        assert!(
            !region.peers.is_empty(),
            "region {region_id} peers must not be empty"
        );
        region.peers.sort_unstable_by_key(|peer| peer.peer_id);
        let mut peer_stores = BTreeSet::new();
        assert!(
            region
                .peers
                .windows(2)
                .all(|pair| pair[0].peer_id != pair[1].peer_id),
            "region {region_id} peer ids must be unique"
        );
        for peer in &region.peers {
            assert!(
                peer.peer_id != 0
                    && peer.peer_id != u64::MAX
                    && peer.store_id != 0
                    && peer.store_id != u64::MAX,
                "region {region_id} peers must carry valid identities"
            );
            assert!(
                peer_stores.insert(peer.store_id),
                "region {region_id} peers must carry unique store ids"
            );
        }
        assert!(
            peer_stores.contains(&self.store_id),
            "region {region_id} must carry exactly one peer on store {}",
            self.store_id
        );
        self.regions.insert(region_id, region);
    }

    /// 只读访问。
    pub(crate) fn regions(&self) -> &BTreeMap<u64, Region> {
        &self.regions
    }

    pub(crate) fn local_peer(&self, region_id: u64) -> &Peer {
        self.regions[&region_id]
            .peers
            .iter()
            .find(|peer| peer.store_id == self.store_id)
            .expect("described region must carry the local store")
    }
}

#[cfg(test)]
#[path = "../tests/unit/context.rs"]
mod tests;
