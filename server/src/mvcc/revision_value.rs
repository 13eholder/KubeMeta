use crate::command::KeyValue;

/// Revision history stores complete key-value records, including tombstones.
#[derive(Debug, Clone, Default)]
pub(crate) struct RevisionValueStore(imbl::OrdMap<i64, KeyValue>);

impl RevisionValueStore {
    pub(crate) fn insert(&mut self, value: KeyValue) {
        let revision = value.mod_revision;
        assert!(revision > 0, "revision must be positive");
        assert!(
            self.0.insert(revision, value).is_none(),
            "a revision may only store one keyspace change"
        );
    }

    pub(crate) fn get(&self, revision: i64) -> Option<&KeyValue> {
        self.0.get(&revision)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
