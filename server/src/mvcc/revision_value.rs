use bytes::Bytes;

use super::state::KeyValue;

/// Revision history stores complete key-value records, including tombstones.
#[derive(Debug, Clone, Default)]
pub(crate) struct RevisionValueStore(imbl::OrdMap<i64, KeyValue>);

impl RevisionValueStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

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

    pub(crate) fn take(&mut self, revision: i64) -> Option<KeyValue> {
        self.0.remove(&revision)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    mod mvcc {
        mod revision_value {
            use super::super::super::*;

            #[test]
            fn test_revision_value_lifecycle() {
                let mut store = RevisionValueStore::new();
                store.insert(KeyValue {
                    key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                    value: Some(Bytes::from_static(b"value")),
                    create_revision: 1,
                    mod_revision: 1,
                    version: 1,
                });
                store.insert(KeyValue {
                    key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                    value: None,
                    create_revision: 1,
                    mod_revision: 2,
                    version: 2,
                });

                assert_eq!(
                    store.get(1).unwrap().value.as_deref(),
                    Some(b"value".as_slice())
                );
                assert_eq!(store.get(2).unwrap().value, None);
                assert_eq!(store.get(2).unwrap().create_revision, 1);
                assert_eq!(store.get(2).unwrap().version, 2);
            }

            #[test]
            fn test_revision_value_stores_full_key_value() {
                let mut store = RevisionValueStore::new();
                let tombstone = KeyValue {
                    key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                    value: None,
                    create_revision: 1,
                    mod_revision: 2,
                    version: 2,
                };

                store.insert(tombstone.clone());

                assert_eq!(store.get(2), Some(&tombstone));
            }
        }
    }
}
