use bytes::Bytes;

use super::state::KeyValue;

/// 存储时省略Key
#[derive(Debug, Clone, Default)]
pub(crate) struct RevisionValueStore(imbl::OrdMap<i64, RevisionValue>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RevisionValue {
    pub(crate) value: Option<Bytes>,
    pub(crate) create_revision: i64,
    pub(crate) version: i64,
    // lease: i64,
}

impl RevisionValue {
    pub(crate) fn key_value(&self, key: Bytes, mod_revision: i64) -> Option<KeyValue> {
        self.value.clone().map(|value| KeyValue {
            key,
            value,
            create_revision: self.create_revision,
            mod_revision,
            version: self.version,
        })
    }
}

impl RevisionValueStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn insert(&mut self, revision: i64, value: RevisionValue) {
        assert!(revision > 0, "revision must be positive");
        assert!(
            self.0.insert(revision, value).is_none(),
            "a revision may only store one keyspace change"
        );
    }

    pub(crate) fn get(&self, revision: i64) -> Option<&RevisionValue> {
        self.0.get(&revision)
    }

    pub(crate) fn take(&mut self, revision: i64) -> Option<RevisionValue> {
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
                store.insert(
                    1,
                    RevisionValue {
                        value: Some(Bytes::from_static(b"value")),
                        create_revision: 1,
                        version: 1,
                    },
                );
                store.insert(
                    2,
                    RevisionValue {
                        value: None,
                        create_revision: 1,
                        version: 2,
                    },
                );

                assert_eq!(
                    store.get(1).unwrap().value.as_deref(),
                    Some(b"value".as_slice())
                );
                assert_eq!(store.get(2).unwrap().value, None);
                assert_eq!(store.get(2).unwrap().create_revision, 1);
                assert_eq!(store.get(2).unwrap().version, 2);
            }
        }
    }
}
