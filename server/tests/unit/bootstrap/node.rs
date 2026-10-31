use std::sync::Barrier;

use super::prepare_directory;
use crate::scheduler::test_support::TempDir;

#[test]
fn test_concurrent_directories_share_missing_ancestors() {
    let root = TempDir::new("shared-snapshot-ancestors");
    for round in 0..8 {
        let parent = (0..12).fold(root.path().join(round.to_string()), |path, level| {
            path.join(level.to_string())
        });
        let barrier = Barrier::new(3);
        std::thread::scope(|scope| {
            for store in 0..3 {
                let barrier = &barrier;
                let directory = parent.join(format!("store-{store}"));
                scope.spawn(move || {
                    barrier.wait();
                    prepare_directory(&directory).unwrap();
                    std::fs::write(directory.join("owner"), store.to_string()).unwrap();
                });
            }
        });
        for store in 0..3 {
            assert_eq!(
                std::fs::read_to_string(parent.join(format!("store-{store}/owner"))).unwrap(),
                store.to_string()
            );
        }
    }
}
