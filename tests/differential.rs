use bitcask_lab::{Bitcask, SyncPolicy, WriteOp};
use proptest::prelude::*;
use std::collections::BTreeMap;
use tempfile::TempDir;

const KEY_COUNT: u8 = 32;

#[derive(Clone, Debug)]
enum Op {
    Set(u8, Vec<u8>),
    Delete(u8),
    Batch(Vec<(u8, Option<Vec<u8>>)>),
    Get(u8),
    Compact,
    Reopen,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0..KEY_COUNT, prop::collection::vec(any::<u8>(), 0..256))
            .prop_map(|(key, value)| Op::Set(key, value)),
        3 => (0..KEY_COUNT).prop_map(Op::Delete),
        3 => prop::collection::vec(
            (0..KEY_COUNT, prop::option::of(prop::collection::vec(any::<u8>(), 0..256))),
            0..8,
        ).prop_map(Op::Batch),
        4 => (0..KEY_COUNT).prop_map(Op::Get),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn differential_against_btreemap(ops in prop::collection::vec(op_strategy(), 1..200)) {
        let dir = TempDir::new().unwrap();
        let mut db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
        let mut model = BTreeMap::new();

        // Verify all keys after each operation and once more after reopening the final state.
        for (step, op) in ops.into_iter().chain([Op::Reopen]).enumerate() {
            match &op {
                Op::Set(key, value) => {
                    db.set(vec![*key], value.clone()).unwrap();
                    model.insert(*key, value.clone());
                }
                Op::Delete(key) => {
                    db.delete(vec![*key]).unwrap();
                    model.remove(key);
                }
                Op::Batch(operations) => {
                    db.write_batch(operations.iter().map(|(key, value)| match value {
                        Some(value) => WriteOp::Set { key: vec![*key], value: value.clone() },
                        None => WriteOp::Delete { key: vec![*key] },
                    })).unwrap();
                    for (key, value) in operations {
                        if let Some(value) = value {
                            model.insert(*key, value.clone());
                        } else {
                            model.remove(key);
                        }
                    }
                }
                Op::Get(key) => {
                    prop_assert_eq!(db.get(&[*key]).unwrap(), model.get(key).cloned());
                }
                Op::Compact => db.compact().unwrap(),
                Op::Reopen => {
                    drop(db);
                    db = Bitcask::open(dir.path(), SyncPolicy::None).unwrap();
                }
            }

            for key in 0..KEY_COUNT {
                let actual = db.get(&[key]).unwrap();
                prop_assert_eq!(actual.as_ref(), model.get(&key), "step {}, operation {:?}, key {}", step, op, key);
            }
        }
    }
}
