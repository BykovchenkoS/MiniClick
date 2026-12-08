use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use types::{DbError, Result};

const VIRTUAL_NODES: u32 = 128;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PlacementRule {
    algorithm: String,
    virtual_nodes: u32,
}

pub(crate) fn placement_rule() -> PlacementRule {
    PlacementRule {
        algorithm: "sha256-ring-v1".into(),
        virtual_nodes: VIRTUAL_NODES,
    }
}

/// Каждая точка кольца хранит хеш, ID шарда и номер виртуального узла.
#[derive(Debug)]
pub(crate) struct ShardRing {
    points: Vec<(u64, u64, u32)>,
}

impl ShardRing {
    pub(crate) fn new(shard_ids: impl IntoIterator<Item = u64>) -> Result<Self> {
        let mut ids = BTreeSet::new();
        let mut points = Vec::new();
        for id in shard_ids {
            if !ids.insert(id) {
                return Err(DbError::Syntax(format!("duplicate shard ID {id}")));
            }
            for number in 0..VIRTUAL_NODES {
                let position = hash(&[b"vnode:", &id.to_be_bytes(), &number.to_be_bytes()]);
                points.push((position, id, number));
            }
        }
        if points.is_empty() {
            return Err(DbError::Syntax(
                "sharding requires at least one shard".into(),
            ));
        }
        points.sort_unstable();
        Ok(Self { points })
    }

    pub(crate) fn owner(&self, key: u64) -> u64 {
        self.owner_at(hash(&[b"key:", &key.to_be_bytes()]))
    }

    fn owner_at(&self, position: u64) -> u64 {
        let index = self.points.partition_point(|point| point.0 < position);
        self.points[index % self.points.len()].1
    }
}

fn hash(parts: &[&[u8]]) -> u64 {
    let mut sha = Sha256::new();
    for part in parts {
        sha.update(part);
    }
    let bytes = sha.finalize();
    let mut prefix = [0; 8];
    prefix.copy_from_slice(&bytes[..8]);
    u64::from_be_bytes(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_rejects_empty_and_duplicate_ids() {
        assert!(ShardRing::new([]).is_err());
        assert!(ShardRing::new([2, 2]).is_err());
    }

    #[test]
    fn ring_routes_known_keys_independently_of_order() {
        let ring = ShardRing::new([3, 1, 2]).unwrap();
        let owners: Vec<_> = (1..=8).map(|key| ring.owner(key)).collect();
        assert_eq!(owners, [2, 1, 3, 1, 2, 2, 3, 3]);
        let first = ShardRing::new([10, 2, 7]).unwrap();
        let second = ShardRing::new([7, 10, 2]).unwrap();
        for key in [0, 5, 1 << 32, u64::MAX] {
            assert_eq!(first.owner(key), second.owner(key));
        }
    }

    #[test]
    fn ring_resolves_equal_positions_and_wraps() {
        let ring = ShardRing {
            points: vec![(10, 7, 0), (10, 9, 0), (20, 2, 0)],
        };
        assert_eq!(ring.owner_at(10), 7);
        assert_eq!(ring.owner_at(11), 2);
        assert_eq!(ring.owner_at(21), 7);
    }

    #[test]
    fn adding_shard_never_moves_keys_between_existing_shards() {
        let before = ShardRing::new([1, 2]).unwrap();
        let after = ShardRing::new([1, 2, 3]).unwrap();
        let mut moved = 0;
        for key in 0..4096 {
            let owner = after.owner(key);
            if owner != before.owner(key) {
                assert_eq!(owner, 3);
                moved += 1;
            }
        }
        assert!((1..4096).contains(&moved));
    }
}
