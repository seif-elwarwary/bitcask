use std::io::Result;
use std::path::Path;

pub enum SyncPolicy {
    Always,
    None,
}

pub struct Bitcask {}
impl Bitcask {
    pub fn open(dir: impl AsRef<Path>, sync_policy: SyncPolicy) -> Result<Self> {
        todo!()
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        todo!()
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        todo!()
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        todo!()
    }

    pub fn compact(&mut self) -> Result<()> {
        todo!()
    }
}


struct Entry {
    crc32:u32,
    ts:u64,
    kl:u32,
    vl:u32,
    flags: u8,
    key: Vec<u8>,
    value: Vec<u8>,
}
#[test]
