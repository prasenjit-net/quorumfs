//! openraft's storage test suite, run against `MemLogStore` and `GroupStore`.

use openraft::StorageError;
use openraft::testing::log::{StoreBuilder, Suite};
use quorumfs_raft::{ApplyError, Encoded, GroupConfig, GroupStore, MemLogStore, StateMachine};

/// Appends every command it applies.
#[derive(Default)]
struct Journal(Vec<Vec<u8>>);

impl StateMachine for Journal {
    type Snapshot = Encoded;

    fn apply(&mut self, _index: u64, command: &[u8]) -> Result<Vec<u8>, ApplyError> {
        self.0.push(command.to_vec());
        Ok(command.to_vec())
    }

    fn snapshot(&self) -> Encoded {
        Encoded(postcard::to_stdvec(&self.0).expect("encodes").into())
    }

    fn restore(&mut self, snapshot: &Encoded) -> Result<(), ApplyError> {
        self.0 = postcard::from_bytes(&snapshot.0).map_err(|e| ApplyError(e.to_string()))?;
        Ok(())
    }
}

struct Builder;

impl StoreBuilder<GroupConfig, MemLogStore, GroupStore<Journal>> for Builder {
    async fn build(
        &self,
    ) -> Result<((), MemLogStore, GroupStore<Journal>), StorageError<GroupConfig>> {
        Ok(((), MemLogStore::new(), GroupStore::new(Journal::default())))
    }
}

#[tokio::test]
async fn openraft_storage_suite() {
    Suite::test_all(Builder)
        .await
        .expect("storage suite passes");
}
