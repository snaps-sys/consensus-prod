use consensus_rs::consensus::{LogStore, StateMachineStore, TypeConfig};
use openraft::StorageError;
use openraft::testing::log::{StoreBuilder, Suite};

struct MemoryStoreBuilder;

impl StoreBuilder<TypeConfig, LogStore, StateMachineStore> for MemoryStoreBuilder {
    async fn build(&self) -> Result<((), LogStore, StateMachineStore), StorageError<TypeConfig>> {
        Ok(((), LogStore::default(), StateMachineStore::default()))
    }
}

#[tokio::test]
async fn storage_contracts() {
    Suite::test_all(MemoryStoreBuilder)
        .await
        .expect("storage suite");
}
