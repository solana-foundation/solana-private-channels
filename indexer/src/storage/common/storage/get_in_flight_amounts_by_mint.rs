use crate::{
    error::StorageError,
    storage::common::{
        models::MintInFlightAmount, storage::get_mint_balances_for_reconciliation::slot_bound,
        storage::Storage,
    },
};

/// Per-mint sum of unsettled deposits (the in-flight envelope), plus settled deposits above
/// `custody_slot` and withdrawals above `supply_anchor` whose release the escrow indexer saw
/// land at or before `custody_slot` (the adjustment). With no `custody_slot` there is no
/// adjustment; with no `supply_anchor`, no withdrawal part.
pub async fn get_in_flight_amounts_by_mint(
    storage: &Storage,
    custody_slot: Option<u64>,
    supply_anchor: Option<u64>,
) -> Result<Vec<MintInFlightAmount>, StorageError> {
    match storage {
        Storage::Postgres(db) => Ok(db
            .get_in_flight_amounts_by_mint_internal(
                custody_slot.map(slot_bound),
                supply_anchor.map(slot_bound),
            )
            .await?),
        #[cfg(any(test, feature = "test-mock-storage"))]
        Storage::Mock(mock_db) => {
            mock_db
                .get_in_flight_amounts_by_mint(custody_slot, supply_anchor)
                .await
        }
    }
}
