use crate::{
    error::StorageError,
    storage::common::{
        models::MintInFlightAmount, storage::get_mint_balances_for_reconciliation::slot_bound,
        storage::Storage,
    },
};
use std::collections::HashMap;

/// Per-mint sum of unsettled deposits (the in-flight envelope), plus settled deposits above the
/// mint's own slot in `custody_slots` and withdrawals above `supply_anchor` whose release the
/// escrow indexer saw land at or before that slot (the adjustment). A mint with no custody slot
/// gets no adjustment; with no `supply_anchor`, there is no withdrawal part.
pub async fn get_in_flight_amounts_by_mint(
    storage: &Storage,
    custody_slots: &HashMap<String, u64>,
    supply_anchor: Option<u64>,
) -> Result<Vec<MintInFlightAmount>, StorageError> {
    match storage {
        Storage::Postgres(db) => {
            let (mints, slots): (Vec<String>, Vec<i64>) = custody_slots
                .iter()
                .map(|(mint, slot)| (mint.clone(), slot_bound(*slot)))
                .unzip();
            Ok(db
                .get_in_flight_amounts_by_mint_internal(
                    &mints,
                    &slots,
                    supply_anchor.map(slot_bound),
                )
                .await?)
        }
        #[cfg(any(test, feature = "test-mock-storage"))]
        Storage::Mock(mock_db) => {
            mock_db
                .get_in_flight_amounts_by_mint(custody_slots, supply_anchor)
                .await
        }
    }
}
