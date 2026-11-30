//! Confidential transfers on the escrow indexer side: key loading, the key checks, amount
//! decryption shared by indexing and recovery, and `confidential-recover`.

use crate::{
    error::{DataSourceError, IndexerError, ReconciliationError},
    indexer::datasource::common::parser::{
        decode_confidential_event, ConfidentialEvent, ConfidentialEventBody,
    },
    metrics,
    operator::utils::{
        account_util::find_allowed_mint_pda, instruction_util::RetryPolicy,
        rpc_util::RpcClientWithRetry,
    },
    storage::{
        common::{amount::TokenAmount, storage::live_lock::LiveLockGuard},
        Storage,
    },
};
use private_channel_confidential::Keys;
use solana_account_decoder_client_types::UiAccount;
use solana_sdk::pubkey::Pubkey;
use spl_token_2022::extension::{
    confidential_transfer::ConfidentialTransferAccount, BaseStateWithExtensions,
    StateWithExtensions,
};
use std::{collections::BTreeSet, str::FromStr, sync::Arc};
use tracing::{error, info, warn};

const CONFIDENTIAL_DEPOSIT: u8 = 13;

/// Load `ESCROW_CONFIDENTIAL_KEYS`. Unset is `None`; malformed refuses to start.
pub fn load_keys() -> Result<Option<Arc<Keys>>, IndexerError> {
    let keys = Keys::from_env().map_err(|e| IndexerError::ConfidentialKeys {
        reason: e.to_string(),
    })?;
    if keys.is_some() {
        info!("Confidential keys loaded");
    }
    Ok(keys.map(Arc::new))
}

/// Load `ESCROW_CONFIDENTIAL_PUBKEY`, the instance's pinned ElGamal pubkey. Unset is `None`.
pub fn load_pinned_pubkey() -> Result<Option<[u8; 32]>, IndexerError> {
    private_channel_confidential::pinned_pubkey_from_env().map_err(|e| {
        IndexerError::ConfidentialKeys {
            reason: e.to_string(),
        }
    })
}

/// Reads the ElGamal key an escrow token account is configured with.
#[async_trait::async_trait]
pub trait EscrowKeySource: Send + Sync {
    /// `None` when the account does not exist or is not configured.
    async fn configured_key(&self, escrow_ata: &Pubkey) -> Result<Option<[u8; 32]>, String>;

    /// The escrow accounts of `instance` configured for confidential transfers, as
    /// `(mint, key)`, among the confidential-capable mints of `mints` the admin allowed.
    async fn configured_escrow_keys(
        &self,
        instance: &Pubkey,
        mints: &[Pubkey],
    ) -> Result<Vec<(Pubkey, [u8; 32])>, String>;
}

/// Reads the escrow token account from chain.
pub struct RpcEscrowKeySource {
    pub rpc: Arc<RpcClientWithRetry>,
}

#[async_trait::async_trait]
impl EscrowKeySource for RpcEscrowKeySource {
    async fn configured_key(&self, escrow_ata: &Pubkey) -> Result<Option<[u8; 32]>, String> {
        let data = match self.rpc.get_account_data(escrow_ata).await {
            Ok(data) => data,
            Err(e) if e.to_string().contains("AccountNotFound") => return Ok(None),
            Err(e) => return Err(e.to_string()),
        };
        let account = StateWithExtensions::<spl_token_2022::state::Account>::unpack(&data)
            .map_err(|e| e.to_string())?;
        Ok(account
            .get_extension::<ConfidentialTransferAccount>()
            .ok()
            .map(|extension| extension.elgamal_pubkey.0))
    }

    async fn configured_escrow_keys(
        &self,
        instance: &Pubkey,
        mints: &[Pubkey],
    ) -> Result<Vec<(Pubkey, [u8; 32])>, String> {
        use private_channel_escrow_program_client::{
            AllowedMint, PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        };
        // Read by address, never listed: only the admin's AllowMint creates these accounts,
        // while anyone can open token accounts for the instance.
        let pdas: Vec<Pubkey> = mints
            .iter()
            .map(|mint| find_allowed_mint_pda(instance, mint))
            .collect();
        let allowed = self.read_accounts(&pdas).await?;
        let escrow_program = PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string();
        let confidential: Vec<Pubkey> = mints
            .iter()
            .zip(allowed)
            .filter_map(|(mint, account)| {
                let account = account.filter(|account| account.owner == escrow_program)?;
                let allowed = AllowedMint::from_bytes(&account.data.decode()?).ok()?;
                (allowed.token_program == spl_token_2022::ID
                    && allowed.extensions & CONFIDENTIAL_TRANSFER_MINT_BIT != 0)
                    .then_some(*mint)
            })
            .collect();
        let atas: Vec<Pubkey> = confidential
            .iter()
            .map(|mint| {
                spl_associated_token_account::get_associated_token_address_with_program_id(
                    instance,
                    mint,
                    &spl_token_2022::ID,
                )
            })
            .collect();
        let mut configured = Vec::new();
        for ((mint, ata), account) in confidential
            .iter()
            .zip(&atas)
            .zip(self.read_accounts(&atas).await?)
        {
            let Some(account) = account else { continue };
            let data = account
                .data
                .decode()
                .ok_or_else(|| format!("escrow account {ata} did not decode"))?;
            let account = StateWithExtensions::<spl_token_2022::state::Account>::unpack(&data)
                .map_err(|e| format!("escrow account {ata}: {e}"))?;
            if let Ok(extension) = account.get_extension::<ConfidentialTransferAccount>() {
                configured.push((*mint, extension.elgamal_pubkey.0));
            }
        }
        Ok(configured)
    }
}

/// `ExtensionType::ConfidentialTransferMint` in `AllowedMint.extensions`.
const CONFIDENTIAL_TRANSFER_MINT_BIT: u64 =
    1 << (spl_token_2022::extension::ExtensionType::ConfidentialTransferMint as u8);

/// Most keys one `getMultipleAccounts` call accepts.
const MAX_ACCOUNTS_PER_CALL: usize = 100;

impl RpcEscrowKeySource {
    /// `keys` at confirmed commitment, in chunks; `None` for an absent account.
    async fn read_accounts(&self, keys: &[Pubkey]) -> Result<Vec<Option<UiAccount>>, String> {
        use solana_rpc_client_api::{request::RpcRequest, response::Response};
        type Accounts = Response<Vec<Option<UiAccount>>>;
        let mut accounts = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(MAX_ACCOUNTS_PER_CALL) {
            let params = serde_json::json!([
                chunk.iter().map(Pubkey::to_string).collect::<Vec<_>>(),
                {"encoding": "base64", "commitment": "confirmed"}
            ]);
            let response = self
                .rpc
                .with_retry("get_multiple_accounts", RetryPolicy::Idempotent, || async {
                    self.rpc
                        .rpc_client
                        .send::<Accounts>(RpcRequest::GetMultipleAccounts, params.clone())
                        .await
                })
                .await
                .map_err(|e| e.to_string())?;
            if response.value.len() != chunk.len() {
                return Err(format!(
                    "read returned {} accounts for {} keys",
                    response.value.len(),
                    chunk.len()
                ));
            }
            accounts.extend(response.value);
        }
        Ok(accounts)
    }
}

/// Mark `mint` poisoned (alerting only).
pub fn report_poisoned(mint: &str) {
    metrics::CONFIDENTIAL_MINT_POISONED
        .with_label_values(&[mint])
        .set(1.0);
}

/// Boot check: a pinned pubkey requires the matching key, whatever the database holds. Once
/// any escrow account is configured the key is required and must match at least one of them.
/// A mint configured with another key is reported poisoned and returned, so the indexer parks
/// its deposits.
pub async fn check_keys_at_boot(
    storage: &Storage,
    keys: Option<&Keys>,
    pinned: Option<[u8; 32]>,
    source: &dyn EscrowKeySource,
    instance: &Pubkey,
) -> Result<BTreeSet<String>, IndexerError> {
    for mint in storage.get_confidential_poisoned_mints().await? {
        report_poisoned(&mint);
    }
    if let Some(pinned) = pinned {
        use private_channel_confidential::{KEYS_ENV, PUBKEY_ENV};
        let Some(keys) = keys else {
            return Err(IndexerError::ConfidentialKeys {
                reason: format!("{PUBKEY_ENV} is set; set {KEYS_ENV} to the matching keys"),
            });
        };
        if keys.pubkey() != pinned {
            return Err(IndexerError::ConfidentialKeys {
                reason: format!("{KEYS_ENV} does not match {PUBKEY_ENV}"),
            });
        }
    }
    // The instance's mints as the database knows them, listed or seen only in history; the
    // chain then says which the admin allowed. Fail closed on a key we cannot compare.
    let mut mints: Vec<Pubkey> = Vec::new();
    let listed = storage
        .get_mint_addresses()
        .await?
        .into_iter()
        .map(|(mint, _)| mint);
    // A recorded foreign configure may be a mint with no other row yet. It stays foreign unless
    // the chain shows our key, so a lagging node that misses the configure cannot clear it.
    let recorded: BTreeSet<String> = storage
        .get_confidential_foreign_mints()
        .await?
        .into_iter()
        .collect();
    for mint in listed
        .chain(storage.get_unlisted_mints().await?)
        .chain(recorded.iter().cloned())
    {
        if let Ok(mint) = Pubkey::from_str(&mint) {
            if !mints.contains(&mint) {
                mints.push(mint);
            }
        }
    }
    let configured: Vec<(String, [u8; 32])> = source
        .configured_escrow_keys(instance, &mints)
        .await
        .map_err(|e| DataSourceError::InvalidConfig {
            reason: format!("could not read the instance's escrow accounts: {e}"),
        })?
        .into_iter()
        .map(|(mint, key)| (mint.to_string(), key))
        .collect();
    if configured.is_empty() {
        recorded.iter().for_each(|mint| report_poisoned(mint));
        return Ok(recorded);
    }
    let Some(keys) = keys else {
        return Err(IndexerError::ConfidentialKeys {
            reason: format!(
                "{} escrow account(s) are configured for confidential transfers; set {}",
                configured.len(),
                private_channel_confidential::KEYS_ENV
            ),
        });
    };
    let ours = keys.pubkey();
    if !configured.iter().any(|(_, pubkey)| *pubkey == ours) {
        return Err(IndexerError::ConfidentialKeys {
            reason: format!(
                "{} matches none of the configured escrow accounts",
                private_channel_confidential::KEYS_ENV
            ),
        });
    }
    let mut foreign = BTreeSet::new();
    for (mint, _) in configured.iter().filter(|(_, pubkey)| *pubkey != ours) {
        error!(%mint, "escrow account configured with another key; the mint is poisoned");
        report_poisoned(mint);
        foreign.insert(mint.clone());
    }
    for mint in &recorded {
        let confirmed_ours = configured
            .iter()
            .any(|(m, pubkey)| m == mint && *pubkey == ours);
        if !confirmed_ours && foreign.insert(mint.clone()) {
            warn!(%mint, "recorded foreign configure not confirmed on chain; keeping the mint parked");
            report_poisoned(mint);
        }
    }
    Ok(foreign)
}

/// A deposit's net amount, `None` when `keys` cannot read it.
pub(crate) fn deposit_amount(event: &ConfidentialEvent, keys: Option<&Keys>) -> Option<u64> {
    let [lo0, hi0, lo1, hi1] = event.deposit_ciphertexts()?;
    keys?.decrypt_deposit(&lo0, &hi0, &lo1, &hi1)
}

/// A release's gross amount, `None` when `keys` cannot read it.
pub(crate) fn release_amount(event: &ConfidentialEvent, keys: Option<&Keys>) -> Option<u64> {
    let [lo, hi] = event.release_ciphertexts()?;
    keys?.decrypt_release(&lo, &hi)
}

/// Logged at INFO when a configure event names our key; the setup ceremony checks for it.
pub const CONFIGURED_UNDER_INSTANCE_KEY: &str = "escrow account configured under the instance key";

/// True when a configure event names a key other than ours (or we have none).
pub(crate) fn configured_with_foreign_key(event: &ConfidentialEvent, keys: Option<&Keys>) -> bool {
    match &event.body {
        ConfidentialEventBody::Configure { elgamal_pubkey } => {
            keys.is_none_or(|keys| keys.pubkey() != *elgamal_pubkey)
        }
        _ => false,
    }
}

/// Role recorded on the live lock while recovery holds it.
pub const RECOVER_LOCK_ROLE: &str = "confidential_recover";

/// The `confidential-recover` entry point: take the live lock exclusively, so no indexer or
/// operator runs meanwhile, recover `mint`, then release the lock.
pub async fn run_recover(
    storage: &Storage,
    keys: &Keys,
    source: &dyn EscrowKeySource,
    instance: &Pubkey,
    mint: &str,
    heartbeat_interval: std::time::Duration,
) -> Result<RecoverReport, IndexerError> {
    ensure_configured_under(keys, source, instance, mint).await?;
    let lost = tokio_util::sync::CancellationToken::new();
    let lock = storage
        .try_acquire_live_lock(
            crate::storage::common::storage::live_lock::LiveLockMode::Exclusive,
            RECOVER_LOCK_ROLE,
            lost,
            heartbeat_interval,
        )
        .await?;
    let result = recover_mint(storage, &lock, keys, mint).await;
    lock.stop_and_wait().await;
    result
}

/// Recovery only re-decrypts with the instance key, for a mint whose escrow account holds it:
/// a mint configured under a foreign key is never credited into the channel, and stays held.
async fn ensure_configured_under(
    keys: &Keys,
    source: &dyn EscrowKeySource,
    instance: &Pubkey,
    mint: &str,
) -> Result<(), IndexerError> {
    let mint_key = Pubkey::from_str(mint).map_err(|e| ReconciliationError::InvalidPubkey {
        pubkey: mint.to_string(),
        reason: e.to_string(),
    })?;
    let ata = spl_associated_token_account::get_associated_token_address_with_program_id(
        instance,
        &mint_key,
        &spl_token_2022::ID,
    );
    let configured =
        source
            .configured_key(&ata)
            .await
            .map_err(|e| DataSourceError::InvalidConfig {
                reason: format!("could not read mint {mint}'s escrow account: {e}"),
            })?;
    if configured != Some(keys.pubkey()) {
        return Err(IndexerError::ConfidentialKeys {
            reason: format!(
                "mint {mint}'s escrow account is not configured under the instance key in {}; \
                 a foreign-key mint cannot be recovered and stays poisoned",
                private_channel_confidential::KEYS_ENV
            ),
        });
    }
    Ok(())
}

/// What `confidential-recover` did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoverReport {
    pub recovered: usize,
    pub still_unreadable: usize,
}

/// Re-decrypt a mint's undecrypted deposits from their raw bytes and clear their flags, in
/// one transaction under the exclusive live lock. Refuses during a resync.
pub async fn recover_mint(
    storage: &Storage,
    lock: &LiveLockGuard,
    keys: &Keys,
    mint: &str,
) -> Result<RecoverReport, IndexerError> {
    if let Some(program) = storage.get_unfinished_resync().await? {
        return Err(crate::error::StorageError::UnfinishedResync { program }.into());
    }
    let mut report = RecoverReport::default();
    let mut recovered = Vec::new();
    for (id, raw) in storage.get_confidential_undecrypted(mint).await? {
        let Some(event) = decode_confidential_event(CONFIDENTIAL_DEPOSIT, &raw) else {
            warn!(id, "stored confidential deposit no longer decodes");
            report.still_unreadable += 1;
            continue;
        };
        let Some(amount) = deposit_amount(&event, Some(keys)) else {
            report.still_unreadable += 1;
            continue;
        };
        recovered.push((id, TokenAmount(amount)));
    }
    report.recovered = recovered.len();
    if !recovered.is_empty() {
        lock.ensure_held().await?;
        storage.recover_confidential_fenced(lock, recovered).await?;
    }
    let poisoned = storage
        .get_confidential_poisoned_mints()
        .await?
        .contains(&mint.to_string());
    metrics::CONFIDENTIAL_MINT_POISONED
        .with_label_values(&[mint])
        .set(if poisoned { 1.0 } else { 0.0 });
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::common::{
        models::{DbMint, DbTransaction, DbTransactionBuilder, TransactionType},
        storage::mock::MockStorage,
    };
    use private_channel_confidential::test_support as cts;
    use std::collections::HashMap;

    const MINT: [u8; 32] = [31; 32];

    fn mint() -> String {
        Pubkey::new_from_array(MINT).to_string()
    }

    fn instance() -> Pubkey {
        Pubkey::new_from_array([200; 32])
    }

    fn deposit_raw(keys: &Keys, amount: u64) -> Vec<u8> {
        let zero = [0u8; 64];
        let (lo, hi) = private_channel_confidential::split(amount);
        let (lo1, hi1) = cts::credit(keys, &zero, &zero, lo as i64, hi);
        cts::deposit_event([0; 32], [4; 32], [5; 32], MINT, &zero, &zero, &lo1, &hi1)
    }

    fn undecrypted(id: i64, raw: Vec<u8>) -> DbTransaction {
        let mut row = DbTransactionBuilder::new(format!("sig{id}"), 10, mint(), 0)
            .initiator("user".into())
            .recipient("user".into())
            .transaction_type(TransactionType::Deposit)
            .confidential(true)
            .undecrypted(raw)
            .build();
        row.id = id;
        row
    }

    fn storage_with(rows: Vec<DbTransaction>) -> (Storage, MockStorage) {
        let mock = MockStorage::new();
        *mock.pending_transactions.lock().unwrap() = rows;
        (Storage::Mock(mock.clone()), mock)
    }

    /// Escrow accounts keyed by ATA, as `(mint, key)`, for the boot check. Only the mints the
    /// check asks about are seen, as the chain source reads them by address.
    struct FakeAccounts(HashMap<Pubkey, (Pubkey, [u8; 32])>);

    #[async_trait::async_trait]
    impl EscrowKeySource for FakeAccounts {
        async fn configured_key(&self, ata: &Pubkey) -> Result<Option<[u8; 32]>, String> {
            Ok(self.0.get(ata).map(|(_, key)| *key))
        }

        async fn configured_escrow_keys(
            &self,
            _: &Pubkey,
            mints: &[Pubkey],
        ) -> Result<Vec<(Pubkey, [u8; 32])>, String> {
            Ok(self
                .0
                .values()
                .filter(|(mint, _)| mints.contains(mint))
                .copied()
                .collect())
        }
    }

    fn with_token_2022_mints(mock: &MockStorage, mints: &[[u8; 32]]) {
        for bytes in mints {
            let mint = Pubkey::new_from_array(*bytes).to_string();
            mock.mints.lock().unwrap().insert(
                mint.clone(),
                DbMint::new(mint, 6, spl_token_2022::ID.to_string(), TokenAmount(0)),
            );
        }
    }

    fn accounts(configured: &[([u8; 32], [u8; 32])]) -> FakeAccounts {
        FakeAccounts(
            configured
                .iter()
                .map(|(mint, key)| {
                    let mint = Pubkey::new_from_array(*mint);
                    let ata =
                        spl_associated_token_account::get_associated_token_address_with_program_id(
                            &instance(),
                            &mint,
                            &spl_token_2022::ID,
                        );
                    (ata, (mint, *key))
                })
                .collect(),
        )
    }

    #[tokio::test]
    async fn boot_check_needs_no_key_until_a_mint_is_configured() {
        let (storage, mock) = storage_with(vec![]);
        with_token_2022_mints(&mock, &[MINT]);
        let foreign = check_keys_at_boot(&storage, None, None, &accounts(&[]), &instance())
            .await
            .unwrap();
        assert!(foreign.is_empty());
    }

    /// The instance's mints come from the database, listed or not: a mint seen only in a
    /// deposit is still checked, and without the key the check refuses.
    #[tokio::test]
    async fn boot_check_reads_the_instance_mints_from_the_database() {
        let keys = cts::keys();
        let source = accounts(&[(MINT, keys.pubkey())]);
        let (storage, _mock) = storage_with(vec![undecrypted(1, deposit_raw(&keys, 5))]);
        let err = check_keys_at_boot(&storage, None, None, &source, &instance())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("configured"), "{err}");
    }

    /// A database that knows no mint cannot name the configured accounts, so the pinned
    /// pubkey alone decides: no key or another key refuses, the matching key starts.
    #[tokio::test]
    async fn a_pinned_pubkey_requires_its_key_even_on_an_empty_database() {
        let keys = cts::keys();
        let source = accounts(&[(MINT, keys.pubkey())]);
        let pinned = Some(keys.pubkey());
        let (empty, _) = storage_with(vec![]);
        let err = check_keys_at_boot(&empty, None, pinned, &source, &instance())
            .await
            .unwrap_err();
        let reason = err.to_string();
        assert!(
            reason.contains(private_channel_confidential::PUBKEY_ENV),
            "{reason}"
        );
        assert!(
            reason.contains(private_channel_confidential::KEYS_ENV),
            "{reason}"
        );
        let err = check_keys_at_boot(
            &empty,
            Some(&cts::other_keys()),
            pinned,
            &source,
            &instance(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");
        check_keys_at_boot(&empty, Some(&keys), pinned, &source, &instance())
            .await
            .unwrap();
        // Unpinned, an empty database has no mint to check and passes as before.
        check_keys_at_boot(&empty, None, None, &source, &instance())
            .await
            .unwrap();
    }

    /// `AllowedMint` account data for a Token-2022 mint with `extensions`.
    fn allowed_mint(extensions: u64) -> serde_json::Value {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let allowed = private_channel_escrow_program_client::AllowedMint {
            discriminator: 2,
            bump: 255,
            deposits_blocked: false,
            withdrawals_blocked: false,
            decimals: 6,
            token_program: spl_token_2022::ID,
            extensions,
            has_freeze_authority: false,
            min_deposit_amount: 0,
        };
        serde_json::json!({
            "data": [STANDARD.encode(borsh::to_vec(&allowed).unwrap()), "base64"],
            "owner": private_channel_escrow_program_client::PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string(),
            "lamports": 1, "executable": false, "rentEpoch": 0, "space": 0
        })
    }

    /// Answer a `getMultipleAccounts` naming `key` with `value`.
    async fn serve_accounts(
        server: &mut mockito::ServerGuard,
        key: &Pubkey,
        value: serde_json::Value,
        hits: usize,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""getMultipleAccounts""#.into()),
                mockito::Matcher::Regex(key.to_string()),
            ]))
            .with_body(
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
                    "context": {"slot": 1}, "value": value
                }})
                .to_string(),
            )
            .expect(hits)
            .create_async()
            .await
    }

    fn rpc_source(server: &mockito::ServerGuard) -> RpcEscrowKeySource {
        RpcEscrowKeySource {
            rpc: Arc::new(RpcClientWithRetry::with_retry_config(
                server.url(),
                Default::default(),
                solana_commitment_config::CommitmentConfig::confirmed(),
            )),
        }
    }

    /// The reviewer's case: anyone can open token accounts for the instance, so the source
    /// never lists them. It reads the admin's `AllowedMint` of each mint by address, then the
    /// escrow account of each confidential-capable one.
    #[tokio::test]
    async fn the_rpc_source_reads_keys_through_the_allowed_mints() {
        use crate::operator::utils::account_util::find_allowed_mint_pda;
        use crate::operator::utils::mint_util::confidential_fixtures::{
            account_with_confidential, AccountSpec,
        };
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let keys = cts::keys();
        let mut sim = cts::SimAccount::new(&keys);
        sim.credit(&keys, 10, 0);
        sim.apply();
        let mut spec = AccountSpec::healthy(&keys, &sim, 0, 10);
        spec.owner = instance();
        let (confidential, plain, unallowed) =
            (spec.mint, Pubkey::new_unique(), Pubkey::new_unique());
        let ct_bit =
            1u64 << (spl_token_2022::extension::ExtensionType::ConfidentialTransferMint as u8);
        let escrow_ata = spl_associated_token_account::get_associated_token_address_with_program_id(
            &instance(),
            &confidential,
            &spl_token_2022::ID,
        );
        let mut server = mockito::Server::new_async().await;
        let listing = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""getTokenAccountsByOwner""#.into(),
            ))
            .expect(0)
            .create_async()
            .await;
        let pdas = serve_accounts(
            &mut server,
            &find_allowed_mint_pda(&instance(), &confidential),
            serde_json::json!([allowed_mint(ct_bit), allowed_mint(0), null]),
            1,
        )
        .await;
        let atas = serve_accounts(
            &mut server,
            &escrow_ata,
            serde_json::json!([{
                "data": [STANDARD.encode(account_with_confidential(&spec)), "base64"],
                "owner": spl_token_2022::ID.to_string(),
                "lamports": 1, "executable": false, "rentEpoch": 0, "space": 0
            }]),
            1,
        )
        .await;
        assert_eq!(
            rpc_source(&server)
                .configured_escrow_keys(&instance(), &[confidential, plain, unallowed])
                .await
                .unwrap(),
            vec![(confidential, keys.pubkey())]
        );
        listing.assert_async().await;
        pdas.assert_async().await;
        atas.assert_async().await;
    }

    /// No mint, or no confidential-capable one: no escrow account is read at all.
    #[tokio::test]
    async fn a_channel_without_confidential_mints_reads_no_escrow_account() {
        use crate::operator::utils::account_util::find_allowed_mint_pda;
        let mut server = mockito::Server::new_async().await;
        let plain = Pubkey::new_unique();
        let pdas = serve_accounts(
            &mut server,
            &find_allowed_mint_pda(&instance(), &plain),
            serde_json::json!([allowed_mint(0)]),
            1,
        )
        .await;
        let source = rpc_source(&server);
        assert!(source
            .configured_escrow_keys(&instance(), &[])
            .await
            .unwrap()
            .is_empty());
        assert!(source
            .configured_escrow_keys(&instance(), &[plain])
            .await
            .unwrap()
            .is_empty());
        // One read, of the AllowedMint; any other call would find no mock and fail.
        pdas.assert_async().await;
    }

    #[tokio::test]
    async fn boot_check_refuses_a_missing_or_foreign_key() {
        let (storage, mock) = storage_with(vec![]);
        with_token_2022_mints(&mock, &[MINT]);
        let source = accounts(&[(MINT, cts::keys().pubkey())]);
        assert!(
            check_keys_at_boot(&storage, None, None, &source, &instance())
                .await
                .is_err()
        );
        let err = check_keys_at_boot(
            &storage,
            Some(&cts::other_keys()),
            None,
            &source,
            &instance(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("matches none"), "{err}");
        let foreign = check_keys_at_boot(&storage, Some(&cts::keys()), None, &source, &instance())
            .await
            .unwrap();
        assert!(foreign.is_empty());
    }

    #[tokio::test]
    async fn boot_check_flags_a_mint_configured_with_another_key() {
        let foreign_mint = [32u8; 32];
        let (storage, mock) = storage_with(vec![]);
        with_token_2022_mints(&mock, &[MINT, foreign_mint]);
        let source = accounts(&[
            (MINT, cts::keys().pubkey()),
            (foreign_mint, cts::other_keys().pubkey()),
        ]);
        let foreign = check_keys_at_boot(&storage, Some(&cts::keys()), None, &source, &instance())
            .await
            .unwrap();
        assert_eq!(
            foreign,
            BTreeSet::from([Pubkey::new_from_array(foreign_mint).to_string()])
        );
        assert_eq!(
            metrics::CONFIDENTIAL_MINT_POISONED
                .with_label_values(&[&Pubkey::new_from_array(foreign_mint).to_string()])
                .get(),
            1.0
        );
    }

    /// A recorded foreign configure is checked even when the mint has no other row, which is the
    /// restart case before any deposit or status change for it. Only a read showing our key
    /// clears it; a node that has not seen the configure yet leaves it parked.
    #[tokio::test]
    async fn boot_check_keeps_a_recorded_foreign_mint_until_the_chain_shows_our_key() {
        let (foreign, ours, lagging) = ([33u8; 32], [34u8; 32], [35u8; 32]);
        let name = |bytes| Pubkey::new_from_array(bytes).to_string();
        let (storage, mock) = storage_with(vec![]);
        with_token_2022_mints(&mock, &[MINT]);
        mock.confidential_foreign_mints.lock().unwrap().extend([
            name(foreign),
            name(ours),
            name(lagging),
        ]);
        let source = accounts(&[
            (MINT, cts::keys().pubkey()),
            (foreign, cts::other_keys().pubkey()),
            (ours, cts::keys().pubkey()),
        ]);
        let parked = check_keys_at_boot(&storage, Some(&cts::keys()), None, &source, &instance())
            .await
            .unwrap();
        assert_eq!(parked, BTreeSet::from([name(foreign), name(lagging)]));
        // A node that shows no configured account at all keeps every recorded mint.
        let parked = check_keys_at_boot(
            &storage,
            Some(&cts::keys()),
            None,
            &accounts(&[]),
            &instance(),
        )
        .await
        .unwrap();
        assert_eq!(
            parked,
            BTreeSet::from([name(foreign), name(ours), name(lagging)])
        );
    }

    #[tokio::test]
    async fn recover_redecrypts_and_clears_the_flag() {
        let keys = cts::keys();
        let (storage, mock) = storage_with(vec![
            undecrypted(1, deposit_raw(&keys, 4_242)),
            undecrypted(2, deposit_raw(&keys, 7)),
            undecrypted(3, deposit_raw(&keys, 0)),
        ]);
        assert_eq!(
            storage.get_confidential_poisoned_mints().await.unwrap(),
            vec![mint()]
        );
        let report = recover(&storage, &keys, Some(keys.pubkey())).await.unwrap();
        assert_eq!(
            report,
            RecoverReport {
                recovered: 3,
                still_unreadable: 0,
            }
        );
        assert!(storage
            .get_confidential_poisoned_mints()
            .await
            .unwrap()
            .is_empty());
        let rows = mock.pending_transactions.lock().unwrap().clone();
        let amounts: Vec<(i64, u64, bool)> = rows
            .iter()
            .map(|r| (r.id, r.amount.0, r.confidential_undecrypted))
            .collect();
        // The zero deposit's row is gone, as if it had decrypted at index time.
        assert_eq!(amounts, vec![(1, 4_242, false), (2, 7, false)]);
        assert!(rows.iter().all(|r| r.confidential));
    }

    #[tokio::test]
    async fn recovered_rows_become_fetchable() {
        let keys = cts::keys();
        let (storage, mock) = storage_with(vec![undecrypted(1, deposit_raw(&keys, 9))]);
        mock.update_committed_checkpoint("escrow", 10)
            .await
            .unwrap();
        let fetch = || storage.get_and_lock_pending_transactions(TransactionType::Deposit, 10);
        assert!(fetch().await.unwrap().is_empty());
        recover(&storage, &keys, Some(keys.pubkey())).await.unwrap();
        assert_eq!(fetch().await.unwrap()[0].amount, TokenAmount(9));
    }

    /// Recovery re-decrypts only with the key the mint's escrow account is configured under,
    /// which must be the instance key it was given. A mint under any other key, or not
    /// configured, is refused and stays poisoned with nothing credited.
    #[tokio::test]
    async fn recover_refuses_a_mint_not_configured_under_the_instance_key() {
        let keys = cts::keys();
        for account_key in [Some(cts::other_keys().pubkey()), None] {
            let (storage, mock) = storage_with(vec![undecrypted(1, deposit_raw(&keys, 5))]);
            let err = recover(&storage, &keys, account_key).await.unwrap_err();
            assert!(
                matches!(&err, IndexerError::ConfidentialKeys { reason } if reason.contains("instance key")),
                "{err}"
            );
            assert_eq!(
                storage.get_confidential_poisoned_mints().await.unwrap(),
                vec![mint()]
            );
            assert_eq!(mock.pending_transactions.lock().unwrap()[0].amount.0, 0);
        }
        // A foreign-key deposit is unreadable to the instance key, and the account check
        // refuses before any decryption is tried.
        let foreign = cts::other_keys();
        let (storage, _) = storage_with(vec![undecrypted(1, deposit_raw(&foreign, 5))]);
        assert!(recover(&storage, &keys, Some(foreign.pubkey()))
            .await
            .is_err());
    }

    async fn recover(
        storage: &Storage,
        keys: &Keys,
        account_key: Option<[u8; 32]>,
    ) -> Result<RecoverReport, IndexerError> {
        let source = match account_key {
            Some(key) => accounts(&[(MINT, key)]),
            None => accounts(&[]),
        };
        run_recover(
            storage,
            keys,
            &source,
            &instance(),
            &mint(),
            std::time::Duration::from_secs(1),
        )
        .await
    }

    #[tokio::test]
    async fn recover_refuses_during_a_resync() {
        let keys = cts::keys();
        let (storage, mock) = storage_with(vec![undecrypted(1, deposit_raw(&keys, 5))]);
        *mock.unfinished_resync.lock().unwrap() = Some("escrow".to_string());
        let err = recover(&storage, &keys, Some(keys.pubkey()))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            IndexerError::Storage(crate::error::StorageError::UnfinishedResync { .. })
        ));
        assert_eq!(
            storage.get_confidential_poisoned_mints().await.unwrap(),
            vec![mint()]
        );
    }
}
