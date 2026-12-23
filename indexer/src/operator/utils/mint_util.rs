use crate::error::{AccountError, OperatorError};
use crate::operator::utils::instruction_util::RetryPolicy;
use crate::operator::utils::rpc_util::{below_min_context_slot, is_min_context_slot_error};
use crate::operator::utils::storage_util::with_storage_backoff;
use crate::operator::RpcClientWithRetry;
use crate::storage::common::models::MintStatusAtSlot;
use crate::storage::Storage;
use private_channel_confidential::{AeBytes, Ciphertext, ReleaseFee};
use solana_commitment_config::CommitmentConfig;
use solana_sdk::account::Account;
use solana_sdk::instruction::{AccountMeta, Instruction};
use solana_sdk::pubkey::Pubkey;
use spl_tlv_account_resolution::error::AccountResolutionError;
use spl_tlv_account_resolution::solana_program_error::ProgramError;
use spl_tlv_account_resolution::state::ExtraAccountMetaList;
use spl_token::ID as TOKEN_PROGRAM_ID;
use spl_token_2022::extension::{
    confidential_transfer::{ConfidentialTransferAccount, ConfidentialTransferMint},
    confidential_transfer_fee::ConfidentialTransferFeeConfig,
    pausable::PausableConfig,
    transfer_fee::TransferFeeConfig,
    transfer_hook::TransferHook,
    BaseStateWithExtensions, StateWithExtensions,
};
use spl_token_2022::state::Account as Token2022AccountState;
use spl_token_2022::state::AccountState;
use spl_token_2022::state::Mint as Token2022MintState;
use spl_token_2022::ID as TOKEN_2022_PROGRAM_ID;
use spl_transfer_hook_interface::get_extra_account_metas_address;
use spl_transfer_hook_interface::instruction::ExecuteInstruction;
use spl_transfer_hook_interface::offchain::add_extra_account_metas_for_execute;
use spl_type_length_value::state::TlvStateBorrowed;
use std::collections::HashMap;
use std::sync::Arc;

const DECIMALS_OFFSET: usize = 44;

/// Reads a mint, telling "absent" apart from "could not read"; `get_account` merges both.
///
/// `existence_floor` is a slot the mint provably existed at. Requiring the node to
/// answer at or past it means a null cannot be lag: the node has the creation in its
/// state, so nothing is a permanent verdict without that proof.
async fn read_target_mint_account(
    rpc: &RpcClientWithRetry,
    mint: &Pubkey,
    existence_floor: Option<u64>,
) -> Result<Account, OperatorError> {
    let response = rpc
        .get_account_with_context_min_slot(mint, rpc.rpc_client.commitment(), existence_floor)
        .await
        .map_err(|e| OperatorError::RpcError(format!("get_account({mint}): {e}")))?;

    match (response.value, existence_floor) {
        (Some(account), _) => Ok(account),
        (None, Some(_)) => Err(AccountError::TargetMintMissing { pubkey: *mint }.into()),
        // Nothing proves this mint ever existed, so absence stays retryable.
        (None, None) => Err(OperatorError::RpcError(format!(
            "get_account({mint}): absent, and no allowlist slot proves it ever existed"
        ))),
    }
}

/// A hook read that could not be proven fresh: transient, and counted so lag is visible
/// apart from a plain RPC outage.
fn hook_freshness_miss(reason: String) -> OperatorError {
    crate::metrics::OPERATOR_TRANSACTION_ERRORS
        .with_label_values(&["withdraw", "hook_freshness_unproven"])
        .inc();
    OperatorError::RpcError(reason)
}

/// Mint reads and per-mint existence floors. Nothing a recreated mint can change
/// is cached: decimals come from the DB, the rest from `AllowedMint`.
pub struct MintCache {
    storage: Arc<Storage>,
    rpc_client: Option<Arc<RpcClientWithRetry>>,
    /// Per-mint slot the mint provably existed at, recorded by the caller that
    /// proved it. Absent means unproven, which keeps a missing account retryable.
    existence_floor: HashMap<String, u64>,
    /// Highest slot a withdrawal gate read has answered at. Slots are chain-wide,
    /// so no later gate read may answer below it, for any mint.
    slot_high_water: u64,
    /// Per (mint, hook program), the slot a validation account was last seen at. Hook
    /// reads never go below it, so a lagging node cannot answer from before it existed.
    validation_seen_floor: HashMap<(Pubkey, Pubkey), u64>,
}

/// Outcome of resolving a mint's transfer-hook accounts.
#[derive(Debug)]
pub enum HookExtras {
    /// Accounts to append to the transfer; empty for a mint with no hook.
    Resolved(Vec<AccountMeta>),
    /// The validation account's `Execute` list does not parse or cannot resolve.
    ValidationInvalid(String),
    /// The list resolves to `extras` accounts, more than a transfer can carry.
    OverCap { extras: usize },
}

impl MintCache {
    pub fn new(storage: Arc<Storage>) -> Self {
        Self {
            storage,
            rpc_client: None,
            existence_floor: HashMap::new(),
            slot_high_water: 0,
            validation_seen_floor: HashMap::new(),
        }
    }

    pub fn with_rpc(storage: Arc<Storage>, rpc_client: Arc<RpcClientWithRetry>) -> Self {
        Self {
            storage,
            rpc_client: Some(rpc_client),
            existence_floor: HashMap::new(),
            slot_high_water: 0,
            validation_seen_floor: HashMap::new(),
        }
    }

    /// The RPC handle backing this cache, if one was configured.
    pub fn rpc_client(&self) -> Option<&RpcClientWithRetry> {
        self.rpc_client.as_deref()
    }

    /// Record that this mint provably existed at `slot`. The caller establishes the
    /// proof; only then may a missing account be treated as permanent rather than lag.
    pub fn record_existence_floor(&mut self, mint: &Pubkey, slot: u64) {
        self.existence_floor.insert(mint.to_string(), slot);
    }

    /// Whether a caller has already proved this mint exists on the target chain.
    pub fn has_existence_floor(&self, mint: &Pubkey) -> bool {
        self.existence_floor.contains_key(&mint.to_string())
    }

    /// The slot this mint was proved to exist at, if any.
    pub fn existence_floor(&self, mint: &Pubkey) -> Option<u64> {
        self.existence_floor.get(&mint.to_string()).copied()
    }

    /// Raise the high-water mark to `slot` if it is higher. Gate reads call this
    /// before any bail, so a blocked gate cannot leave it behind.
    pub fn observe_slot(&mut self, slot: u64) {
        self.slot_high_water = self.slot_high_water.max(slot);
    }

    /// The highest slot a gate read has answered at, or 0 before the first.
    pub fn slot_high_water(&self) -> u64 {
        self.slot_high_water
    }

    /// Mint decimals from the DB, or from RPC when no DB row exists.
    pub async fn get_mint_decimals(&self, mint: &Pubkey) -> Result<u8, OperatorError> {
        let mint_str = mint.to_string();

        // Retry a transient DB blip before falling through to the RPC leg.
        // transaction_id=-1: no per-call txn context here; retries log by op name.
        let db_mint = with_storage_backoff("mint decimals read", -1, || {
            self.storage.get_mint(&mint_str)
        })
        .await?;
        if let Some(m) = db_mint {
            return Ok(m.decimals as u8);
        }

        let floor = self.existence_floor(mint);
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError(format!(
                "MintCache needs RPC for unknown mint {mint_str}, but no RPC client is configured",
            ))
        })?;

        self.fetch_mint_from_rpc(mint, rpc, floor).await
    }

    /// Live check of the `PausableConfig.paused` flag. Intended for the
    /// pre-flight pause check in the operator's ReleaseFunds path: only
    /// call this once the reviewed profile says the mint is pausable.
    ///
    /// `min_slot` is the slot the withdrawal's `AllowedMint` read answered at, so a
    /// backend that has not seen an unpause cannot answer.
    pub async fn check_paused(&self, mint: &Pubkey, min_slot: u64) -> Result<bool, OperatorError> {
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError("check_paused requires an RPC client".to_string())
        })?;

        // Same split as the metadata fetch: a proven-absent mint is deterministic,
        // an unreachable or unconvinced node is not.
        let account = read_target_mint_account(rpc, mint, Some(min_slot)).await?;

        let state =
            StateWithExtensions::<Token2022MintState>::unpack(&account.data).map_err(|_| {
                AccountError::InvalidMint {
                    pubkey: *mint,
                    reason: "failed to parse Token-2022 mint".to_string(),
                }
            })?;

        let cfg = state.get_extension::<PausableConfig>().map_err(|_| {
            AccountError::MintProfileMismatch {
                pubkey: *mint,
                reason: "profile carries the Pausable bit but the mint has no PausableConfig \
                         extension"
                    .to_string(),
            }
        })?;

        Ok(bool::from(cfg.paused))
    }

    /// Hook program the mint's `TransferHook` points at, or `None` for a mint
    /// with no hook. Read at or past `min_slot`, as `check_paused` is.
    async fn transfer_hook_program(
        &mut self,
        mint: &Pubkey,
        min_slot: u64,
    ) -> Result<Option<Pubkey>, OperatorError> {
        let mint_str = mint.to_string();

        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError(format!(
                "MintCache needs RPC to resolve the transfer hook for mint {mint_str}",
            ))
        })?;

        let account = read_target_mint_account(rpc, mint, Some(min_slot)).await?;

        let state =
            StateWithExtensions::<Token2022MintState>::unpack(&account.data).map_err(|_| {
                AccountError::InvalidMint {
                    pubkey: *mint,
                    reason: "failed to parse Token-2022 mint".to_string(),
                }
            })?;
        Ok(state
            .get_extension::<TransferHook>()
            .ok()
            .and_then(|hook| Option::<Pubkey>::from(hook.program_id)))
    }

    /// Accounts a transfer of `mint` must carry for Token-2022 to run its
    /// transfer hook: the hook program, its validation account, and whatever the
    /// `ExtraAccountMetaList` resolves to. Empty for a mint with no hook, and just
    /// the hook program when the hook has no validation account.
    ///
    /// Any variant other than `Resolved` means no transfer of this mint can
    /// resolve; the caller parks instead of retrying. Each is read at or past
    /// `min_slot` and the slot this validation account was last seen at.
    ///
    /// Resolved per withdrawal rather than cached, since an
    /// `ExtraAccountMetaList` can derive accounts from the amount and
    /// destination.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_hook_extras(
        &mut self,
        mint: &Pubkey,
        source: &Pubkey,
        destination: &Pubkey,
        authority: &Pubkey,
        amount: u64,
        max_extras: usize,
        min_slot: u64,
    ) -> Result<HookExtras, OperatorError> {
        let Some(hook_program) = self.transfer_hook_program(mint, min_slot).await? else {
            return Ok(HookExtras::Resolved(Vec::new()));
        };

        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError("hook resolution requires an RPC client".to_string())
        })?;
        let commitment = rpc.rpc_client.commitment();
        // Every hook read answers at or past the gate slot and the last slot this
        // validation account was seen at, so the verdicts below are not lag.
        let seen_at = self
            .validation_seen_floor
            .get(&(*mint, hook_program))
            .copied();
        let floor = seen_at.map_or(min_slot, |seen| seen.max(min_slot));

        // Read the validation account first so an absent one is told apart from
        // an unreachable node: absent means a hook run without one, a failed read is retried.
        let validation_pda = get_extra_account_metas_address(mint, &hook_program);
        let response = rpc
            .get_account_with_context_min_slot(&validation_pda, commitment, Some(floor))
            .await
            .map_err(|e| {
                let reason = format!("get_account({validation_pda}) at or past slot {floor}");
                if is_min_context_slot_error(&e) {
                    hook_freshness_miss(format!("{reason} (freshness): {e}"))
                } else {
                    OperatorError::RpcError(format!("{reason}: {e}"))
                }
            })?;
        let validation_slot = response.context.slot;
        let Some(validation_account) = response.value else {
            // A node behind the account's creation also answers null, so absence counts
            // only from a node with a fresh tip. Token-2022 then runs the hook with the
            // base accounts alone, so only the hook program is forwarded.
            return match rpc.tip_is_fresh(validation_slot).await {
                Ok(true) => Ok(HookExtras::Resolved(vec![AccountMeta::new_readonly(
                    hook_program,
                    false,
                )])),
                Ok(false) => Err(hook_freshness_miss(format!(
                    "validation account {validation_pda} absent at slot {validation_slot}, but \
                     that node's tip is not recent (freshness unproven)"
                ))),
                Err(e) => Err(hook_freshness_miss(format!(
                    "validation account {validation_pda} absent at slot {validation_slot}, and \
                     the node's tip time could not be read (freshness unproven): {e}"
                ))),
            };
        };
        let validation_data = validation_account.data;
        // Present is remembered before any verdict, so a refused list also blocks a lagging null.
        let seen = self
            .validation_seen_floor
            .entry((*mint, hook_program))
            .or_default();
        *seen = (*seen).max(validation_slot);

        // The resolver reads every declared entry, so an oversized list is
        // rejected before it runs. Extras are the entries plus the hook program
        // and the validation account.
        let extras_count = match TlvStateBorrowed::unpack(&validation_data).and_then(|tlv_state| {
            ExtraAccountMetaList::unpack_with_tlv_state::<ExecuteInstruction>(&tlv_state)
                .map(|list| list.len() + 2)
        }) {
            Ok(extras_count) => extras_count,
            Err(e) => return Ok(HookExtras::ValidationInvalid(e.to_string())),
        };
        if extras_count > max_extras {
            return Ok(HookExtras::OverCap {
                extras: extras_count,
            });
        }

        // The resolver requires source, mint, destination and authority in the
        // first four slots, which the escrow's layout does not have, so it runs
        // against a scratch instruction and we keep the tail.
        let mut instruction = Instruction::new_with_bytes(
            hook_program,
            &[],
            vec![
                AccountMeta::new_readonly(*source, false),
                AccountMeta::new_readonly(*mint, false),
                AccountMeta::new_readonly(*destination, false),
                AccountMeta::new_readonly(*authority, false),
            ],
        );

        // The resolver re-reads the validation account. Serving it these bytes
        // makes it resolve exactly the list counted above, which is what makes
        // the cap hold: a fresh read could return a longer list.
        let fetch_rpc = Arc::clone(rpc);
        // The resolver hides why a read failed, so lag is recorded here for the label below.
        let behind = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fetch_behind = Arc::clone(&behind);
        if let Err(error) = add_extra_account_metas_for_execute(
            &mut instruction,
            &hook_program,
            source,
            mint,
            destination,
            authority,
            amount,
            move |address| {
                let rpc = Arc::clone(&fetch_rpc);
                let behind = Arc::clone(&fetch_behind);
                let kept = (address == validation_pda).then(|| validation_data.clone());
                async move {
                    if kept.is_some() {
                        return Ok(kept);
                    }
                    let account = rpc
                        .get_account_with_context_min_slot(&address, commitment, Some(floor))
                        .await
                        .inspect_err(|e| {
                            if is_min_context_slot_error(e) {
                                behind.store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                        })?;
                    Ok(account.value.map(|account| account.data))
                }
            },
        )
        .await
        {
            // A failed read comes back as AccountFetchFailed and stays transient.
            // Any other ProgramError is the list itself, which fails every retry.
            let fetch_failed = ProgramError::from(AccountResolutionError::AccountFetchFailed);
            return match error.downcast_ref::<ProgramError>() {
                Some(list_error) if *list_error != fetch_failed => {
                    Ok(HookExtras::ValidationInvalid(list_error.to_string()))
                }
                _ if behind.load(std::sync::atomic::Ordering::Relaxed) => {
                    Err(hook_freshness_miss(format!(
                        "hook resolution for mint {mint} at or past slot {floor} (freshness): {error}"
                    )))
                }
                _ => Err(OperatorError::RpcError(format!(
                    "hook resolution for mint {mint} at or past slot {floor}: {error}"
                ))),
            };
        }

        // Signer bits are dropped: the escrow strips them before the CPI too, and
        // the operator must never hand its own signature to a mint's hook.
        let extras = instruction
            .accounts
            .split_off(4)
            .into_iter()
            .map(|meta| AccountMeta {
                is_signer: false,
                ..meta
            })
            .collect();
        Ok(HookExtras::Resolved(extras))
    }

    /// Live fetch of a Token-2022 account's public balance (base units).
    ///
    /// Intended for the permanent-delegate pre-flight: we can't trust our
    /// indexed balance because a permanent delegate may have moved tokens
    /// out of the escrow ATA without emitting a PrivateChannel program event. Only
    /// call this once the reviewed profile says the mint has a permanent delegate.
    ///
    /// `min_slot` is the slot the withdrawal's `AllowedMint` read answered at, so a
    /// backend that has not seen a deposit cannot answer.
    pub async fn get_ata_balance(&self, ata: &Pubkey, min_slot: u64) -> Result<u64, OperatorError> {
        let (account, _) = self.read_confidential_account(ata, min_slot).await?;
        Ok(match account {
            // No such account is a zero balance. An error would be retried as transient, on
            // a condition that does not heal.
            ConfidentialAccountRead::Absent | ConfidentialAccountRead::NotToken2022 => 0,
            ConfidentialAccountRead::NotConfigured { public_amount, .. } => public_amount,
            ConfidentialAccountRead::Configured(view) => view.public_amount,
        })
    }

    /// Whether the token account is frozen.
    ///
    /// Kept separate from `get_ata_balance` so a delegated mint's balance check
    /// keeps its own round-trip; only a mint that is both freezable and delegated
    /// pays twice. Only call this after `has_freeze_authority` came back true.
    ///
    /// `min_slot` is the slot the withdrawal's `AllowedMint` read answered at, so a
    /// backend that has not seen a thaw cannot answer.
    pub async fn is_ata_frozen(&self, ata: &Pubkey, min_slot: u64) -> Result<bool, OperatorError> {
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError("is_ata_frozen requires an RPC client".to_string())
        })?;

        let response = rpc
            .get_account_with_context_min_slot(ata, rpc.rpc_client.commitment(), Some(min_slot))
            .await
            .map_err(|e| OperatorError::RpcError(format!("get_account({ata}): {e}")))?;

        // An account that does not exist cannot be frozen.
        let Some(account) = response.value else {
            return Ok(false);
        };

        // Covers both token programs: the base layout is identical and an account
        // carrying no extensions unpacks as base-only.
        let state =
            StateWithExtensions::<Token2022AccountState>::unpack(&account.data).map_err(|_| {
                AccountError::AccountDeserializationFailed {
                    pubkey: *ata,
                    reason: "not a token account".to_string(),
                }
            })?;

        Ok(state.base.state == AccountState::Frozen)
    }

    /// Whether the token account refuses an ordinary transfer because its owner
    /// turned off non-confidential credits (`DisableNonConfidentialCredits`).
    ///
    /// A release to such an account fails on-chain after the operator has paid
    /// for it, so the withdrawal pre-flight parks it instead. Best-effort: the
    /// owner can flip the flag after this read, and then the withdraw fee is
    /// the bound. Only call this once the reviewed profile says the mint has
    /// `ConfidentialTransferMint`, the only mint whose accounts can carry it.
    ///
    /// `min_slot` is the slot the withdrawal's `AllowedMint` read answered at, so a
    /// backend that has not seen the credits turned back on cannot answer.
    pub async fn refuses_non_confidential_credits(
        &self,
        ata: &Pubkey,
        min_slot: u64,
    ) -> Result<bool, OperatorError> {
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError(
                "refuses_non_confidential_credits requires an RPC client".to_string(),
            )
        })?;

        let response = rpc
            .get_account_with_context_min_slot(ata, rpc.rpc_client.commitment(), Some(min_slot))
            .await
            .map_err(|e| OperatorError::RpcError(format!("get_account({ata}): {e}")))?;

        // A missing account fails the release for its own reason; this check is
        // only about one that exists but will not take the transfer.
        let Some(account) = response.value else {
            return Ok(false);
        };

        // The address is the user's choice, so anything that is not a Token-2022
        // account parks here rather than halting the pipeline. It could not be
        // credited either.
        if account.owner != TOKEN_2022_PROGRAM_ID {
            return Ok(true);
        }
        let Ok(state) = StateWithExtensions::<Token2022AccountState>::unpack(&account.data) else {
            return Ok(true);
        };

        Ok(state
            .get_extension::<ConfidentialTransferAccount>()
            .is_ok_and(|extension| !bool::from(extension.allow_non_confidential_credits)))
    }

    async fn fetch_mint_from_rpc(
        &self,
        mint: &Pubkey,
        rpc: &RpcClientWithRetry,
        existence_floor: Option<u64>,
    ) -> Result<u8, OperatorError> {
        let account = read_target_mint_account(rpc, mint, existence_floor).await?;

        if ![TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID].contains(&account.owner) {
            return Err(AccountError::InvalidMint {
                pubkey: *mint,
                reason: format!("Invalid mint owner: {}", account.owner),
            }
            .into());
        }

        // Mint layout: [option(coption_authority): 36 bytes, supply: 8 bytes,
        // decimals: 1 byte, ...]. Offset 44 works for both SPL and T22.
        if account.data.len() < DECIMALS_OFFSET + 1 {
            return Err(AccountError::InvalidMint {
                pubkey: *mint,
                reason: format!("Invalid mint account data length: {}", account.data.len()),
            }
            .into());
        }

        Ok(account.data[DECIMALS_OFFSET])
    }

    /// Every channel mint and token account lives under Token-2022.
    pub fn get_private_channel_token_program(&self) -> Pubkey {
        TOKEN_2022_PROGRAM_ID
    }

    /// Operator gate: refuses deposits whose mint was not allowed coming into
    /// the deposit's slot or by a change inside it, per `mint_status_history`.
    pub async fn assert_mint_allowed_at_slot(
        &self,
        mint: &Pubkey,
        deposit_slot: i64,
        transaction_id: i64,
    ) -> Result<(), OperatorError> {
        let mint_str = mint.to_string();
        let status = self
            .storage
            .get_mint_status_at_slot(&mint_str, deposit_slot)
            .await?;
        match status {
            MintStatusAtSlot::Allowed => Ok(()),
            _ => Err(OperatorError::MintNotAllowed {
                transaction_id,
                mint: mint_str,
            }),
        }
    }
}

/// A Token-2022 account's balances and confidential transfer state, decoded from raw bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfidentialAccountView {
    pub public_amount: u64,
    pub frozen: bool,
    pub approved: bool,
    pub elgamal_pubkey: [u8; 32],
    pub pending_lo: Ciphertext,
    pub pending_hi: Ciphertext,
    pub available: Ciphertext,
    pub decryptable_available: AeBytes,
    pub allow_confidential_credits: bool,
    pub allow_non_confidential_credits: bool,
    pub pending_credit_counter: u64,
    pub maximum_pending_credit_counter: u64,
    pub expected_pending_credit_counter: u64,
    pub actual_pending_credit_counter: u64,
}

impl ConfidentialAccountView {
    /// An apply raced a deposit, so the AES copy misses that deposit.
    pub fn aes_known_stale(&self) -> bool {
        self.expected_pending_credit_counter != self.actual_pending_credit_counter
    }

    pub fn has_pending(&self) -> bool {
        self.pending_credit_counter > 0
    }

    /// The pending credit counter is at or past `percent` of its cap.
    pub fn counter_at_percent(&self, percent: u64) -> bool {
        u128::from(self.pending_credit_counter) * 100
            >= u128::from(self.maximum_pending_credit_counter) * u128::from(percent)
    }
}

/// What a raw read found at a token account address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfidentialAccountRead {
    Absent,
    /// Not a Token-2022 account, or one that does not decode.
    NotToken2022,
    /// A Token-2022 account without the confidential extension.
    NotConfigured {
        public_amount: u64,
        frozen: bool,
    },
    Configured(Box<ConfidentialAccountView>),
}

/// Decode a raw account as Token-2022 with its confidential extension.
pub fn decode_confidential_account(account: Option<&Account>) -> ConfidentialAccountRead {
    let Some(account) = account else {
        return ConfidentialAccountRead::Absent;
    };
    if account.owner != TOKEN_2022_PROGRAM_ID {
        return ConfidentialAccountRead::NotToken2022;
    }
    let Ok(state) = StateWithExtensions::<Token2022AccountState>::unpack(&account.data) else {
        return ConfidentialAccountRead::NotToken2022;
    };
    let public_amount = state.base.amount;
    let frozen = state.base.state == AccountState::Frozen;
    let Ok(extension) = state.get_extension::<ConfidentialTransferAccount>() else {
        return ConfidentialAccountRead::NotConfigured {
            public_amount,
            frozen,
        };
    };
    ConfidentialAccountRead::Configured(Box::new(confidential_view(&state.base, extension)))
}

/// The one mapping from a Token-2022 account and its confidential extension to the view
/// the sender and reconciliation read.
pub fn confidential_view(
    base: &Token2022AccountState,
    extension: &ConfidentialTransferAccount,
) -> ConfidentialAccountView {
    ConfidentialAccountView {
        public_amount: base.amount,
        frozen: base.state == AccountState::Frozen,
        approved: bool::from(extension.approved),
        elgamal_pubkey: extension.elgamal_pubkey.0,
        pending_lo: extension.pending_balance_lo.0,
        pending_hi: extension.pending_balance_hi.0,
        available: extension.available_balance.0,
        decryptable_available: extension.decryptable_available_balance.0,
        allow_confidential_credits: bool::from(extension.allow_confidential_credits),
        allow_non_confidential_credits: bool::from(extension.allow_non_confidential_credits),
        pending_credit_counter: u64::from(extension.pending_balance_credit_counter),
        maximum_pending_credit_counter: u64::from(extension.maximum_pending_balance_credit_counter),
        expected_pending_credit_counter: u64::from(
            extension.expected_pending_balance_credit_counter,
        ),
        actual_pending_credit_counter: u64::from(extension.actual_pending_balance_credit_counter),
    }
}

/// Whether a confidential release can credit this destination. Every refusal maps to
/// a Token-2022 error the release would otherwise fail with after paying the fee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DestinationReadiness {
    Ready { elgamal_pubkey: [u8; 32] },
    NotReady(String),
}

pub fn destination_readiness(read: &ConfidentialAccountRead) -> DestinationReadiness {
    let not_ready = |reason: &str| DestinationReadiness::NotReady(reason.to_string());
    match read {
        ConfidentialAccountRead::Absent => not_ready("destination account missing"),
        ConfidentialAccountRead::NotToken2022 => {
            not_ready("destination is not a Token-2022 account")
        }
        ConfidentialAccountRead::NotConfigured { .. } => {
            not_ready("destination not configured for confidential transfers")
        }
        ConfidentialAccountRead::Configured(view) => {
            if view.frozen {
                not_ready("destination frozen")
            } else if !view.approved {
                not_ready("destination not approved")
            } else if !view.allow_confidential_credits {
                not_ready("destination confidential credits disabled")
            } else if view.pending_credit_counter >= view.maximum_pending_credit_counter {
                not_ready("destination pending credit counter full")
            } else {
                DestinationReadiness::Ready {
                    elgamal_pubkey: view.elgamal_pubkey,
                }
            }
        }
    }
}

/// The mint's auditor and confidential fee, which a release's proofs must match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfidentialMintParams {
    pub auditor: Option<[u8; 32]>,
    pub fee: Option<ReleaseFee>,
}

/// Read the auditor and, for a fee mint, the fee in force at `epoch`.
pub fn decode_confidential_mint(data: &[u8], epoch: u64) -> Option<ConfidentialMintParams> {
    let state = StateWithExtensions::<Token2022MintState>::unpack(data).ok()?;
    let mint = state.get_extension::<ConfidentialTransferMint>().ok()?;
    let auditor = mint.auditor_elgamal_pubkey.get().map(|key| key.0);
    let fee = match state.get_extension::<TransferFeeConfig>() {
        Ok(config) => {
            let withheld = state
                .get_extension::<ConfidentialTransferFeeConfig>()
                .ok()?;
            let fee = config.get_epoch_fee(epoch);
            Some(ReleaseFee {
                basis_points: u16::from(fee.transfer_fee_basis_points),
                maximum_fee: u64::from(fee.maximum_fee),
                withdraw_withheld_pubkey: withheld.withdraw_withheld_authority_elgamal_pubkey.0,
            })
        }
        Err(_) => None,
    };
    Some(ConfidentialMintParams { auditor, fee })
}

impl MintCache {
    /// Raw read of a token account's confidential state, bound to `min_slot` at the
    /// client's commitment. Returns the read and the slot it answered at.
    pub fn storage(&self) -> &Arc<Storage> {
        &self.storage
    }

    pub async fn read_confidential_account(
        &self,
        ata: &Pubkey,
        min_slot: u64,
    ) -> Result<(ConfidentialAccountRead, u64), OperatorError> {
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError("read_confidential_account requires an RPC client".to_string())
        })?;
        let response = rpc
            .get_account_with_context_min_slot(ata, rpc.rpc_client.commitment(), Some(min_slot))
            .await
            .map_err(|e| OperatorError::RpcError(format!("get_account({ata}): {e}")))?;
        Ok((
            decode_confidential_account(response.value.as_ref()),
            response.context.slot,
        ))
    }

    /// Whether the mint decodes as confidential, read no older than `min_slot`. The epoch
    /// only picks the fee, which the sender reads for itself.
    pub async fn is_confidential_mint(
        &self,
        mint: &Pubkey,
        min_slot: u64,
    ) -> Result<bool, OperatorError> {
        let rpc = self.rpc_client.as_ref().ok_or_else(|| {
            OperatorError::RpcError("is_confidential_mint requires an RPC client".to_string())
        })?;
        let account = read_target_mint_account(rpc, mint, Some(min_slot)).await?;
        Ok(decode_confidential_mint(&account.data, 0).is_some())
    }
}

/// The mint's auditor and the fee in force at the current epoch, with the slot of the last
/// read. `None` when the mint has no confidential extension, which no configured escrow
/// account can have.
///
/// Both are read at confirmed, where the proofs built from them are simulated: the mint no
/// older than `min_slot`, the epoch no older than the mint. The epoch only picks the fee, so
/// it is read only for a mint that has one.
pub async fn read_confidential_mint_params(
    rpc: &RpcClientWithRetry,
    mint: &Pubkey,
    min_slot: u64,
) -> Result<Option<(ConfidentialMintParams, u64)>, OperatorError> {
    let commitment = CommitmentConfig::confirmed();
    let response = rpc
        .get_account_with_context_min_slot(mint, commitment, Some(min_slot))
        .await
        .map_err(|e| OperatorError::RpcError(format!("get_account({mint}): {e}")))?;
    let mint_slot = response.context.slot;
    let account = response
        .value
        .ok_or(AccountError::TargetMintMissing { pubkey: *mint })?;
    let Some(params) = decode_confidential_mint(&account.data, 0) else {
        return Ok(None);
    };
    if params.fee.is_none() {
        return Ok(Some((params, mint_slot)));
    }
    let epoch_info = rpc
        .with_retry("get_epoch_info", RetryPolicy::Idempotent, || async {
            let epoch_info = rpc
                .rpc_client
                .get_epoch_info_with_commitment(commitment)
                .await?;
            if epoch_info.absolute_slot < mint_slot {
                return Err(below_min_context_slot(epoch_info.absolute_slot, mint_slot));
            }
            Ok(epoch_info)
        })
        .await
        .map_err(|e| OperatorError::RpcError(format!("get_epoch_info: {e}")))?;
    Ok(decode_confidential_mint(&account.data, epoch_info.epoch)
        .map(|params| (params, epoch_info.absolute_slot)))
}

/// Raw Token-2022 accounts with the confidential extensions, shared by the operator tests.
#[cfg(test)]
pub(crate) mod confidential_fixtures {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    use private_channel_confidential::{test_support::SimAccount, Keys};
    use spl_token_2022::extension::{BaseStateWithExtensionsMut, StateWithExtensionsMut};

    /// Every field of an account's confidential state.
    #[derive(Clone)]
    pub struct AccountSpec {
        pub mint: Pubkey,
        pub owner: Pubkey,
        pub public: u64,
        pub frozen: bool,
        pub elgamal_pubkey: [u8; 32],
        pub pending_lo: Ciphertext,
        pub pending_hi: Ciphertext,
        pub available: Ciphertext,
        pub aes: AeBytes,
        pub approved: bool,
        pub allow_confidential_credits: bool,
        pub allow_non_confidential_credits: bool,
        pub pending_credit_counter: u64,
        pub maximum_pending_credit_counter: u64,
        pub expected_pending_credit_counter: u64,
        pub actual_pending_credit_counter: u64,
    }

    impl AccountSpec {
        /// A configured, approved account holding `sim`'s balances, with the AES copy at
        /// `aes_value` and matching counters.
        pub fn healthy(keys: &Keys, sim: &SimAccount, public: u64, aes_value: u64) -> Self {
            Self {
                mint: Pubkey::new_unique(),
                owner: Pubkey::new_unique(),
                public,
                frozen: false,
                elgamal_pubkey: keys.pubkey(),
                pending_lo: sim.pending_lo,
                pending_hi: sim.pending_hi,
                available: sim.available,
                aes: keys.encrypt_aes(aes_value),
                approved: true,
                allow_confidential_credits: true,
                allow_non_confidential_credits: true,
                pending_credit_counter: 0,
                maximum_pending_credit_counter: 65_536,
                expected_pending_credit_counter: 0,
                actual_pending_credit_counter: 0,
            }
        }
    }

    pub fn account_with_confidential(spec: &AccountSpec) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Token2022AccountState>(&[
            ExtensionType::ConfidentialTransferAccount,
        ])
        .unwrap();
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022AccountState>::unpack_uninitialized(&mut data)
                .unwrap();
        let ext = state
            .init_extension::<ConfidentialTransferAccount>(true)
            .unwrap();
        ext.approved = spec.approved.into();
        ext.elgamal_pubkey.0 = spec.elgamal_pubkey;
        ext.pending_balance_lo.0 = spec.pending_lo;
        ext.pending_balance_hi.0 = spec.pending_hi;
        ext.available_balance.0 = spec.available;
        ext.decryptable_available_balance.0 = spec.aes;
        ext.allow_confidential_credits = spec.allow_confidential_credits.into();
        ext.allow_non_confidential_credits = spec.allow_non_confidential_credits.into();
        ext.pending_balance_credit_counter = spec.pending_credit_counter.into();
        ext.maximum_pending_balance_credit_counter = spec.maximum_pending_credit_counter.into();
        ext.expected_pending_balance_credit_counter = spec.expected_pending_credit_counter.into();
        ext.actual_pending_balance_credit_counter = spec.actual_pending_credit_counter.into();
        state.base = Token2022AccountState {
            mint: spec.mint,
            owner: spec.owner,
            amount: spec.public,
            state: if spec.frozen {
                AccountState::Frozen
            } else {
                AccountState::Initialized
            },
            ..Default::default()
        };
        state.pack_base();
        state.init_account_type().unwrap();
        data
    }

    /// A Token-2022 mint with `ConfidentialTransferMint`, and the fee extensions when `fee` is set.
    pub fn confidential_mint(auditor: Option<[u8; 32]>, fee: Option<ReleaseFee>) -> Vec<u8> {
        use spl_token_2022::extension::transfer_fee::TransferFee;
        let mut types = vec![ExtensionType::ConfidentialTransferMint];
        if fee.is_some() {
            types.push(ExtensionType::TransferFeeConfig);
            types.push(ExtensionType::ConfidentialTransferFeeConfig);
        }
        let len = ExtensionType::try_calculate_account_len::<Token2022MintState>(&types).unwrap();
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022MintState>::unpack_uninitialized(&mut data).unwrap();
        let ct = state
            .init_extension::<ConfidentialTransferMint>(true)
            .unwrap();
        if let Some(auditor) = auditor {
            let mut key = ConfidentialTransferAccount::default().elgamal_pubkey;
            key.0 = auditor;
            ct.auditor_elgamal_pubkey = key.into();
        }
        if let Some(fee) = fee {
            let config = state.init_extension::<TransferFeeConfig>(true).unwrap();
            let current = TransferFee {
                epoch: 0.into(),
                maximum_fee: fee.maximum_fee.into(),
                transfer_fee_basis_points: fee.basis_points.into(),
            };
            config.older_transfer_fee = current;
            config.newer_transfer_fee = current;
            state
                .init_extension::<ConfidentialTransferFeeConfig>(true)
                .unwrap()
                .withdraw_withheld_authority_elgamal_pubkey
                .0 = fee.withdraw_withheld_pubkey;
        }
        state.base.decimals = 6;
        state.base.is_initialized = true;
        state.pack_base();
        state.init_account_type().unwrap();
        data
    }

    /// `getAccountInfo`'s JSON for `data` owned by `owner`, answered at `slot`.
    pub fn rpc_account(owner: &Pubkey, data: &[u8], slot: u64) -> serde_json::Value {
        serde_json::json!({
            "context": {"slot": slot},
            "value": {
                "owner": owner.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(data), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    use spl_token_2022::extension::ExtensionType;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::OperatorError;
    use crate::operator::rpc_util::RpcClientWithRetry;
    use crate::operator::RetryConfig;
    use crate::storage::common::amount::TokenAmount;
    use crate::storage::common::models::DbMint;
    use crate::storage::common::models::DbMintStatus;
    use crate::storage::common::storage::mock::MockStorage;
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    use solana_client::nonblocking::rpc_client::RpcClient;
    use solana_client::rpc_request::RpcRequest;
    use solana_commitment_config::CommitmentConfig;
    use solana_sdk::pubkey::Pubkey;
    use spl_tlv_account_resolution::account::ExtraAccountMeta;
    use spl_tlv_account_resolution::seeds::Seed;
    use spl_token_2022::extension::{
        BaseStateWithExtensionsMut, ExtensionType, StateWithExtensionsMut,
    };
    use spl_token_2022::ID as TOKEN_2022_PROGRAM_ID;
    use std::time::Duration;

    /// Every channel mint and token account lives under Token-2022.
    #[test]
    fn private_channel_token_program_is_token_2022() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        assert_eq!(
            MintCache::new(storage).get_private_channel_token_program(),
            TOKEN_2022_PROGRAM_ID
        );
    }

    impl RpcClientWithRetry {
        pub fn new_mocked(mocks: solana_client::rpc_client::Mocks) -> Self {
            Self {
                rpc_client: Arc::new(RpcClient::new_mock_with_mocks(
                    "http://127.0.0.1:8899".to_string(),
                    mocks,
                )),
                retry_config: RetryConfig::default(),
            }
        }
    }

    fn create_mock_mint_account_data(decimals: u8) -> Vec<u8> {
        // Base SPL Mint layout (82 bytes). is_initialized sits at offset 45 —
        // must be 1 so Token-2022 `StateWithExtensions::unpack` accepts the
        // account; otherwise the parser surfaces UninitializedAccount.
        let mut data = vec![0u8; 82];
        data[DECIMALS_OFFSET] = decimals;
        data[45] = 1;
        data
    }

    fn create_test_mint() -> Pubkey {
        Pubkey::new_unique()
    }

    // Helper to create a mocked RPC response for getAccountInfo
    fn create_mock_account_response(mint_owner: &Pubkey, decimals: u8) -> serde_json::Value {
        let mint_data = create_mock_mint_account_data(decimals);

        serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": mint_owner.to_string(),
                "lamports": 1000000,
                "data": [STANDARD.encode(&mint_data), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    #[tokio::test]
    async fn get_mint_decimals_retries_transient_db_error() {
        let mint = create_test_mint();
        let mock = MockStorage::new();
        mock.mints.lock().unwrap().insert(
            mint.to_string(),
            DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(1),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint.to_string(),
                decimals: 6,
                token_program: TOKEN_PROGRAM_ID.to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
        // Two transient blips then success: the read backoff must ride them out.
        mock.set_fail_times("get_mint", 2);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let cache = MintCache::new(storage);

        assert_eq!(cache.get_mint_decimals(&mint).await.unwrap(), 6);
        assert_eq!(mock.calls("get_mint"), 3, "two failures + one success");
    }

    #[tokio::test]
    async fn test_mint_not_found() {
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));

        let cache = MintCache::new(storage);

        let result = cache.get_mint_decimals(&mint).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_rpc_fallback_spl_token() {
        let mint = create_test_mint();
        let account_response = create_mock_account_response(&TOKEN_PROGRAM_ID, 9);

        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, account_response);

        let rpc_client = RpcClientWithRetry::new_mocked(mocks);

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_client));

        // Should fallback to RPC since mint not in storage
        assert_eq!(cache.get_mint_decimals(&mint).await.unwrap(), 9);
    }

    #[tokio::test]
    async fn test_rpc_fallback_token_2022() {
        let mint = create_test_mint();
        let account_response = create_mock_account_response(&TOKEN_2022_PROGRAM_ID, 6);

        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, account_response);

        let rpc_client = RpcClientWithRetry::new_mocked(mocks);

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_client));

        // Should fallback to RPC and accept a Token-2022 owner
        assert_eq!(cache.get_mint_decimals(&mint).await.unwrap(), 6);
    }

    fn create_mock_token_account_data(amount: u64, frozen: bool) -> Vec<u8> {
        let mut data = vec![0u8; 165];
        data[64..72].copy_from_slice(&amount.to_le_bytes());
        data[108] = if frozen { 2 } else { 1 };
        data
    }

    fn token_account_response(amount: u64, frozen: bool) -> serde_json::Value {
        serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": TOKEN_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(create_mock_token_account_data(amount, frozen)), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    #[tokio::test]
    async fn get_ata_balance_errors_without_rpc() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::new(storage);

        let err = cache
            .get_ata_balance(&create_test_mint(), 1)
            .await
            .expect_err("get_ata_balance should require RPC");
        assert!(
            matches!(err, crate::error::OperatorError::RpcError(_)),
            "expected RpcError, got {err:?}",
        );
    }

    #[tokio::test]
    async fn get_ata_balance_reads_the_account_amount() {
        let amount = 123_456_789;
        let cache = cache_answering(confidential_fixtures::rpc_account(
            &TOKEN_2022_PROGRAM_ID,
            &create_mock_token_account_data(amount, false),
            1,
        ));

        let balance = cache
            .get_ata_balance(&Pubkey::new_unique(), 1)
            .await
            .unwrap();
        assert_eq!(balance, amount);
    }

    #[tokio::test]
    async fn get_ata_balance_treats_a_missing_account_as_zero() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_reporting_absent_account()));

        let balance = cache
            .get_ata_balance(&Pubkey::new_unique(), 1)
            .await
            .expect("a missing ATA is a zero balance, not a transient failure");
        assert_eq!(balance, 0);
    }

    #[tokio::test]
    async fn is_ata_frozen_errors_without_rpc() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::new(storage);

        let err = cache
            .is_ata_frozen(&create_test_mint(), 1)
            .await
            .expect_err("is_ata_frozen should require RPC");
        assert!(
            matches!(err, crate::error::OperatorError::RpcError(_)),
            "expected RpcError, got {err:?}",
        );
    }

    #[tokio::test]
    async fn is_ata_frozen_reads_the_account_state_byte() {
        for frozen in [false, true] {
            let mut mocks = std::collections::HashMap::new();
            mocks.insert(
                RpcRequest::GetAccountInfo,
                token_account_response(500, frozen),
            );
            let rpc_client = RpcClientWithRetry::new_mocked(mocks);

            let storage = Arc::new(Storage::Mock(MockStorage::new()));
            let cache = MintCache::with_rpc(storage, Arc::new(rpc_client));

            assert_eq!(
                cache.is_ata_frozen(&Pubkey::new_unique(), 1).await.unwrap(),
                frozen
            );
        }
    }

    #[tokio::test]
    async fn is_ata_frozen_treats_a_missing_account_as_unfrozen() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_reporting_absent_account()));

        let frozen = cache
            .is_ata_frozen(&Pubkey::new_unique(), 1)
            .await
            .expect("a missing ATA is not a transient failure");
        assert!(!frozen, "an account that does not exist cannot be frozen");
    }

    /// A Token-2022 account carrying `ConfidentialTransferAccount`, as the
    /// `getAccountInfo` response for the destination ATA.
    fn confidential_account_response(allow_non_confidential_credits: bool) -> serde_json::Value {
        let len = ExtensionType::try_calculate_account_len::<Token2022AccountState>(&[
            ExtensionType::ConfidentialTransferAccount,
        ])
        .expect("a fixed-length extension has a calculable account length");
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022AccountState>::unpack_uninitialized(&mut data)
                .expect("a zeroed buffer holds an uninitialized account");
        state
            .init_extension::<ConfidentialTransferAccount>(true)
            .expect("the extension fits the calculated length")
            .allow_non_confidential_credits = allow_non_confidential_credits.into();
        state.base = Token2022AccountState {
            mint: Pubkey::new_unique(),
            owner: Pubkey::new_unique(),
            state: AccountState::Initialized,
            ..Default::default()
        };
        state.pack_base();
        state
            .init_account_type()
            .expect("the account type matches the extension");

        serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(data), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    fn cache_answering(response: serde_json::Value) -> MintCache {
        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, response);
        MintCache::with_rpc(
            Arc::new(Storage::Mock(MockStorage::new())),
            Arc::new(RpcClientWithRetry::new_mocked(mocks)),
        )
    }

    /// `DisableNonConfidentialCredits` is what makes a release to this account
    /// fail on-chain, so the flag alone decides.
    #[tokio::test]
    async fn refuses_non_confidential_credits_reads_the_extension_flag() {
        for allow_non_confidential_credits in [true, false] {
            let cache = cache_answering(confidential_account_response(
                allow_non_confidential_credits,
            ));

            assert_eq!(
                cache
                    .refuses_non_confidential_credits(&Pubkey::new_unique(), 1)
                    .await
                    .unwrap(),
                !allow_non_confidential_credits
            );
        }
    }

    #[tokio::test]
    async fn refuses_non_confidential_credits_accepts_an_account_without_the_extension() {
        let cache = cache_answering(serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(create_mock_token_account_data(0, false)), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }));

        assert!(!cache
            .refuses_non_confidential_credits(&Pubkey::new_unique(), 1)
            .await
            .unwrap());
    }

    /// A missing ATA fails the release for its own reason, which this check does
    /// not claim to catch.
    #[tokio::test]
    async fn refuses_non_confidential_credits_ignores_a_missing_account() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_reporting_absent_account()));

        assert!(!cache
            .refuses_non_confidential_credits(&Pubkey::new_unique(), 1)
            .await
            .expect("a missing ATA is not a transient failure"));
    }

    /// The address is user-chosen, so an account Token-2022 does not own parks
    /// instead of surfacing as an error that would halt the pipeline.
    #[tokio::test]
    async fn refuses_non_confidential_credits_refuses_a_foreign_account() {
        let cache = cache_answering(token_account_response(0, false));

        assert!(cache
            .refuses_non_confidential_credits(&Pubkey::new_unique(), 1)
            .await
            .unwrap());
    }

    /// The gate that decides whether a withdrawal pays for the ATA read at all.
    #[tokio::test]
    async fn resolve_hook_extras_is_empty_without_a_hook() {
        let response = serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(create_mock_mint_account_data(6)), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        });
        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, response);

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache =
            MintCache::with_rpc(storage, Arc::new(RpcClientWithRetry::new_mocked(mocks)));

        let mint = create_test_mint();
        let source = Pubkey::new_unique();
        let destination = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let resolved = cache
            .resolve_hook_extras(&mint, &source, &destination, &authority, 1_000, 15, 1)
            .await
            .unwrap();
        assert!(
            matches!(&resolved, HookExtras::Resolved(extras) if extras.is_empty()),
            "no hook means no accounts to append, got {resolved:?}"
        );
    }

    /// A Token-2022 mint whose `TransferHook` points at `hook_program`.
    fn hook_mint_data(hook_program: &Pubkey) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Token2022MintState>(&[
            ExtensionType::TransferHook,
        ])
        .unwrap();
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022MintState>::unpack_uninitialized(&mut data).unwrap();
        let hook = state.init_extension::<TransferHook>(true).unwrap();
        hook.program_id = Some(*hook_program).try_into().unwrap();
        state.base.is_initialized = true;
        state.pack_base();
        state.init_account_type().unwrap();
        data
    }

    /// A Token-2022 mint carrying `PausableConfig` with `paused` as given.
    fn pausable_mint_data(paused: bool) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Token2022MintState>(&[
            ExtensionType::Pausable,
        ])
        .unwrap();
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022MintState>::unpack_uninitialized(&mut data).unwrap();
        state.init_extension::<PausableConfig>(true).unwrap().paused = paused.into();
        state.base.is_initialized = true;
        state.pack_base();
        state.init_account_type().unwrap();
        data
    }

    /// Validation account bytes declaring `entries` for `Execute`.
    fn validation_data(entries: &[ExtraAccountMeta]) -> Vec<u8> {
        let mut data = vec![0u8; ExtraAccountMetaList::size_of(entries.len()).unwrap()];
        ExtraAccountMetaList::init::<ExecuteInstruction>(&mut data, entries).unwrap();
        data
    }

    /// Serves `address` to `getAccountInfo`, absent when `data` is `None`, and
    /// expects exactly `reads` requests for it.
    async fn mock_account(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        data: Option<&[u8]>,
        reads: usize,
    ) -> mockito::Mock {
        let value = data.map(|bytes| {
            serde_json::json!({
                "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(bytes), "base64"],
                "executable": false,
                "rentEpoch": 0
            })
        });
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "result": {"context": {"slot": 1}, "value": value},
            "id": 1,
        });
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(address.to_string()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(body.to_string())
            .expect(reads)
            .create_async()
            .await
    }

    /// Serves `address` to `getAccountInfo` only for a read bound to
    /// `min_context_slot`, and expects exactly one such read.
    async fn mock_account_at_slot(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        data: &[u8],
        min_context_slot: u64,
    ) -> mockito::Mock {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "result": {
                "context": {"slot": min_context_slot},
                "value": {
                    "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                    "lamports": 1_000_000u64,
                    "data": [STANDARD.encode(data), "base64"],
                    "executable": false,
                    "rentEpoch": 0
                }
            },
            "id": 1,
        });
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(address.to_string()),
                mockito::Matcher::Regex(format!(r#""minContextSlot"\s*:\s*{min_context_slot}\b"#)),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(body.to_string())
            .expect(1)
            .create_async()
            .await
    }

    /// Serves `address` as absent at `slot`, whatever floor was asked, recording each
    /// request's `minContextSlot`.
    async fn mock_absent_at(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        slot: u64,
    ) -> Arc<std::sync::Mutex<Vec<serde_json::Value>>> {
        let floors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = floors.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(address.to_string()))
            .with_status(200)
            .with_body_from_request(move |req| {
                let body: serde_json::Value = serde_json::from_slice(req.body().unwrap()).unwrap();
                seen.lock()
                    .unwrap()
                    .push(body["params"][1]["minContextSlot"].clone());
                serde_json::json!({"jsonrpc": "2.0", "id": 1,
                    "result": {"context": {"slot": slot}, "value": null}})
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
        floors
    }

    /// Answers `getBlockTime` with a block `age_secs` old.
    async fn mock_block_age(server: &mut mockito::ServerGuard, age_secs: i64) {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getBlockTime""#.into(),
            ))
            .with_status(200)
            .with_body_from_request(move |_| {
                serde_json::json!({"jsonrpc": "2.0", "id": 1,
                    "result": chrono::Utc::now().timestamp() - age_secs})
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
    }

    /// A confidential mint with a fee, the only kind that needs the epoch.
    fn fee_mint() -> Vec<u8> {
        let fee = ReleaseFee {
            basis_points: 50,
            maximum_fee: 1_000,
            withdraw_withheld_pubkey: [1; 32],
        };
        confidential_fixtures::confidential_mint(None, Some(fee))
    }

    /// The epoch only picks the fee, so a node that cannot give a recent one does not hold a
    /// mint that has none.
    #[tokio::test]
    async fn a_mint_with_no_fee_does_not_need_the_epoch() {
        use confidential_fixtures::{confidential_mint, rpc_account};
        let mint_slot = 20;
        let account = rpc_account(
            &spl_token_2022::ID,
            &confidential_mint(None, None),
            mint_slot,
        );
        let mut server = mockito::Server::new_async().await;
        for (method, result) in [
            ("getAccountInfo", account),
            (
                "getEpochInfo",
                serde_json::json!({
                    "absoluteSlot": mint_slot - 1, "blockHeight": 20, "epoch": 3,
                    "slotIndex": 20, "slotsInEpoch": 432000, "transactionCount": 0}),
            ),
        ] {
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::PartialJson(
                    serde_json::json!({"method": method}),
                ))
                .with_body(
                    serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string(),
                )
                .create_async()
                .await;
        }
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );

        let params = read_confidential_mint_params(&rpc, &Pubkey::new_unique(), 10).await;

        let no_fee = ConfidentialMintParams {
            auditor: None,
            fee: None,
        };
        assert_eq!(params.unwrap(), Some((no_fee, mint_slot)));
    }

    /// One failed `getEpochInfo` is retried like every other read of the release path.
    #[tokio::test]
    async fn confidential_mint_params_retry_a_failed_epoch_read() {
        use confidential_fixtures::rpc_account;
        let mut server = mockito::Server::new_async().await;
        let account = rpc_account(&spl_token_2022::ID, &fee_mint(), 20);
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getAccountInfo"}),
            ))
            .with_body(
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": account}).to_string(),
            )
            .create_async()
            .await;
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = calls.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getEpochInfo"}),
            ))
            .with_body_from_request(move |_| {
                let body = if seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    serde_json::json!({"jsonrpc": "2.0", "id": 1,
                        "error": {"code": -32005, "message": "Node is behind"}})
                } else {
                    serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
                        "absoluteSlot": 20, "blockHeight": 20, "epoch": 3,
                        "slotIndex": 20, "slotsInEpoch": 432000, "transactionCount": 0}})
                };
                body.to_string().into_bytes()
            })
            .create_async()
            .await;
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 3,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let params = read_confidential_mint_params(&rpc, &Pubkey::new_unique(), 10).await;
        assert!(params.is_ok(), "{params:?}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// The epoch picks the fee in force, so an epoch from a node behind the mint read is
    /// refused and read again.
    #[tokio::test]
    async fn an_epoch_older_than_the_mint_is_read_again() {
        use confidential_fixtures::rpc_account;
        let mint_slot = 20;
        let account = rpc_account(&spl_token_2022::ID, &fee_mint(), mint_slot);
        let mut server = mockito::Server::new_async().await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getAccountInfo"}),
            ))
            .with_body(
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": account}).to_string(),
            )
            .create_async()
            .await;
        let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let seen = calls.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getEpochInfo"}),
            ))
            .with_body_from_request(move |_| {
                // One slot behind the mint on the first read, level with it on the second.
                let earlier_calls = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
                    "absoluteSlot": mint_slot - 1 + earlier_calls, "blockHeight": 20, "epoch": 3,
                    "slotIndex": 20, "slotsInEpoch": 432000, "transactionCount": 0}})
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 3,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );

        let params = read_confidential_mint_params(&rpc, &Pubkey::new_unique(), 10).await;

        assert!(params.is_ok(), "{params:?}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// The proofs are simulated at confirmed, so the mint and the epoch they are built from
    /// are read there too, whatever commitment the client uses.
    #[tokio::test]
    async fn the_mint_and_the_epoch_are_read_at_confirmed() {
        use confidential_fixtures::rpc_account;
        let account = rpc_account(&spl_token_2022::ID, &fee_mint(), 20);
        let commitments = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = commitments.clone();
        let mut server = mockito::Server::new_async().await;
        server
            .mock("POST", "/")
            .with_body_from_request(move |request| {
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap()).unwrap();
                let (config, result) = if body["method"] == "getEpochInfo" {
                    let epoch_info = serde_json::json!({
                        "absoluteSlot": 20, "blockHeight": 20, "epoch": 3,
                        "slotIndex": 20, "slotsInEpoch": 432000, "transactionCount": 0});
                    (&body["params"][0], epoch_info)
                } else {
                    (&body["params"][1], account.clone())
                };
                seen.lock().unwrap().push(config["commitment"].clone());
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": result})
                    .to_string()
                    .into_bytes()
            })
            .create_async()
            .await;
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig::default(),
            CommitmentConfig::finalized(),
        );

        let params = read_confidential_mint_params(&rpc, &Pubkey::new_unique(), 10).await;

        assert!(params.is_ok(), "{params:?}");
        assert_eq!(*commitments.lock().unwrap(), ["confirmed", "confirmed"]);
    }

    fn fast_cache(url: String) -> MintCache {
        let rpc = RpcClientWithRetry::with_retry_config(
            url,
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        MintCache::with_rpc(Arc::new(Storage::Mock(MockStorage::new())), Arc::new(rpc))
    }

    async fn resolve_at(
        cache: &mut MintCache,
        mint: &Pubkey,
        gate_slot: u64,
    ) -> Result<HookExtras, OperatorError> {
        cache
            .resolve_hook_extras(
                mint,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                1_000,
                15,
                gate_slot,
            )
            .await
    }

    /// The validation read carries the gate slot, so a lagging node refuses or is refused.
    #[tokio::test]
    async fn validation_read_sends_the_floor() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let mut server = mockito::Server::new_async().await;
        let _mint =
            mock_account_at_slot(&mut server, &mint, &hook_mint_data(&hook_program), 50).await;
        let floors = mock_absent_at(&mut server, &validation_pda, 50).await;
        mock_block_age(&mut server, 1).await;

        let _ = resolve_at(&mut fast_cache(server.url()), &mint, 50).await;

        assert_eq!(*floors.lock().unwrap(), vec![serde_json::json!(50)]);
    }

    /// A null from a node below the floor is lag, never a missing account.
    #[tokio::test]
    async fn null_validation_below_the_floor_is_an_rpc_error() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let mut server = mockito::Server::new_async().await;
        let _mint =
            mock_account_at_slot(&mut server, &mint, &hook_mint_data(&hook_program), 50).await;
        mock_absent_at(&mut server, &validation_pda, 40).await;
        mock_block_age(&mut server, 1).await;

        let err = resolve_at(&mut fast_cache(server.url()), &mint, 50)
            .await
            .unwrap_err();

        assert!(
            matches!(&err, OperatorError::RpcError(m) if m.contains("freshness")),
            "{err:?}"
        );
    }

    /// A null at the floor from a node whose tip is old proves nothing about today.
    #[tokio::test]
    async fn null_validation_at_a_stale_tip_is_an_rpc_error() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let mut server = mockito::Server::new_async().await;
        let _mint =
            mock_account_at_slot(&mut server, &mint, &hook_mint_data(&hook_program), 50).await;
        mock_absent_at(&mut server, &validation_pda, 60).await;
        mock_block_age(&mut server, 600).await;

        let err = resolve_at(&mut fast_cache(server.url()), &mint, 50)
            .await
            .unwrap_err();

        assert!(
            matches!(&err, OperatorError::RpcError(m) if m.contains("freshness")),
            "{err:?}"
        );
    }

    /// A validation account seen before and absent now at or past that slot, from a live
    /// node, was closed, so the hook runs without one.
    #[tokio::test]
    async fn null_after_a_sighting_at_a_fresh_tip_resolves_to_the_hook_program_alone() {
        let (mut server, mint, validation_pda, accounts) = hook_server(&[], Some(60)).await;
        let mut cache = fast_cache(server.url());
        let first = resolve_with(&mut cache, &mint, &accounts, 50)
            .await
            .unwrap();
        // With no declared entries the list resolves to the hook program, then the
        // validation account.
        let HookExtras::Resolved(first_extras) = first else {
            panic!("a present list resolves, got {first:?}");
        };

        mock_absent_at(&mut server, &validation_pda, 60).await;
        mock_block_age(&mut server, 1).await;
        let resolved = resolve_with(&mut cache, &mint, &accounts, 50)
            .await
            .unwrap();

        let HookExtras::Resolved(extras) = resolved else {
            panic!("a closed list resolves to the hook program, got {resolved:?}");
        };
        assert_eq!(extras, first_extras[..1]);
    }

    /// A null at or past the floor from a live node is a hook with no validation account,
    /// which Token-2022 runs with the base accounts alone, so only the hook program is
    /// forwarded.
    #[tokio::test]
    async fn null_validation_at_a_fresh_tip_resolves_to_the_hook_program_alone() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let gate_slot = 50;
        let mut server = mockito::Server::new_async().await;
        let _mint = mock_account_at_slot(
            &mut server,
            &mint,
            &hook_mint_data(&hook_program),
            gate_slot,
        )
        .await;
        mock_absent_at(&mut server, &validation_pda, gate_slot).await;
        mock_block_age(&mut server, 1).await;

        let resolved = resolve_at(&mut fast_cache(server.url()), &mint, gate_slot)
            .await
            .unwrap();

        let HookExtras::Resolved(extras) = resolved else {
            panic!("a base-only hook resolves, got {resolved:?}");
        };
        assert_eq!(extras, vec![AccountMeta::new_readonly(hook_program, false)]);
    }

    /// A plain outage on the validation or an extra-account read is not labelled as lag.
    #[tokio::test]
    async fn hook_read_outage_is_not_labelled_freshness() {
        let extra = Pubkey::new_unique();
        let entries = vec![ExtraAccountMeta::new_with_pubkey(&extra, false, false).unwrap()];
        for failing_extra in [false, true] {
            let mint = create_test_mint();
            let hook_program = Pubkey::new_unique();
            let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
            let mut server = mockito::Server::new_async().await;
            mock_account_recording(
                &mut server,
                &mint,
                Some(hook_mint_data(&hook_program)),
                None,
            )
            .await;
            let failing = if failing_extra {
                mock_account_recording(
                    &mut server,
                    &validation_pda,
                    Some(validation_data(&entries)),
                    None,
                )
                .await;
                extra
            } else {
                validation_pda
            };
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::Regex(failing.to_string()))
                .with_status(503)
                .create_async()
                .await;

            let err = resolve_at(&mut fast_cache(server.url()), &mint, 50)
                .await
                .unwrap_err();

            assert!(
                matches!(&err, OperatorError::RpcError(m) if !m.contains("freshness")),
                "extra={failing_extra}: {err:?}"
            );
        }
    }

    /// Serves `address`, absent when `data` is `None`, at `slot` or else at the floor the
    /// request asked for. Records each request's `minContextSlot`.
    async fn mock_account_recording(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        data: Option<Vec<u8>>,
        slot: Option<u64>,
    ) -> Arc<std::sync::Mutex<Vec<serde_json::Value>>> {
        let floors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = floors.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(address.to_string()))
            .with_status(200)
            .with_body_from_request(move |req| {
                let body: serde_json::Value = serde_json::from_slice(req.body().unwrap()).unwrap();
                let floor = body["params"][1]["minContextSlot"].clone();
                seen.lock().unwrap().push(floor.clone());
                let at = slot.unwrap_or_else(|| floor.as_u64().unwrap_or(1));
                let value = data.as_ref().map(|bytes| {
                    serde_json::json!({
                        "owner": TOKEN_2022_PROGRAM_ID.to_string(),
                        "lamports": 1_000_000u64,
                        "data": [STANDARD.encode(bytes), "base64"],
                        "executable": false,
                        "rentEpoch": 0
                    })
                });
                serde_json::json!({"jsonrpc": "2.0", "id": 1,
                    "result": {"context": {"slot": at}, "value": value}})
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
        floors
    }

    /// A hook mint with an `entries` list and the transfer's own accounts, every read
    /// answered at its floor except the validation account, answered at `validation_slot`.
    async fn hook_server(
        entries: &[ExtraAccountMeta],
        validation_slot: Option<u64>,
    ) -> (mockito::ServerGuard, Pubkey, Pubkey, [Pubkey; 3]) {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let accounts = [
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        ];
        let mut server = mockito::Server::new_async().await;
        mock_account_recording(
            &mut server,
            &mint,
            Some(hook_mint_data(&hook_program)),
            None,
        )
        .await;
        mock_account_recording(
            &mut server,
            &validation_pda,
            Some(validation_data(entries)),
            validation_slot,
        )
        .await;
        for address in &accounts {
            mock_account_recording(&mut server, address, None, None).await;
        }
        (server, mint, validation_pda, accounts)
    }

    async fn resolve_with(
        cache: &mut MintCache,
        mint: &Pubkey,
        [source, destination, authority]: &[Pubkey; 3],
        gate_slot: u64,
    ) -> Result<HookExtras, OperatorError> {
        cache
            .resolve_hook_extras(mint, source, destination, authority, 1_000, 15, gate_slot)
            .await
    }

    /// Once a validation account has been seen at a slot, no later resolve of that mint and
    /// hook reads below it, whatever gate slot it brings.
    #[tokio::test]
    async fn successful_resolve_records_a_seen_floor_and_raises_the_next_read() {
        let (mut server, mint, validation_pda, accounts) = hook_server(&[], Some(70)).await;
        let mut cache = fast_cache(server.url());

        let first = resolve_with(&mut cache, &mint, &accounts, 1).await.unwrap();
        assert!(matches!(first, HookExtras::Resolved(_)), "{first:?}");

        // Later the node lags: it answers the validation read as absent, at whatever floor.
        let floors = mock_absent_at(&mut server, &validation_pda, 70).await;
        mock_block_age(&mut server, 1).await;
        let _ = resolve_with(&mut cache, &mint, &accounts, 1).await;

        assert_eq!(*floors.lock().unwrap(), vec![serde_json::json!(70)]);
    }

    /// A present validation account is remembered even when its list is refused, so a later
    /// resolve cannot take a lagging null as missing.
    #[tokio::test]
    async fn refused_validation_list_still_records_a_seen_floor() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let mut server = mockito::Server::new_async().await;
        mock_account_recording(
            &mut server,
            &mint,
            Some(hook_mint_data(&hook_program)),
            None,
        )
        .await;
        mock_account_recording(&mut server, &validation_pda, Some(vec![7; 64]), Some(70)).await;
        let mut cache = fast_cache(server.url());

        let first = resolve_at(&mut cache, &mint, 1).await.unwrap();
        assert!(
            matches!(first, HookExtras::ValidationInvalid(_)),
            "{first:?}"
        );

        let floors = mock_absent_at(&mut server, &validation_pda, 70).await;
        mock_block_age(&mut server, 1).await;
        let _ = resolve_at(&mut cache, &mint, 1).await;

        assert_eq!(*floors.lock().unwrap(), vec![serde_json::json!(70)]);
    }

    /// The accounts the list resolves to are read at the same floor as the list itself.
    #[tokio::test]
    async fn extras_reads_send_the_floor() {
        let extra = Pubkey::new_unique();
        let entries = vec![ExtraAccountMeta::new_with_pubkey(&extra, false, false).unwrap()];
        let (mut server, mint, _validation_pda, accounts) = hook_server(&entries, None).await;
        let floors = mock_account_recording(&mut server, &extra, None, None).await;

        let resolved = resolve_with(&mut fast_cache(server.url()), &mint, &accounts, 50).await;

        assert!(
            matches!(resolved, Ok(HookExtras::Resolved(_))),
            "{resolved:?}"
        );
        let floors = floors.lock().unwrap();
        assert!(
            !floors.is_empty() && floors.iter().all(|f| *f == 50),
            "{floors:?}"
        );
    }

    /// Every account is read once, the mint twice (hook lookup, then the
    /// resolver), so a list at the cap costs a fixed number of reads.
    #[tokio::test]
    async fn resolve_hook_extras_at_cap_reads_validation_once() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let source = Pubkey::new_unique();
        let destination = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        let extra_accounts: Vec<Pubkey> = (0..12).map(|_| Pubkey::new_unique()).collect();
        let mut entries: Vec<ExtraAccountMeta> = extra_accounts
            .iter()
            .map(|address| ExtraAccountMeta::new_with_pubkey(address, false, false).unwrap())
            .collect();
        entries.push(ExtraAccountMeta::new_with_pubkey(&validation_pda, false, false).unwrap());

        let mut server = mockito::Server::new_async().await;
        let mint_reads =
            mock_account(&mut server, &mint, Some(&hook_mint_data(&hook_program)), 2).await;
        let validation_reads = mock_account(
            &mut server,
            &validation_pda,
            Some(&validation_data(&entries)),
            1,
        )
        .await;
        let mut single_reads = Vec::new();
        for address in [source, destination, authority]
            .iter()
            .chain(&extra_accounts)
        {
            single_reads.push(mock_account(&mut server, address, None, 1).await);
        }

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let resolved = cache
            .resolve_hook_extras(&mint, &source, &destination, &authority, 1_000, 15, 1)
            .await
            .unwrap();

        // Declared entries plus the hook program and the validation account,
        // exactly the cap.
        let HookExtras::Resolved(extras) = resolved else {
            panic!("a list at the cap resolves, got {resolved:?}");
        };
        assert_eq!(extras.len(), entries.len() + 2);
        validation_reads.assert_async().await;
        mint_reads.assert_async().await;
        for reads in single_reads {
            reads.assert_async().await;
        }
    }

    /// Only the mint and the validation account are mocked, so any read of a
    /// declared entry fails the call: the cap must bail before resolving.
    #[tokio::test]
    async fn resolve_hook_extras_rejects_an_oversized_list_before_resolving() {
        let max_extras = 15;
        let declared = 14;
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);

        let entries: Vec<ExtraAccountMeta> = (0..declared)
            .map(|_| {
                ExtraAccountMeta::new_with_pubkey(&Pubkey::new_unique(), false, false).unwrap()
            })
            .collect();

        let mut server = mockito::Server::new_async().await;
        let mint_reads =
            mock_account(&mut server, &mint, Some(&hook_mint_data(&hook_program)), 1).await;
        let validation_reads = mock_account(
            &mut server,
            &validation_pda,
            Some(&validation_data(&entries)),
            1,
        )
        .await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let resolved = cache
            .resolve_hook_extras(
                &mint,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                1_000,
                max_extras,
                1,
            )
            .await
            .unwrap();

        // Declared entries plus the hook program and the validation account.
        let total = declared + 2;
        assert!(
            matches!(resolved, HookExtras::OverCap { extras } if extras == total),
            "expected OverCap with {total} extras, got {resolved:?}"
        );
        mint_reads.assert_async().await;
        validation_reads.assert_async().await;
    }

    /// Bytes that are not a list are the mint's problem, not the node's, so
    /// they must park the row rather than read as transient.
    #[tokio::test]
    async fn resolve_hook_extras_rejects_an_unparseable_validation_account() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);

        let mut server = mockito::Server::new_async().await;
        mock_account(&mut server, &mint, Some(&hook_mint_data(&hook_program)), 1).await;
        mock_account(&mut server, &validation_pda, Some(&[7; 64]), 1).await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let resolved = cache
            .resolve_hook_extras(
                &mint,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                1_000,
                15,
                1,
            )
            .await
            .unwrap();

        assert!(
            matches!(resolved, HookExtras::ValidationInvalid(_)),
            "expected ValidationInvalid, got {resolved:?}"
        );
    }

    /// A list that parses but cannot resolve fails the same way on every retry,
    /// so it must park the row rather than restart the processor.
    #[tokio::test]
    async fn resolve_hook_extras_rejects_a_list_that_cannot_resolve() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let source = Pubkey::new_unique();
        let destination = Pubkey::new_unique();
        let authority = Pubkey::new_unique();

        // Execute data is 16 bytes, so a seed at offset 16 never resolves.
        let entries = [ExtraAccountMeta::new_with_seeds(
            &[Seed::InstructionData {
                index: 16,
                length: 8,
            }],
            false,
            false,
        )
        .unwrap()];

        let mut server = mockito::Server::new_async().await;
        mock_account(&mut server, &mint, Some(&hook_mint_data(&hook_program)), 2).await;
        mock_account(
            &mut server,
            &validation_pda,
            Some(&validation_data(&entries)),
            1,
        )
        .await;
        for address in [source, destination, authority] {
            mock_account(&mut server, &address, None, 1).await;
        }

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let resolved = cache
            .resolve_hook_extras(&mint, &source, &destination, &authority, 1_000, 15, 1)
            .await
            .unwrap();

        assert!(
            matches!(resolved, HookExtras::ValidationInvalid(_)),
            "expected ValidationInvalid, got {resolved:?}"
        );
    }

    /// A read the node fails is not the list's fault, so it must stay transient
    /// rather than park the row.
    #[tokio::test]
    async fn resolve_hook_extras_keeps_a_failed_read_transient() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let entries =
            [ExtraAccountMeta::new_with_pubkey(&Pubkey::new_unique(), false, false).unwrap()];

        // The source is not mocked, so the resolver's first read fails.
        let mut server = mockito::Server::new_async().await;
        mock_account(&mut server, &mint, Some(&hook_mint_data(&hook_program)), 1).await;
        mock_account(
            &mut server,
            &validation_pda,
            Some(&validation_data(&entries)),
            1,
        )
        .await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let err = cache
            .resolve_hook_extras(
                &mint,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                1_000,
                15,
                1,
            )
            .await
            .unwrap_err();

        assert!(
            matches!(err, OperatorError::RpcError(_)),
            "a failed read must stay transient, got {err:?}"
        );
    }

    /// The hook-program lookup reads the mint, so it has to carry the slot it is
    /// given. The validation account is absent, which stops resolution after that
    /// one read.
    #[tokio::test]
    async fn resolve_hook_extras_sends_the_slot_on_the_hook_lookup() {
        let mint = create_test_mint();
        let hook_program = Pubkey::new_unique();
        let validation_pda = get_extra_account_metas_address(&mint, &hook_program);
        let gate_slot = 42;

        let mut server = mockito::Server::new_async().await;
        let bound_read = mock_account_at_slot(
            &mut server,
            &mint,
            &hook_mint_data(&hook_program),
            gate_slot,
        )
        .await;
        mock_absent_at(&mut server, &validation_pda, gate_slot).await;
        mock_block_age(&mut server, 1).await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let resolved = cache
            .resolve_hook_extras(
                &mint,
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                &Pubkey::new_unique(),
                1_000,
                15,
                gate_slot,
            )
            .await;

        assert!(
            matches!(&resolved, Ok(HookExtras::Resolved(extras)) if *extras == [AccountMeta::new_readonly(hook_program, false)]),
            "expected the hook program alone, got {resolved:?}"
        );
        bound_read.assert_async().await;
    }

    #[tokio::test]
    async fn check_paused_errors_without_rpc() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::new(storage);

        let err = cache
            .check_paused(&create_test_mint(), 1)
            .await
            .expect_err("check_paused should require RPC");
        assert!(
            matches!(err, crate::error::OperatorError::RpcError(_)),
            "expected RpcError, got {err:?}",
        );
    }

    fn seed_status(mock: &MockStorage, mint: &Pubkey, status: &str, slot: i64) {
        mock.mint_status_history.lock().unwrap().push(DbMintStatus {
            withdrawals_blocked: false,
            mint_address: mint.to_string(),
            status: status.to_string(),
            effective_slot: slot,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
            signature: format!("test-seed-{mint}-{slot}"),
            created_at: chrono::Utc::now(),
        });
    }

    #[tokio::test]
    async fn assert_mint_allowed_at_slot_passes_when_allowed_before_deposit() {
        let mint = create_test_mint();
        let mock = MockStorage::new();
        seed_status(&mock, &mint, "allowed", 10);
        let storage = Arc::new(Storage::Mock(mock));

        let cache = MintCache::new(storage);

        cache
            .assert_mint_allowed_at_slot(&mint, 50, 1)
            .await
            .expect("status allowed at slot 10 must apply at deposit slot 50");
    }

    #[tokio::test]
    async fn assert_mint_allowed_at_slot_rejects_deposit_before_allow() {
        let mint = create_test_mint();
        let mock = MockStorage::new();
        seed_status(&mock, &mint, "allowed", 50);
        let storage = Arc::new(Storage::Mock(mock));

        let cache = MintCache::new(storage);

        let err = cache
            .assert_mint_allowed_at_slot(&mint, 10, 7)
            .await
            .expect_err("deposit before allow must be rejected");
        match err {
            OperatorError::MintNotAllowed {
                transaction_id,
                mint: m,
            } => {
                assert_eq!(transaction_id, 7);
                assert_eq!(m, mint.to_string());
            }
            other => panic!("expected MintNotAllowed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn assert_mint_allowed_at_slot_rejects_during_blocked_window() {
        let mint = create_test_mint();
        let mock = MockStorage::new();
        seed_status(&mock, &mint, "allowed", 10);
        seed_status(&mock, &mint, "blocked", 20);
        let storage = Arc::new(Storage::Mock(mock));

        let cache = MintCache::new(storage);

        let err = cache
            .assert_mint_allowed_at_slot(&mint, 25, 9)
            .await
            .expect_err("deposit during blocked window must be rejected");
        assert!(
            matches!(err, OperatorError::MintNotAllowed { .. }),
            "expected MintNotAllowed, got {err:?}",
        );
    }

    #[tokio::test]
    async fn assert_mint_allowed_at_slot_rejects_when_no_history() {
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));

        let cache = MintCache::new(storage);

        let err = cache
            .assert_mint_allowed_at_slot(&mint, 100, 42)
            .await
            .expect_err("mint with no history must be rejected");

        match err {
            OperatorError::MintNotAllowed {
                transaction_id,
                mint: m,
            } => {
                assert_eq!(transaction_id, 42);
                assert_eq!(m, mint.to_string());
            }
            other => panic!("expected MintNotAllowed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_rpc_fallback_invalid_owner() {
        let mint = create_test_mint();
        let invalid_owner = Pubkey::new_unique();
        let account_response = create_mock_account_response(&invalid_owner, 6);

        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, account_response);

        let rpc_client = RpcClientWithRetry::new_mocked(mocks);

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_client));

        // Should error on invalid owner
        let result = cache.get_mint_decimals(&mint).await;
        assert!(result.is_err());
    }
    /// An RPC that answers successfully but reports the account as absent.
    fn rpc_reporting_absent_account() -> RpcClientWithRetry {
        let mut mocks = std::collections::HashMap::new();
        mocks.insert(
            RpcRequest::GetAccountInfo,
            // At a slot past every floor these tests use, so the absence is current.
            serde_json::json!({"context": {"slot": 1_000}, "value": null}),
        );
        RpcClientWithRetry::new_mocked(mocks)
    }

    /// An RPC endpoint that fails at the transport layer on every attempt.
    async fn rpc_failing_transport(server: &mut mockito::ServerGuard) -> RpcClientWithRetry {
        server
            .mock("POST", "/")
            .with_status(500)
            .expect_at_least(1)
            .create_async()
            .await;
        RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 2,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        )
    }

    #[tokio::test]
    async fn mint_decimals_rpc_fallback_absent_account_stays_transient() {
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_reporting_absent_account()));

        let err = cache.get_mint_decimals(&mint).await.unwrap_err();

        assert!(
            matches!(err, OperatorError::RpcError(_)),
            "an unknown mint has no proof of existence, so absence stays retryable, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn mint_decimals_rpc_fallback_transport_error_is_rpc_error() {
        let mut server = mockito::Server::new_async().await;
        let rpc = rpc_failing_transport(&mut server).await;
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let err = cache.get_mint_decimals(&mint).await.unwrap_err();

        assert!(
            matches!(err, OperatorError::RpcError(_)),
            "a reachability failure must stay transient, got: {err:?}"
        );
    }

    /// The allow slot proves the mint existed, so a node that has passed it and still
    /// reports nothing is reporting a closed account, not lag.
    #[tokio::test]
    async fn check_paused_absent_past_the_allow_slot_is_target_mint_missing() {
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc_reporting_absent_account()));

        let err = cache.check_paused(&mint, 42).await.unwrap_err();

        assert!(
            matches!(
                err,
                OperatorError::Account(AccountError::TargetMintMissing { pubkey }) if pubkey == mint
            ),
            "absent mint must be deterministic, got: {err:?}"
        );
    }

    /// The proof is only real if the node is actually asked to honour it, so this
    /// matches on the wire format: a request without `minContextSlot` gets no reply.
    #[tokio::test]
    async fn target_mint_read_sends_the_existence_floor_to_the_node() {
        let mint = create_test_mint();
        let mut server = mockito::Server::new_async().await;
        let mut body = serde_json::json!({
            "jsonrpc": "2.0",
            "result": create_mock_account_response(&TOKEN_PROGRAM_ID, 9),
            "id": 1,
        });
        body["result"]["context"]["slot"] = 42.into();
        let endpoint = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex("\"minContextSlot\":42".to_string()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(body.to_string())
            .expect(1)
            .create_async()
            .await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut cache = MintCache::with_rpc(storage, Arc::new(rpc));
        cache.record_existence_floor(&mint, 42);

        cache
            .get_mint_decimals(&mint)
            .await
            .expect("the node answers when the floor is honoured");

        endpoint.assert_async().await;
    }
    #[tokio::test]
    async fn check_paused_transport_error_is_rpc_error() {
        let mut server = mockito::Server::new_async().await;
        let rpc = rpc_failing_transport(&mut server).await;
        let mint = create_test_mint();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let err = cache.check_paused(&mint, 1).await.unwrap_err();

        assert!(
            matches!(err, OperatorError::RpcError(_)),
            "a reachability failure must stay transient, got: {err:?}"
        );
    }

    /// The pause read has to carry the slot it is given, or a backend from before an
    /// unpause could answer it.
    #[tokio::test]
    async fn check_paused_sends_the_slot_it_is_given() {
        let mint = create_test_mint();
        let gate_slot = 42;

        let mut server = mockito::Server::new_async().await;
        let bound_read =
            mock_account_at_slot(&mut server, &mint, &pausable_mint_data(false), gate_slot).await;

        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(2),
            },
            CommitmentConfig::confirmed(),
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let cache = MintCache::with_rpc(storage, Arc::new(rpc));

        let paused = cache
            .check_paused(&mint, gate_slot)
            .await
            .expect("the node answers a read bound to the slot");

        assert!(!paused);
        bound_read.assert_async().await;
    }

    // ====================================================================
    // Confidential account decode and destination readiness
    // ====================================================================

    use super::confidential_fixtures::{account_with_confidential, confidential_mint, AccountSpec};
    use private_channel_confidential::test_support::{self as cts, SimAccount};

    fn t22(data: Vec<u8>) -> Account {
        Account {
            lamports: 1,
            data,
            owner: TOKEN_2022_PROGRAM_ID,
            executable: false,
            rent_epoch: 0,
        }
    }

    fn healthy() -> AccountSpec {
        let keys = cts::keys();
        AccountSpec::healthy(&keys, &SimAccount::new(&keys), 0, 0)
    }

    #[test]
    fn decode_reads_every_confidential_field() {
        let keys = cts::keys();
        let mut sim = SimAccount::new(&keys);
        sim.credit(&keys, 70_000, 0);
        let mut spec = AccountSpec::healthy(&keys, &sim, 123, 0);
        spec.pending_credit_counter = 3;
        spec.expected_pending_credit_counter = 2;
        spec.actual_pending_credit_counter = 1;
        let ConfidentialAccountRead::Configured(view) =
            decode_confidential_account(Some(&t22(account_with_confidential(&spec))))
        else {
            panic!("configured account must decode");
        };
        assert_eq!(view.public_amount, 123);
        assert_eq!(view.elgamal_pubkey, keys.pubkey());
        assert_eq!(
            keys.decrypt_pending(&view.pending_lo, &view.pending_hi),
            Ok(70_000)
        );
        assert!(keys.opens_to(&view.available, 0));
        assert_eq!(keys.decrypt_aes(&view.decryptable_available), Some(0));
        assert!(view.has_pending());
        assert!(view.aes_known_stale());
        assert_eq!(view.maximum_pending_credit_counter, 65_536);
    }

    #[test]
    fn decode_tells_absent_foreign_and_unconfigured_apart() {
        assert_eq!(
            decode_confidential_account(None),
            ConfidentialAccountRead::Absent
        );
        let mut foreign = t22(account_with_confidential(&healthy()));
        foreign.owner = TOKEN_PROGRAM_ID;
        assert_eq!(
            decode_confidential_account(Some(&foreign)),
            ConfidentialAccountRead::NotToken2022
        );
        assert_eq!(
            decode_confidential_account(Some(&t22(vec![1, 2, 3]))),
            ConfidentialAccountRead::NotToken2022
        );
        let plain = t22(create_mock_token_account_data(9, true));
        assert_eq!(
            decode_confidential_account(Some(&plain)),
            ConfidentialAccountRead::NotConfigured {
                public_amount: 9,
                frozen: true
            }
        );
    }

    #[test]
    fn counter_threshold_is_a_share_of_the_cap() {
        let mut spec = healthy();
        spec.maximum_pending_credit_counter = 100;
        spec.pending_credit_counter = 49;
        let view = |spec: &AccountSpec| match decode_confidential_account(Some(&t22(
            account_with_confidential(spec),
        ))) {
            ConfidentialAccountRead::Configured(view) => view,
            other => panic!("{other:?}"),
        };
        assert!(!view(&spec).counter_at_percent(50));
        spec.pending_credit_counter = 50;
        assert!(view(&spec).counter_at_percent(50));
    }

    #[test]
    fn destination_readiness_names_each_refusal() {
        let ready = healthy();
        assert_eq!(
            destination_readiness(&decode_confidential_account(Some(&t22(
                account_with_confidential(&ready)
            )))),
            DestinationReadiness::Ready {
                elgamal_pubkey: ready.elgamal_pubkey
            }
        );
        type Mutate = fn(&mut AccountSpec);
        let cases: Vec<(Mutate, &str)> = vec![
            ((|s: &mut AccountSpec| s.frozen = true), "frozen"),
            ((|s: &mut AccountSpec| s.approved = false), "not approved"),
            (
                (|s: &mut AccountSpec| s.allow_confidential_credits = false),
                "credits disabled",
            ),
            (
                (|s: &mut AccountSpec| s.pending_credit_counter = s.maximum_pending_credit_counter),
                "counter full",
            ),
        ];
        for (mutate, expected) in cases {
            let mut spec = healthy();
            mutate(&mut spec);
            let read = decode_confidential_account(Some(&t22(account_with_confidential(&spec))));
            match destination_readiness(&read) {
                DestinationReadiness::NotReady(reason) => {
                    assert!(reason.contains(expected), "{reason} should name {expected}")
                }
                other => panic!("{expected}: {other:?}"),
            }
        }
        for read in [
            ConfidentialAccountRead::Absent,
            ConfidentialAccountRead::NotToken2022,
            ConfidentialAccountRead::NotConfigured {
                public_amount: 0,
                frozen: false,
            },
        ] {
            assert!(matches!(
                destination_readiness(&read),
                DestinationReadiness::NotReady(_)
            ));
        }
    }

    #[test]
    fn confidential_mint_params_read_auditor_and_fee() {
        let auditor = cts::other_keys().pubkey();
        let fee = ReleaseFee {
            basis_points: 50,
            maximum_fee: 1_000,
            withdraw_withheld_pubkey: cts::keys().pubkey(),
        };
        assert_eq!(
            decode_confidential_mint(&confidential_mint(Some(auditor), Some(fee)), 7),
            Some(ConfidentialMintParams {
                auditor: Some(auditor),
                fee: Some(fee)
            })
        );
        assert_eq!(
            decode_confidential_mint(&confidential_mint(None, None), 7),
            Some(ConfidentialMintParams {
                auditor: None,
                fee: None
            })
        );
        assert_eq!(
            decode_confidential_mint(&create_mock_mint_account_data(6), 0),
            None
        );
    }
}
