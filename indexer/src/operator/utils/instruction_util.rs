use crate::error::ProgramError;
use crate::operator::{
    is_mint_already_initialized_error, is_mint_not_initialized_error, ConfirmationResult,
    SignerUtil, DEFAULT_CU_MINT, DEFAULT_CU_RELEASE_FUNDS, MINT_IDEMPOTENCY_MEMO_PREFIX,
};
use crate::storage::common::models::DbTransaction;
use private_channel_confidential::{MoveToPublicProofs, ReleaseProofs};
use private_channel_escrow_program_client::instructions::{
    ApplyPendingBalanceBuilder, ConfidentialReleaseFundsBuilder, MoveToConfidentialBuilder,
    MoveToPublicBuilder, ReleaseFundsBuilder, RotateBitmapBuilder,
};
use private_channel_escrow_program_client::PRIVATE_CHANNEL_ESCROW_PROGRAM_ID;
use private_channel_withdraw_program_client::{
    instructions::SetWithdrawConfigBuilder, PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
    WITHDRAW_CONFIG_SEED,
};
use solana_keychain::Signer;
use solana_sdk::hash::hashv;
use solana_sdk::instruction::{AccountMeta, Instruction};
use solana_sdk::pubkey::Pubkey;
use spl_token_2022::instruction::mint_to;
use std::fmt::Display;

pub const REMINT_IDEMPOTENCY_MEMO_PREFIX: &str = "private_channel:remint:";

/// Inner-instruction sentinel used when a source event is a top-level instruction.
/// Matches the DB natural key's `COALESCE(inner_index, -1)` so the id derived from a
/// rebuilt row equals the one derived when the mint was first sent.
const NO_INNER_INDEX: i32 = -1;

/// Length in bytes of the SHA256 digest a current-scheme source-event-id encodes.
pub const SOURCE_EVENT_ID_DIGEST_LEN: usize = 32;

/// Durable, chain-reproducible identity for a single source economic event.
///
/// Derived as `base58(SHA256(signature || instruction_index || inner_index))` from the
/// event's on-chain coordinates. Because it depends only on chain-visible identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SourceEventId(String);

impl SourceEventId {
    pub fn new(signature: &str, instruction_index: i32, inner_index: Option<i32>) -> Self {
        let digest = hashv(&[
            signature.as_bytes(),
            &instruction_index.to_le_bytes(),
            &inner_index.unwrap_or(NO_INNER_INDEX).to_le_bytes(),
        ]);
        SourceEventId(bs58::encode(digest.as_ref()).into_string())
    }

    /// Derive the id from a persisted transaction row's on-chain coordinates.
    pub fn from_row(transaction: &DbTransaction) -> Self {
        Self::new(
            &transaction.signature,
            transaction.instruction_index,
            transaction.inner_index,
        )
    }

    /// Wrap a memo value already present on-chain, accepting it only if it parses as a
    /// current-scheme id (base58 of a 32-byte digest). `None` flags a legacy/foreign
    /// scheme the reconcile cannot match, so callers can fail closed.
    pub fn from_encoded(value: &str) -> Option<Self> {
        match bs58::decode(value).into_vec() {
            Ok(bytes) if bytes.len() == SOURCE_EVENT_ID_DIGEST_LEN => {
                Some(SourceEventId(value.to_string()))
            }
            _ => None,
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for SourceEventId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/*
Mint initialization is going to be done outside of the operator. There's a command that will add to the allowed mints on Solana mainnet
and will also initialize that mint on PrivateChannel. This simplifies our operator's code and reduces the checks it needs to do if we'd want to
validate mint existence on PrivateChannel.
*/

/// Single encoding for both idempotency memos so the mint and remint variants
/// cannot drift apart from what the consumed-set parser expects.
fn idempotency_memo(prefix: &str, id: &SourceEventId) -> String {
    format!("{prefix}{id}")
}

pub fn mint_idempotency_memo(source_event_id: &SourceEventId) -> String {
    idempotency_memo(MINT_IDEMPOTENCY_MEMO_PREFIX, source_event_id)
}

pub fn remint_idempotency_memo(source_event_id: &SourceEventId) -> String {
    idempotency_memo(REMINT_IDEMPOTENCY_MEMO_PREFIX, source_event_id)
}

/// Info needed to remint PrivateChannel tokens back to user on permanent withdrawal failure.
/// Captured in the processor where locals are available, since ReleaseFundsBuilder
/// has private fields (codama-generated).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WithdrawalRemintInfo {
    pub transaction_id: i64,
    /// Durable id of the source withdrawal, used to build the remint memo so a
    /// reminted-then-resynced withdrawal is recognized from chain and not paid twice.
    pub source_event_id: SourceEventId,
    pub trace_id: String,
    pub mint: Pubkey,
    pub user: Pubkey,
    pub user_ata: Pubkey,
    pub token_program: Pubkey,
    pub amount: u64,
}

/// Retry policy for transaction submission
/// Controls whether failed transaction sends should be retried
#[derive(Clone, Debug, Copy)]
pub enum RetryPolicy {
    /// No retry - for non-idempotent operations where duplicate sends would cause issues
    None,
    /// Retry with exponential backoff - safe for idempotent operations
    Idempotent,
}

pub type ExtraErrorCheckFn = Box<
    dyn Fn(&solana_sdk::transaction::TransactionError) -> Option<ConfirmationResult>
        + Send
        + Sync
        + 'static,
>;

// Extra error check policy for transaction submission
pub enum ExtraErrorCheckPolicy {
    /// No extra error checks
    None,
    /// Extra error checks
    Extra(Vec<ExtraErrorCheckFn>),
}

/// Which builder a transaction came from, so consumers dispatch on the kind rather than on absent ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionKind {
    ReleaseFunds,
    InitializeMint,
    Mint,
    RotateBitmap,
}

/// Wrapper enum for different transaction builder types
/// Allows processor to send multiple builder types through a single channel to sender
#[derive(Clone, Debug)]
pub enum TransactionBuilder {
    /// Release funds transaction (PrivateChannel to Solana) - consumes a nonce bit
    ReleaseFunds(Box<ReleaseFundsBuilderWithNonce>),
    /// Initialize mint transaction (Solana → PrivateChannel) - simple initialize_mint instruction
    InitializeMint(Box<InitializeMintBuilder>),
    /// Mint transaction (Solana → PrivateChannel) - simple SPL mint, no proof needed
    Mint(Box<MintToBuilderWithTxnId>),
    /// Rotate the withdrawal bitmap - clears the bits and opens the next generation
    RotateBitmap(Box<RotateBitmapBuilder>),
    /// Confidential release - consumes a nonce bit; the sender adds the proofs
    ConfidentialReleaseFunds(Box<ConfidentialReleaseRequest>),
}

impl TransactionBuilder {
    /// The one place a builder variant is turned into the kind carried downstream.
    pub fn kind(&self) -> TransactionKind {
        match self {
            // Same nonce, journal and remint path as a public release.
            Self::ReleaseFunds(_) | Self::ConfidentialReleaseFunds(_) => {
                TransactionKind::ReleaseFunds
            }
            Self::InitializeMint(_) => TransactionKind::InitializeMint,
            Self::Mint(_) => TransactionKind::Mint,
            Self::RotateBitmap(_) => TransactionKind::RotateBitmap,
        }
    }

    pub fn instructions(&self) -> Result<Vec<Instruction>, crate::error::ProgramError> {
        match self {
            Self::ReleaseFunds(builder_with_nonce) => {
                Ok(vec![builder_with_nonce.builder.instruction()])
            }
            Self::InitializeMint(builder) => builder.instructions(),
            Self::Mint(builder_with_txn_id) => builder_with_txn_id.builder.instructions(),
            Self::RotateBitmap(builder) => Ok(vec![builder.instruction()]),
            Self::ConfidentialReleaseFunds(_) => Err(crate::error::ProgramError::InvalidBuilder {
                reason: "a confidential release is built by the sender with its proofs".into(),
            }),
        }
    }

    pub fn compute_unit_price(&self) -> Option<u64> {
        match self {
            Self::ReleaseFunds(_) | Self::RotateBitmap(_) | Self::ConfidentialReleaseFunds(_) => {
                Some(1)
            }
            Self::InitializeMint(_) | Self::Mint(_) => None,
        }
    }

    /// The compute-unit limit the v1 message carries for this transaction type.
    pub fn compute_budget(&self) -> u32 {
        match self {
            Self::ReleaseFunds(_) => DEFAULT_CU_RELEASE_FUNDS,
            Self::ConfidentialReleaseFunds(_) => {
                crate::operator::confidential_constants::CU_CONFIDENTIAL_RELEASE
            }
            Self::InitializeMint(_) | Self::Mint(_) | Self::RotateBitmap(_) => DEFAULT_CU_MINT,
        }
    }

    pub fn signers(&self) -> Vec<&'static Signer> {
        match self {
            Self::ReleaseFunds(_) | Self::RotateBitmap(_) | Self::ConfidentialReleaseFunds(_) => {
                Self::release_signers()
            }
            Self::InitializeMint(_) | Self::Mint(_) => vec![SignerUtil::admin_signer()],
        }
    }

    /// Signers of the Solana-side transactions. The sender bills the first, so the
    /// fee payer monitor reads it from here too.
    pub fn release_signers() -> Vec<&'static Signer> {
        vec![SignerUtil::admin_signer(), SignerUtil::operator_signer()]
    }

    /// Get the database transaction ID for storage/logging operations
    /// Returns the DB id for all transaction types with a DB record
    pub fn transaction_id(&self) -> Option<i64> {
        match self {
            Self::ReleaseFunds(builder) => Some(builder.transaction_id),
            Self::ConfidentialReleaseFunds(request) => Some(request.transaction_id),
            Self::Mint(builder) => Some(builder.txn_id),
            Self::InitializeMint(_) | Self::RotateBitmap(_) => None,
        }
    }

    pub fn trace_id(&self) -> Option<String> {
        match self {
            Self::ReleaseFunds(b) => Some(b.trace_id.clone()),
            Self::ConfidentialReleaseFunds(r) => Some(r.trace_id.clone()),
            Self::Mint(b) => Some(b.trace_id.clone()),
            Self::InitializeMint(_) | Self::RotateBitmap(_) => None,
        }
    }

    /// The fetch-time ownership token, present only for a deposit `Mint`. A
    /// release carries its own token on the builder and arms it as a lease at
    /// submission, so it is not reported here.
    pub fn fetched_updated_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        match self {
            Self::Mint(b) => Some(b.fetched_updated_at),
            Self::ReleaseFunds(_)
            | Self::InitializeMint(_)
            | Self::RotateBitmap(_)
            | Self::ConfidentialReleaseFunds(_) => None,
        }
    }

    pub fn withdrawal_nonce(&self) -> Option<u64> {
        match self {
            Self::ReleaseFunds(builder) => Some(builder.nonce),
            Self::ConfidentialReleaseFunds(request) => Some(request.nonce),
            Self::InitializeMint(_) | Self::Mint(_) | Self::RotateBitmap(_) => None,
        }
    }

    /// Get retry policy for this transaction type
    ///
    /// # Retry Policies by Transaction Type
    /// - **InitializeMint**: Idempotent retry - Safe to retry if mint already initialized.
    /// - **Mint**: No sender-level retry - a resend happens only after its journaled
    ///   signatures are proven dead, which prevents duplicate issuance.
    /// - **ReleaseFunds**: Idempotent retry - Uses transaction nonce to prevent duplicates.
    ///   Safe to retry on transient network failures.
    /// - **RotateBitmap**: Idempotent retry - carries expected_generation, so a replay
    ///   after the first rotation lands is rejected on-chain (UnexpectedGeneration)
    ///   rather than skipping a whole generation of nonces.
    pub fn retry_policy(&self) -> RetryPolicy {
        match self {
            Self::Mint(_) => RetryPolicy::None,
            Self::ReleaseFunds(_)
            | Self::InitializeMint(_)
            | Self::RotateBitmap(_)
            | Self::ConfidentialReleaseFunds(_) => RetryPolicy::Idempotent,
        }
    }

    pub fn extra_error_checks_policy(&self) -> ExtraErrorCheckPolicy {
        match self {
            Self::Mint(_) => mint_extra_error_checks_policy(),
            Self::InitializeMint(_) => {
                ExtraErrorCheckPolicy::Extra(vec![Box::new(is_mint_already_initialized_error)])
            }
            Self::ReleaseFunds(_) | Self::RotateBitmap(_) | Self::ConfidentialReleaseFunds(_) => {
                ExtraErrorCheckPolicy::None
            }
        }
    }
}

// One source for the Mint error-check policy so every caller stays in sync.
// Rebuilt on demand because the policy holds boxed closures and is not Clone.
pub(crate) fn mint_extra_error_checks_policy() -> ExtraErrorCheckPolicy {
    ExtraErrorCheckPolicy::Extra(vec![Box::new(is_mint_not_initialized_error)])
}

#[derive(Clone, Debug)]
pub struct ReleaseFundsBuilderWithNonce {
    pub builder: ReleaseFundsBuilder,
    pub nonce: u64,
    pub transaction_id: i64,
    pub trace_id: String,
    pub remint_info: Option<WithdrawalRemintInfo>,
    /// The row's `updated_at` at fetch time. The sender CASes on it when it
    /// persists the write-ahead signature, proving the release still owns the
    /// same `Processing` incarnation it was handed.
    pub fetched_updated_at: chrono::DateTime<chrono::Utc>,
}

/// A confidential withdrawal as the processor hands it to the sender. The proofs depend on
/// the escrow's available balance at send time, so the sender reads, proves and builds.
#[derive(Clone, Debug)]
pub struct ConfidentialReleaseRequest {
    /// Accounts, user, nonce and withdrawer set; the transfer fields are filled per attempt.
    pub builder: ConfidentialReleaseFundsBuilder,
    pub nonce: u64,
    pub transaction_id: i64,
    pub trace_id: String,
    pub remint_info: Option<WithdrawalRemintInfo>,
    pub fetched_updated_at: chrono::DateTime<chrono::Utc>,
    pub mint: Pubkey,
    pub instance_ata: Pubkey,
    pub amount: u64,
    /// The user's token account the release credits. Its key and the mint's auditor and
    /// fee are read again for every proof build, since any of them can change.
    pub destination: Pubkey,
    /// Newest slot the pre-flight read the escrow or destination account at. The sender
    /// reads nothing older, so it cannot judge the release by state already replaced.
    pub preflight_slot: u64,
    /// Transfer-hook accounts, resolved for an amount of `u64::MAX`.
    pub hook_extras: Vec<AccountMeta>,
    /// Set while the row waits for a verifiable balance, so its backoff keeps doubling.
    pub wait_started_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl ConfidentialReleaseRequest {
    /// The escrow instruction for `proofs`, followed by the proofs inline.
    pub fn instructions(&self, proofs: &ReleaseProofs) -> Vec<Instruction> {
        let mut builder = self.builder.clone();
        builder
            .expected_available_balance(proofs.expected_available_balance)
            .new_source_decryptable_available_balance(proofs.new_decryptable_available_balance)
            .auditor_ciphertext_lo(proofs.auditor_ciphertext_lo)
            .auditor_ciphertext_hi(proofs.auditor_ciphertext_hi)
            .equality_proof_instruction_offset(proofs.equality_offset)
            .ciphertext_validity_proof_instruction_offset(proofs.ciphertext_validity_offset)
            .range_proof_instruction_offset(proofs.range_offset)
            .fee_sigma_proof_instruction_offset(proofs.fee_sigma_offset)
            .fee_ciphertext_validity_proof_instruction_offset(
                proofs.fee_ciphertext_validity_offset,
            );
        // Inline proofs pass no context accounts, so the hook extras follow the fixed ones.
        builder.add_remaining_accounts(&self.hook_extras);
        let mut instructions = vec![builder.instruction()];
        instructions.extend(proofs.instructions.iter().cloned());
        instructions
    }
}

/// The accounts every operator-side confidential instruction on one escrow account shares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EscrowConfidentialAccounts {
    pub payer: Pubkey,
    pub operator: Pubkey,
    pub instance: Pubkey,
    pub operator_pda: Pubkey,
    pub mint: Pubkey,
    pub instance_ata: Pubkey,
    pub event_authority: Pubkey,
}

/// `ApplyPendingBalance`. The counter and the AES value must come from the same read.
pub fn apply_pending_balance_instruction(
    accounts: &EscrowConfidentialAccounts,
    expected_credit_counter: u64,
    new_decryptable_available_balance: [u8; 36],
) -> Instruction {
    ApplyPendingBalanceBuilder::new()
        .payer(accounts.payer)
        .operator(accounts.operator)
        .instance(accounts.instance)
        .operator_pda(accounts.operator_pda)
        .mint(accounts.mint)
        .instance_ata(accounts.instance_ata)
        .token_program(spl_token_2022::ID)
        .event_authority(accounts.event_authority)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .expected_credit_counter(expected_credit_counter)
        .new_decryptable_available_balance(new_decryptable_available_balance)
        .instruction()
}

/// `MoveToPublic` with its proofs inline.
pub fn move_to_public_instructions(
    accounts: &EscrowConfidentialAccounts,
    amount: u64,
    proofs: &MoveToPublicProofs,
) -> Vec<Instruction> {
    let escrow = MoveToPublicBuilder::new()
        .payer(accounts.payer)
        .operator(accounts.operator)
        .instance(accounts.instance)
        .operator_pda(accounts.operator_pda)
        .mint(accounts.mint)
        .instance_ata(accounts.instance_ata)
        .token_program(spl_token_2022::ID)
        .event_authority(accounts.event_authority)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .amount(amount)
        .new_decryptable_available_balance(proofs.new_decryptable_available_balance)
        .equality_proof_instruction_offset(proofs.equality_offset)
        .range_proof_instruction_offset(proofs.range_offset)
        .instruction();
    let mut instructions = vec![escrow];
    instructions.extend(proofs.instructions.iter().cloned());
    instructions
}

/// `MoveToConfidential`: public balance into pending, applied later like a deposit.
pub fn move_to_confidential_instruction(
    accounts: &EscrowConfidentialAccounts,
    amount: u64,
) -> Instruction {
    MoveToConfidentialBuilder::new()
        .payer(accounts.payer)
        .operator(accounts.operator)
        .instance(accounts.instance)
        .operator_pda(accounts.operator_pda)
        .mint(accounts.mint)
        .instance_ata(accounts.instance_ata)
        .token_program(spl_token_2022::ID)
        .event_authority(accounts.event_authority)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .amount(amount)
        .instruction()
}

/// The mint's withdraw config a deposit writes to the channel before minting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WithdrawConfigSetup {
    pub fee: u64,
    /// Slot of the AllowMint `fee` and `min_withdraw_amount` came from. The
    /// program ignores a write older than the stored one, so a deposit that
    /// lands late cannot restore older values.
    pub allow_mint_slot: u64,
    pub treasury: Pubkey,
    pub min_withdraw_amount: u64,
    /// The Solana mint has ConfidentialMintBurn; the channel refuses its public
    /// withdrawals.
    pub confidential_only: bool,
}

/// Builder for channel Token-2022 mint instructions (deposit flow)
/// Creates ATA idempotently, then mints tokens
#[derive(Clone, Debug, Default)]
pub struct MintToBuilder {
    mint: Option<Pubkey>,
    recipient: Option<Pubkey>,
    recipient_ata: Option<Pubkey>,
    payer: Option<Pubkey>,
    mint_authority: Option<Pubkey>,
    token_program: Option<Pubkey>,
    amount: Option<u64>,
    idempotency_memo: Option<String>,
    /// Set on deposits only. A remint follows a withdrawal, which already
    /// needed the config, so it leaves the fee alone.
    withdraw_config_setup: Option<WithdrawConfigSetup>,
}

impl MintToBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mint(&mut self, mint: Pubkey) -> &mut Self {
        self.mint = Some(mint);
        self
    }

    pub fn recipient(&mut self, recipient: Pubkey) -> &mut Self {
        self.recipient = Some(recipient);
        self
    }

    pub fn recipient_ata(&mut self, recipient_ata: Pubkey) -> &mut Self {
        self.recipient_ata = Some(recipient_ata);
        self
    }

    pub fn payer(&mut self, payer: Pubkey) -> &mut Self {
        self.payer = Some(payer);
        self
    }

    pub fn mint_authority(&mut self, mint_authority: Pubkey) -> &mut Self {
        self.mint_authority = Some(mint_authority);
        self
    }

    pub fn token_program(&mut self, token_program: Pubkey) -> &mut Self {
        self.token_program = Some(token_program);
        self
    }

    pub fn amount(&mut self, amount: u64) -> &mut Self {
        self.amount = Some(amount);
        self
    }

    pub fn idempotency_memo(&mut self, memo: String) -> &mut Self {
        self.idempotency_memo = Some(memo);
        self
    }

    pub fn withdraw_config_setup(
        &mut self,
        withdraw_config_setup: WithdrawConfigSetup,
    ) -> &mut Self {
        self.withdraw_config_setup = Some(withdraw_config_setup);
        self
    }

    pub fn get_mint(&self) -> Option<Pubkey> {
        self.mint
    }

    pub fn get_token_program(&self) -> Option<Pubkey> {
        self.token_program
    }

    pub fn get_payer(&self) -> Option<Pubkey> {
        self.payer
    }

    pub fn get_mint_authority(&self) -> Option<Pubkey> {
        self.mint_authority
    }

    pub fn get_amount(&self) -> Option<u64> {
        self.amount
    }

    pub fn get_recipient_ata(&self) -> Option<Pubkey> {
        self.recipient_ata
    }

    /// Returns instructions: [create_ata_idempotent, optional_memo, mint_to],
    /// preceded by [create_treasury_ata_idempotent, set_withdraw_config]
    /// when a fee setup is set.
    ///
    /// The treasury ATA create goes first so a missing mint fails at index 0
    /// with IncorrectProgramId, as the user ATA create would. That error is
    /// what starts JIT mint creation, and the retry reuses this same list.
    pub fn instructions(&self) -> Result<Vec<Instruction>, crate::error::ProgramError> {
        let mint = self.mint.ok_or_else(|| ProgramError::InvalidBuilder {
            reason: "mint not set".to_string(),
        })?;
        let recipient = self.recipient.ok_or_else(|| ProgramError::InvalidBuilder {
            reason: "recipient not set".to_string(),
        })?;
        let payer = self.payer.ok_or_else(|| ProgramError::InvalidBuilder {
            reason: "payer not set".to_string(),
        })?;
        let token_program = self
            .token_program
            .ok_or_else(|| ProgramError::InvalidBuilder {
                reason: "token_program not set".to_string(),
            })?;

        let mut instructions = Vec::new();

        if let Some(withdraw_config_setup) = self.withdraw_config_setup {
            let mint_authority =
                self.mint_authority
                    .ok_or_else(|| ProgramError::InvalidBuilder {
                        reason: "mint_authority not set".to_string(),
                    })?;
            let (withdraw_config, _) = Pubkey::find_program_address(
                &[WITHDRAW_CONFIG_SEED, mint.as_ref()],
                &PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
            );

            instructions.push(
                spl_associated_token_account::instruction::create_associated_token_account_idempotent(
                    &payer,
                    &withdraw_config_setup.treasury,
                    &mint,
                    &token_program,
                ),
            );
            instructions.push(
                SetWithdrawConfigBuilder::new()
                    .authority(mint_authority)
                    .mint(mint)
                    .withdraw_config(withdraw_config)
                    .fee(withdraw_config_setup.fee)
                    .allow_mint_slot(withdraw_config_setup.allow_mint_slot)
                    .treasury(withdraw_config_setup.treasury)
                    .min_withdraw_amount(withdraw_config_setup.min_withdraw_amount)
                    .confidential_only(withdraw_config_setup.confidential_only)
                    .instruction(),
            );
        }

        instructions.push(
            spl_associated_token_account::instruction::create_associated_token_account_idempotent(
                &payer,
                &recipient,
                &mint,
                &token_program,
            ),
        );

        if let Some(memo) = self.idempotency_memo.as_deref() {
            instructions.push(Instruction {
                program_id: spl_memo::id(),
                accounts: vec![AccountMeta::new_readonly(payer, true)],
                data: memo.as_bytes().to_vec(),
            });
        }

        instructions.push(self.instruction()?);

        Ok(instructions)
    }

    pub fn instruction(&self) -> Result<Instruction, crate::error::ProgramError> {
        mint_to(
            &self
                .token_program
                .ok_or_else(|| ProgramError::InvalidBuilder {
                    reason: "token_program not set".to_string(),
                })?,
            &self.mint.ok_or_else(|| ProgramError::InvalidBuilder {
                reason: "mint not set".to_string(),
            })?,
            &self
                .recipient_ata
                .ok_or_else(|| ProgramError::InvalidBuilder {
                    reason: "recipient_ata not set".to_string(),
                })?,
            &self
                .mint_authority
                .ok_or_else(|| ProgramError::InvalidBuilder {
                    reason: "mint_authority not set".to_string(),
                })?,
            &[],
            self.amount.ok_or_else(|| ProgramError::InvalidBuilder {
                reason: "amount not set".to_string(),
            })?,
        )
        .map_err(|e| ProgramError::InvalidBuilder {
            reason: format!("failed to build mint_to instruction: {}", e),
        })
    }
}

#[derive(Clone, Debug)]
pub struct MintToBuilderWithTxnId {
    pub builder: MintToBuilder,
    pub txn_id: i64,
    pub trace_id: String,
    /// The row's `updated_at` at fetch time, the ownership token the sender
    /// CASes on when it persists the write-ahead signature.
    pub fetched_updated_at: chrono::DateTime<chrono::Utc>,
}

/// Builder for the channel mint creation (sent before first mint)
#[derive(Clone, Debug)]
pub struct InitializeMintBuilder {
    pub mint: Pubkey,
    pub decimals: u8,
    pub mint_authority: Pubkey,
    pub token_program: Pubkey,
    pub payer: Pubkey,
    /// Seize authority written into the mint; the node refuses any other key.
    pub permanent_delegate: Pubkey,
}

impl InitializeMintBuilder {
    pub fn new(
        mint: Pubkey,
        decimals: u8,
        mint_authority: Pubkey,
        token_program: Pubkey,
        payer: Pubkey,
        permanent_delegate: Pubkey,
    ) -> Self {
        Self {
            mint,
            decimals,
            mint_authority,
            token_program,
            payer,
            permanent_delegate,
        }
    }

    /// `[InitializePermanentDelegate, InitializeMint2]`: the delegate can only be set
    /// before the mint is initialized, and the node creates no mint without it.
    pub fn instructions(&self) -> Result<Vec<Instruction>, crate::error::ProgramError> {
        let build_error = |e| ProgramError::InvalidBuilder {
            reason: format!("failed to build mint creation: {}", e),
        };
        Ok(vec![
            spl_token_2022::instruction::initialize_permanent_delegate(
                &self.token_program,
                &self.mint,
                &self.permanent_delegate,
            )
            .map_err(build_error)?,
            spl_token_2022::instruction::initialize_mint2(
                &self.token_program,
                &self.mint,
                &self.mint_authority,
                Some(&self.mint_authority),
                self.decimals,
            )
            .map_err(build_error)?,
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use private_channel_escrow_program_client::instructions::RotateBitmapBuilder;
    use solana_sdk::pubkey::Pubkey;

    fn pk(i: u8) -> Pubkey {
        let mut b = [0u8; 32];
        b[0] = i;
        Pubkey::new_from_array(b)
    }

    // ========================================================================
    // MintToBuilder
    // ========================================================================

    fn fully_configured_builder() -> MintToBuilder {
        let mut b = MintToBuilder::new();
        b.mint(pk(1))
            .recipient(pk(2))
            .recipient_ata(pk(3))
            .payer(pk(4))
            .mint_authority(pk(5))
            .token_program(spl_token_2022::id())
            .amount(500);
        b
    }

    #[test]
    fn instructions_with_memo_returns_3() {
        let mut b = fully_configured_builder();
        b.idempotency_memo("test:memo".to_string());
        let ixs = b.instructions().unwrap();
        assert_eq!(ixs.len(), 3);
        // first = create_ata, second = memo, third = mint_to
        assert_eq!(ixs[1].program_id, spl_memo::id());
    }

    #[test]
    fn instructions_without_memo_returns_2() {
        let b = fully_configured_builder();
        let ixs = b.instructions().unwrap();
        assert_eq!(ixs.len(), 2);
    }

    #[test]
    fn instructions_with_withdraw_config_setup_prepends_treasury_ata_and_config() {
        let mint = pk(1);
        let mint_authority = pk(5);
        let treasury = pk(6);
        let mut b = fully_configured_builder();
        b.idempotency_memo("test:memo".to_string())
            .withdraw_config_setup(WithdrawConfigSetup {
                fee: 1_000,
                allow_mint_slot: 0,
                treasury,
                min_withdraw_amount: 100,
                confidential_only: false,
            });

        let ixs = b.instructions().unwrap();

        let program_ids: Vec<Pubkey> = ixs.iter().map(|ix| ix.program_id).collect();
        assert_eq!(
            program_ids,
            vec![
                spl_associated_token_account::id(),
                PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
                spl_associated_token_account::id(),
                spl_memo::id(),
                spl_token_2022::id(),
            ]
        );

        // First, so a missing mint fails here with IncorrectProgramId and
        // still triggers JIT mint creation. Account 1 is the ATA being created.
        let treasury_ata =
            spl_associated_token_account::get_associated_token_address_with_program_id(
                &treasury,
                &mint,
                &spl_token_2022::id(),
            );
        assert_eq!(ixs[0].accounts[1].pubkey, treasury_ata);

        // The mint authority signs and pays for the config on first use.
        let set_withdraw_config = &ixs[1];
        let (withdraw_config, _) = Pubkey::find_program_address(
            &[WITHDRAW_CONFIG_SEED, mint.as_ref()],
            &PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
        );
        assert_eq!(set_withdraw_config.accounts[0].pubkey, mint_authority);
        assert!(set_withdraw_config.accounts[0].is_signer);
        assert!(set_withdraw_config.accounts[0].is_writable);
        assert_eq!(set_withdraw_config.accounts[1].pubkey, mint);
        assert_eq!(set_withdraw_config.accounts[2].pubkey, withdraw_config);
    }

    #[test]
    fn instructions_missing_required_field_errors() {
        let b = MintToBuilder::new(); // nothing set
        let result = b.instructions();
        assert!(result.is_err());
    }

    #[test]
    fn instruction_success() {
        let b = fully_configured_builder();
        let ix = b.instruction();
        assert!(ix.is_ok());
    }

    #[test]
    fn instruction_missing_mint_errors() {
        let mut b = MintToBuilder::new();
        b.recipient_ata(pk(3))
            .mint_authority(pk(5))
            .token_program(spl_token_2022::id())
            .amount(500);
        let result = b.instruction();
        assert!(result.is_err());
    }

    // ========================================================================
    // InitializeMintBuilder
    // ========================================================================

    /// The mint is created with the permanent delegate first, then InitializeMint2
    /// with freeze authority = mint authority, all on Token-2022.
    #[test]
    fn initialize_mint_builder_emits_delegate_then_mint() {
        let builder =
            InitializeMintBuilder::new(pk(1), 6, pk(2), spl_token_2022::id(), pk(3), pk(9));
        let ixs = builder.instructions().unwrap();
        let expected = [
            spl_token_2022::instruction::initialize_permanent_delegate(
                &spl_token_2022::id(),
                &pk(1),
                &pk(9),
            )
            .unwrap(),
            spl_token_2022::instruction::initialize_mint2(
                &spl_token_2022::id(),
                &pk(1),
                &pk(2),
                Some(&pk(2)),
                6,
            )
            .unwrap(),
        ];
        assert_eq!(ixs, expected);
    }

    /// MintTo is built for Token-2022 channel mints.
    #[test]
    fn mint_to_targets_token_2022() {
        let ix = fully_configured_builder().instruction().unwrap();
        assert_eq!(ix.program_id, spl_token_2022::id());
        assert_eq!(ix.data[0], 7);
    }

    // ========================================================================
    // TransactionBuilder enum methods
    // ========================================================================

    fn make_release_funds_builder() -> TransactionBuilder {
        let mut inner = ReleaseFundsBuilder::new();
        inner
            .payer(pk(1))
            .operator(pk(2))
            .instance(pk(3))
            .operator_pda(pk(4))
            .mint(pk(5))
            .allowed_mint(pk(6))
            .user_ata(pk(7))
            .instance_ata(pk(8))
            .token_program(spl_token::id())
            .associated_token_program(spl_associated_token_account::id())
            .event_authority(pk(10))
            .private_channel_escrow_program(pk(11))
            .amount(100)
            .user(pk(12))
            .withdrawal_bitmap(pk(13))
            .user_allowed_wallet_pda(pk(14))
            .withdrawer_allowed_wallet_pda(pk(15))
            .withdrawer(pk(16))
            .transaction_nonce(42);
        TransactionBuilder::ReleaseFunds(Box::new(ReleaseFundsBuilderWithNonce {
            builder: inner.clone(),
            nonce: 42,
            transaction_id: 7,
            trace_id: "trace-rf".to_string(),
            remint_info: None,
            fetched_updated_at: chrono::Utc::now(),
        }))
    }

    fn make_mint_builder() -> TransactionBuilder {
        TransactionBuilder::Mint(Box::new(MintToBuilderWithTxnId {
            builder: fully_configured_builder(),
            txn_id: 10,
            trace_id: "trace-mint".to_string(),
            fetched_updated_at: chrono::Utc::now(),
        }))
    }

    fn make_init_mint_builder() -> TransactionBuilder {
        TransactionBuilder::InitializeMint(Box::new(InitializeMintBuilder::new(
            pk(1),
            6,
            pk(2),
            spl_token_2022::id(),
            pk(3),
            pk(9),
        )))
    }

    fn make_rotate_bitmap_builder() -> TransactionBuilder {
        let mut inner = RotateBitmapBuilder::new();
        inner
            .payer(pk(1))
            .operator(pk(2))
            .instance(pk(3))
            .withdrawal_bitmap(pk(4))
            .operator_pda(pk(5))
            .event_authority(pk(6))
            .private_channel_escrow_program(pk(7))
            .expected_generation(0);
        TransactionBuilder::RotateBitmap(Box::new(inner.clone()))
    }

    #[test]
    fn compute_unit_price_per_variant() {
        assert_eq!(make_release_funds_builder().compute_unit_price(), Some(1));
        assert_eq!(make_init_mint_builder().compute_unit_price(), None);
        assert_eq!(make_mint_builder().compute_unit_price(), None);
        assert_eq!(make_rotate_bitmap_builder().compute_unit_price(), Some(1));
    }

    #[test]
    fn compute_budget_per_variant() {
        assert_eq!(
            make_release_funds_builder().compute_budget(),
            DEFAULT_CU_RELEASE_FUNDS
        );
        assert_eq!(make_init_mint_builder().compute_budget(), DEFAULT_CU_MINT);
        assert_eq!(make_mint_builder().compute_budget(), DEFAULT_CU_MINT);
        assert_eq!(
            make_rotate_bitmap_builder().compute_budget(),
            DEFAULT_CU_MINT
        );
    }

    #[test]
    fn transaction_id_per_variant() {
        assert_eq!(make_release_funds_builder().transaction_id(), Some(7));
        assert_eq!(make_init_mint_builder().transaction_id(), None);
        assert_eq!(make_mint_builder().transaction_id(), Some(10));
        assert_eq!(make_rotate_bitmap_builder().transaction_id(), None);
    }

    #[test]
    fn trace_id_per_variant() {
        assert_eq!(
            make_release_funds_builder().trace_id(),
            Some("trace-rf".to_string())
        );
        assert_eq!(make_init_mint_builder().trace_id(), None);
        assert_eq!(
            make_mint_builder().trace_id(),
            Some("trace-mint".to_string())
        );
        assert_eq!(make_rotate_bitmap_builder().trace_id(), None);
    }

    #[test]
    fn withdrawal_nonce_per_variant() {
        assert_eq!(make_release_funds_builder().withdrawal_nonce(), Some(42));
        assert_eq!(make_init_mint_builder().withdrawal_nonce(), None);
        assert_eq!(make_mint_builder().withdrawal_nonce(), None);
        assert_eq!(make_rotate_bitmap_builder().withdrawal_nonce(), None);
    }

    #[test]
    fn retry_policy_per_variant() {
        assert!(matches!(
            make_release_funds_builder().retry_policy(),
            RetryPolicy::Idempotent
        ));
        assert!(matches!(
            make_init_mint_builder().retry_policy(),
            RetryPolicy::Idempotent
        ));
        assert!(matches!(
            make_mint_builder().retry_policy(),
            RetryPolicy::None
        ));
        assert!(matches!(
            make_rotate_bitmap_builder().retry_policy(),
            RetryPolicy::Idempotent
        ));
    }

    #[test]
    fn extra_error_checks_policy_per_variant() {
        assert!(matches!(
            make_release_funds_builder().extra_error_checks_policy(),
            ExtraErrorCheckPolicy::None
        ));
        assert!(matches!(
            make_init_mint_builder().extra_error_checks_policy(),
            ExtraErrorCheckPolicy::Extra(_)
        ));
        assert!(matches!(
            make_mint_builder().extra_error_checks_policy(),
            ExtraErrorCheckPolicy::Extra(_)
        ));
        assert!(matches!(
            make_rotate_bitmap_builder().extra_error_checks_policy(),
            ExtraErrorCheckPolicy::None
        ));
    }

    fn make_source_event_id() -> SourceEventId {
        SourceEventId::new("sig-aaa", 0, None)
    }

    /// The keystone property: the same on-chain coordinates always derive the same id,
    /// which is what survives the resync table wipe.
    #[test]
    fn source_event_id_is_deterministic() {
        let a = SourceEventId::new("sig-xyz", 3, Some(2));
        let b = SourceEventId::new("sig-xyz", 3, Some(2));
        assert_eq!(a, b);
    }

    /// Each identity field independently changes the derived id (no field is ignored).
    #[test]
    fn source_event_id_differs_per_field() {
        let base = SourceEventId::new("sig-xyz", 3, Some(2));
        let cases = [
            SourceEventId::new("sig-zzz", 3, Some(2)),
            SourceEventId::new("sig-xyz", 4, Some(2)),
            SourceEventId::new("sig-xyz", 3, Some(9)),
            SourceEventId::new("sig-xyz", 3, None),
        ];
        for (i, other) in cases.iter().enumerate() {
            assert_ne!(base, *other, "case {i} should differ from base");
        }
    }

    /// A top-level instruction (inner_index None) and an inner instruction at the
    /// coalesced sentinel position (-1) must collapse to the same id, matching the DB
    /// natural key's COALESCE(inner_index, -1).
    #[test]
    fn source_event_id_coalesces_none_inner_index() {
        let none = SourceEventId::new("sig", 0, None);
        let sentinel = SourceEventId::new("sig", 0, Some(NO_INNER_INDEX));
        assert_eq!(none, sentinel);
    }

    /// Pins the derivation the runbooks document
    /// (`docs/runbooks/_verify_onchain_mint.md`): base58 of sha256 over the signature
    /// bytes, then instruction_index and inner_index (or -1) as i32 little-endian. Resync
    /// matches memos written by earlier operators, so the derivation must never drift.
    #[test]
    fn source_event_id_matches_documented_vector() {
        assert_eq!(
            SourceEventId::new("sig-xyz", 3, Some(2)).as_str(),
            "FdWXgg6U7JCJ6vqmped1SzickKQKw6xdpongJaaNDznN"
        );
        assert_eq!(
            SourceEventId::new("sig", 0, None).as_str(),
            "E8kpWjKC4dYwBVzpiiVhcPjwy8ZBSvxAUAUkgQ5nQFKj"
        );
    }

    /// A current-scheme memo value round-trips through from_encoded; a legacy serial-id
    /// value does not parse, so the reconcile can fail closed on it.
    #[test]
    fn source_event_id_from_encoded_rejects_legacy_scheme() {
        let id = make_source_event_id();
        assert_eq!(SourceEventId::from_encoded(id.as_str()), Some(id));
        assert_eq!(SourceEventId::from_encoded("99"), None);
        assert_eq!(SourceEventId::from_encoded(""), None);
    }

    #[test]
    fn mint_and_remint_memos_use_source_event_id() {
        let id = make_source_event_id();
        let mint_memo = mint_idempotency_memo(&id);
        let remint_memo = remint_idempotency_memo(&id);
        assert_eq!(
            mint_memo,
            format!("{MINT_IDEMPOTENCY_MEMO_PREFIX}{}", id.as_str())
        );
        assert_eq!(
            remint_memo,
            format!("{REMINT_IDEMPOTENCY_MEMO_PREFIX}{}", id.as_str())
        );
        // Both prefixes survive and the parsed value re-derives the same id.
        let mint_value = mint_memo
            .strip_prefix(MINT_IDEMPOTENCY_MEMO_PREFIX)
            .unwrap();
        let remint_value = remint_memo
            .strip_prefix(REMINT_IDEMPOTENCY_MEMO_PREFIX)
            .unwrap();
        assert_eq!(SourceEventId::from_encoded(mint_value), Some(id.clone()));
        assert_eq!(SourceEventId::from_encoded(remint_value), Some(id));
    }

    /// The encoded id and both memos stay well within the 566-byte SPL Memo limit.
    #[test]
    fn memo_within_spl_memo_limit() {
        const SPL_MEMO_LIMIT: usize = 566;
        let id = make_source_event_id();
        assert!(mint_idempotency_memo(&id).len() < SPL_MEMO_LIMIT);
        assert!(remint_idempotency_memo(&id).len() < SPL_MEMO_LIMIT);
    }
}
