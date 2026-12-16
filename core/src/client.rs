use {
    solana_hash::Hash,
    solana_sdk::{
        instruction::Instruction,
        message::{v1, VersionedMessage},
        pubkey::Pubkey,
        signature::Keypair,
        signer::Signer,
        transaction::VersionedTransaction,
    },
    spl_associated_token_account::get_associated_token_address_with_program_id,
    std::{fs, path::Path},
};

/// Compute units a legacy transaction gets per instruction without asking.
const COMPUTE_UNITS_PER_INSTRUCTION: u32 = 200_000;
/// The most compute units one transaction may ask for.
const MAX_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
/// The loaded-data limit a legacy transaction gets without asking.
const LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 64 * 1024 * 1024;

/// Sign `instructions` as one v1 transaction paid by `payer`. v1 reads a missing limit as
/// 0, so the message states the compute and loaded-data limits a legacy transaction gets
/// without asking. Panics when `signers` are not exactly the required signers, as
/// `Transaction::new_signed_with_payer` does.
pub fn signed_v1(
    instructions: &[Instruction],
    payer: &Pubkey,
    signers: &[&Keypair],
    blockhash: Hash,
) -> VersionedTransaction {
    let instruction_count = u32::try_from(instructions.len()).unwrap_or(u32::MAX);
    let config = v1::TransactionConfig::empty()
        .with_compute_unit_limit(
            COMPUTE_UNITS_PER_INSTRUCTION
                .saturating_mul(instruction_count)
                .min(MAX_COMPUTE_UNIT_LIMIT),
        )
        .with_loaded_accounts_data_size_limit(LOADED_ACCOUNTS_DATA_SIZE_LIMIT);
    let message = v1::Message::try_compile_with_config(payer, instructions, blockhash, config)
        .expect("instructions compile as a v1 message");
    VersionedTransaction::try_new(VersionedMessage::V1(message), signers)
        .expect("signers are the required signers")
}

#[derive(Debug)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}

/// A user's channel token account: channel ATAs derive under Token-2022.
fn channel_ata(owner: &Pubkey, mint: &Pubkey) -> Pubkey {
    get_associated_token_address_with_program_id(owner, mint, &spl_token_2022::id())
}

/// Create a channel token transfer transaction (unchecked Transfer, which
/// Token-2022 honours for channel mints: they carry no fee or hook extension)
pub fn create_spl_transfer(
    from: &Keypair,
    to: &Pubkey,
    mint: &Pubkey,
    amount: u64,
    blockhash: Hash,
) -> VersionedTransaction {
    let from_pubkey = from.pubkey();
    let from_token_account = channel_ata(&from_pubkey, mint);
    let to_token_account = channel_ata(to, mint);

    #[allow(deprecated)]
    let transfer = spl_token_2022::instruction::transfer(
        &spl_token_2022::id(),
        &from_token_account,
        &to_token_account,
        &from_pubkey,
        &[],
        amount,
    )
    .unwrap();
    signed_v1(&[transfer], &from_pubkey, &[from], blockhash)
}

/// Create a channel token burn transaction
pub fn create_spl_burn(
    from: &Keypair,
    mint: &Pubkey,
    amount: u64,
    blockhash: Hash,
) -> VersionedTransaction {
    let from_pubkey = from.pubkey();
    let from_token_account = channel_ata(&from_pubkey, mint);

    signed_v1(
        &[spl_token_2022::instruction::burn(
            &spl_token_2022::id(),
            &from_token_account,
            mint,
            &from_pubkey,
            &[],
            amount,
        )
        .unwrap()],
        &from_pubkey,
        &[from],
        blockhash,
    )
}

/// Create a withdraw funds transaction (burns tokens and logs the event).
/// `treasury_token_account` comes from the mint's withdraw config, which the fee is
/// paid to on top of `amount`.
pub fn create_withdraw_funds(
    from: &Keypair,
    mint: &Pubkey,
    amount: u64,
    treasury_token_account: &Pubkey,
    blockhash: Hash,
) -> VersionedTransaction {
    use private_channel_withdraw_program_client::instructions::WithdrawFundsBuilder;

    let from_pubkey = from.pubkey();
    let token_account = channel_ata(&from_pubkey, mint);
    let (withdraw_config, _) = Pubkey::find_program_address(
        &[
            private_channel_withdraw_program_client::WITHDRAW_CONFIG_SEED,
            mint.as_ref(),
        ],
        &private_channel_withdraw_program_client::programs::PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
    );

    let withdraw_ix = WithdrawFundsBuilder::new()
        .user(from_pubkey)
        .mint(*mint)
        .token_account(token_account)
        .token_program(spl_token_2022::id())
        .associated_token_program(spl_associated_token_account::id())
        .withdraw_config(withdraw_config)
        .treasury_token_account(*treasury_token_account)
        .amount(amount)
        .instruction();

    signed_v1(&[withdraw_ix], &from_pubkey, &[from], blockhash)
}

/// Create an admin transaction that creates a channel mint. The node only creates
/// mints that carry its configured permanent delegate, so `delegate` must match it.
pub fn create_admin_initialize_mint(
    admin: &Keypair,
    mint: &Pubkey,
    decimals: u8,
    delegate: &Pubkey,
    blockhash: Hash,
) -> VersionedTransaction {
    let program = spl_token_2022::id();
    signed_v1(
        &[
            spl_token_2022::instruction::initialize_permanent_delegate(&program, mint, delegate)
                .unwrap(),
            spl_token_2022::instruction::initialize_mint2(
                &program,
                mint,
                &admin.pubkey(), // mint authority
                None,            // freeze authority
                decimals,
            )
            .unwrap(),
        ],
        &admin.pubkey(),
        &[admin],
        blockhash,
    )
}

/// Create an admin transaction to mint tokens. `token_program` is Token-2022 on the
/// channel and the mint's own program on Solana.
pub fn create_admin_mint_to(
    admin: &Keypair,
    mint: &Pubkey,
    destination: &Pubkey,
    amount: u64,
    token_program: &Pubkey,
    blockhash: Hash,
) -> VersionedTransaction {
    signed_v1(
        &[spl_token_2022::instruction::mint_to(
            token_program,
            mint,
            destination,
            &admin.pubkey(),
            &[],
            amount,
        )
        .unwrap()],
        &admin.pubkey(),
        &[admin],
        blockhash,
    )
}

/// Create a transaction to create an associated token account under `token_program`
pub fn create_ata_transaction(
    payer: &Keypair,
    owner: &Pubkey,
    mint: &Pubkey,
    token_program: &Pubkey,
    blockhash: Hash,
) -> VersionedTransaction {
    signed_v1(
        &[
            spl_associated_token_account::instruction::create_associated_token_account(
                &payer.pubkey(),
                owner,
                mint,
                token_program,
            ),
        ],
        &payer.pubkey(),
        &[payer],
        blockhash,
    )
}

/// Load a keypair from a file
pub fn load_keypair(path: &Path) -> Result<Keypair, Box<dyn std::error::Error + Send + Sync>> {
    let keypair_string = fs::read_to_string(path)?;

    // Try to parse as JSON array of bytes
    let keypair_bytes: Vec<u8> = serde_json::from_str(&keypair_string)
        .map_err(|e| format!("Failed to parse keypair JSON: {}", e))?;

    // Solana keypairs are 64 bytes (32 bytes secret + 32 bytes public)
    if keypair_bytes.len() != 64 {
        return Err(format!(
            "Invalid keypair length: expected 64 bytes, got {}",
            keypair_bytes.len()
        )
        .into());
    }

    Keypair::try_from(keypair_bytes.as_slice())
        .map_err(|e| format!("Failed to create keypair: {}", e).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::message::VersionedMessage;
    use spl_token_2022::instruction::TokenInstruction;

    /// Helper: resolve the program ID from a compiled instruction
    fn resolve_program_id(tx: &VersionedTransaction, ix_index: usize) -> Pubkey {
        let ix = &tx.message.instructions()[ix_index];
        tx.message.static_account_keys()[ix.program_id_index as usize]
    }

    /// v1 reads a missing limit as 0, so every builder states the legacy defaults.
    #[test]
    fn builders_sign_v1_with_the_legacy_default_limits() {
        let admin = Keypair::new();
        let mint = Pubkey::new_unique();
        let blockhash = Hash::new_unique();
        let one_instruction = create_spl_burn(&admin, &mint, 1, blockhash);
        let two_instructions =
            create_admin_initialize_mint(&admin, &mint, 6, &Pubkey::new_unique(), blockhash);

        for (tx, compute_unit_limit) in [(one_instruction, 200_000), (two_instructions, 400_000)] {
            let VersionedMessage::V1(message) = &tx.message else {
                panic!("expected a v1 message, got {:?}", tx.message);
            };
            assert_eq!(message.config.compute_unit_limit, Some(compute_unit_limit));
            assert_eq!(
                message.config.loaded_accounts_data_size_limit,
                Some(64 * 1024 * 1024)
            );
            assert_eq!(message.config.priority_fee, None);
            assert!(tx.verify_with_results().into_iter().all(|valid| valid));
        }
    }

    #[test]
    #[allow(deprecated)]
    fn test_create_spl_transfer() {
        let from = Keypair::new();
        let to = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        let amount: u64 = 1_000;
        let blockhash = Hash::new_unique();

        let tx = create_spl_transfer(&from, &to, &mint, amount, blockhash);

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 1);
        assert_eq!(tx.message.static_account_keys()[0], from.pubkey());

        // Program must be Token-2022
        assert_eq!(resolve_program_id(&tx, 0), spl_token_2022::id());

        let ix = &tx.message.instructions()[0];
        match TokenInstruction::unpack(&ix.data).expect("failed to unpack Transfer instruction") {
            TokenInstruction::Transfer {
                amount: decoded_amount,
            } => {
                assert_eq!(decoded_amount, amount);
            }
            other => panic!("expected Transfer, got {other:?}"),
        }

        // Account keys must contain the correct ATAs
        let expected_from_ata = channel_ata(&from.pubkey(), &mint);
        let expected_to_ata = channel_ata(&to, &mint);
        assert!(
            tx.message
                .static_account_keys()
                .contains(&expected_from_ata),
            "source ATA missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&expected_to_ata),
            "destination ATA missing from account keys"
        );
    }

    #[test]
    fn test_create_spl_burn() {
        let from = Keypair::new();
        let mint = Pubkey::new_unique();
        let amount: u64 = 500;
        let blockhash = Hash::new_unique();

        let tx = create_spl_burn(&from, &mint, amount, blockhash);

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 1);
        assert_eq!(tx.message.static_account_keys()[0], from.pubkey());
        assert_eq!(resolve_program_id(&tx, 0), spl_token_2022::id());

        let ix = &tx.message.instructions()[0];
        match TokenInstruction::unpack(&ix.data).expect("failed to unpack Burn instruction") {
            TokenInstruction::Burn {
                amount: decoded_amount,
            } => {
                assert_eq!(decoded_amount, amount);
            }
            other => panic!("expected Burn, got {other:?}"),
        }

        let expected_ata = channel_ata(&from.pubkey(), &mint);
        assert!(
            tx.message.static_account_keys().contains(&expected_ata),
            "source ATA missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&mint),
            "mint missing from account keys"
        );
    }

    /// The channel mint is created with the delegate first, as the node requires.
    #[test]
    fn test_create_admin_initialize_mint() {
        let admin = Keypair::new();
        let mint = Pubkey::new_unique();
        let delegate = Pubkey::new_unique();
        let decimals: u8 = 6;
        let blockhash = Hash::new_unique();

        let tx = create_admin_initialize_mint(&admin, &mint, decimals, &delegate, blockhash);

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 2);
        assert_eq!(tx.message.static_account_keys()[0], admin.pubkey());
        for index in 0..2 {
            assert_eq!(resolve_program_id(&tx, index), spl_token_2022::id());
        }

        match TokenInstruction::unpack(&tx.message.instructions()[0].data).unwrap() {
            TokenInstruction::InitializePermanentDelegate { delegate: decoded } => {
                assert_eq!(decoded, delegate);
            }
            other => panic!("expected InitializePermanentDelegate, got {other:?}"),
        }
        match TokenInstruction::unpack(&tx.message.instructions()[1].data).unwrap() {
            TokenInstruction::InitializeMint2 {
                decimals: decoded_decimals,
                mint_authority,
                freeze_authority,
            } => {
                assert_eq!(decoded_decimals, decimals);
                assert_eq!(mint_authority, admin.pubkey());
                assert_eq!(freeze_authority, None.into());
            }
            other => panic!("expected InitializeMint2, got {other:?}"),
        }

        assert!(
            tx.message.static_account_keys().contains(&mint),
            "mint missing from account keys"
        );
    }

    #[test]
    fn test_create_admin_mint_to() {
        let admin = Keypair::new();
        let mint = Pubkey::new_unique();
        let dest = Pubkey::new_unique();
        let amount: u64 = 1_000;
        let blockhash = Hash::new_unique();

        let tx = create_admin_mint_to(
            &admin,
            &mint,
            &dest,
            amount,
            &spl_token_2022::id(),
            blockhash,
        );

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 1);
        assert_eq!(tx.message.static_account_keys()[0], admin.pubkey());
        assert_eq!(resolve_program_id(&tx, 0), spl_token_2022::id());

        let ix = &tx.message.instructions()[0];
        match TokenInstruction::unpack(&ix.data).expect("failed to unpack MintTo instruction") {
            TokenInstruction::MintTo {
                amount: decoded_amount,
            } => {
                assert_eq!(decoded_amount, amount);
            }
            other => panic!("expected MintTo, got {other:?}"),
        }

        assert!(
            tx.message.static_account_keys().contains(&mint),
            "mint missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&dest),
            "destination missing from account keys"
        );
    }

    #[test]
    fn test_create_ata_transaction() {
        let payer = Keypair::new();
        let owner = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        let blockhash = Hash::new_unique();

        let tx = create_ata_transaction(&payer, &owner, &mint, &spl_token_2022::id(), blockhash);

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 1);
        assert_eq!(tx.message.static_account_keys()[0], payer.pubkey());

        // Program must be the Associated Token Account program
        assert_eq!(
            resolve_program_id(&tx, 0),
            spl_associated_token_account::id()
        );

        // The derived ATA address must appear in account keys
        let expected_ata = channel_ata(&owner, &mint);
        assert!(
            tx.message.static_account_keys().contains(&expected_ata),
            "derived ATA missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&owner),
            "owner missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&mint),
            "mint missing from account keys"
        );
    }

    #[test]
    fn test_create_withdraw_funds() {
        let from = Keypair::new();
        let mint = Pubkey::new_unique();
        let amount: u64 = 500;
        let treasury_token_account = Pubkey::new_unique();
        let blockhash = Hash::new_unique();

        let tx = create_withdraw_funds(&from, &mint, amount, &treasury_token_account, blockhash);

        assert_eq!(*tx.message.recent_blockhash(), blockhash);
        assert_eq!(tx.message.instructions().len(), 1);
        assert_eq!(tx.message.static_account_keys()[0], from.pubkey());

        // Program must be the PrivateChannel withdraw program
        assert_eq!(
            resolve_program_id(&tx, 0),
            private_channel_withdraw_program_client::programs::PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
        );

        // Account keys must include the derived ATA, mint, and token programs
        let expected_ata = channel_ata(&from.pubkey(), &mint);
        assert!(
            tx.message.static_account_keys().contains(&expected_ata),
            "token account ATA missing from account keys"
        );
        assert!(
            tx.message.static_account_keys().contains(&mint),
            "mint missing from account keys"
        );
        let (withdraw_config, _) = Pubkey::find_program_address(
            &[
                private_channel_withdraw_program_client::WITHDRAW_CONFIG_SEED,
                mint.as_ref(),
            ],
            &private_channel_withdraw_program_client::programs::PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
        );
        assert!(
            tx.message.static_account_keys().contains(&withdraw_config),
            "withdraw config PDA missing from account keys"
        );
        assert!(
            tx.message
                .static_account_keys()
                .contains(&treasury_token_account),
            "treasury token account missing from account keys"
        );
        assert!(
            tx.message
                .static_account_keys()
                .contains(&spl_token_2022::id()),
            "Token-2022 program missing from account keys"
        );
        assert!(
            tx.message
                .static_account_keys()
                .contains(&spl_associated_token_account::id()),
            "ATA program missing from account keys"
        );
    }

    // --- load_keypair tests ---

    #[test]
    fn test_load_keypair_valid() {
        let kp = Keypair::new();
        let bytes = kp.to_bytes().to_vec();
        let json = serde_json::to_string(&bytes).unwrap();

        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), &json).unwrap();

        let loaded = load_keypair(tmp.path()).unwrap();
        assert_eq!(loaded.pubkey(), kp.pubkey());
    }

    #[test]
    fn test_load_keypair_invalid_length_boundary() {
        // Test values around the 64-byte boundary
        for len in [0, 1, 32, 63, 65, 128] {
            let bytes: Vec<u8> = vec![0u8; len];
            let json = serde_json::to_string(&bytes).unwrap();

            let tmp = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(tmp.path(), &json).unwrap();

            let result = load_keypair(tmp.path());
            assert!(result.is_err(), "expected error for {len}-byte keypair");
            let err = result.unwrap_err().to_string();
            assert!(
                err.contains("Invalid keypair length"),
                "expected 'Invalid keypair length' for {len} bytes, got: {err}"
            );
        }
    }

    #[test]
    fn test_load_keypair_invalid_json() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), "not json at all").unwrap();

        let result = load_keypair(tmp.path());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("parse keypair JSON"),
            "expected JSON parse error, got: {err}"
        );
    }

    #[test]
    fn test_load_keypair_nonexistent_file() {
        let result = load_keypair(Path::new("/nonexistent/path/keypair.json"));
        assert!(result.is_err());
    }
}
