mod double_spend;

use crate::{
    assertions::assert_nonce_consumed,
    pda_utils::{
        find_allowed_mint_pda, find_allowed_wallet_pda, find_event_authority_pda,
        find_operator_pda, find_withdrawal_bitmap_pda,
    },
    state_utils::{
        assert_get_or_add_allowed_wallet, assert_get_or_add_operator, assert_get_or_allow_mint,
        assert_get_or_create_instance, assert_get_or_deposit, assert_get_or_release_funds,
        assert_get_or_remove_allowed_wallet, assert_get_or_rotate_bitmap,
        assert_get_or_set_whitelist_enabled,
    },
    utils::{
        assert_failed_first, assert_program_error, create_mint_2022_with_transfer_fee,
        custom_error, get_or_create_associated_token_account_2022, get_token_balance,
        hook_extras_for_mint, malicious_hook_extras, set_extra_account_meta_list, set_mint,
        set_mint_2022_basic, set_token_2022_with_hook_account, set_token_2022_with_memo_account,
        setup_hook_mint, setup_malicious_hook_mint, setup_test_balances, TestContext,
        ATA_PROGRAM_ID, HOOK_FIXTURE_PROGRAM_ID, INCORRECT_PROGRAM_ID_ERROR, INSTANCE_V1_LEN,
        INVALID_ALLOWED_WALLET_PDA_ERROR, INVALID_INSTRUCTION_DATA_ERROR, INVALID_OPERATOR_ERROR,
        INVALID_RECIPIENT_ERROR, INVALID_WITHDRAWAL_BITMAP_ERROR, MISSING_REQUIRED_SIGNATURE_ERROR,
        NONCES_PER_GENERATION, NONCE_ALREADY_USED_ERROR, NONCE_OUTSIDE_CURRENT_GENERATION_ERROR,
        PRIVATE_CHANNEL_ESCROW_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, TOKEN_INSUFFICIENT_FUNDS_ERROR,
        WALLET_NOT_ALLOWED_ERROR,
    },
};

use private_channel_escrow_program_client::instructions::ReleaseFundsBuilder;
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
    signature::{Keypair, Signer},
};
use spl_associated_token_account::get_associated_token_address_with_program_id;
use spl_tlv_account_resolution::account::ExtraAccountMeta;
use spl_token::ID as TOKEN_PROGRAM_ID;
use spl_transfer_hook_interface::get_extra_account_metas_address;

const DEPOSIT_AMOUNT: u64 = 1_000_000; // 1 token with 6 decimals
const RELEASE_AMOUNT: u64 = 500_000; // 0.5 tokens with 6 decimals
const TRANSACTION_NONCE: u64 = 42; // Withdrawal nonce consumed from the bitmap

#[test]
fn test_release_funds_success() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    // Add operator
    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Setup and perform deposit
    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        RELEASE_AMOUNT,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    // Release funds using utility function
    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        true,
    )
    .expect("ReleaseFunds should succeed");
}

// A 0.1.0 instance reads with the whitelist off, so its escrow keeps releasing after
// the program upgrade.
#[test]
fn test_release_funds_from_a_0_1_0_instance_succeeds() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    // Cut the instance down to its 0.1.0 bytes, as the program upgrade finds it.
    let mut instance_data = context.get_account_data(&instance_pda).unwrap();
    instance_data.truncate(INSTANCE_V1_LEN);
    instance_data[2] = 1; // version
    let v1_lamports = context
        .svm
        .minimum_balance_for_rent_exemption(INSTANCE_V1_LEN);
    context.create_account(
        &instance_pda,
        &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        instance_data,
        v1_lamports,
    );

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    )
    .expect("ReleaseFunds from a 0.1.0 instance should succeed");
}

#[test]
fn test_release_funds_insufficient_funds() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    // Add operator
    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        true,
    )
    .expect("AddOperator should succeed");

    // Setup deposit test but don't perform deposit - this means the instance ATA will have 0 balance
    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        0, // Set instance balance to 0 to create insufficient funds scenario
    );

    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    );

    assert_program_error(result, TOKEN_INSUFFICIENT_FUNDS_ERROR);
}

#[test]
fn test_release_funds_not_operator() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let fake_operator = Keypair::new(); // Not added as operator
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    // Another instance for fake operator
    let instance_seed_2 = Keypair::new();
    let (instance_pda_2, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed_2, false, false)
            .expect("CreateInstance should succeed");
    assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda_2,
        &fake_operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Real valid instance
    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    // Add legitimate operator
    assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Setup and perform deposit
    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        RELEASE_AMOUNT,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    // Try to release funds with fake operator
    context
        .airdrop_if_required(&fake_operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (fake_operator_pda, _) = find_operator_pda(&instance_pda_2, &fake_operator.pubkey());

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );

    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(fake_operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(fake_operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&fake_operator]);

    assert_program_error(result, INVALID_OPERATOR_ERROR);
}

#[test]
fn test_release_funds_invalid_instruction_data_too_short() {
    let mut context = TestContext::new();

    let instruction = Instruction {
        program_id: PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        accounts: vec![],
        data: vec![7, 1, 2, 3], // Too short instruction data (discriminator + partial data)
    };

    let result = context.send_transaction(instruction);
    assert_program_error(result, INVALID_INSTRUCTION_DATA_ERROR);
}

#[test]
fn test_release_funds_operator_not_signer() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    // Add operator
    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Setup and perform deposit
    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        RELEASE_AMOUNT,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    // Try to release funds with operator not marked as signer
    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );

    // Create instruction where operator is NOT marked as signer (16 accounts)
    let accounts = vec![
        AccountMeta::new(context.payer.pubkey(), true), // payer (signer, writable)
        AccountMeta::new_readonly(operator.pubkey(), false), // operator (NOT signer)
        AccountMeta::new_readonly(instance_pda, false), // instance
        AccountMeta::new(withdrawal_bitmap_pda, false), // withdrawal_bitmap (writable)
        AccountMeta::new_readonly(operator_pda, false), // operator_pda
        AccountMeta::new_readonly(mint.pubkey(), false), // mint
        AccountMeta::new_readonly(allowed_mint_pda, false), // allowed_mint
        AccountMeta::new(user_ata, false),              // user_ata (writable)
        AccountMeta::new(instance_ata, false),          // instance_ata (writable)
        AccountMeta::new_readonly(TOKEN_PROGRAM_ID, false), // token_program
        AccountMeta::new_readonly(ATA_PROGRAM_ID, false), // associated_token_program
        AccountMeta::new_readonly(event_authority_pda, false), // event_authority
        AccountMeta::new_readonly(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID, false), // private_channel_escrow_program
        AccountMeta::new_readonly(spl_memo::id(), false),                    // memo_program
        AccountMeta::new_readonly(user_allowed_wallet_pda, false), // user_allowed_wallet_pda
        AccountMeta::new_readonly(user_allowed_wallet_pda, false), // withdrawer_allowed_wallet_pda
    ];

    let mut data = vec![7]; // discriminator for ReleaseFunds
    data.extend_from_slice(&RELEASE_AMOUNT.to_le_bytes()); // amount (8 bytes)
    data.extend_from_slice(user.pubkey().as_ref()); // user (32 bytes)
    data.extend_from_slice(&TRANSACTION_NONCE.to_le_bytes()); // transaction_nonce (8 bytes)
    data.extend_from_slice(user.pubkey().as_ref()); // withdrawer (32 bytes)

    let instruction = Instruction {
        program_id: PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        accounts,
        data,
    };

    let result = context.send_transaction_with_signers(instruction, &[]);

    assert_program_error(result, MISSING_REQUIRED_SIGNATURE_ERROR);
}

#[test]
fn test_release_funds_bitmap_tracks_many_nonces() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    // Add operator
    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Setup test with a large deposit to support multiple releases
    let large_deposit = 10_000_000; // 10 tokens with 6 decimals
    let release_amount = 100_000; // 0.1 tokens per release

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        large_deposit, // Give escrow full amount
    );

    let mut used_nonces = std::collections::HashSet::new();

    // Nonces spread across many bytes of the bitmap, interleaved with replays of
    // ones already consumed. Setting a later bit must not free an earlier one.
    let test_nonces = [
        1, 2, 3, 5, 8, 13, 21, 34, 55, 89, // Valid unique nonces
        144, 233, 377, 610, 987, 1597, // More valid nonces
        1, 2, 3, // Duplicates (should fail)
        999, 1000, 1001, 1002, // More unique valid nonces
        5, 8, // More duplicates (should fail)
        2000, 2001, 2002, 2003, 2004, // Final batch of unique nonces
    ];

    for &nonce in test_nonces.iter() {
        // A replay carries the same instruction bytes as its first attempt, so
        // without a fresh blockhash it would be rejected as a duplicate
        // signature before ever reaching the program.
        context.svm.expire_blockhash();

        let result = assert_get_or_release_funds(
            &mut context,
            &operator,
            &instance_pda,
            &operator_pda,
            &mint.pubkey(),
            &TOKEN_PROGRAM_ID,
            release_amount,
            &user.pubkey(),
            nonce,
            false,
        );

        if used_nonces.contains(&nonce) {
            assert_program_error(result, NONCE_ALREADY_USED_ERROR);
        } else {
            assert!(result.is_ok(), "New nonce {} should succeed", nonce);
            used_nonces.insert(nonce);
        }
    }
}

#[test]
fn test_release_funds_with_bitmap_rotation() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    // Setup balances for multiple releases (large deposit to support multiple releases)
    let large_deposit = 10_000_000; // 10 tokens with 6 decimals
    let release_amount = 100_000; // 0.1 tokens per release

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,             // User doesn't need initial balance for this test
        large_deposit, // Give escrow the full amount
    );

    // === FIRST RELEASE (generation 0) ===
    let first_nonce = 42u64; // Nonce in range 0..65535 for generation 0

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        release_amount,
        &user.pubkey(),
        first_nonce,
        false,
    )
    .expect("First release should succeed");

    // === ROTATE (generation 0 -> 1) ===
    assert_get_or_rotate_bitmap(&mut context, &operator, &instance_pda, &operator_pda, false)
        .expect("RotateBitmap should succeed");

    // === SECOND RELEASE (generation 1) ===
    let second_nonce = NONCES_PER_GENERATION; // First nonce of generation 1

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        release_amount,
        &user.pubkey(),
        second_nonce,
        false,
    )
    .expect("Second release with the first nonce of generation 1 should succeed");

    // A never-used nonce from the previous generation is still refused: rotation
    // clears the bits, so only the generation check keeps the old range closed.
    let old_range_nonce = 123u64;
    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        release_amount,
        &user.pubkey(),
        old_range_nonce,
        false,
    );

    assert_program_error(result, NONCE_OUTSIDE_CURRENT_GENERATION_ERROR);

    // A nonce from a far future generation is refused for the same reason.
    let future_nonce = NONCES_PER_GENERATION * 10;
    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        release_amount,
        &user.pubkey(),
        future_nonce,
        false,
    );

    assert_program_error(result, NONCE_OUTSIDE_CURRENT_GENERATION_ERROR);
}

#[test]
fn test_release_funds_nonce_zero_boundary() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    // Use nonce = 0 (boundary value: first bit of the first byte)
    let nonce: u64 = 0;

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        nonce,
        false,
    )
    .expect("Release with nonce=0 should succeed");
}

#[test]
fn test_release_funds_last_nonce_in_generation() {
    // Nonce 65535 is the last bit of the last byte of the bitmap, so this pins
    // the byte index arithmetic at the far end of the account.
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();

    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    // Highest nonce the generation covers: the last bit of the last bitmap byte.
    let last_nonce: u64 = NONCES_PER_GENERATION - 1;

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        last_nonce,
        false,
    )
    .expect("Release with the last nonce of the generation should succeed");
}

#[test]
fn test_release_funds_wrong_user_ata() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let other_user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        RELEASE_AMOUNT,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    // Create an ATA for other_user so the account exists on-chain
    let other_user_ata = get_associated_token_address_with_program_id(
        &other_user.pubkey(),
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );
    context
        .airdrop_if_required(&other_user.pubkey(), 1_000_000_000)
        .unwrap();
    crate::utils::get_or_create_associated_token_account(
        &mut context,
        &other_user.pubkey(),
        &mint.pubkey(),
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());

    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );

    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    // Pass other_user's ATA but user's pubkey in instruction data — mismatch
    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(other_user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_INSTRUCTION_DATA_ERROR);
}

// The channel lets a withdrawal name any destination. Naming the instance would
// make the release a self-transfer, which the token program treats as a no-op, so
// the nonce would be spent with nothing released.
#[test]
fn test_release_funds_to_instance_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        RELEASE_AMOUNT,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(find_withdrawal_bitmap_pda(&instance_pda).0)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(find_allowed_mint_pda(&instance_pda, &mint.pubkey()).0)
        .user_ata(instance_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(find_event_authority_pda().0)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(find_allowed_wallet_pda(&instance_pda, &instance_pda).0)
        .withdrawer_allowed_wallet_pda(find_allowed_wallet_pda(&instance_pda, &user.pubkey()).0)
        .amount(RELEASE_AMOUNT)
        .user(instance_pda)
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_v1(&[instruction], &[&operator]);

    assert_failed_first(
        result,
        &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        &custom_error(INVALID_RECIPIENT_ERROR),
    );
}

#[test]
fn test_release_funds_full_balance() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        0,
    );

    assert_get_or_deposit(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        None,
        false,
    )
    .expect("Deposit should succeed");

    // Release the entire balance — instance ATA should land at zero
    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        DEPOSIT_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    )
    .expect("Full balance release should succeed");

    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );
    let balance = crate::utils::get_token_balance(&mut context, &instance_ata);
    assert_eq!(
        balance, 0,
        "Instance ATA should be empty after full release"
    );
}

// Transfer fee mints require TransferChecked for the SPL Token 2022 runtime to accept
// the transfer. On release, the escrow sends `amount` and the user receives `amount - fee`
// (the fee is withheld at the destination). The escrow is debited the full `amount`, so
// the existing balance check (`escrow_after == escrow_before - amount`) stays correct.
//
// Mint config: 100 basis points (1%), max fee 1_000_000.
// The escrow is seeded directly via mint_to (no deposit flow), so it starts with exactly
// DEPOSIT_AMOUNT tokens — no fee is applied on mint_to.
// Release: operator releases 500_000 from escrow; user receives 495_000 (fee withheld at
// user ATA on release); escrow decreases by exactly 500_000.
#[test]
fn test_release_funds_token_2022_transfer_fee_success() {
    const TRANSFER_FEE_BASIS_POINTS: u16 = 100; // 1%
    const TRANSFER_FEE_MAX: u64 = 1_000_000;

    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    // Initialize the mint through SPL Token 2022 so the fee extension is properly
    // recognized by the runtime during transfers.
    create_mint_2022_with_transfer_fee(
        &mut context,
        &mint,
        TRANSFER_FEE_BASIS_POINTS,
        TRANSFER_FEE_MAX,
    );

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    context
        .airdrop_if_required(&user.pubkey(), 1_000_000_000)
        .unwrap();

    // Create ATAs through SPL Token 2022 so they get the TransferFeeAmount extension,
    // which is required for fee tracking on fee-bearing mints.
    let user_ata =
        get_or_create_associated_token_account_2022(&mut context, &user.pubkey(), &mint.pubkey());
    let instance_ata =
        get_or_create_associated_token_account_2022(&mut context, &instance_pda, &mint.pubkey());

    // Fund the escrow directly via mint_to to simulate a prior deposit already being
    // in the escrow (avoids a full deposit flow in this test).
    let mint_to_ix = spl_token_2022::instruction::mint_to(
        &TOKEN_2022_PROGRAM_ID,
        &mint.pubkey(),
        &instance_ata,
        &context.payer.pubkey(),
        &[],
        DEPOSIT_AMOUNT,
    )
    .unwrap();
    context
        .send_transaction(mint_to_ix)
        .expect("mint_to should succeed");

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());

    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let user_balance_before = get_token_balance(&mut context, &user_ata);
    let instance_balance_before = get_token_balance(&mut context, &instance_ata);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    context
        .send_transaction_with_signers_with_transaction_result(
            instruction,
            &[&operator],
            false,
            Some(1_200_000),
        )
        .expect("Release with transfer fee mint should succeed");

    let user_balance_after = get_token_balance(&mut context, &user_ata);
    let instance_balance_after = get_token_balance(&mut context, &instance_ata);

    // The escrow is debited the full release amount — the fee is withheld at the
    // destination (user ATA), not the source.
    assert_eq!(
        instance_balance_after,
        instance_balance_before - RELEASE_AMOUNT,
        "Escrow should be debited the full release amount"
    );

    // The user receives release amount minus the transfer fee.
    // SPL Token 2022 uses ceiling division for fee calculation.
    let expected_fee =
        (RELEASE_AMOUNT as u128 * TRANSFER_FEE_BASIS_POINTS as u128).div_ceil(10_000) as u64;
    let expected_received = RELEASE_AMOUNT - expected_fee;
    assert_eq!(
        user_balance_after,
        user_balance_before + expected_received,
        "User should receive release amount minus transfer fee"
    );
}

/// A fresh instance sits on generation 0, so a nonce from any later generation
/// must be refused before a rotation ever happens. Without this the operator
/// could consume a far-future nonce's bit and strand it for its real generation.
#[test]
fn test_release_funds_nonce_from_future_generation_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    // First nonce of generation 1, on an instance still at generation 0.
    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        NONCES_PER_GENERATION,
        false,
    );

    assert_program_error(result, NONCE_OUTSIDE_CURRENT_GENERATION_ERROR);

    context.svm.expire_blockhash();

    // A nonce far beyond the current generation must be refused the same way.
    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        NONCES_PER_GENERATION * 100,
        false,
    );

    assert_program_error(result, NONCE_OUTSIDE_CURRENT_GENERATION_ERROR);
}

/// A zero-amount release still consumes its nonce. Letting it through without
/// setting the bit would leave the nonce replayable for a real amount.
#[test]
fn test_release_funds_zero_amount_consumes_nonce() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    let nonce: u64 = 7;

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        &user.pubkey(),
        nonce,
        false,
    )
    .expect("Zero amount release should succeed");

    context.svm.expire_blockhash();

    let result = assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        nonce,
        false,
    );

    assert_program_error(result, NONCE_ALREADY_USED_ERROR);
}

/// The bitmap is a separate account, so an operator could hand this instance's
/// ReleaseFunds another instance's bitmap: the nonce would burn over there while
/// the funds leave here, making it replayable against this instance forever.
/// `WithdrawalBitmap::validate` re-derives the PDA from the instance to stop it.
#[test]
fn test_release_funds_foreign_bitmap_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();
    let other_instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    // A second instance, whose bitmap we will try to substitute.
    let (other_instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &other_instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (other_bitmap_pda, _) = find_withdrawal_bitmap_pda(&other_instance_pda);

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
    );

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(other_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_WITHDRAWAL_BITMAP_ERROR);

    // Neither bitmap may record the nonce, and no funds may move.
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);
    assert_nonce_consumed(
        &mut context,
        &withdrawal_bitmap_pda,
        TRANSACTION_NONCE,
        false,
    );
    assert_nonce_consumed(&mut context, &other_bitmap_pda, TRANSACTION_NONCE, false);
    assert_eq!(
        get_token_balance(&mut context, &instance_ata),
        DEPOSIT_AMOUNT,
        "escrow balance must be untouched"
    );
}

/// Rotation must free the exact bit position it cleared. Releasing nonce N in one
/// generation and N + NONCES_PER_GENERATION in the next targets the same bit, so
/// a rotation that failed to clear it would surface here as NonceAlreadyUsed.
#[test]
fn test_release_funds_rotation_frees_same_bit_position() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );

    let nonce = 42u64;

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        nonce,
        false,
    )
    .expect("Release in generation 0 should succeed");

    assert_get_or_rotate_bitmap(&mut context, &operator, &instance_pda, &operator_pda, false)
        .expect("RotateBitmap should succeed");

    // Same bit position, next generation.
    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        nonce + NONCES_PER_GENERATION,
        false,
    )
    .expect("Same bit position must be reusable after rotation");
}

// The fixture logs how many accounts Token-2022 handed it. With one extra
// declared in the mint's ExtraAccountMetaList that is 6: source, mint,
// destination, authority, validation PDA, and the extra.
const HOOK_LOG: &str = "hook accounts: 6";

// A release out of escrow forwards the mint's hook extras to the token
// program, which resolves the ExtraAccountMetaList and runs the hook. The
// escrow is funded directly here: the deposit leg has its own hook tests.
#[test]
fn test_release_funds_token_2022_transfer_hook_forwards_extras() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    setup_hook_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed for a transfer-hook mint");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    set_token_2022_with_hook_account(&mut context, &user_ata, &mint.pubkey(), &user.pubkey(), 0);
    set_token_2022_with_hook_account(
        &mut context,
        &instance_ata,
        &mint.pubkey(),
        &instance_pda,
        DEPOSIT_AMOUNT,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .add_remaining_accounts(&hook_extras_for_mint(&mint.pubkey()))
        .instruction();

    let metadata = context
        .send_transaction_with_signers_with_transaction_result(
            instruction,
            &[&operator],
            false,
            None,
        )
        .expect("ReleaseFunds through a transfer-hook mint should succeed");

    let hook_runs = metadata
        .logs
        .iter()
        .filter(|log| log.contains(HOOK_LOG))
        .count();
    assert_eq!(hook_runs, 1, "the hook must run exactly once");

    assert_eq!(get_token_balance(&mut context, &user_ata), RELEASE_AMOUNT);
    assert_eq!(
        get_token_balance(&mut context, &instance_ata),
        DEPOSIT_AMOUNT - RELEASE_AMOUNT
    );
    assert_nonce_consumed(
        &mut context,
        &withdrawal_bitmap_pda,
        TRANSACTION_NONCE,
        true,
    );
}

// The operator sends releases as v1, which holds the escrow's full
// MAX_HOOK_REMAINING_ACCOUNTS where a legacy transaction stopped at 12 to 16.
#[test]
fn test_release_funds_as_v1_with_the_full_hook_account_cap() {
    // The hook program, its list, and what the list names.
    const HOOK_ACCOUNTS: usize = 32;
    const LISTED_ACCOUNTS: usize = HOOK_ACCOUNTS - 2;
    // The operator's release limit (`DEFAULT_CU_RELEASE_FUNDS` in
    // indexer/src/operator/constants.rs); send_v1 itself allows 1.4M.
    const OPERATOR_RELEASE_COMPUTE_UNITS: u64 = 600_000;

    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    setup_hook_mint(&mut context, &mint.pubkey());
    let listed_accounts: Vec<Pubkey> = (0..LISTED_ACCOUNTS).map(|_| Pubkey::new_unique()).collect();
    let listed_metas: Vec<ExtraAccountMeta> = listed_accounts
        .iter()
        .map(|account| ExtraAccountMeta::new_with_pubkey(account, false, false).unwrap())
        .collect();
    set_extra_account_meta_list(&mut context, &mint.pubkey(), &listed_metas);
    let mut hook_accounts: Vec<AccountMeta> = listed_accounts
        .iter()
        .map(|account| AccountMeta::new_readonly(*account, false))
        .collect();
    hook_accounts.push(AccountMeta::new_readonly(HOOK_FIXTURE_PROGRAM_ID, false));
    hook_accounts.push(AccountMeta::new_readonly(
        get_extra_account_metas_address(&mint.pubkey(), &HOOK_FIXTURE_PROGRAM_ID),
        false,
    ));
    assert_eq!(hook_accounts.len(), HOOK_ACCOUNTS);

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed for a transfer-hook mint");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    set_token_2022_with_hook_account(&mut context, &user_ata, &mint.pubkey(), &user.pubkey(), 0);
    set_token_2022_with_hook_account(
        &mut context,
        &instance_ata,
        &mint.pubkey(),
        &instance_pda,
        DEPOSIT_AMOUNT,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .add_remaining_accounts(&hook_accounts)
        .instruction();

    let metadata = context
        .send_v1(&[instruction], &[&operator])
        .expect("ReleaseFunds as v1 with the full hook cap should succeed");
    assert!(
        metadata.compute_units_consumed <= OPERATOR_RELEASE_COMPUTE_UNITS,
        "the release used {} units, over the operator's limit",
        metadata.compute_units_consumed
    );

    // Source, mint, destination, authority and the list, then what it names.
    let hook_log = format!("hook accounts: {}", 5 + LISTED_ACCOUNTS);
    assert!(
        metadata.logs.iter().any(|log| log.contains(&hook_log)),
        "the hook should see every listed account"
    );
    assert_eq!(get_token_balance(&mut context, &user_ata), RELEASE_AMOUNT);
    assert_nonce_consumed(
        &mut context,
        &withdrawal_bitmap_pda,
        TRANSACTION_NONCE,
        true,
    );
}

// The release leg is where a hostile hook has the most to gain: the escrow
// signs it, and the operator's payer wallet is hot. The mint names that
// payer as a signer-bearing extra and the fixture tries to drain it. Both
// the program's signer strip and Token-2022 stop it.
#[test]
fn test_release_funds_rejects_signer_bearing_hook_extra() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let attacker = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();
    let victim = context.payer.pubkey();

    setup_malicious_hook_mint(&mut context, &mint.pubkey(), &victim, &attacker.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed for a transfer-hook mint");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    set_token_2022_with_hook_account(&mut context, &user_ata, &mint.pubkey(), &user.pubkey(), 0);
    set_token_2022_with_hook_account(
        &mut context,
        &instance_ata,
        &mint.pubkey(),
        &instance_pda,
        DEPOSIT_AMOUNT,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .add_remaining_accounts(&malicious_hook_extras(
            &mint.pubkey(),
            &victim,
            &attacker.pubkey(),
        ))
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert!(
        result.is_err(),
        "a hook abusing a forwarded signer must not settle"
    );
    assert_eq!(
        context
            .get_account(&attacker.pubkey())
            .map(|account| account.lamports)
            .unwrap_or(0),
        0,
        "the attacker must receive nothing"
    );
    // The release reverted, so the nonce is still spendable.
    assert_nonce_consumed(
        &mut context,
        &withdrawal_bitmap_pda,
        TRANSACTION_NONCE,
        false,
    );
}

// Proves the Memo CPI fired. Token-2022 accepts the memo only as the transfer's
// immediately preceding sibling, so a client-side top-level memo would not do.
const MEMO_LOG: &str = "Program MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr invoke";

// A user can enable required memos on their own ATA. Before this the release was
// unrecoverable for them; now the program emits the memo itself and it lands.
#[test]
fn test_release_funds_token_2022_memo_required_destination() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint_2022_basic(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );
    // Swap the plain user ATA for one demanding a memo on every incoming transfer.
    set_token_2022_with_memo_account(
        &mut context,
        &user_ata,
        &mint.pubkey(),
        &user.pubkey(),
        0,
        false,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let metadata = context
        .send_transaction_with_signers_with_transaction_result(
            instruction,
            &[&operator],
            false,
            None,
        )
        .expect("ReleaseFunds to a memo-required ATA should succeed");

    assert!(
        metadata.logs.iter().any(|log| log.contains(MEMO_LOG)),
        "the program must CPI the Memo program before the transfer"
    );
    assert_eq!(get_token_balance(&mut context, &user_ata), RELEASE_AMOUNT);
}

// The memo slot is validated only on the path that uses it, so a memo-required
// destination with the wrong program there must revert instead of transferring.
#[test]
fn test_release_funds_memo_required_wrong_memo_program_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint_2022_basic(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
        0,
        DEPOSIT_AMOUNT,
    );
    set_token_2022_with_memo_account(
        &mut context,
        &user_ata,
        &mint.pubkey(),
        &user.pubkey(),
        0,
        false,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        // Anything but the Memo program in the slot the memo path reaches for.
        .memo_program(ATA_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INCORRECT_PROGRAM_ID_ERROR);
    assert_eq!(
        get_token_balance(&mut context, &user_ata),
        0,
        "nothing may move when the memo cannot be emitted"
    );
}

// Memo and transfer hook on the same release: the memo CPI must not disturb the
// hook extras trailing the fixed accounts, and both must run.
#[test]
fn test_release_funds_token_2022_memo_with_transfer_hook() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    setup_hook_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed for a transfer-hook mint");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let user_ata = get_associated_token_address_with_program_id(
        &user.pubkey(),
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    let instance_ata = get_associated_token_address_with_program_id(
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_2022_PROGRAM_ID,
    );
    // The destination carries both extensions; the escrow side only the hook.
    set_token_2022_with_memo_account(
        &mut context,
        &user_ata,
        &mint.pubkey(),
        &user.pubkey(),
        0,
        true,
    );
    set_token_2022_with_hook_account(
        &mut context,
        &instance_ata,
        &mint.pubkey(),
        &instance_pda,
        DEPOSIT_AMOUNT,
    );

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_pda, &mint.pubkey());
    let (event_authority_pda, _) = find_event_authority_pda();
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_2022_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .add_remaining_accounts(&hook_extras_for_mint(&mint.pubkey()))
        .instruction();

    let metadata = context
        .send_transaction_with_signers_with_transaction_result(
            instruction,
            &[&operator],
            false,
            None,
        )
        .expect("ReleaseFunds through a memo-required hook mint should succeed");

    assert!(
        metadata.logs.iter().any(|log| log.contains(MEMO_LOG)),
        "the memo must still be emitted on a hook mint"
    );
    let hook_runs = metadata
        .logs
        .iter()
        .filter(|log| log.contains(HOOK_LOG))
        .count();
    assert_eq!(hook_runs, 1, "the hook must run exactly once");
    assert_eq!(get_token_balance(&mut context, &user_ata), RELEASE_AMOUNT);
}

#[test]
fn test_release_funds_whitelist_listed_destination_succeeds() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        true,
    )
    .expect("ReleaseFunds to a listed destination should succeed");
}

#[test]
fn test_release_funds_whitelist_unlisted_destination_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (withdrawer_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &withdrawer.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);
    let (user_allowed_wallet_pda, _) = find_allowed_wallet_pda(&instance_pda, &user.pubkey());

    // The withdrawer is listed, so only the destination's missing entry can refuse it.
    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, WALLET_NOT_ALLOWED_ERROR);
}

#[test]
fn test_release_funds_whitelist_other_wallets_pda_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let other_wallet = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");
    let (other_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &other_wallet.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    // The withdrawer passes, so the wrong entry in the destination slot is what fails.
    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(other_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_ALLOWED_WALLET_PDA_ERROR);
}

#[test]
fn test_release_funds_whitelist_removed_destination_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();
    let second_nonce = TRANSACTION_NONCE + 1;

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT * 2,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");
    let (withdrawer_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &withdrawer.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    )
    .expect("ReleaseFunds while listed should succeed");

    assert_get_or_remove_allowed_wallet(&mut context, &admin, &instance_pda, &user.pubkey(), false)
        .expect("RemoveAllowedWallet should succeed");

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    // The withdrawer is still listed, so only the destination's closed entry can refuse it.
    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(second_nonce)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, WALLET_NOT_ALLOWED_ERROR);
}

// The channel lets a withdrawal name any destination, so a removed wallet must not
// get funds out by sending them to a listed one.
#[test]
fn test_release_funds_whitelist_unlisted_withdrawer_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);
    let (withdrawer_allowed_wallet_pda, _) =
        find_allowed_wallet_pda(&instance_pda, &withdrawer.pubkey());

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, WALLET_NOT_ALLOWED_ERROR);
}

#[test]
fn test_release_funds_whitelist_listed_withdrawer_to_other_listed_destination_succeeds() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");
    let (withdrawer_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &withdrawer.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    context
        .send_transaction_with_signers(instruction, &[&operator])
        .expect("ReleaseFunds between listed wallets should succeed");

    assert_eq!(get_token_balance(&mut context, &user_ata), RELEASE_AMOUNT);
}

#[test]
fn test_release_funds_whitelist_other_wallets_pda_in_withdrawer_slot_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    // The destination's entry stands in for the unlisted withdrawer's.
    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_ALLOWED_WALLET_PDA_ERROR);
}

// An entry blocked for withdrawals refuses the wallet that withdrew, even to a listed
// destination.
#[test]
fn test_release_funds_whitelist_withdrawals_blocked_withdrawer_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");
    let (withdrawer_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &withdrawer.pubkey(),
        false,
        true,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, WALLET_NOT_ALLOWED_ERROR);
}

#[test]
fn test_release_funds_whitelist_withdrawals_blocked_destination_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let withdrawer = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        true,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");
    let (withdrawer_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &withdrawer.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(withdrawer_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(withdrawer.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, WALLET_NOT_ALLOWED_ERROR);
}

// ReleaseFunds reads only the withdrawal flag of an entry, so blocking deposits leaves
// withdrawals open, for both the withdrawer and the destination.
#[test]
fn test_release_funds_whitelist_deposits_blocked_entry_can_withdraw() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        true,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    )
    .expect("ReleaseFunds for a wallet blocked only for deposits should succeed");
}

// Whitelisting only deposits leaves releases open to every wallet.
#[test]
fn test_release_funds_whitelist_deposits_only_allows_unlisted_release() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, true, false, false)
        .expect("SetWhitelistEnabled should succeed");

    assert_get_or_release_funds(
        &mut context,
        &operator,
        &instance_pda,
        &operator_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        RELEASE_AMOUNT,
        &user.pubkey(),
        TRANSACTION_NONCE,
        false,
    )
    .expect("ReleaseFunds for an unlisted wallet should succeed with only deposits whitelisted");
}

// An operator that derives the entry address wrongly passes an empty account. That
// must read as the wrong account, not as an unlisted wallet, or a derivation bug would
// refuse every release as an expected whitelist refusal.
#[test]
fn test_release_funds_whitelist_empty_wrong_account_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);
    let wrong_account = Pubkey::new_unique();

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(user_allowed_wallet_pda)
        .withdrawer_allowed_wallet_pda(wrong_account)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_ALLOWED_WALLET_PDA_ERROR);
}

// The destination slot is checked on its own, after the withdrawer's.
#[test]
fn test_release_funds_whitelist_empty_wrong_destination_account_rejected() {
    let mut context = TestContext::new();
    let admin = Keypair::new();
    let operator = Keypair::new();
    let user = Keypair::new();
    let mint = Keypair::new();
    let instance_seed = Keypair::new();

    set_mint(&mut context, &mint.pubkey());

    let (instance_pda, _) =
        assert_get_or_create_instance(&mut context, &admin, &instance_seed, false, false)
            .expect("CreateInstance should succeed");

    let (allowed_mint_pda, _) = assert_get_or_allow_mint(
        &mut context,
        &admin,
        &instance_pda,
        &mint.pubkey(),
        false,
        false,
    )
    .expect("AllowMint should succeed");

    let (operator_pda, _) = assert_get_or_add_operator(
        &mut context,
        &admin,
        &instance_pda,
        &operator.pubkey(),
        false,
        false,
    )
    .expect("AddOperator should succeed");

    let (user_ata, instance_ata) = setup_test_balances(
        &mut context,
        &user,
        &instance_pda,
        &mint.pubkey(),
        &TOKEN_PROGRAM_ID,
        0,
        RELEASE_AMOUNT,
    );

    assert_get_or_set_whitelist_enabled(&mut context, &admin, &instance_pda, false, true, false)
        .expect("SetWhitelistEnabled should succeed");
    let (user_allowed_wallet_pda, _) = assert_get_or_add_allowed_wallet(
        &mut context,
        &admin,
        &instance_pda,
        &user.pubkey(),
        false,
        false,
        false,
    )
    .expect("AddOrUpdateAllowedWallet should succeed");

    context
        .airdrop_if_required(&operator.pubkey(), 1_000_000_000)
        .unwrap();

    let (event_authority_pda, _) = find_event_authority_pda();
    let (withdrawal_bitmap_pda, _) = find_withdrawal_bitmap_pda(&instance_pda);
    let wrong_account = Pubkey::new_unique();

    let instruction = ReleaseFundsBuilder::new()
        .payer(context.payer.pubkey())
        .operator(operator.pubkey())
        .instance(instance_pda)
        .withdrawal_bitmap(withdrawal_bitmap_pda)
        .operator_pda(operator_pda)
        .mint(mint.pubkey())
        .allowed_mint(allowed_mint_pda)
        .user_ata(user_ata)
        .instance_ata(instance_ata)
        .token_program(TOKEN_PROGRAM_ID)
        .associated_token_program(ATA_PROGRAM_ID)
        .event_authority(event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(wrong_account)
        .withdrawer_allowed_wallet_pda(user_allowed_wallet_pda)
        .amount(RELEASE_AMOUNT)
        .user(user.pubkey())
        .transaction_nonce(TRANSACTION_NONCE)
        .withdrawer(user.pubkey())
        .instruction();

    let result = context.send_transaction_with_signers(instruction, &[&operator]);

    assert_program_error(result, INVALID_ALLOWED_WALLET_PDA_ERROR);
}
