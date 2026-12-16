# Escrow Program — Test Coverage Analysis

> This is a **semantic coverage estimate** produced by analyzing test assertions
> against the program's testable surface. It is not instrumented line coverage —
> Solana SBF programs do not support LLVM coverage instrumentation.

## Summary

| Category                      | Coverage     | Details                                                        |
| ----------------------------- | ------------ | -------------------------------------------------------------- |
| Instruction handlers          | 100% (9/9)   | All handlers have success + error tests                        |
| Account validation paths      | 95% (19/20)  | Signer, PDA, owner, mutability, ATA program, system program    |
| Business logic error branches | 93% (14/15)  | Nonce replay, balance verification, Token2022 extensions       |
| Custom error codes exercised  | 100% (13/13) | All custom errors tested                                       |
| State & trait coverage (unit) | 100% (14/14) | Instruction data parsing for all handlers                      |
| Event coverage                | 100% (9/9)   | All events emitted in integration tests                        |
| Security edge cases           | 100% (14/14) | Double-spend, foreign bitmap, Token2022, generation boundaries |
| **Overall (risk-weighted)**   | **~95%**     |                                                                |

> The percentages above predate the SMT-to-bitmap migration and have not been
> re-derived against the current surface. The inventory below is accurate.

## Test Inventory

**95 unit tests** (instruction data parsing, state serialization, error ABI, event encoding, bitmap logic) + **229 integration tests** (end-to-end behavior). The confidential tests use real proofs against mainnet's Token-2022 v11.1.0, which `TestContext` loads from `core/precompiles/`.

### CreateInstance (6 integration tests)

- `test_create_instance_success` — happy path; also asserts the withdrawal bitmap is created on generation 0 with every bit clear
- `test_create_instance_duplicate` — duplicate creation fails
- `test_create_instance_invalid_pda` — wrong instance PDA rejected
- `test_create_instance_invalid_admin_not_signer` — unsigned admin rejected
- `test_create_instance_invalid_event_authority` — invalid event authority PDA
- `test_create_instance_invalid_system_program` — wrong system program address

### AllowMint (14 integration tests)

- `test_allow_mint_success` — SPL Token mint
- `test_allow_mint_twice_repins_instead_of_failing` — since BlockMint stopped closing the PDA, a second AllowMint re-pins the profile and re-opens both gates; expires the blockhash so the second transaction is not dropped as a replay
- `test_allow_mint_invalid_pda` — wrong PDA rejected
- `test_allow_mint_zero_fee_and_minimum_accepted` — a zero `withdraw_fee`, `min_withdraw_amount` and `min_deposit_amount` are allowed and create the AllowedMint PDA
- `test_allow_mint_event_records_fee_and_minimums` — the emitted 99-byte `AllowMintEvent` carries all three values from the instruction data, and `confidential_only` 0 for a plain mint
- `test_allow_mint_event_flags_a_confidential_mint_burn_mint` — a ConfidentialMintBurn mint's event carries `confidential_only` 1
- `test_allow_mint_native_mint_rejected` — the spl-token native mint is rejected with InvalidMint, and with InvalidAccountOwner under a token program that does not own it
- `test_allow_mint_invalid_admin_not_signer` — unsigned admin rejected
- `test_allow_mint_invalid_admin` — wrong admin rejected
- `test_allow_mint_invalid_instance_account_owner` — wrong owner rejected
- `test_allow_mint_token_2022_basic_success` — Token2022 mint allowed
- `test_allow_mint_token_2022_permanent_delegate_accepted` — permanent-delegate Token-2022 mint allowed; drain detection is enforced by the operator at withdrawal time
- `test_allow_mint_token_2022_pausable_accepted` — pausable Token-2022 mint allowed; pause state is enforced by the operator at withdrawal time
- `test_allow_mint_token_2022_transfer_hook_allowed` — hook mints are allowlistable, and the escrow ATA the CPI creates carries `TransferHookAccount`

### BlockMint (12 integration tests)

- `test_block_mint_success` — happy path; the PDA survives with both gates set
- `test_block_mint_allowed_mint_not_found` — nonexistent mint fails
- `test_block_mint_invalid_pda` — wrong PDA rejected
- `test_block_mint_invalid_admin_not_signer` — unsigned admin rejected
- `test_block_mint_invalid_admin` — wrong admin rejected
- `test_block_mint_invalid_instance_account_owner` — wrong owner rejected
- `test_block_mint_mismatched_mint` — PDA/mint mismatch rejected
- `test_block_mint_prevents_deposit` — a deposit-blocked mint fails a subsequent deposit with DepositsBlockedForMint
- `test_block_unblock_keeps_min_deposit_amount` — BlockMint rewrites the whole AllowedMint, so after block and unblock a deposit under the AllowMint minimum still fails with BelowMinimumDeposit
- `test_allow_block_allow_cycle` — a mint can be re-allowed after being blocked; deposit succeeds once re-allowed
- `test_block_mint_deposits_only_still_allows_release` — blocking deposits leaves already-escrowed funds withdrawable
- `test_block_mint_withdrawals_prevents_release` — the withdrawal gate alone rejects a release with WithdrawalsBlockedForMint

### AddOperator (6 integration tests)

- `test_add_operator_success` — happy path
- `test_add_operator_duplicate` — duplicate operator fails
- `test_add_operator_invalid_pda` — wrong PDA rejected
- `test_add_operator_invalid_admin_not_signer` — unsigned admin rejected
- `test_add_operator_invalid_admin` — wrong admin rejected
- `test_add_operator_invalid_instance_account_owner` — wrong owner rejected

### RemoveOperator (6 integration tests)

- `test_remove_operator_success` — happy path with rent reclamation
- `test_remove_operator_nonexistent` — nonexistent operator fails
- `test_remove_operator_invalid_admin_not_signer` — unsigned admin rejected
- `test_remove_operator_invalid_admin` — wrong admin rejected
- `test_remove_operator_invalid_instance_account_owner` — wrong owner rejected
- `test_remove_operator_prevents_release_funds` — once an operator PDA is closed, release_funds using that PDA fails with InvalidAccountData

### AddOrUpdateAllowedWallet (6 integration tests)

- `test_add_or_update_allowed_wallet_success` — happy path; the AllowedWallet PDA stores its bump and both blocked flags
- `test_add_or_update_allowed_wallet_updates_existing` — a second call rewrites the flags in place, keeping the bump and the rent
- `test_add_or_update_allowed_wallet_both_blocked_rejected` — InvalidInstructionData and no account created; an entry blocked both ways equals no entry
- `test_add_or_update_allowed_wallet_invalid_pda` — an address that is not the wallet's PDA is rejected with InvalidAllowedWalletPda
- `test_add_or_update_allowed_wallet_invalid_admin_not_signer` — unsigned admin rejected
- `test_add_or_update_allowed_wallet_invalid_admin` — wrong admin rejected

### RemoveAllowedWallet (5 integration tests)

- `test_remove_allowed_wallet_success` — happy path with rent reclamation
- `test_remove_allowed_wallet_nonexistent` — an unlisted wallet fails with InvalidAccountData
- `test_remove_allowed_wallet_invalid_admin` — wrong admin rejected
- `test_remove_allowed_wallet_invalid_admin_not_signer` — unsigned admin rejected
- `test_remove_allowed_wallet_other_wallets_pda_rejected` — another listed wallet's entry cannot be closed in its place; InvalidAllowedWalletPda

### SetWhitelistEnabled (5 integration tests)

- `test_set_whitelist_enabled_is_absolute` — enabling both twice leaves them on, so the flags are set rather than toggled, then disabling turns them off; a new instance starts with both off
- `test_set_whitelist_enabled_flags_are_independent` — either flag can be on while the other is off
- `test_set_whitelist_enabled_grows_a_0_1_0_instance` — a 67-byte 0.1.0 instance grows to the current length at version 2, rent-exempt, with the flags set
- `test_set_whitelist_enabled_invalid_admin` — wrong admin rejected
- `test_set_whitelist_enabled_invalid_admin_not_signer` — unsigned admin rejected

### SetNewAdmin (8 integration tests)

- `test_set_new_admin_success` — happy path
- `test_set_new_admin_invalid_current_admin_not_signer` — unsigned current admin
- `test_set_new_admin_invalid_current_admin` — wrong admin rejected
- `test_set_new_admin_invalid_instance_account_owner` — wrong owner rejected
- `test_set_new_admin_invalid_new_admin_not_signer` — new admin must sign
- `test_set_new_admin_old_admin_locked_out` — after transfer, old admin's allow_mint attempt is rejected with InvalidAdmin
- `test_set_new_admin_existing_operators_still_valid` — operator PDAs are keyed to the instance, not the admin; they remain valid after an admin change
- `test_set_new_admin_keeps_a_0_1_0_instance_at_its_length` — a 0.1.0 instance takes the new admin and stays 67 bytes

### Deposit (41 integration tests)

The whitelist tests below turn on only the deposit flag.

- `test_deposit_success` — happy path
- `test_deposit_into_a_0_1_0_instance_succeeds` — a 0.1.0 instance reads with the whitelist off and takes deposits
- `test_deposit_with_recipient` — optional recipient parameter
- `test_deposit_insufficient_funds` — insufficient balance error
- `test_deposit_mint_not_allowed` — unapproved mint rejected
- `test_deposit_invalid_instruction_data_too_short` — malformed data
- `test_deposit_not_enough_accounts` — missing accounts
- `test_deposit_token_2022_basic_success` — Token2022 deposit
- `test_deposit_token_2022_transfer_hook_forwards_extras` — the hook runs exactly once and sees every account its `ExtraAccountMetaList` declares
- `test_deposit_token_2022_transfer_hook_without_extras_fails` — omitting the extras fails the transfer rather than skipping the hook
- `test_deposit_rejects_signer_bearing_hook_extra` — a hostile `ExtraAccountMetaList` names the fee payer as a signer extra; the stripped signer bit leaves the hook's drain CPI unsigned, so the deposit reverts and the attacker gets nothing
- `test_deposit_token_2022_transfer_fee_success` — the escrow credits the measured balance delta, so the depositor is credited net of the fee
- `test_deposit_rejects_zero_amount` — ZeroAmount; SPL Token accepts a zero transfer, so without the guard an empty ATA emits free DepositEvents
- `test_deposit_rejects_zero_received_amount` — ZeroAmount; a 1-unit deposit on a 1% fee mint lands nothing, so the received amount is checked too
- `test_deposit_below_minimum_rejected_at_minimum_lands` — BelowMinimumDeposit one unit under the AllowMint minimum; exactly the minimum lands
- `test_deposit_minimum_repriced_by_reallow` — a re-allow with a lower minimum admits a deposit the first AllowMint rejected
- `test_deposit_below_minimum_net_of_transfer_fee_rejected` — BelowMinimumDeposit; a request of exactly the minimum on a 1% fee mint lands 990 of 1_000, so the check is on the received amount
- `test_deposit_invalid_associated_token_program` — wrong ATA program rejected
- `test_multiple_depositors_same_instance` — three users deposit to same instance
- `test_deposit_wrong_user_ata` — passing another user's ATA as the user_ata is rejected with InvalidInstructionData
- `test_deposit_wrong_instance_ata` — passing an instance ATA for a different mint is rejected with InvalidInstructionData
- `test_deposit_rejected_after_mint_decimals_change` — MintProfileChanged; TransferChecked cannot catch this since it validates the decimals it is handed against the mint itself
- `test_deposit_rejected_after_mint_token_program_change` — MintProfileChanged; the ATAs for the new program are left uncreated, so this also pins the check running before `validate_ata`
- `test_deposit_rejected_after_mint_gains_extension` — MintProfileChanged; decimals, token program and freeze authority all still match, so only the extension bitmask can catch the recreate
- `test_deposit_rejected_after_mint_gains_freeze_authority` — MintProfileChanged; a freeze authority cannot be re-enabled once revoked, so gaining one means a recreate
- `test_deposit_succeeds_after_freeze_authority_revoked` — the other direction; revoking leaves the mint strictly safer and must not strand deposits, so tightening the check into an equality breaks this
- `test_deposit_succeeds_after_mint_gains_metadata` — an issuer writing metadata onto a live mint is routine, not a recreate; dropping the metadata and group bits from the exemption mask breaks this
- `test_deposit_token_2022_memo_required_instance_ata_fails` — a deposit into an instance ATA carrying `MemoTransfer` fails, since `Deposit` emits no memo
- `test_deposit_whitelist_listed_user_succeeds` — with no recipient the depositor is also the credited wallet, so being listed is enough
- `test_deposit_whitelist_unlisted_user_rejected` — WalletNotAllowed
- `test_deposit_whitelist_listed_user_and_recipient_succeeds` — both wallets listed
- `test_deposit_whitelist_unlisted_recipient_rejected` — a listed depositor cannot credit an unlisted recipient
- `test_deposit_whitelist_unlisted_user_with_listed_recipient_rejected` — a listed recipient does not vouch for the funding wallet
- `test_deposit_whitelist_other_wallets_pda_rejected` — another listed wallet's entry in either slot is rejected with InvalidAllowedWalletPda
- `test_deposit_whitelist_removed_user_rejected` — removing an entry blocks the next deposit
- `test_deposit_whitelist_deposits_blocked_user_rejected` — an entry blocked for deposits refuses the funding wallet, even with a listed recipient
- `test_deposit_whitelist_deposits_blocked_recipient_rejected` — an entry blocked for deposits refuses the credited wallet
- `test_deposit_whitelist_withdrawals_blocked_entry_can_deposit` — Deposit reads only the deposit flag of an entry
- `test_deposit_whitelist_withdrawals_only_allows_unlisted_user` — whitelisting only withdrawals leaves deposits open
- `test_deposit_whitelist_empty_wrong_account_rejected` — an empty account at the wrong address in a listed wallet's slot is InvalidAllowedWalletPda, not WalletNotAllowed
- `test_deposit_whitelist_empty_wrong_recipient_account_rejected` — the same in the recipient slot, which is checked after the user's

### ReleaseFunds (40 integration tests)

- `test_release_funds_success` — happy path; asserts the nonce bit is consumed
- `test_release_funds_from_a_0_1_0_instance_succeeds` — a 0.1.0 instance reads with the whitelist off and releases
- `test_release_funds_insufficient_funds` — insufficient balance error
- `test_release_funds_not_operator` — wrong operator rejected
- `test_release_funds_invalid_instruction_data_too_short` — malformed data
- `test_release_funds_operator_not_signer` — unsigned operator rejected
- `test_release_funds_bitmap_tracks_many_nonces` — nonces spread across many bitmap bytes, interleaved with replays; setting a later bit must not free an earlier one
- `test_release_funds_with_bitmap_rotation` — full generation lifecycle across a rotation
- `test_release_funds_nonce_zero_boundary` — nonce=0, the first bit of the first byte
- `test_release_funds_last_nonce_in_generation` — nonce 65535, the last bit of the last byte
- `test_release_funds_nonce_from_future_generation_rejected` — a fresh instance refuses nonces from later generations, before any rotation
- `test_release_funds_zero_amount_consumes_nonce` — a zero-amount release still burns its nonce
- `test_release_funds_foreign_bitmap_rejected` — another instance's bitmap is rejected; neither bitmap records the nonce and no funds move
- `test_release_funds_rotation_frees_same_bit_position` — nonce N and N+65536 map to the same bit; the second must succeed after a rotation
- `test_double_spend_same_nonce_after_bitmap_rotation` — a previous-generation nonce stays closed even though rotation cleared its bit
- `test_double_spend_bitmap_rejects_used_nonce` — replay within a generation rejected by the bit alone
- `test_double_spend_sequential_releases_then_replay` — three neighbouring nonces in one byte, then a replay of the first
- `test_release_funds_wrong_user_ata` — passing another user's ATA as user_ata while keeping the correct user pubkey in instruction data is rejected with InvalidInstructionData
- `test_release_funds_to_instance_rejected` — InvalidRecipient; otherwise a self-transfer that spends the nonce and moves nothing
- `test_release_funds_full_balance` — releasing the entire deposited balance succeeds and leaves the instance ATA at zero
- `test_release_funds_token_2022_transfer_fee_success` — escrow is debited the full release amount and the user receives it minus the fee, so the fee falls on the user, not the escrow
- `test_release_funds_token_2022_transfer_hook_forwards_extras` — the hook runs once on the way out of escrow and the nonce is consumed
- `test_release_funds_as_v1_with_the_full_hook_account_cap` — a v1 release, as the operator sends it, carries all 32 hook accounts and the hook sees every listed one
- `test_release_funds_rejects_signer_bearing_hook_extra` — the release leg of the signer-strip guard, where the escrow PDA is the transfer authority; the release reverts and the nonce stays spendable
- `test_release_funds_token_2022_memo_required_destination` — a destination ATA carrying `MemoTransfer` is released to, with the memo CPI emitted as the transfer's preceding sibling
- `test_release_funds_token_2022_memo_with_transfer_hook` — memo and transfer hook on one release, so the memo sibling and the forwarded hook extras coexist
- `test_release_funds_memo_required_wrong_memo_program_rejected` — the memo program account is only address-checked on the memo path; a wrong one there is rejected

The whitelist tests below turn on only the withdrawal flag, except where noted.

- `test_release_funds_whitelist_listed_destination_succeeds` — happy path with withdrawals whitelisted
- `test_release_funds_whitelist_unlisted_destination_rejected` — a listed withdrawer cannot release to an unlisted destination; WalletNotAllowed
- `test_release_funds_whitelist_other_wallets_pda_rejected` — another listed wallet's entry is rejected with InvalidAllowedWalletPda
- `test_release_funds_whitelist_removed_destination_rejected` — removing an entry blocks the next release to it, even from a listed withdrawer
- `test_release_funds_whitelist_unlisted_withdrawer_rejected` — an unlisted wallet cannot get funds out by naming a listed destination; WalletNotAllowed
- `test_release_funds_whitelist_listed_withdrawer_to_other_listed_destination_succeeds` — withdrawer and destination differ and both are listed
- `test_release_funds_whitelist_other_wallets_pda_in_withdrawer_slot_rejected` — the destination's entry in the withdrawer slot is rejected with InvalidAllowedWalletPda
- `test_release_funds_whitelist_withdrawals_blocked_withdrawer_rejected` — an entry blocked for withdrawals refuses the withdrawer, even to a listed destination
- `test_release_funds_whitelist_withdrawals_blocked_destination_rejected` — an entry blocked for withdrawals refuses the destination
- `test_release_funds_whitelist_deposits_blocked_entry_can_withdraw` — ReleaseFunds reads only the withdrawal flag of an entry
- `test_release_funds_whitelist_deposits_only_allows_unlisted_release` — deposit flag only; whitelisting only deposits leaves releases open
- `test_release_funds_whitelist_empty_wrong_account_rejected` — an empty account at the wrong address in a listed withdrawer's slot is InvalidAllowedWalletPda, so an operator derivation bug is not mistaken for a whitelist refusal
- `test_release_funds_whitelist_empty_wrong_destination_account_rejected` — the same in the destination slot, which is checked after the withdrawer's

### RotateBitmap (7 integration tests)

- `test_rotate_bitmap_success` — happy path
- `test_rotate_bitmap_as_v1` — a v1 rotation, as the operator sends it, advances the generation
- `test_rotate_bitmap_not_operator` — wrong operator rejected
- `test_rotate_bitmap_operator_not_signer` — unsigned operator rejected
- `test_rotate_bitmap_advances_generation` — two rotations advance the generation twice
- `test_rotate_bitmap_replay_with_stale_generation_rejected` — a replayed rotation carrying a stale expected generation cannot skip a generation
- `test_rotate_bitmap_foreign_bitmap_rejected` — another instance's bitmap is rejected and left on its own generation

### EmitEvent (2 integration tests)

- `test_emit_event_wrong_event_authority` — discriminator 228 routes to process_emit_event; any address other than the canonical event_authority PDA is rejected with InvalidEventAuthority
- `test_emit_event_no_accounts` — calling emit_event with an empty account list is rejected with NotEnoughAccountKeys

### ConfigureConfidentialAccount (9 integration tests)

- `test_configure_confidential_account_success` — escrow account carries the instance key, approved, confidential credits off and public credits on
- `test_configure_confidential_account_fee_mint` — a fee mint's escrow account also gets `ConfidentialTransferFeeAmount`
- `test_configure_confidential_account_manual_approval_mint_leaves_account_unapproved`
- `test_configure_confidential_account_rejects_non_admin`
- `test_configure_confidential_account_rejects_spl_token_program`
- `test_configure_confidential_account_rejects_mint_without_extension` — UnsupportedConfidentialMint
- `test_configure_confidential_account_rejects_fee_mint_without_confidential_fee_config` — a pre-v0.9 mint, written by hand
- `test_configure_confidential_account_rejects_recreated_mint` — MintProfileChanged, so a ConfidentialMintBurn added after AllowMint can't slip through
- `test_configure_confidential_account_twice_fails` — the key cannot change

### ConfidentialDeposit (17 integration tests)

- `test_confidential_deposit_inline_proofs` — the event's pending difference decrypts to the amount; credits are off again after
- `test_confidential_deposit_context_account_proofs`
- `test_confidential_deposit_onto_a_non_empty_pending_balance` — the second of two unapplied deposits reports only its own amount; the events carry credit counters 1 and 2
- `test_confidential_deposit_with_recipient`
- `test_confidential_deposit_direct_transfer_to_escrow_refused` — a confidential transfer outside the escrow finds credits off
- `test_confidential_deposit_unconfigured_escrow_rejected`
- `test_confidential_deposit_blocked_mint_rejected`
- `test_confidential_deposit_whitelist_unlisted_user_rejected`
- `test_confidential_deposit_whitelist_unlisted_recipient_rejected` — a listed user does not vouch for the recipient
- `test_confidential_deposit_whitelist_unlisted_user_with_listed_recipient_rejected` — a listed recipient does not vouch for the user
- `test_confidential_deposit_transfer_hook_forwards_extras`
- `test_confidential_deposit_rejects_signer_bearing_hook_extra` — a hook naming the payer as a signer cannot drain it
- `test_confidential_deposit_transfer_fee_net_amount` — net of the fee, with a negative low part
- `test_confidential_deposit_paused_mint_rejected` — Token-2022's MintPaused
- `test_confidential_deposit_frozen_user_account_rejected` — Token-2022's AccountFrozen
- `test_confidential_deposit_frozen_escrow_account_rejected` — Token-2022's AccountFrozen, though the escrow turned its credits on
- `test_confidential_deposit_cpi_guard_rejected` — Token-2022's CpiGuardTransferBlocked: the escrow spends from the user's account inside a CPI

### ConfidentialReleaseFunds (36 integration tests)

- `test_confidential_release_funds_inline_proofs` — the event amount decrypts to the release; nonce consumed
- `test_confidential_release_funds_context_account_proofs`
- `test_confidential_release_funds_nonce_replay_rejected` — fresh proofs, same nonce
- `test_confidential_release_funds_stale_proof_rejected` — StaleConfidentialBalance: an apply in between turns the proofs stale
- `test_confidential_release_funds_destination_credits_disabled_rejected` — RecipientCreditsDisabled
- `test_confidential_release_funds_destination_not_configured_rejected` — RecipientNotConfidential
- `test_confidential_release_funds_destination_missing_rejected` — RecipientNotConfidential for an account never created
- `test_confidential_release_funds_destination_not_approved_rejected` — RecipientNotApproved, manual-approval mint
- `test_confidential_release_funds_destination_pending_full_rejected` — the release taking the last pending slot lands, the next is RecipientPendingFull
- `test_confidential_release_funds_destination_frozen_rejected` — RecipientFrozen
- `test_confidential_release_funds_frozen_escrow_account_rejected` — Token-2022's AccountFrozen, which on a release now means the escrow's account
- `test_confidential_release_funds_destination_cpi_guard_accepted` — CpiGuard doesn't block incoming credits
- `test_confidential_release_funds_destination_key_changed_rejected` — RecipientKeyChanged
- `test_confidential_release_funds_resent_after_destination_change_reports_nonce_used` — the landed release sent again as is, with stale proofs and a destination refusing credits: every check runs after the nonce
- `test_confidential_release_funds_resent_after_account_closed_reports_nonce_used` — the user ATA check runs after the nonce too
- `test_confidential_release_funds_auditor_rotated_rejected` — StaleAuditorKey
- `test_confidential_release_funds_auditor_removed_rejected` — StaleAuditorKey: Token-2022 then expects the zero key
- `test_confidential_release_funds_paused_mint_rejected` — MintPaused
- `test_confidential_release_funds_mint_without_auditor` — proofs naming the zero key land
- `test_confidential_release_funds_misplaced_validity_proof_rejected` — the range proof at the validity offset is refused, not read
- `test_confidential_release_funds_foreign_validity_context_rejected` — a validity context the ZK program doesn't own
- `test_confidential_release_funds_uninitialized_validity_context_rejected` — a full-size zeroed context is refused by its proof type, not read as zero keys
- `test_confidential_release_funds_short_validity_context_rejected` — a context shorter than its header is an error, not a panic
- `test_confidential_release_funds_validity_proof_for_another_program_rejected` — a copy of the validity proof addressed to another program
- `test_confidential_release_funds_memo_required_destination`
- `test_confidential_release_funds_not_operator_rejected`
- `test_confidential_release_funds_to_instance_rejected` — InvalidRecipient instead of Token-2022's credits-disabled error
- `test_confidential_release_funds_blocked_withdrawals_rejected`
- `test_confidential_release_funds_whitelist_requires_withdrawer_and_user` — listing only one of the two is refused
- `test_confidential_release_funds_transfer_hook_forwards_extras`
- `test_confidential_release_funds_hook_refusing_u64_max_settled_publicly` — the hook blocks the confidential release; `MoveToPublic` then `ReleaseFunds` settle the same nonce
- `test_confidential_release_funds_transfer_fee` — the escrow pays the whole amount, the user receives it net of the fee
- `test_confidential_release_funds_mixed_proofs` — equality inline, validity in the first context account: the event amount is read from it by position
- `test_confidential_release_funds_transfer_fee_hook_context_account_proofs` — the most accounts: fee, five context accounts and the 32 hook accounts the escrow allows, the most its CPI can carry (41 of the 42 it allows)
- `test_confidential_release_funds_transfer_fee_hook_inline_proofs` — fee, a 3-account hook and five inline proofs: 3,844 of 4,096 bytes, room for about 7 more hook accounts
- `test_confidential_mint_burn_mint_deposits_applies_and_releases` — a ConfidentialMintBurn escrow configures, takes a confidential deposit, applies and releases, while Token-2022 refuses its `MoveToPublic` (IllegalMintBurnConversion); the user's balance is written directly, since public mint and Deposit are refused

### ApplyPendingBalance (6 integration tests)

- `test_apply_pending_balance_success` — available and its AES copy hold the applied amount
- `test_apply_pending_balance_late_credit_recovered_by_release` — applied anyway; the event carries the full applied pending and its credit count while the AES copy lags, and a release proved from that count writes a correct copy
- `test_apply_pending_balance_not_operator_rejected`
- `test_apply_pending_balance_unconfigured_escrow_rejected`
- `test_apply_pending_balance_counts_deposits_and_moves` — three deposits and a move: the deposit events' amounts plus the move add up to the applied amount, the apply counts 4, and the deposit counters read 1, 3, 4
- `test_apply_pending_balance_clears_a_full_credit_counter` — at 65,536 credits a deposit is refused by Token-2022 and moves nothing; apply resets the counter and the next deposit lands

### MoveToConfidential (2 integration tests)

- `test_move_to_confidential_success` — public balance to pending; credits off again after
- `test_move_to_confidential_not_operator_rejected`

### MoveToPublic (3 integration tests)

- `test_move_to_public_inline_proofs`
- `test_move_to_public_context_account_proofs`
- `test_move_to_public_not_operator_rejected`

### Unit Tests (95 tests across processor and program modules)

**Instruction data parsing** (processor modules):

- `create_instance`: 4 tests (valid data, insufficient data, empty data, payload missing the bitmap bump)
- `allow_mint`: 3 tests (valid bump, fee and both minimums, payload missing the deposit minimum, empty data)
- `deposit`: 7 tests (with/without recipient, insufficient length, empty accounts, zero amount rejected before the accounts are read and so before the CPI, has_recipient flag set but recipient bytes absent)
- `release_funds`: 3 tests (valid data, insufficient length, empty accounts)
- `rotate_bitmap`: 1 test (empty accounts)
- `add_operator`: 2 tests (valid instruction data, empty instruction data)
- `set_whitelist_enabled`: 1 test (non-canonical flag byte rejected in either position)
- `add_or_update_allowed_wallet`: 1 test (non-canonical flag byte rejected in either position)
- `configure_confidential_account`: 3 tests (valid data, zero proof offset rejected, too short)
- `confidential_deposit`: 3 tests (with/without recipient, non-canonical recipient tag)
- `confidential_release_funds`: 2 tests (valid data, too short)
- `apply_pending_balance`: 2 tests (valid data, too short)
- `move_to_confidential`: 2 tests (zero amount rejected before the accounts, too short)
- `move_to_public`: 2 tests (valid data, zero amount rejected before the accounts)
- `shared/confidential_utils`: 4 tests (transfer fields parse, too short, Token-2022 proof order with and without a fee, context account count)

**Withdrawal bitmap logic** (`state/withdrawal_bitmap.rs`):

- 9 tests covering `consume_nonce` (replay rejected, neighbouring bits in one byte do not collide), `validate_generation` (accepts the whole current window, rejects the next generation, rejects the previous one after a rotation), `rotate` (clears bits and advances, rejects a stale expected generation, rejects overflow at u64::MAX), and `init` (rejects an already-initialized account without disturbing it, rejects an undersized account)

**State serialization and validation** (`state/`):

- `allowed_mint`: 8 tests (constructor stores bump and gates, serialize→deserialize roundtrip, wrong discriminator rejected, non-canonical gate byte rejected, empty data rejected, data too short rejected, profile comparison detects drift, profile comparison ignores issuer-addable extensions and a revoked freeze authority)
- `operator`: 5 tests (constructor stores bump, serialize→deserialize roundtrip, wrong discriminator rejected, empty data rejected, data too short rejected)
- `allowed_wallet`: 1 test (wrong discriminator rejected, so no other escrow account passes as a whitelist entry)
- `instance`: 7 tests (constructor, serialization roundtrip with length check and opposite whitelist flags, validate_admin succeeds for correct key, validate_admin returns InvalidAdmin for wrong key, wrong discriminator rejected on deserialization, a 0.1.0 instance reads with the whitelist off, a cut-short instance rejected)
- `discriminator`: 2 tests (all 19 valid instruction discriminator bytes accepted, unmapped bytes rejected)

**Error ABI stability** (`error.rs`):

- `test_error_codes_are_stable`: 1 test — asserts every `PrivateChannelEscrowProgramError` variant maps to its expected `Custom(N)` code; acts as an explicit lock against silent reordering that would break client SDKs and indexers

**Event encoding** (`events.rs`):

- 17 tests, one per event type (CreateInstance, AllowMint, BlockMint, AddOperator, RemoveOperator, SetNewAdmin, Deposit, ReleaseFunds, RotateBitmap, AddOrUpdateAllowedWallet, SetWhitelistEnabled, and the six confidential ones) — each verifies the discriminator byte, field values, serialized byte length, and the `EVENT_IX_TAG_LE` prefix. RemoveAllowedWallet shares the operator events' layout and is asserted emitted by the integration tests

## Documented Gaps

### Untested Edge Cases

- Generation overflow at u64::MAX is covered as a unit test on `WithdrawalBitmap::rotate`, but not end-to-end: driving an instance to that generation on-chain would take 2^64 rotations, so an integration test would need direct account state manipulation
