# Solana Private Channels Withdraw Program Overview

## Program ID

```
J231K9UEpS4y4KAPwGc4gsMNCjKFRMYcQBcjVW7vBhVi
```

The program runs on the channel, where Token-2022 (`TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`) is the only token program. It burns and transfers with Token-2022's unchecked `Burn` and `Transfer`, which channel mints allow because their only extension is `PermanentDelegate`. Token accounts, the treasury's included, are ATAs derived under Token-2022. The generated clients default `token_program` to Token-2022.

- [Instruction Details](#instruction-details)
- [Accounts](#accounts)
- [Treasury](#treasury)
- [Errors](#errors)

## Instructions

| Instruction | Description | Discriminator |
|-------------|-------------|---------------|
| [`WithdrawFunds`](#withdrawfunds) | Burns tokens from the user's token account and emits a withdrawal event with an optional destination | 0 |
| [`SetWithdrawConfig`](#setwithdrawconfig) | Creates or overwrites the mint's withdraw config: fee, minimum, treasury and confidential-only flag (mint authority only) | 1 |
| [`ConfidentialWithdrawFunds`](#confidentialwithdrawfunds) | `WithdrawFunds` whose release lands in the destination's confidential balance on Solana | 2 |

### Instruction Details

#### WithdrawFunds
Burns tokens from the user's token account and emits a `WithdrawFundsEvent` containing the amount and destination. The `destination` is metadata only — it does not route tokens. The indexer decodes the instruction data (not the log) and triggers the corresponding `ReleaseFunds` on Mainnet.

Before burning, it transfers the mint's fee from the same token account to the treasury's, so the balance must cover `amount + fee` or nothing happens. The fee is never reminted when a Solana release fails, so each retry of a withdrawal that cannot settle costs the user the fee. An `amount` below the mint's `min_withdraw_amount` fails with `AmountBelowMinimum` before anything moves, since every accepted withdrawal becomes its own Solana release. The treasury itself withdraws without the fee or the minimum. A mint whose fee is `0` charges nothing and never reads `treasury_token_account` (see the [zero-fee warning](ESCROW_INTERACTION_GUIDE.md#allowmint)). Read `treasury_token_account` from the [withdraw config](#withdrawconfig); a mint with no config cannot be withdrawn, whatever its fee. A mint whose config is `confidential_only` fails with `ConfidentialOnlyMint` before anything moves, the treasury included: its Solana mint has `ConfidentialMintBurn` and no public balance, so only `ConfidentialWithdrawFunds` can be released.

Discriminator: `0`

**Parameters:**
| Parameter | Type | Description |
|-----------|------|-------------|
| `amount` | u64 | Amount of tokens to burn |
| `destination` | Option&lt;Pubkey&gt; | Optional destination address recorded in the withdrawal event (defaults to user if omitted) |

**Events:**

The instruction emits a `WithdrawFundsEvent` via program log:

| Field | Type | Description |
|-------|------|-------------|
| `amount` | u64 | Amount of tokens burned |
| `destination` | Pubkey | Destination address for the withdrawal (user or specified destination) |

**Accounts:**
| Account | Name | Signer | Writable | Description |
|---------|------|--------|----------|-------------|
| 0 | `user` | ✓ | | User initiating the withdrawal |
| 1 | `mint` | | ✓ | Token mint |
| 2 | `token_account` | | ✓ | Source token account |
| 3 | `token_program` | | | Token program; must be the Token-2022 program id |
| 4 | `associated_token_program` | | | Associated token program |
| 5 | `withdraw_config` | | | Withdraw config PDA for the mint |
| 6 | `treasury_token_account` | | ✓ | Treasury token account the fee is paid to |

#### ConfidentialWithdrawFunds
> **Not for production right now.** See [why](runbooks/confidential_transfers.md) before using confidential transfers.

`WithdrawFunds` with the same parameters, accounts, fee, minimum and event, asking for a confidential release: the operator sends `ConfidentialReleaseFunds`, so the amount lands hidden in the destination's confidential pending balance on Solana. The amount is at most 2^48 - 1 base units, Token-2022's cap on one confidential transfer; a larger one fails before anything moves. The burn is public on the channel; only the Solana side is hidden.

The destination's Token-2022 account on Solana must exist, be configured for confidential transfers, be approved when the mint requires it, accept confidential credits, have room in its pending credit counter and not be frozen, or the operator parks the withdrawal (`destination_not_ready`). It is not a refund: the burn already happened, and an operator resolves the park by re-arming it, releasing it publicly (never on a confidential-only mint) or reminting. `scripts/devnet/src/bin/confidential_withdraw.rs` checks the destination first when `SOLANA_RPC_URL` is set.

Roll the withdraw indexer out before the program. The 0.1.0 indexer parses any unknown discriminator as nothing and moves on, so it would silently skip a `ConfidentialWithdrawFunds` and the user's burn would never be released. From this release the indexer allow-lists discriminators 0, 1 and 2 and fails the slot on any other, so a later instruction stops it instead.

Discriminator: `2`

#### SetWithdrawConfig
Creates the mint's withdraw config on first use and overwrites it on later calls whose `allow_mint_slot` is at or after the stored one. Only the mint authority can sign it, and the channel node also requires a configured admin signer. The operator sends it in every deposit mint transaction with the fee, minimum, confidential-only flag and slot of the escrow's latest `AllowMint` and its own admin as the treasury, so re-allowing a mint with new values reprices it from the next deposit on. Deposits land in any order, so a deposit built before a reprice carries an older `allow_mint_slot`; its write succeeds without changing the config, and the deposit still mints.

Every failure is a custom error or a builtin the operator does not retry on. The deposit transaction carries this instruction, and the operator treats `InvalidAccountData`, `UninitializedAccount` or `IncorrectProgramId` from it as a missing mint and retries forever.

Discriminator: `1`

**Parameters:**
| Parameter | Type | Description |
|-----------|------|-------------|
| `fee` | u64 | Fee in base units charged on top of each withdrawal. `0` is allowed and means no fee; see the [zero-fee warning](ESCROW_INTERACTION_GUIDE.md#allowmint) |
| `allow_mint_slot` | u64 | Slot of the `AllowMint` these values came from. A value older than the stored one leaves the config unchanged |
| `treasury` | Pubkey | Owner of the token account fees are paid to. Its Token-2022 ATA is derived and stored; the account itself may not exist yet |
| `min_withdraw_amount` | u64 | Smallest `amount` a withdrawal may burn. `0` means no minimum |
| `confidential_only` | bool | The Solana mint has `ConfidentialMintBurn`, from the `AllowMint` event; `WithdrawFunds` is refused |

**Accounts:**
| Account | Name | Signer | Writable | Description |
|---------|------|--------|----------|-------------|
| 0 | `authority` | ✓ | ✓ | Mint authority, also pays for the config |
| 1 | `mint` | | | Token mint |
| 2 | `withdraw_config` | | ✓ | Withdraw config PDA for the mint |
| 3 | `system_program` | | | System program |

## Accounts

#### WithdrawConfig
Seeds: `["withdraw_config", mint]`. 90 bytes, no discriminator (it is the program's only account type).

| Field | Type | Description |
|-------|------|-------------|
| `bump` | u8 | PDA bump |
| `fee` | u64 | Fee in base units charged on top of each withdrawal |
| `allow_mint_slot` | u64 | Slot of the `AllowMint` these values came from; orders later writes |
| `treasury` | Pubkey | Withdraws without the fee or the minimum |
| `treasury_token_account` | Pubkey | The treasury's ATA for this mint; fees are credited here |
| `min_withdraw_amount` | u64 | Smallest `amount` a withdrawal may burn, `0` for none |
| `confidential_only` | bool | Refuses `WithdrawFunds`; only `ConfidentialWithdrawFunds` works |

## Treasury

The treasury is the operator admin (`ADMIN_SIGNER`), the same key that pays Solana fees for `ReleaseFunds`. Collected fees sit in its channel ATA. It moves them out with an ordinary `WithdrawFunds`, for example `scripts/devnet/src/bin/withdraw.rs`, with no fee and no minimum, since collected fees can add up to less than it. On a confidential-only mint it uses `ConfidentialWithdrawFunds` instead, to a Solana account configured for confidential transfers. The exemption goes with the configured treasury, so once a rotation switches it, the old key's fees pay the fee and minimum like any balance. Sweep them before rotating. To reprice a mint, run the escrow's `AllowMint` again with the new values.

## Errors

The program defines the following custom errors:

| Error Code | Error Name | Description |
|------------|------------|-------------|
| 0 | `InvalidMint` | Invalid mint provided |
| 1 | `ZeroAmount` | Withdrawal amount must be greater than zero |
| 2 | `InvalidWithdrawConfig` | Withdraw config is not the mint's PDA or its data is malformed |
| 3 | `WithdrawConfigNotInitialized` | No withdraw config exists for this mint yet |
| 4 | `InvalidMintAuthority` | Signer is not the mint authority |
| 5 | `InvalidTreasuryAccount` | Fee destination is not the configured treasury token account |
| 6 | `InvalidSystemProgram` | System program account is not the system program |
| 7 | `AmountBelowMinimum` | Withdrawal amount is below the mint's minimum |
| 8 | `AmountAboveConfidentialMaximum` | Confidential withdrawal amount is above 2^48 - 1 |
| 9 | `ConfidentialOnlyMint` | The mint only takes confidential withdrawals |
