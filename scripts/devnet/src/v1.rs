//! v1 transactions for the devnet tools. v1 reads a missing compute or loaded-data limit
//! as 0, so every message states both.

use solana_client::rpc_client::RpcClient;
use solana_sdk::{
    hash::Hash,
    instruction::Instruction,
    message::{v1, VersionedMessage},
    pubkey::Pubkey,
    signature::{Keypair, Signature},
    signer::Signer,
    transaction::VersionedTransaction,
};
use std::error::Error;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The most compute units one transaction may ask for.
const COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
/// The loaded-data limit a legacy transaction gets without asking; Token-2022 alone loads
/// about 1.3 MB.
const LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 64 * 1024 * 1024;

/// Compile `instructions` as a v1 message paid by `payer`, with both limits stated.
pub fn v1_message(
    payer: &Pubkey,
    instructions: &[Instruction],
    blockhash: Hash,
) -> Result<v1::Message> {
    let config = v1::TransactionConfig::empty()
        .with_compute_unit_limit(COMPUTE_UNIT_LIMIT)
        .with_loaded_accounts_data_size_limit(LOADED_ACCOUNTS_DATA_SIZE_LIMIT);
    Ok(v1::Message::try_compile_with_config(
        payer,
        instructions,
        blockhash,
        config,
    )?)
}

/// Sign a v1 transaction paid by `payer` against a fresh blockhash, refusing one over the
/// v1 size cap. `signers` may repeat the payer.
pub fn signed_v1(
    client: &RpcClient,
    payer: &Keypair,
    instructions: &[Instruction],
    signers: &[&Keypair],
) -> Result<VersionedTransaction> {
    let message = v1_message(
        &payer.pubkey(),
        instructions,
        client.get_latest_blockhash()?,
    )?;
    let mut all: Vec<&Keypair> = vec![payer];
    all.extend(signers.iter().filter(|s| s.pubkey() != payer.pubkey()));
    let transaction = VersionedTransaction::try_new(VersionedMessage::V1(message), &all)?;
    let size = transaction.message.serialize().len() + 64 * transaction.signatures.len();
    if size > v1::MAX_TRANSACTION_SIZE {
        return Err(format!(
            "transaction is {size} bytes, over {}",
            v1::MAX_TRANSACTION_SIZE
        )
        .into());
    }
    Ok(transaction)
}

/// Sign and send a v1 transaction paid by `payer`, waiting for confirmation.
pub fn send_v1(
    client: &RpcClient,
    payer: &Keypair,
    instructions: &[Instruction],
    signers: &[&Keypair],
) -> Result<Signature> {
    let transaction = signed_v1(client, payer, instructions, signers)?;
    Ok(client.send_and_confirm_transaction(&transaction)?)
}
