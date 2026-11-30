use private_channel_escrow_program_client::{
    instructions::{Deposit, DepositInstructionArgs},
    PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
};
use solana_client::rpc_client::RpcClient;
use solana_sdk::{
    pubkey::Pubkey,
    signature::{read_keypair_file, Signer},
    transaction::Transaction,
};
use solana_system_interface::program::ID as SYSTEM_PROGRAM_ID;
use spl_associated_token_account::get_associated_token_address_with_program_id;
use std::{env, error::Error, str::FromStr};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const ALLOWED_MINT_SEED: &[u8] = b"allowed_mint";
const EVENT_AUTHORITY_SEED: &[u8] = b"event_authority";
const ALLOWED_WALLET_SEED: &[u8] = b"allowed_wallet";

fn find_allowed_wallet_pda(instance: &Pubkey, wallet: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[ALLOWED_WALLET_SEED, instance.as_ref(), wallet.as_ref()],
        &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
    )
}

fn find_allowed_mint_pda(instance: &Pubkey, mint: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[ALLOWED_MINT_SEED, instance.as_ref(), mint.as_ref()],
        &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
    )
}

fn find_event_authority_pda() -> (Pubkey, u8) {
    Pubkey::find_program_address(&[EVENT_AUTHORITY_SEED], &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 6 {
        eprintln!("Usage: {} <rpc-url> <user-keypair-path> <instance-id> <mint-address> <amount> [recipient]", args[0]);
        eprintln!("Example: {} https://api.devnet.solana.com ./keypairs/user.json 9F2CJEevdBVaPJwr1iCayZMT9Acvg7twG4JnjYf9G2zv 4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU 1000000", args[0]);
        std::process::exit(1);
    }

    let rpc_url = &args[1];
    let keypair_path = &args[2];
    let instance_id = Pubkey::from_str(&args[3])?;
    let mint = Pubkey::from_str(&args[4])?;
    let amount: u64 = args[5].parse()?;
    let recipient = if args.len() > 6 {
        Some(Pubkey::from_str(&args[6])?)
    } else {
        None
    };

    println!("Connecting to: {}", rpc_url);
    println!("Using user keypair: {}", keypair_path);
    println!("Instance: {}", instance_id);
    println!("Mint: {}", mint);
    println!("Amount: {}", amount);
    if let Some(recipient) = recipient {
        println!("Recipient: {}", recipient);
    }

    let client = RpcClient::new(rpc_url.to_string());
    let user_keypair =
        read_keypair_file(keypair_path).map_err(|e| format!("Failed to read keypair: {}", e))?;

    println!("User pubkey: {}", user_keypair.pubkey());

    let (allowed_mint_pda, _) = find_allowed_mint_pda(&instance_id, &mint);
    let (event_authority_pda, _) = find_event_authority_pda();
    // Only read while deposits are whitelisted, where both wallets must be allowed to deposit.
    let (user_allowed_wallet_pda, _) =
        find_allowed_wallet_pda(&instance_id, &user_keypair.pubkey());
    let (recipient_allowed_wallet_pda, _) =
        find_allowed_wallet_pda(&instance_id, &recipient.unwrap_or(user_keypair.pubkey()));
    // Detect the mint's token program (classic SPL Token vs Token-2022) so the
    // ATAs and the instruction's token_program account match the actual mint.
    let token_program = client
        .get_account(&mint)
        .map_err(|e| format!("Failed to fetch mint {}: {}", mint, e))?
        .owner;
    println!("Token program: {}", token_program);
    let user_ata =
        get_associated_token_address_with_program_id(&user_keypair.pubkey(), &mint, &token_program);
    let instance_ata =
        get_associated_token_address_with_program_id(&instance_id, &mint, &token_program);

    println!("\nDepositing tokens...");
    println!("User ATA: {}", user_ata);
    println!("Instance ATA: {}", instance_ata);

    // The program refuses a missing user ATA with a bare InvalidInstructionData, and
    // this client reads at finalized, so an ATA created seconds ago is not seen yet.
    match client.get_token_account_balance(&user_ata) {
        Ok(balance) => println!("User token balance: {}", balance.ui_amount_string),
        Err(e) => {
            return Err(format!(
                "User token account {} not found at finalized commitment ({}); create and fund it, or wait for it to finalize, then retry",
                user_ata, e
            )
            .into())
        }
    }

    let instruction = Deposit {
        payer: user_keypair.pubkey(),
        user: user_keypair.pubkey(),
        instance: instance_id,
        mint,
        allowed_mint: allowed_mint_pda,
        user_ata,
        instance_ata,
        system_program: SYSTEM_PROGRAM_ID,
        token_program,
        associated_token_program: spl_associated_token_account::ID,
        event_authority: event_authority_pda,
        private_channel_escrow_program: PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        user_allowed_wallet_pda,
        recipient_allowed_wallet_pda,
    }
    .instruction(DepositInstructionArgs { amount, recipient });

    let recent_blockhash = client.get_latest_blockhash()?;
    let transaction = Transaction::new_signed_with_payer(
        &[instruction],
        Some(&user_keypair.pubkey()),
        &[&user_keypair],
        recent_blockhash,
    );

    println!("Sending transaction...");
    let signature = client.send_and_confirm_transaction(&transaction)?;

    println!("\n✅ Success!");
    println!("Transaction signature: {}", signature);
    println!("Deposited {} tokens to instance {}", amount, instance_id);

    Ok(())
}
