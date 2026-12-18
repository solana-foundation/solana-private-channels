use solana_account_decoder_client_types::UiAccountEncoding;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_client::GetConfirmedSignaturesForAddress2Config;
use solana_client::rpc_client::RpcClientConfig;
use solana_client::rpc_response::{Response, RpcBlockhash};
use solana_client::rpc_sender::{RpcSender, RpcTransportStats};
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client::http_sender::HttpSender;
use solana_rpc_client_api::client_error;
use solana_rpc_client_api::client_error::ErrorKind;
use solana_rpc_client_api::config::{RpcAccountInfoConfig, RpcTransactionConfig};
use solana_rpc_client_api::request::{RpcError, RpcRequest};
use solana_sdk::account::Account;
use solana_sdk::hash::Hash;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::warn;

use crate::operator::utils::instruction_util::RetryPolicy;

const DEFAULT_MAX_ATTEMPTS: u32 = 5;
const DEFAULT_BASE_DELAY: Duration = Duration::from_millis(100);
const DEFAULT_MAX_DELAY: Duration = Duration::from_secs(10);

/// Configuration for RPC retry behavior
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts
    pub max_attempts: u32,
    /// Base delay between retries (exponential backoff applied)
    pub base_delay: Duration,
    /// Maximum delay between retries
    pub max_delay: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            base_delay: DEFAULT_BASE_DELAY,
            max_delay: DEFAULT_MAX_DELAY,
        }
    }
}

/// Returns `true` for errors that will never succeed on retry.
// TODO: remove -32601 check once the RPC endpoint implements all required methods.
fn is_permanent_rpc_error(e: &client_error::Error) -> bool {
    let ErrorKind::RpcError(rpc_err) = e.kind() else {
        return false;
    };
    match rpc_err {
        // Method not supported by this RPC endpoint — protocol-level rejection.
        RpcError::RpcResponseError { code: -32601, .. } => true,
        // "AccountNotFound" is a definitive answer, not a transient failure. The client
        // prefixes every getAccountInfo failure with it, so a node refusing a min-slot
        // read only looks permanent. It catches up, so retry it.
        RpcError::ForUser(msg) => {
            msg.contains("AccountNotFound") && !msg.contains("RPC response error -32016")
        }
        _ => false,
    }
}

/// JSON-RPC code a node returns when it cannot answer at the requested `minContextSlot`.
const MIN_CONTEXT_SLOT_NOT_REACHED: i64 = -32016;

/// Whether `e` says the node is behind a requested `minContextSlot`: its own -32016, the
/// client's AccountNotFound wrapping of it, or our check of an answer below the floor.
pub fn is_min_context_slot_error(e: &client_error::Error) -> bool {
    match e.kind() {
        ErrorKind::RpcError(RpcError::RpcResponseError { code, .. }) => {
            *code == MIN_CONTEXT_SLOT_NOT_REACHED
        }
        ErrorKind::RpcError(RpcError::ForUser(msg)) => msg.contains(&format!(
            "RPC response error {MIN_CONTEXT_SLOT_NOT_REACHED}"
        )),
        _ => false,
    }
}

/// The error for an answer below `min_context_slot`, shaped like the node's own refusal.
pub fn below_min_context_slot(slot: u64, min_context_slot: u64) -> client_error::Error {
    client_error::Error::from(ErrorKind::RpcError(RpcError::RpcResponseError {
        code: MIN_CONTEXT_SLOT_NOT_REACHED,
        message: format!(
            "Minimum context slot has not been reached: answered at slot {slot}, below \
             {min_context_slot}"
        ),
        data: solana_rpc_client_api::request::RpcResponseErrorData::Empty,
    }))
}

/// The channel's `getSignatureStatusSnapshot` answer, every field from one committed state.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignatureStatusSnapshot {
    pub block_height: u64,
    pub first_available_block: u64,
    pub value: Vec<Option<solana_transaction_status::TransactionStatus>>,
}

/// The endpoint does not implement the method (-32601).
pub(crate) fn is_method_not_found(e: &client_error::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::RpcError(RpcError::RpcResponseError { code: -32601, .. })
    )
}

/// The node's "skipped or missing" answers to `getBlock`, which name no block at all.
fn is_missing_block(e: &client_error::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::RpcError(RpcError::RpcResponseError {
            code: -32004 | -32007 | -32009,
            ..
        })
    )
}

pub struct RpcClientWithRetry {
    pub rpc_client: Arc<RpcClient>,
    pub retry_config: RetryConfig,
}

/// Provider RPC URLs often carry the API key in the path, and a transport error's text
/// includes the URL; strip it so retries and failures never log the key.
struct UrlScrubbingSender(HttpSender);

#[async_trait::async_trait]
impl RpcSender for UrlScrubbingSender {
    async fn send(
        &self,
        request: RpcRequest,
        params: serde_json::Value,
    ) -> client_error::Result<serde_json::Value> {
        self.0.send(request, params).await.map_err(scrub_url)
    }

    fn get_transport_stats(&self) -> RpcTransportStats {
        self.0.get_transport_stats()
    }

    fn url(&self) -> String {
        self.0.url()
    }
}

fn scrub_url(mut e: client_error::Error) -> client_error::Error {
    if matches!(*e.kind, ErrorKind::Reqwest(_)) {
        if let ErrorKind::Reqwest(re) =
            std::mem::replace(&mut *e.kind, ErrorKind::Custom(String::new()))
        {
            *e.kind = ErrorKind::Reqwest(re.without_url());
        }
    }
    e
}

impl RpcClientWithRetry {
    /// Create a new RPC client with custom retry config
    pub fn with_retry_config(
        url: String,
        retry_config: RetryConfig,
        commitment: CommitmentConfig,
    ) -> Self {
        Self {
            rpc_client: Arc::new(RpcClient::new_sender(
                UrlScrubbingSender(HttpSender::new(url)),
                RpcClientConfig::with_commitment(commitment),
            )),
            retry_config,
        }
    }

    /// Execute an RPC operation with configurable retry behavior
    ///
    /// # Arguments
    /// * `operation_name` - Name for logging/debugging
    /// * `retry_policy` - Controls retry behavior (None or Idempotent)
    /// * `f` - Async operation to execute/retry
    ///
    /// # Returns
    /// Result from the operation or MaxRetriesExceeded error
    pub async fn with_retry<F, Fut, T, E>(
        &self,
        operation_name: &str,
        retry_policy: RetryPolicy,
        f: F,
    ) -> Result<T, Box<client_error::Error>>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
        E: std::fmt::Display + Into<Box<client_error::Error>>,
    {
        match retry_policy {
            RetryPolicy::None => {
                // Single attempt - no retry
                f().await.map_err(|e| e.into())
            }
            RetryPolicy::Idempotent => {
                let mut attempts = 0;

                loop {
                    attempts += 1;

                    match f().await {
                        Ok(result) => return Ok(result),
                        Err(e) => {
                            let err: Box<client_error::Error> = e.into();
                            if attempts >= self.retry_config.max_attempts
                                || is_permanent_rpc_error(&err)
                            {
                                warn!(
                                    "{} failed after {} attempts: {}",
                                    operation_name, attempts, err
                                );
                                return Err(err);
                            }

                            let delay = self.retry_config.base_delay * 2_u32.pow(attempts - 1);
                            sleep(delay.min(self.retry_config.max_delay)).await;
                        }
                    }
                }
            }
        }
    }

    /// Get recent blockhash with retry
    pub async fn get_latest_blockhash(&self) -> Result<Hash, Box<client_error::Error>> {
        self.with_retry("get_latest_blockhash", RetryPolicy::Idempotent, || async {
            self.rpc_client.get_latest_blockhash().await
        })
        .await
    }

    /// Get recent blockhash + last_valid_block_height with retry.
    pub async fn get_latest_blockhash_with_commitment(
        &self,
    ) -> Result<(Hash, u64), Box<client_error::Error>> {
        self.with_retry(
            "get_latest_blockhash_with_commitment",
            RetryPolicy::Idempotent,
            || async {
                self.rpc_client
                    .get_latest_blockhash_with_commitment(self.rpc_client.commitment())
                    .await
            },
        )
        .await
    }

    /// The same blockhash read as `get_latest_blockhash_with_commitment`, at the
    /// same commitment, but also returning the response's context slot as
    /// `(blockhash, context_slot, last_valid_block_height)`.
    ///
    /// A transaction cannot land in a block older than the blockhash it was signed
    /// with, so recording that slot alongside the broadcast gives the finality
    /// classifier an exact lower bound on where the signature could be, one that
    /// does not depend on what the node's blockhash window happens to be later.
    pub async fn get_latest_blockhash_with_commitment_and_context(
        &self,
    ) -> Result<(Hash, u64, u64), Box<client_error::Error>> {
        let commitment = self.rpc_client.commitment();
        self.with_retry(
            "get_latest_blockhash_with_commitment_and_context",
            RetryPolicy::Idempotent,
            || async {
                let response = self
                    .rpc_client
                    .send::<Response<RpcBlockhash>>(
                        RpcRequest::GetLatestBlockhash,
                        serde_json::json!([commitment]),
                    )
                    .await?;
                let blockhash = Hash::from_str(&response.value.blockhash).map_err(|e| {
                    Box::new(client_error::Error::from(ErrorKind::Custom(format!(
                        "unparseable blockhash {}: {e}",
                        response.value.blockhash
                    ))))
                })?;
                Ok::<_, Box<client_error::Error>>((
                    blockhash,
                    response.context.slot,
                    response.value.last_valid_block_height,
                ))
            },
        )
        .await
    }

    /// Get the current block height with retry, to compare against each stored
    /// signature's `last_valid_block_height` and decide whether a broadcast can
    /// still land. Both chains need it: a response context slot is a slot on
    /// either, and slots outrun heights, so judging an lvbh against one would
    /// abandon broadcasts that are still live.
    pub async fn get_block_height(&self) -> Result<u64, Box<client_error::Error>> {
        self.with_retry("get_block_height", RetryPolicy::Idempotent, || async {
            self.rpc_client.get_block_height().await
        })
        .await
    }

    /// The block height at confirmed or the client's stricter commitment, for proving a
    /// journaled signature expired: a processed height may sit on a fork that is dropped.
    pub async fn get_confirmed_block_height(&self) -> Result<u64, Box<client_error::Error>> {
        let commitment = if self.rpc_client.commitment().is_at_least_confirmed() {
            self.rpc_client.commitment()
        } else {
            CommitmentConfig::confirmed()
        };
        self.with_retry("get_block_height", RetryPolicy::Idempotent, || async {
            self.rpc_client
                .get_block_height_with_commitment(commitment)
                .await
        })
        .await
    }

    /// Get the current slot with retry. Unanchored: a lagging node reports its own
    /// old slot, so it must not bound anything a refund or a verdict depends on.
    pub async fn get_slot(&self) -> Result<u64, Box<client_error::Error>> {
        self.with_retry("get_slot", RetryPolicy::Idempotent, || async {
            self.rpc_client.get_slot().await
        })
        .await
    }

    /// Read the latest blockhash at `commitment` together with the response
    /// context slot, returning `(context_slot, last_valid_block_height)`. One RPC
    /// call so the slot and height come from the same backend and are mutually
    /// consistent. The release verifier reads this at finalized to anchor a
    /// freshness point it can then bind an account snapshot to via min_context_slot.
    pub async fn get_latest_blockhash_with_context(
        &self,
        commitment: CommitmentConfig,
    ) -> Result<(u64, u64), Box<client_error::Error>> {
        self.with_retry(
            "get_latest_blockhash_with_context",
            RetryPolicy::Idempotent,
            || async {
                self.rpc_client
                    .send::<Response<RpcBlockhash>>(
                        RpcRequest::GetLatestBlockhash,
                        serde_json::json!([commitment]),
                    )
                    .await
                    .map(|resp| (resp.context.slot, resp.value.last_valid_block_height))
            },
        )
        .await
    }

    /// Get the estimated production time of `slot` with retry. The resync
    /// pre-flight compares it against wall clock to prove the node it is about
    /// to read the bitmap from is at the live tip and not replaying a snapshot.
    pub async fn get_block_time(&self, slot: u64) -> Result<i64, Box<client_error::Error>> {
        self.with_retry("get_block_time", RetryPolicy::Idempotent, || async {
            self.rpc_client.get_block_time(slot).await
        })
        .await
    }

    /// Whether `slot`'s block time is within `CHANNEL_MAX_AGE_SECS` of our clock, which proves
    /// the node answering at `slot` is live rather than replaying an old chain.
    pub async fn tip_is_fresh(&self, slot: u64) -> Result<bool, Box<client_error::Error>> {
        let max_age = crate::operator::escrow_sweep::CHANNEL_MAX_AGE_SECS;
        let age = chrono::Utc::now()
            .timestamp()
            .saturating_sub(self.get_block_time(slot).await?);
        Ok((-max_age..=max_age).contains(&age))
    }

    /// Get the node's lowest retained slot with retry. An absence-based `Dead`
    /// finality verdict consults this to prove the endpoint still retains the
    /// attempt's slot range.
    pub async fn get_first_available_block(&self) -> Result<u64, Box<client_error::Error>> {
        self.with_retry(
            "get_first_available_block",
            RetryPolicy::Idempotent,
            || async { self.rpc_client.get_first_available_block().await },
        )
        .await
    }

    /// Get the channel's address index progress as `(watermark, latest_block)`
    /// with retry. Every block at or below the watermark is fully indexed.
    pub async fn get_address_index_slot(&self) -> Result<(u64, u64), Box<client_error::Error>> {
        let reply = self
            .with_retry(
                "get_address_index_slot",
                RetryPolicy::Idempotent,
                || async {
                    self.rpc_client
                        .send::<serde_json::Value>(
                            RpcRequest::Custom {
                                method: "getAddressIndexSlot",
                            },
                            serde_json::json!([]),
                        )
                        .await
                },
            )
            .await?;
        match (reply["watermark"].as_u64(), reply["latestBlock"].as_u64()) {
            (Some(watermark), Some(latest_block)) => Ok((watermark, latest_block)),
            _ => Err(Box::new(client_error::Error::from(ErrorKind::Custom(
                format!("getAddressIndexSlot reply lacks watermark or latestBlock: {reply}"),
            )))),
        }
    }

    /// Read `(blockhash, parentSlot)` of the block at `slot`, or `None` when the node
    /// reports it skipped or missing (-32004, -32007, -32009, or a null result).
    pub async fn get_block_summary(
        &self,
        slot: u64,
    ) -> Result<Option<(String, u64)>, Box<client_error::Error>> {
        let params = serde_json::json!([slot, {
            "transactionDetails": "none",
            "rewards": false,
            "maxSupportedTransactionVersion": 1,
            "commitment": self.rpc_client.commitment().commitment.to_string(),
        }]);
        let block = self
            .with_retry("get_block_summary", RetryPolicy::Idempotent, || async {
                match self
                    .rpc_client
                    .send::<Option<serde_json::Value>>(RpcRequest::GetBlock, params.clone())
                    .await
                {
                    Err(e) if is_missing_block(&e) => Ok(None),
                    other => other,
                }
            })
            .await?;
        let Some(block) = block else {
            return Ok(None);
        };
        match (block["blockhash"].as_str(), block["parentSlot"].as_u64()) {
            (Some(hash), Some(parent)) => Ok(Some((hash.to_string(), parent))),
            _ => Err(Box::new(client_error::Error::from(ErrorKind::Custom(
                format!("getBlock({slot}) reply lacks blockhash or parentSlot"),
            )))),
        }
    }

    /// The first `limit` slots at or after `start_slot` that hold a block.
    pub async fn get_blocks_with_limit(
        &self,
        start_slot: u64,
        limit: usize,
    ) -> Result<Vec<u64>, Box<client_error::Error>> {
        self.with_retry("get_blocks_with_limit", RetryPolicy::Idempotent, || async {
            self.rpc_client
                .get_blocks_with_limit_and_commitment(
                    start_slot,
                    limit,
                    self.rpc_client.commitment(),
                )
                .await
        })
        .await
    }

    /// Get the cluster genesis hash with retry. Used once at withdraw startup to
    /// prove the fallback endpoint is on the same cluster as the primary.
    pub async fn get_genesis_hash(&self) -> Result<Hash, Box<client_error::Error>> {
        self.with_retry("get_genesis_hash", RetryPolicy::Idempotent, || async {
            self.rpc_client.get_genesis_hash().await
        })
        .await
    }

    /// Send transaction with configurable retry policy
    ///
    /// # Arguments
    /// * `transaction` - The transaction to send
    /// * `retry_policy` - Controls retry behavior:
    ///   - `RetryPolicy::None`: Single attempt, no retry (for non-idempotent operations)
    ///   - `RetryPolicy::Idempotent`: Retry with exponential backoff (for idempotent operations)
    ///
    /// # Safety
    /// For operations that can duplicate side effects (for example mint sends), use
    /// `RetryPolicy::None` at send time and add an external idempotency check before resubmission.
    /// Only use retry for operations that are safe to execute multiple times.
    ///
    /// Preflight runs at the client's commitment. The encoding is base64 explicitly, since
    /// a v1 transaction can pass the 1,232 bytes a base58 submission is held to.
    pub async fn send_transaction(
        &self,
        transaction: &solana_sdk::transaction::VersionedTransaction,
        retry_policy: RetryPolicy,
    ) -> Result<solana_sdk::signature::Signature, Box<client_error::Error>> {
        let config = solana_rpc_client_api::config::RpcSendTransactionConfig {
            encoding: Some(solana_transaction_status::UiTransactionEncoding::Base64),
            preflight_commitment: Some(self.rpc_client.commitment().commitment),
            ..Default::default()
        };
        self.with_retry("send_transaction", retry_policy, || async {
            self.rpc_client
                .send_transaction_with_config(transaction, config)
                .await
        })
        .await
    }

    /// Send a signed v1 transaction base64, with preflight at confirmed and no older than
    /// `min_context_slot`, so the simulation sees the state the confidential proofs were built from.
    pub async fn send_versioned_transaction(
        &self,
        transaction: &solana_sdk::transaction::VersionedTransaction,
        retry_policy: RetryPolicy,
        min_context_slot: Option<u64>,
    ) -> Result<solana_sdk::signature::Signature, Box<client_error::Error>> {
        let config = solana_rpc_client_api::config::RpcSendTransactionConfig {
            encoding: Some(solana_transaction_status::UiTransactionEncoding::Base64),
            preflight_commitment: Some(solana_commitment_config::CommitmentLevel::Confirmed),
            min_context_slot,
            ..Default::default()
        };
        self.with_retry("send_versioned_transaction", retry_policy, || async {
            self.rpc_client
                .send_transaction_with_config(transaction, config)
                .await
        })
        .await
    }

    /// Simulate a signed v1 transaction at confirmed, no older than `min_context_slot`.
    pub async fn simulate_versioned_transaction(
        &self,
        transaction: &solana_sdk::transaction::VersionedTransaction,
        min_context_slot: Option<u64>,
    ) -> Result<
        solana_rpc_client_api::response::RpcSimulateTransactionResult,
        Box<client_error::Error>,
    > {
        let config = solana_rpc_client_api::config::RpcSimulateTransactionConfig {
            encoding: Some(solana_transaction_status::UiTransactionEncoding::Base64),
            commitment: Some(CommitmentConfig::confirmed()),
            min_context_slot,
            ..Default::default()
        };
        self.with_retry(
            "simulate_versioned_transaction",
            RetryPolicy::Idempotent,
            || async {
                self.rpc_client
                    .simulate_transaction_with_config(transaction, config.clone())
                    .await
                    .map(|response| response.value)
            },
        )
        .await
    }

    /// Get account data with retry
    pub async fn get_account_data(
        &self,
        pubkey: &Pubkey,
    ) -> Result<Vec<u8>, Box<client_error::Error>> {
        Ok(self.get_account(pubkey).await?.data)
    }

    /// Get account with retry. An absent account is the client's `AccountNotFound` error.
    pub async fn get_account(&self, pubkey: &Pubkey) -> Result<Account, Box<client_error::Error>> {
        self.get_account_with_context(pubkey, self.rpc_client.commitment())
            .await?
            .value
            .ok_or_else(|| {
                Box::new(RpcError::ForUser(format!("AccountNotFound: pubkey={pubkey}")).into())
            })
    }

    /// Read an account at the given commitment, returning the response context
    /// (its `slot`) with the account. An absent account is `Ok(None)`, kept
    /// distinct from a read error (`Err`).
    pub async fn get_account_with_context(
        &self,
        pubkey: &Pubkey,
        commitment: CommitmentConfig,
    ) -> Result<Response<Option<Account>>, Box<client_error::Error>> {
        self.get_account_with_context_min_slot(pubkey, commitment, None)
            .await
    }

    /// Like `get_account_with_context`, but requires the node to answer from a
    /// snapshot whose context slot is at least `min_context_slot`. If the node
    /// cannot serve at that slot (a lagging or load-balanced backend) it returns
    /// an RPC error rather than an older snapshot, letting the caller fail closed.
    /// An answer below the slot is checked here too, so a node ignoring the
    /// parameter is an error as well. Either error matches `is_min_context_slot_error`.
    pub async fn get_account_with_context_min_slot(
        &self,
        pubkey: &Pubkey,
        commitment: CommitmentConfig,
        min_context_slot: Option<u64>,
    ) -> Result<Response<Option<Account>>, Box<client_error::Error>> {
        self.with_retry(
            "get_account_with_context_min_slot",
            RetryPolicy::Idempotent,
            || async {
                let config = RpcAccountInfoConfig {
                    encoding: Some(UiAccountEncoding::Base64),
                    data_slice: None,
                    commitment: Some(commitment),
                    min_context_slot,
                };
                // Decoded here, not by the client, whose own decode panics on bad data.
                // Data that will not decode is an error: absent would read as "no account".
                let response = self
                    .rpc_client
                    .get_ui_account_with_config(pubkey, config)
                    .await?;
                // A backend that ignores the parameter is refused here; a retry may reach a fresher one.
                if let Some(min) = min_context_slot.filter(|&min| response.context.slot < min) {
                    return Err(below_min_context_slot(response.context.slot, min));
                }
                let value = match response.value {
                    None => None,
                    Some(account) => Some(account.to_account().ok_or_else(|| {
                        client_error::Error::from(ErrorKind::Custom(format!(
                            "account {pubkey} returned data that does not decode"
                        )))
                    })?),
                };
                Ok::<_, client_error::Error>(Response {
                    context: response.context,
                    value,
                })
            },
        )
        .await
    }

    /// Get token account balance with retry (read-only, safe to retry)
    pub async fn get_token_account_balance(
        &self,
        pubkey: &Pubkey,
    ) -> Result<solana_account_decoder_client_types::token::UiTokenAmount, Box<client_error::Error>>
    {
        self.with_retry(
            "get_token_account_balance",
            RetryPolicy::Idempotent,
            || async { self.rpc_client.get_token_account_balance(pubkey).await },
        )
        .await
    }

    /// Get signature statuses with retry (read-only, always safe to retry)
    pub async fn get_signature_statuses(
        &self,
        signatures: &[Signature],
    ) -> Result<
        Response<Vec<Option<solana_transaction_status::TransactionStatus>>>,
        Box<client_error::Error>,
    > {
        self.with_retry(
            "get_signature_statuses",
            RetryPolicy::Idempotent,
            || async { self.rpc_client.get_signature_statuses(signatures).await },
        )
        .await
    }

    /// Like `get_signature_statuses`, but sets `searchTransactionHistory: true` so the
    /// validator consults long-term ledger storage when the recent status cache misses.
    /// Use for authoritative finality checks where the signature may have aged out of
    /// cache (e.g. recovery after operator downtime); an `Ok` response with all `None`
    /// means the signature is genuinely not on-chain.
    pub async fn get_signature_statuses_with_history(
        &self,
        signatures: &[Signature],
    ) -> Result<
        Response<Vec<Option<solana_transaction_status::TransactionStatus>>>,
        Box<client_error::Error>,
    > {
        self.with_retry(
            "get_signature_statuses_with_history",
            RetryPolicy::Idempotent,
            || async {
                self.rpc_client
                    .get_signature_statuses_with_history(signatures)
                    .await
            },
        )
        .await
    }

    /// Statuses, block height and ledger floor from one channel database snapshot.
    pub async fn get_signature_status_snapshot(
        &self,
        signatures: &[Signature],
    ) -> Result<SignatureStatusSnapshot, Box<client_error::Error>> {
        let params =
            serde_json::json!([signatures.iter().map(|s| s.to_string()).collect::<Vec<_>>()]);
        self.with_retry(
            "get_signature_status_snapshot",
            RetryPolicy::Idempotent,
            || async {
                self.rpc_client
                    .send::<SignatureStatusSnapshot>(
                        RpcRequest::Custom {
                            method: "getSignatureStatusSnapshot",
                        },
                        params.clone(),
                    )
                    .await
            },
        )
        .await
    }

    /// Get recent signatures that touched an address (read-only, safe to retry)
    pub async fn get_signatures_for_address(
        &self,
        address: &Pubkey,
        limit: usize,
    ) -> Result<
        Vec<solana_rpc_client_api::response::RpcConfirmedTransactionStatusWithSignature>,
        Box<client_error::Error>,
    > {
        self.with_retry(
            "get_signatures_for_address",
            RetryPolicy::Idempotent,
            || async {
                let config = GetConfirmedSignaturesForAddress2Config {
                    before: None,
                    until: None,
                    limit: Some(limit),
                    commitment: Some(CommitmentConfig::confirmed()),
                };

                self.rpc_client
                    .get_signatures_for_address_with_config(address, config)
                    .await
            },
        )
        .await
    }

    /// Page `getSignaturesForAddress` to completeness via the `before` cursor.
    ///
    /// The bounded `get_signatures_for_address` is a fixed-window lookback; this walks
    /// the entire signature history for an address, oldest page last, so a consumed-set
    /// enumeration cannot miss a mint that sits beyond the first window. Any page error
    /// propagates as `Err` so the caller can fail closed rather than treat a partial
    /// history as complete. Only entries `keep` accepts are retained, page by page.
    ///
    /// The walk ends early at the first page holding any `stop_at` signature, keeping only
    /// the entries newer than it, and reports whether it met one. `until` is not used
    /// because the RPC leaves that signature out, so meeting it could not be told apart.
    pub async fn get_signatures_for_address_paginated(
        &self,
        address: &Pubkey,
        page_limit: usize,
        stop_at: &std::collections::HashSet<Signature>,
        keep: impl Fn(
            &solana_rpc_client_api::response::RpcConfirmedTransactionStatusWithSignature,
        ) -> bool,
    ) -> Result<
        (
            Vec<solana_rpc_client_api::response::RpcConfirmedTransactionStatusWithSignature>,
            bool,
        ),
        Box<client_error::Error>,
    > {
        let mut all = Vec::new();
        let mut before: Option<Signature> = None;
        loop {
            let page = self
                .with_retry(
                    "get_signatures_for_address_paginated",
                    RetryPolicy::Idempotent,
                    || async {
                        let config = GetConfirmedSignaturesForAddress2Config {
                            before,
                            until: None,
                            limit: Some(page_limit),
                            commitment: Some(CommitmentConfig::confirmed()),
                        };
                        self.rpc_client
                            .get_signatures_for_address_with_config(address, config)
                            .await
                    },
                )
                .await?;

            let page_len = page.len();
            // Capture the oldest signature on this page; it becomes the next page's cursor.
            let last_signature = page.last().map(|s| s.signature.clone());
            let stop = page.iter().position(|status| {
                Signature::from_str(&status.signature).is_ok_and(|sig| stop_at.contains(&sig))
            });
            // Filter per page so a busy address's full history is never held in memory.
            let newer = page.into_iter().take(stop.unwrap_or(usize::MAX));
            all.extend(newer.filter(|status| keep(status)));
            if stop.is_some() {
                return Ok((all, true));
            }

            // A short page is the only legitimate end of history.
            if page_len < page_limit {
                break;
            }

            // Full page: we must advance the cursor to keep walking. If the last signature
            // does not parse we cannot guarantee completeness, so fail closed instead of
            // silently returning a truncated history.
            match last_signature
                .as_deref()
                .and_then(|s| Signature::from_str(s).ok())
            {
                Some(sig) => before = Some(sig),
                None => {
                    return Err(Box::new(client_error::Error::from(ErrorKind::Custom(
                        format!(
                            "get_signatures_for_address_paginated: full page for {address} but \
                             last cursor signature failed to parse; cannot guarantee completeness"
                        ),
                    ))));
                }
            }
        }
        Ok((all, false))
    }

    /// Get a confirmed transaction in JSON-parsed encoding (read-only, safe to retry)
    pub async fn get_transaction(
        &self,
        signature: &Signature,
    ) -> Result<
        solana_transaction_status::EncodedConfirmedTransactionWithStatusMeta,
        Box<client_error::Error>,
    > {
        let config = RpcTransactionConfig {
            encoding: Some(solana_transaction_status::UiTransactionEncoding::JsonParsed),
            commitment: Some(CommitmentConfig::confirmed()),
            // A ceiling, not a request: below it a v1 transaction comes back as
            // -32015 instead of being read. Matches the poller's.
            max_supported_transaction_version: Some(1),
        };

        self.with_retry("get_transaction", RetryPolicy::Idempotent, || async {
            self.rpc_client
                .get_transaction_with_config(signature, config)
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn transport_error_omits_the_rpc_url() {
        let url = "http://127.0.0.1:1/SECRET-KEY";
        let raw = HttpSender::new(url)
            .send(RpcRequest::GetSlot, serde_json::Value::Null)
            .await
            .unwrap_err();
        assert!(raw.to_string().contains("SECRET-KEY"), "control: {raw}");
        let scrubbed = UrlScrubbingSender(HttpSender::new(url))
            .send(RpcRequest::GetSlot, serde_json::Value::Null)
            .await
            .unwrap_err();
        assert!(
            !scrubbed.to_string().contains("SECRET-KEY"),
            "got: {scrubbed}"
        );
        assert!(matches!(*scrubbed.kind, ErrorKind::Reqwest(_)));
    }

    /// Serve `entries` as the page of `address` history after `before`.
    async fn page(
        server: &mut mockito::ServerGuard,
        before: Option<&str>,
        entries: &[&str],
    ) -> mockito::Mock {
        let before = match before {
            Some(sig) => format!(r#""before"\s*:\s*"{sig}""#),
            None => r#""before"\s*:\s*null"#.to_string(),
        };
        let body: Vec<String> = entries
            .iter()
            .map(|sig| {
                format!(
                    r#"{{"signature":"{sig}","slot":1,"err":null,"memo":null,"blockTime":null,"confirmationStatus":"confirmed"}}"#
                )
            })
            .collect();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getSignaturesForAddress""#.into()),
                mockito::Matcher::Regex(before),
            ]))
            .with_body(format!(
                r#"{{"jsonrpc":"2.0","result":[{}],"id":0}}"#,
                body.join(",")
            ))
            .create_async()
            .await
    }

    /// The bounded consumed-set walk stops at the newest signature the DB knows and says
    /// whether it met it, so a stop the history never reaches can refuse boot.
    #[tokio::test]
    async fn paginated_stop_at_reports_membership() {
        let sigs: Vec<String> = (0..5)
            .map(|_| Signature::new_unique().to_string())
            .collect();
        let [s5, s4, s3, s2, s1] = [&sigs[0], &sigs[1], &sigs[2], &sigs[3], &sigs[4]];
        let mut server = mockito::Server::new_async().await;
        let _p1 = page(&mut server, None, &[s5, s4]).await;
        let p2 = page(&mut server, Some(s4), &[s3, s2]).await;
        let p3 = page(&mut server, Some(s2), &[s1]).await;
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        );
        let address = Pubkey::new_unique();
        let names = |found: &[solana_rpc_client_api::response::RpcConfirmedTransactionStatusWithSignature]| {
            found.iter().map(|s| s.signature.clone()).collect::<Vec<_>>()
        };

        // Met mid-page: only the newer entries come back and the walk stops there.
        let stop = std::collections::HashSet::from([Signature::from_str(s2).unwrap()]);
        let (found, met) = rpc
            .get_signatures_for_address_paginated(&address, 2, &stop, |_| true)
            .await
            .unwrap();
        assert!(met);
        assert_eq!(names(&found), vec![s5.clone(), s4.clone(), s3.clone()]);
        p2.assert_async().await;
        assert!(
            !p3.matched_async().await,
            "the walk must stop at the page holding the stop"
        );

        // Never met: the whole history is walked and the caller is told so.
        let stop = std::collections::HashSet::from([Signature::new_unique()]);
        let (found, met) = rpc
            .get_signatures_for_address_paginated(&address, 2, &stop, |_| true)
            .await
            .unwrap();
        assert!(!met);
        assert_eq!(found.len(), 5);
    }
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test]
    async fn with_retry_none_policy_single_attempt() {
        let client = RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig::default(),
            CommitmentConfig::confirmed(),
        );
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("test_op", RetryPolicy::None, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, client_error::Error>(42)
                }
            })
            .await;

        assert_eq!(result.unwrap(), 42);
        assert_eq!(call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn with_retry_none_policy_propagates_error() {
        let client = RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig::default(),
            CommitmentConfig::confirmed(),
        );

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("test_op", RetryPolicy::None, || async {
                Err::<u32, Box<client_error::Error>>(Box::new(
                    client_error::Error::new_with_request(
                        client_error::ErrorKind::Custom("test error".to_string()),
                        solana_rpc_client_api::request::RpcRequest::GetBalance,
                    ),
                ))
            })
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn with_retry_idempotent_succeeds_on_second_try() {
        let client = RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig {
                max_attempts: 3,
                base_delay: Duration::from_millis(1), // fast for tests
                max_delay: Duration::from_millis(10),
            },
            CommitmentConfig::confirmed(),
        );
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("test_op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    let count = cc.fetch_add(1, Ordering::SeqCst);
                    if count == 0 {
                        Err::<u32, Box<client_error::Error>>(Box::new(
                            client_error::Error::new_with_request(
                                client_error::ErrorKind::Custom("transient".to_string()),
                                solana_rpc_client_api::request::RpcRequest::GetBalance,
                            ),
                        ))
                    } else {
                        Ok(99)
                    }
                }
            })
            .await;

        assert_eq!(result.unwrap(), 99);
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn with_retry_idempotent_exhausts_attempts() {
        let client = RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig {
                max_attempts: 2,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(10),
            },
            CommitmentConfig::confirmed(),
        );
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("test_op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, Box<client_error::Error>>(Box::new(
                        client_error::Error::new_with_request(
                            client_error::ErrorKind::Custom("always fail".to_string()),
                            solana_rpc_client_api::request::RpcRequest::GetBalance,
                        ),
                    ))
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(call_count.load(Ordering::SeqCst), 2);
    }

    /// Even when base_delay is huge (100s), max_delay (1ms) acts as a hard ceiling so each
    /// inter-attempt pause is clamped to 1ms, keeping wall-clock time well under 1 second.
    #[tokio::test]
    async fn with_retry_backoff_clamped_to_max_delay() {
        let client = RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig {
                max_attempts: 10,
                base_delay: Duration::from_secs(100), // very large base delay
                max_delay: Duration::from_millis(1),  // tiny max delay
            },
            CommitmentConfig::confirmed(),
        );
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let start = std::time::Instant::now();
        let _: Result<u32, Box<client_error::Error>> = client
            .with_retry("test_op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    let count = cc.fetch_add(1, Ordering::SeqCst);
                    if count < 2 {
                        Err::<u32, Box<client_error::Error>>(Box::new(
                            client_error::Error::new_with_request(
                                client_error::ErrorKind::Custom("fail".to_string()),
                                solana_rpc_client_api::request::RpcRequest::GetBalance,
                            ),
                        ))
                    } else {
                        Ok(1)
                    }
                }
            })
            .await;

        // Should complete quickly because max_delay clamps the large base_delay
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(call_count.load(Ordering::SeqCst), 3);
    }

    fn make_client_fast() -> RpcClientWithRetry {
        RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig {
                max_attempts: 5,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        )
    }

    fn rpc_method_not_found() -> client_error::Error {
        client_error::Error::new_with_request(
            client_error::ErrorKind::RpcError(RpcError::RpcResponseError {
                code: -32601,
                message: "Method not found".to_string(),
                data: solana_rpc_client_api::request::RpcResponseErrorData::Empty,
            }),
            solana_rpc_client_api::request::RpcRequest::GetBalance,
        )
    }

    fn rpc_account_not_found() -> client_error::Error {
        client_error::Error::new_with_request(
            client_error::ErrorKind::RpcError(RpcError::ForUser(
                "AccountNotFound: pubkey=So11111111111111111111111111111111111111112".to_string(),
            )),
            solana_rpc_client_api::request::RpcRequest::GetAccountInfo,
        )
    }

    fn rpc_transient() -> client_error::Error {
        client_error::Error::new_with_request(
            client_error::ErrorKind::RpcError(RpcError::ForUser("NodeUnhealthy".to_string())),
            solana_rpc_client_api::request::RpcRequest::GetBalance,
        )
    }

    /// -32601 (Method not found) must abort on the first attempt — no retries.
    #[tokio::test]
    async fn permanent_error_method_not_found_stops_immediately() {
        let client = make_client_fast();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, client_error::Error>(rpc_method_not_found())
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            1,
            "-32601 must not be retried"
        );
    }

    /// AccountNotFound is a definitive answer — must abort on the first attempt.
    #[tokio::test]
    async fn permanent_error_account_not_found_stops_immediately() {
        let client = make_client_fast();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, client_error::Error>(rpc_account_not_found())
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            1,
            "AccountNotFound must not be retried"
        );
    }

    /// Transient RPC errors (e.g. NodeUnhealthy) must be retried up to max_attempts.
    #[tokio::test]
    async fn transient_rpc_error_is_retried() {
        let client = make_client_fast();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, client_error::Error>(rpc_transient())
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            5,
            "transient error must be retried to max_attempts"
        );
    }

    /// ForUser message that mentions AccountNotFound only as a substring of a larger word
    /// must NOT be treated as permanent — only exact "AccountNotFound" prefix matches.
    #[tokio::test]
    async fn for_user_error_unrelated_message_is_retried() {
        let client = make_client_fast();
        let call_count = Arc::new(AtomicU32::new(0));
        let cc = call_count.clone();

        // Message does not contain "AccountNotFound"
        let result: Result<u32, Box<client_error::Error>> = client
            .with_retry("op", RetryPolicy::Idempotent, || {
                let cc = cc.clone();
                async move {
                    cc.fetch_add(1, Ordering::SeqCst);
                    Err::<u32, client_error::Error>(client_error::Error::new_with_request(
                        client_error::ErrorKind::RpcError(RpcError::ForUser(
                            "BlockNotFound".to_string(),
                        )),
                        solana_rpc_client_api::request::RpcRequest::GetBalance,
                    ))
                }
            })
            .await;

        assert!(result.is_err());
        assert_eq!(
            call_count.load(Ordering::SeqCst),
            5,
            "unrelated ForUser error must be retried"
        );
    }

    fn make_client_at(url: &str) -> RpcClientWithRetry {
        RpcClientWithRetry::with_retry_config(
            url.to_string(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        )
    }

    #[tokio::test]
    async fn get_first_available_block_success() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getFirstAvailableBlock""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"jsonrpc":"2.0","result":12345,"id":0}"#)
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        assert_eq!(client.get_first_available_block().await.unwrap(), 12345);
    }

    #[tokio::test]
    async fn get_first_available_block_rpc_error() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getFirstAvailableBlock""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"jsonrpc":"2.0","error":{"code":-32000,"message":"node unavailable"},"id":0}"#,
            )
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        assert!(client.get_first_available_block().await.is_err());
    }

    /// R1: a present account is returned as `Some`, and the response context
    /// exposes the finalized snapshot slot.
    #[tokio::test]
    async fn get_account_with_context_some_exposes_slot() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"jsonrpc":"2.0","result":{"context":{"slot":4242},"value":{"owner":"11111111111111111111111111111111","lamports":1000000,"data":["","base64"],"executable":false,"rentEpoch":0}},"id":0}"#,
            )
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        let resp = client
            .get_account_with_context(&Pubkey::default(), CommitmentConfig::finalized())
            .await
            .unwrap();
        assert_eq!(resp.context.slot, 4242);
        assert!(resp.value.is_some());
    }

    /// R2: an absent account (`value: null`) is `Ok(None)`, kept distinct from a
    /// read error so the caller reads absence as uncertainty, never non-inclusion.
    #[tokio::test]
    async fn get_account_with_context_null_is_none() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"jsonrpc":"2.0","result":{"context":{"slot":7},"value":null},"id":0}"#)
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        let resp = client
            .get_account_with_context(&Pubkey::default(), CommitmentConfig::finalized())
            .await
            .unwrap();
        assert!(resp.value.is_none());
    }

    /// A getAccountInfo body whose account data is not valid base64.
    async fn mock_undecodable_account(server: &mut mockito::ServerGuard) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"jsonrpc":"2.0","result":{"context":{"slot":9},"value":{"owner":"11111111111111111111111111111111","lamports":1,"data":["not base64!","base64"],"executable":false,"rentEpoch":0}},"id":0}"#,
            )
            .create_async()
            .await
    }

    /// Data that will not decode is a read failure, never an absent account or a panic.
    #[tokio::test]
    async fn undecodable_account_is_err_not_absent() {
        let mut server = mockito::Server::new_async().await;
        let _m = mock_undecodable_account(&mut server).await;
        let client = make_client_at(&server.url());

        let err = client
            .get_account_with_context(&Pubkey::default(), CommitmentConfig::finalized())
            .await
            .expect_err("undecodable data must not read as None");
        assert!(err.to_string().contains("does not decode"), "{err}");

        let err = client
            .get_account_with_context_min_slot(
                &Pubkey::default(),
                CommitmentConfig::finalized(),
                Some(1),
            )
            .await
            .expect_err("undecodable data must not read as None");
        assert!(err.to_string().contains("does not decode"), "{err}");

        let err = client
            .get_account_data(&Pubkey::default())
            .await
            .expect_err("undecodable data must not read as data");
        assert!(!err.to_string().contains("AccountNotFound"), "{err}");
    }

    /// `get_account_data` keeps the client's contract: absence is `AccountNotFound`.
    #[tokio::test]
    async fn get_account_data_absent_is_account_not_found() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"jsonrpc":"2.0","result":{"context":{"slot":7},"value":null},"id":0}"#)
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        let err = client
            .get_account_data(&Pubkey::default())
            .await
            .expect_err("absent account");
        assert!(is_permanent_rpc_error(&err), "{err}");
    }

    #[tokio::test]
    async fn get_genesis_hash_success() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getGenesisHash""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"jsonrpc":"2.0","result":"11111111111111111111111111111111","id":0}"#)
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        let hash = client.get_genesis_hash().await.unwrap();
        assert_eq!(hash, Hash::default());
    }

    #[tokio::test]
    async fn get_genesis_hash_rpc_error() {
        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getGenesisHash""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"jsonrpc":"2.0","error":{"code":-32000,"message":"node unavailable"},"id":0}"#,
            )
            .create_async()
            .await;
        let client = make_client_at(&server.url());
        assert!(client.get_genesis_hash().await.is_err());
    }

    /// Answers `getAccountInfo` with an empty account at each slot in `slots` in turn,
    /// repeating the last, and counts the calls.
    async fn mock_account_at_slots(
        server: &mut mockito::ServerGuard,
        slots: Vec<u64>,
    ) -> Arc<AtomicU32> {
        let calls = Arc::new(AtomicU32::new(0));
        let counter = calls.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_body_from_request(move |_| {
                let n = counter.fetch_add(1, Ordering::SeqCst) as usize;
                let slot = slots[n.min(slots.len() - 1)];
                format!(
                    r#"{{"jsonrpc":"2.0","result":{{"context":{{"slot":{slot}}},"value":null}},"id":0}}"#
                )
                .into_bytes()
            })
            .create_async()
            .await;
        calls
    }

    /// A backend that ignores `minContextSlot` and answers older is refused, not believed.
    #[tokio::test]
    async fn min_slot_answer_below_floor_is_an_error() {
        let mut server = mockito::Server::new_async().await;
        mock_account_at_slots(&mut server, vec![40]).await;
        let client = make_client_at(&server.url());

        let err = client
            .get_account_with_context_min_slot(
                &Pubkey::default(),
                CommitmentConfig::finalized(),
                Some(50),
            )
            .await
            .expect_err("an answer below the floor must not be returned");

        assert!(is_min_context_slot_error(&err), "{err}");
    }

    /// Behind a load balancer the next try can reach a backend at the floor.
    #[tokio::test]
    async fn min_slot_check_retries_a_mixed_backend() {
        let mut server = mockito::Server::new_async().await;
        let calls = mock_account_at_slots(&mut server, vec![40, 60]).await;

        let resp = make_client_fast_at(&server.url())
            .get_account_with_context_min_slot(
                &Pubkey::default(),
                CommitmentConfig::finalized(),
                Some(50),
            )
            .await
            .unwrap();

        assert_eq!(resp.context.slot, 60);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// The node's raw refusal and the client's AccountNotFound wrapping of it both count.
    #[test]
    fn min_context_slot_error_is_classified_in_both_shapes() {
        let raw = client_error::Error::from(ErrorKind::RpcError(RpcError::RpcResponseError {
            code: -32016,
            message: "Minimum context slot has not been reached".to_string(),
            data: solana_rpc_client_api::request::RpcResponseErrorData::Empty,
        }));
        let wrapped = client_error::Error::from(ErrorKind::RpcError(RpcError::ForUser(
            "AccountNotFound: pubkey=11111111111111111111111111111111: RPC response error \
             -32016: Minimum context slot has not been reached"
                .to_string(),
        )));

        assert!(is_min_context_slot_error(&raw));
        assert!(is_min_context_slot_error(&wrapped));
        assert!(!is_min_context_slot_error(&rpc_account_not_found()));
        assert!(!is_min_context_slot_error(&rpc_method_not_found()));
        assert!(!is_min_context_slot_error(&rpc_transient()));
    }

    /// A block time past the limit means the node's tip is old, so its absences prove nothing.
    #[tokio::test]
    async fn tip_is_fresh_rejects_an_old_block_time() {
        // The mock fixes the block time now and tip_is_fresh reads the clock again later, so
        // the outside cases keep a few seconds of margin or a second tick lands them inside.
        let outside = crate::operator::escrow_sweep::CHANNEL_MAX_AGE_SECS + 5;
        for (age, fresh) in [(1, true), (outside, false), (-outside, false)] {
            let mut server = mockito::Server::new_async().await;
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::Regex(
                    r#""method"\s*:\s*"getBlockTime""#.into(),
                ))
                .with_status(200)
                .with_body(format!(
                    r#"{{"jsonrpc":"2.0","result":{},"id":0}}"#,
                    chrono::Utc::now().timestamp() - age
                ))
                .create_async()
                .await;

            let got = make_client_at(&server.url()).tip_is_fresh(9).await.unwrap();

            assert_eq!(got, fresh, "block {age}s old");
        }
    }

    fn make_client_fast_at(url: &str) -> RpcClientWithRetry {
        RpcClientWithRetry::with_retry_config(
            url.to_string(),
            RetryConfig {
                max_attempts: 5,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        )
    }
}
