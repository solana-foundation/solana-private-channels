use super::rpc::RpcPoller;
use super::types::BlockFetch;
use crate::channel_utils::send_guaranteed;
use crate::config::ProgramType;
use crate::error::{DataSourceError, DataSourceRpcError};
use crate::indexer::datasource::common::{datasource::DataSource, types::*};
use crate::indexer::datasource::rpc_polling::decoder;
use crate::metrics;
use async_trait::async_trait;
use private_channel_metrics::{HealthState, MetricLabel};
use solana_commitment_config::CommitmentLevel;
use solana_transaction_status::UiTransactionEncoding;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

pub struct RpcPollingSource {
    rpc_url: String,
    from_slot: Option<u64>,
    poll_interval_ms: u64,
    error_retry_interval_ms: u64,
    batch_size: usize,
    encoding: UiTransactionEncoding,
    commitment: CommitmentLevel,
    program_type: ProgramType,
    escrow_instance_id: Option<solana_sdk::pubkey::Pubkey>,
    // Optional archival/full-history RPC consulted once when the primary returns
    // a slot with missing meta. Must be an archival endpoint; a load-balanced
    // peer can return the same `meta: null` for an archived slot, making failover
    // a no-op.
    fallback_rpc_url: Option<String>,
    health: Option<Arc<HealthState>>,
}

impl RpcPollingSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rpc_url: String,
        from_slot: Option<u64>,
        poll_interval_ms: u64,
        error_retry_interval_ms: u64,
        batch_size: usize,
        encoding: UiTransactionEncoding,
        commitment: CommitmentLevel,
        program_type: ProgramType,
        escrow_instance_id: Option<solana_sdk::pubkey::Pubkey>,
        fallback_rpc_url: Option<String>,
    ) -> Self {
        Self {
            rpc_url,
            from_slot,
            poll_interval_ms,
            error_retry_interval_ms,
            batch_size,
            encoding,
            commitment,
            program_type,
            escrow_instance_id,
            fallback_rpc_url,
            health: None,
        }
    }

    pub fn with_health(mut self, health: Arc<HealthState>) -> Self {
        self.health = Some(health);
        self
    }
}

/// Re-fetches `slot` once from the fallback RPC, returning its decoded instructions only
/// if the block now decodes in full AND its blockhash matches `expected_blockhash` (the
/// primary's). The blockhash check prevents a misconfigured (wrong-cluster, pruned) or
/// compromised fallback from substituting a divergent-fork or fabricated block for the
/// same slot number. It does not stand in the way of a legitimate recovery: a blockhash
/// covers the block's contents, not how much metadata an endpoint chose to serialize, so a
/// fuller copy of the same block still matches. Any error, absent slot, hash mismatch, or
/// repeated rejection yields None.
/// Decoding (not just the meta guard) is what qualifies the block, so a fallback serving
/// the same undecodable instruction is rejected here rather than accepted and failed later.
/// Uses the single-block entry point, not the batch classifier: one arbitrary slot has
/// no anchor to prove absence from, and this caller only ever wanted contents or nothing.
pub(crate) async fn refetch_slot_via_fallback(
    fallback: &RpcPoller,
    slot: u64,
    expected_blockhash: &str,
    program_type: ProgramType,
    escrow_instance_id: Option<&solana_sdk::pubkey::Pubkey>,
) -> Option<Vec<InstructionWithMetadata>> {
    let mut block = match fallback.get_block_present(slot).await {
        Ok(Some(block)) if block.blockhash == expected_blockhash => block,
        // A different hash for the same slot means the fallback is on another cluster or a
        // divergent fork, so it can never substitute. Said out loud because the rejection
        // is otherwise invisible: a misconfigured fallback looks exactly like a correctly
        // configured one that happens never to help.
        Ok(Some(block)) => {
            warn!(
                "Fallback RPC served slot {} as blockhash {} but the primary served {}; rejecting it (wrong cluster or divergent fork)",
                slot, block.blockhash, expected_blockhash
            );
            return None;
        }
        _ => return None,
    };

    decode_fetched_block(fallback, &mut block, slot, program_type, escrow_instance_id)
        .await
        .ok()
}

/// Decodes a fetched block. An escrow block with no transactions is first confirmed through
/// its signatures view, because an empty list is not proof the slot held nothing.
/// Withdraw skips this: the channel node builds both views from one list, so it proves nothing.
pub(crate) async fn decode_fetched_block(
    poller: &RpcPoller,
    block: &mut super::types::RpcBlock,
    slot: u64,
    program_type: ProgramType,
    escrow_instance_id: Option<&solana_sdk::pubkey::Pubkey>,
) -> Result<Vec<InstructionWithMetadata>, decoder::SlotRejection> {
    if program_type == ProgramType::Escrow && block.transactions.is_empty() {
        let confirmed = poller
            .confirm_empty_block(slot, &block.blockhash)
            .await
            .map_err(|e| decoder::SlotRejection::EmptyUnconfirmed {
                reason: e.to_string(),
            })?;
        if !confirmed {
            return Err(decoder::SlotRejection::EmptyUnconfirmed {
                reason: "its signatures view lists transactions or names another blockhash"
                    .to_string(),
            });
        }
    } else if let Some(index) = block
        .transactions
        .iter()
        .position(|tx| tx.needs_index_key())
    {
        // Get the entire slot's keys once. Doing this at decode time lets the
        // archival endpoint recover a torn read and avoids work for gap witnesses.
        let reject = |reason| decoder::SlotRejection::Malformed {
            signature: format!("tx#{index}"),
            reason,
        };
        let view = poller
            .signatures_view(slot)
            .await
            .map_err(|err| reject(err.to_string()))?
            .ok_or_else(|| reject("missing v2 signatures view".into()))?;
        block.attach_index_keys(view).map_err(reject)?;
    }
    decoder::decode_slot(block, slot, program_type, escrow_instance_id)
}

#[async_trait]
impl DataSource for RpcPollingSource {
    async fn start(
        &mut self,
        tx: InstructionSender,
        cancellation_token: CancellationToken,
    ) -> Result<tokio::task::JoinHandle<()>, DataSourceError> {
        let poller = Arc::new(RpcPoller::new(
            self.rpc_url.clone(),
            self.encoding,
            self.commitment,
        ));

        // Built once, used only when a slot arrives unusable. Blank means unset (env renders
        // an unconfigured var as ""), and the value is trimmed rather than merely tested, so
        // a whitespace-only setting reads as absent everywhere instead of aiming a poller at
        // "   " and spending one doomed request per rejected slot.
        let fallback_poller = self
            .fallback_rpc_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(|url| {
                Arc::new(RpcPoller::new(
                    url.to_string(),
                    self.encoding,
                    self.commitment,
                ))
            });

        // Current slot is either the from slot or the latest slot
        let mut current_slot = if let Some(slot) = self.from_slot {
            slot
        } else {
            poller
                .get_latest_slot()
                .await
                .map_err(DataSourceError::from)?
        };

        let batch_size = self.batch_size;
        let poll_interval_ms = self.poll_interval_ms;
        let error_retry_interval_ms = self.error_retry_interval_ms;
        let program_type = self.program_type;
        let escrow_instance_id = self.escrow_instance_id;
        let health = self.health.clone();

        let handle = tokio::spawn(async move {
            info!(
                "Starting RPC polling from slot {} for program {:?}",
                current_slot, program_type
            );
            // Last block completed, which the next poll's first block must name exactly.
            let mut last_block: Option<u64> = None;

            loop {
                // Check for cancellation
                if cancellation_token.is_cancelled() {
                    info!("RPC polling source received cancellation signal, stopping...");
                    break;
                }
                // RPC reads race the token so shutdown abandons a stalled one; dropping a read is safe.
                let slots_result = tokio::select! {
                    _ = cancellation_token.cancelled() => break,
                    result = poller.get_slots_to_process(current_slot, batch_size) => result,
                };
                let (slots, chain_tip) = match slots_result {
                    Ok(result) => result,
                    Err(e) => {
                        {
                            error!("Failed to get slots to process: {}", e);
                            metrics::INDEXER_RPC_ERRORS
                                .with_label_values(&[program_type.as_label(), "get_slots"])
                                .inc();
                        }
                        tokio::time::sleep(Duration::from_millis(error_retry_interval_ms)).await;
                        continue;
                    }
                };
                metrics::INDEXER_CHAIN_TIP_SLOT
                    .with_label_values(&[program_type.as_label()])
                    .set(chain_tip as f64);
                if let Some(h) = &health {
                    h.set_pending(chain_tip.saturating_sub(current_slot));
                }

                // If no slots available, wait and retry
                if slots.is_empty() {
                    tokio::time::sleep(Duration::from_millis(poll_interval_ms)).await;
                    continue;
                }

                // Fetch blocks in batch
                let blocks = tokio::select! {
                    _ = cancellation_token.cancelled() => break,
                    blocks = poller.get_blocks_batch(slots.clone(), last_block) => blocks,
                };

                // Parse and send instructions from each block
                for (slot, block_result) in blocks {
                    let mut blockhash = None;
                    match block_result {
                        Ok(BlockFetch::Present(mut block)) => {
                            // A block with incomplete meta, or holding a supported instruction
                            // that will not decode, leaves the slot's contents unknown. Try
                            // one fallback re-fetch; if that is unconfigured, unavailable or
                            // also rejected, fail closed like an unavailable block: no
                            // SlotComplete, no advance, re-fetch on the next poll.
                            // Leaving the slot loop skips SlotComplete; the outer check then stops.
                            let decoded = tokio::select! {
                                _ = cancellation_token.cancelled() => break,
                                decoded = decode_fetched_block(
                                    &poller,
                                    &mut block,
                                    slot,
                                    program_type,
                                    escrow_instance_id.as_ref(),
                                ) => decoded,
                            };
                            let instructions_with_meta = match decoded {
                                Ok(instructions) => instructions,
                                Err(rejection) => {
                                    let recovered = match &fallback_poller {
                                        Some(fallback) => tokio::select! {
                                            _ = cancellation_token.cancelled() => break,
                                            recovered = refetch_slot_via_fallback(
                                                fallback,
                                                slot,
                                                &block.blockhash,
                                                program_type,
                                                escrow_instance_id.as_ref(),
                                            ) => recovered,
                                        },
                                        None => None,
                                    };
                                    match recovered {
                                        Some(instructions) => {
                                            info!(
                                                "Slot {} recovered from fallback RPC after primary returned {}",
                                                slot, rejection
                                            );
                                            instructions
                                        }
                                        None => {
                                            error!(
                                                "Slot {} {}; refusing to checkpoint past unknown contents",
                                                slot, rejection
                                            );
                                            metrics::INDEXER_RPC_ERRORS
                                                .with_label_values(&[
                                                    program_type.as_label(),
                                                    rejection.metric_label(),
                                                ])
                                                .inc();
                                            tokio::time::sleep(Duration::from_millis(
                                                error_retry_interval_ms,
                                            ))
                                            .await;
                                            break;
                                        }
                                    }
                                }
                            };

                            last_block = Some(slot);
                            blockhash = Some(block.blockhash.clone());
                            if !instructions_with_meta.is_empty() {
                                info!(
                                    "Slot {}: found {} {:?} instructions",
                                    slot,
                                    instructions_with_meta.len(),
                                    program_type
                                );
                            } else {
                                debug!("Slot {}: found no {:?} instructions", slot, program_type);
                            }

                            for instruction_meta in instructions_with_meta {
                                if let Err(e) = send_guaranteed(
                                    &tx,
                                    ProcessorMessage::Instruction(instruction_meta),
                                    "instruction",
                                )
                                .await
                                {
                                    error!(
                                        "Instruction send failed, stopping RPC polling gracefully: {}",
                                        e
                                    );
                                    break;
                                }
                            }
                        }
                        Ok(BlockFetch::Skipped) => {
                            debug!("Slot {} proven empty by a later block's parent link", slot);
                        }
                        Ok(BlockFetch::Unavailable) => {
                            error!(
                                "Slot {} is unavailable: a block exists here that this endpoint will not serve; refusing to checkpoint past unknown contents",
                                slot
                            );
                            metrics::INDEXER_RPC_ERRORS
                                .with_label_values(&[program_type.as_label(), "block_unavailable"])
                                .inc();
                            // Fail closed, Break so the next poll re-fetches from `current_slot`.
                            tokio::time::sleep(Duration::from_millis(error_retry_interval_ms))
                                .await;
                            break;
                        }
                        Err(e) => {
                            // An unproven slot wedges the checkpoint exactly like an
                            // unavailable one and needs an operator, while a transport
                            // failure is an ordinary retry. Separate labels so the
                            // page can tell the two apart.
                            let error_type = match e {
                                DataSourceRpcError::Unproven { .. } => "block_unproven",
                                _ => "get_block",
                            };
                            error!("Failed to fetch block {}: {}", slot, e);
                            metrics::INDEXER_RPC_ERRORS
                                .with_label_values(&[program_type.as_label(), error_type])
                                .inc();
                            // Don't emit SlotComplete or advance — that would
                            // checkpoint past an unparsed slot and lose anything in it.
                            // Break so the next poll re-fetches from `current_slot`.
                            tokio::time::sleep(Duration::from_millis(error_retry_interval_ms))
                                .await;
                            break;
                        }
                    }

                    // Send SlotComplete marker for this slot
                    let send_res = send_guaranteed(
                        &tx,
                        ProcessorMessage::SlotComplete {
                            slot,
                            program_type,
                            blockhash,
                        },
                        "SlotComplete marker",
                    )
                    .await;
                    if let Err(e) = send_res {
                        error!(
                            "SlotComplete send failed, stopping RPC polling gracefully: {}",
                            e
                        );
                        break;
                    }

                    current_slot = slot + 1;
                }

                // Log progress periodically
                if current_slot.is_multiple_of(1000) {
                    info!(
                        "RPC polling progress: processed up to slot {}",
                        current_slot
                    );
                }
            }

            info!("RPC polling source stopped gracefully");
        });

        Ok(handle)
    }

    async fn shutdown(&mut self) -> Result<(), DataSourceError> {
        info!("RPC polling source shutdown requested (no additional cleanup needed)");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{BackfillError, IndexerError};
    use crate::indexer::backfill::fill_slot_range;
    use crate::test_utils::rpc_blocks::{create_test_block, v2_transaction};
    use crate::test_utils::rpc_mocks::{mock_get_blocks, mock_get_blocks_with_limit};
    use mockito::Server;
    use serde_json::json;
    use tokio::sync::mpsc;

    const WITHDRAW_HASH: &str = "TestBlockHash11111111111111111111111111111";

    fn mock_get_slot(server: &mut Server, slot: u64) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                json!({ "method": "getSlot" }),
            ))
            .with_status(200)
            .with_body(json!({ "jsonrpc": "2.0", "result": slot, "id": 1 }).to_string())
            .expect_at_least(1)
            .create()
    }

    fn mock_get_block_success(
        server: &mut Server,
        slot: u64,
        expect_at_least: usize,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "result": {
                        "blockhash": "TestBlockHash11111111111111111111111111111",
                        "parentSlot": slot - 1,
                        "transactions": [],
                        // Also answers the signatures view, so an escrow consumer can confirm it empty.
                        "signatures": []
                    },
                    "id": 1
                })
                .to_string(),
            )
            .expect_at_least(expect_at_least)
            .create()
    }

    /// As `mock_get_block_success` but with a caller-chosen parent slot, so a test
    /// can build or break the chain link deliberately.
    fn mock_get_block_at_parent(server: &mut Server, slot: u64, parent_slot: u64) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "result": {
                        "blockhash": "TestBlockHash11111111111111111111111111111",
                        "parentSlot": parent_slot,
                        "transactions": [],
                        // Also answers the signatures view, so an escrow consumer can confirm it empty.
                        "signatures": []
                    },
                    "id": 1
                })
                .to_string(),
            )
            .expect_at_least(1)
            .create()
    }

    /// getBlock answers `-32009` for a slot the enumeration listed as a producer,
    /// so the classifier can prove nothing about it.
    fn mock_get_block_absent(
        server: &mut Server,
        slot: u64,
        expect_at_least: usize,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32009, "message": "Slot was skipped" },
                    "id": 1
                })
                .to_string(),
            )
            .expect_at_least(expect_at_least)
            .create()
    }

    fn mock_get_block_error(
        server: &mut Server,
        slot: u64,
        expect_at_least: usize,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "error": { "code": -32600, "message": "Invalid request" },
                    "id": 1
                })
                .to_string(),
            )
            .expect_at_least(expect_at_least)
            .create()
    }

    /// Program id and account keys for a top-level WithdrawFunds transaction, so a
    /// block built from these would yield exactly one indexed instruction if it
    /// were treated as a success.
    fn withdraw_block_transaction(meta: serde_json::Value) -> serde_json::Value {
        use crate::indexer::datasource::common::parser::withdraw::PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID;
        // WithdrawFunds: discriminator 0, then borsh amount (u64 LE) + None destination.
        let mut data = vec![0u8];
        data.extend_from_slice(&1000u64.to_le_bytes());
        data.push(0);
        let ix_data = bs58::encode(data).into_string();
        let mut account_keys: Vec<_> = (1u8..=5)
            .map(|seed| crate::test_utils::pubkey::test_pubkey(seed).to_string())
            .collect();
        account_keys.push(PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID.to_string());
        json!({
            "transaction": {
                "signatures": [crate::test_utils::pubkey::test_sig("withdraw")],
                "message": {
                    "accountKeys": account_keys,
                    "instructions": [{
                        "programIdIndex": 5,
                        "accounts": [0, 1, 2, 3, 4],
                        "data": ix_data
                    }]
                }
            },
            "meta": meta
        })
    }

    fn successful_withdraw() -> serde_json::Value {
        withdraw_block_transaction(json!({
            "err": null,
            "logMessages": null,
            "innerInstructions": null,
            "loadedAddresses": { "writable": [], "readonly": [] }
        }))
    }

    fn mock_withdraw_block(
        server: &mut Server,
        slot: u64,
        blockhash: &str,
        transactions: Vec<serde_json::Value>,
        expect_at_least: usize,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot, {
                    "encoding": "json",
                    "transactionDetails": "full",
                    "maxSupportedTransactionVersion": 2
                }]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "result": {
                        "blockhash": blockhash,
                        "parentSlot": slot - 1,
                        "transactions": transactions
                    },
                    "id": 1
                })
                .to_string(),
            )
            .expect_at_least(expect_at_least)
            .create()
    }

    fn mock_get_block_missing_meta(
        server: &mut Server,
        slot: u64,
        expect_at_least: usize,
    ) -> mockito::Mock {
        mock_withdraw_block(
            server,
            slot,
            WITHDRAW_HASH,
            vec![withdraw_block_transaction(serde_json::Value::Null)],
            expect_at_least,
        )
    }

    /// getBlock returns the same in-scope transaction but with complete (successful)
    /// meta, so the guard passes and the WithdrawFunds is indexed.
    fn mock_get_block_complete_withdraw(
        server: &mut Server,
        slot: u64,
        expect_at_least: usize,
    ) -> mockito::Mock {
        mock_withdraw_block(
            server,
            slot,
            WITHDRAW_HASH,
            vec![successful_withdraw()],
            expect_at_least,
        )
    }

    /// An Unavailable slot must fail closed exactly like a transport error:
    /// no SlotComplete, and the slot is re-fetched.
    #[tokio::test]
    async fn unavailable_does_not_emit_slot_complete_and_retries() {
        let mut server = Server::new_async().await;

        // Chain tip ahead and batch size 1 so each poll asks for exactly [100].
        let _m_slot = mock_get_slot(&mut server, 105);
        // Slot 100 is listed as a producer but cannot be served => Unavailable.
        let _m_enum = mock_get_blocks(&mut server, 100, 100, &[100]);
        let m_block = mock_get_block_absent(&mut server, 100, 2);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        // Slot 100 re-requested at least twice: it did not advance past the unavailable slot.
        m_block.assert();

        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        let advanced_past_100 = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::SlotComplete { slot, .. } if *slot == 100));
        assert!(
            !advanced_past_100,
            "SlotComplete{{slot:100}} must not be emitted for an unavailable slot"
        );
    }

    /// A proven skip keeps the old behavior: SlotComplete is emitted and polling
    /// advances past the slot.
    #[tokio::test]
    async fn proven_skip_emits_slot_complete_and_advances() {
        let mut server = Server::new_async().await;

        // Chain tip 103 => get_slots_to_process(100, 10) returns [100,101,102].
        let _m_slot = mock_get_slot(&mut server, 103);
        // Slot 100 produced nothing and 101's parent link names the anchor 99,
        // which proves it empty, so polling must advance past it.
        let _m_enum = mock_get_blocks(&mut server, 100, 102, &[101, 102]);
        let _m101 = mock_get_block_at_parent(&mut server, 101, 99);
        let _m102 = mock_get_block_at_parent(&mut server, 102, 101);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            10,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        let mut seen = std::collections::HashSet::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
        while seen.len() < 3 && tokio::time::Instant::now() < deadline {
            if let Ok(Some(ProcessorMessage::SlotComplete { slot, .. })) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                seen.insert(slot);
            }
        }
        cancel.cancel();
        let _ = handle.await;

        assert!(
            seen.contains(&100),
            "SlotComplete{{slot:100}} must be emitted for a proven-skipped slot; got {seen:?}"
        );
        assert!(
            seen.contains(&101) && seen.contains(&102),
            "polling must advance past the skipped slot; got {seen:?}"
        );
    }

    /// getBlock failure must not emit SlotComplete or advance.
    /// The failed slot is re-fetched on the next poll.
    #[tokio::test]
    async fn fetch_error_does_not_emit_slot_complete_and_retries() {
        let mut server = Server::new_async().await;

        // Chain tip ahead and batch size 1 so each poll asks for exactly [100].
        let _m_slot = mock_get_slot(&mut server, 105);
        let _m_enum = mock_get_blocks(&mut server, 100, 100, &[100]);
        // Slot 100 always fails; expect >=2 retries proving no advance past it.
        let m_block_err = mock_get_block_error(&mut server, 100, 2);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100), // from_slot, start exactly at the failing slot
            10,        // poll_interval_ms, tight loop for the test
            10,        // error_retry_interval_ms, quick retry on error
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        // Allow at least a couple of poll iterations against the failing slot.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        // Assert: at least two attempts on slot 100 (proves it didn't advance past it).
        m_block_err.assert();

        // Assert: no SlotComplete was emitted for slot 100 — checkpoint must not move.
        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        let advanced_past_100 = messages.iter().any(|m| {
            matches!(
                m,
                ProcessorMessage::SlotComplete { slot, .. } if *slot == 100
            )
        });
        assert!(
            !advanced_past_100,
            "SlotComplete{{slot:100}} must not be emitted on fetch failure"
        );
    }

    /// Happy path: a successful getBlock emits SlotComplete and
    /// advances `current_slot`, so subsequent polls request later slots.
    #[tokio::test]
    async fn fetch_success_emits_slot_complete_and_advances() {
        let mut server = Server::new_async().await;

        // Chain tip 103 => get_slots_to_process(100, 10) returns [100,101,102].
        let _m_slot = mock_get_slot(&mut server, 103);
        let _m_enum = mock_get_blocks(&mut server, 100, 102, &[100, 101, 102]);
        let _m_b100 = mock_get_block_success(&mut server, 100, 1);
        let _m_b101 = mock_get_block_success(&mut server, 101, 1);
        let _m_b102 = mock_get_block_success(&mut server, 102, 1);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            10,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        // Collect SlotCompletes until we see 100,101,102 or time out.
        let mut seen = std::collections::HashSet::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
        while seen.len() < 3 && tokio::time::Instant::now() < deadline {
            if let Ok(Some(ProcessorMessage::SlotComplete { slot, .. })) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                seen.insert(slot);
            }
        }
        cancel.cancel();
        let _ = handle.await;

        assert!(
            seen.contains(&100) && seen.contains(&101) && seen.contains(&102),
            "expected SlotComplete for 100,101,102; got {:?}",
            seen
        );
    }

    /// With no fallback configured, a block with a `meta: null` in-scope
    /// transaction must not emit SlotComplete (no checkpoint advance), must
    /// re-request the same slot, and must not emit a phantom Instruction. Without
    /// the guard the WithdrawFunds in the block would be indexed and the slot
    /// would advance, so both assertions are falsifiable.
    #[tokio::test]
    async fn missing_meta_does_not_emit_slot_complete_or_instruction() {
        let mut server = Server::new_async().await;

        // Chain tip ahead and batch size 1 so each poll asks for exactly [100].
        let _m_slot = mock_get_slot(&mut server, 105);
        let _m_enum = mock_get_blocks(&mut server, 100, 100, &[100]);
        // Slot 100 always returns missing meta; expect >=2 fetches proving no advance.
        let m_block = mock_get_block_missing_meta(&mut server, 100, 2);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Withdraw,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        // Slot 100 re-requested at least twice: the guard did not advance past it.
        m_block.assert();

        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        let emitted_slot_complete = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::SlotComplete { slot, .. } if *slot == 100));
        assert!(
            !emitted_slot_complete,
            "SlotComplete{{slot:100}} must not be emitted for an incomplete block"
        );
        let emitted_instruction = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::Instruction(_)));
        assert!(
            !emitted_instruction,
            "no phantom Instruction must be emitted for an incomplete block"
        );
    }

    /// The primary returns missing meta but a configured fallback returns the
    /// complete block; the slot is parsed (Instruction emitted), SlotComplete is
    /// emitted, and polling advances.
    #[tokio::test]
    async fn missing_meta_recovers_from_fallback() {
        let mut primary = Server::new_async().await;
        let mut fallback = Server::new_async().await;

        let _m_slot = mock_get_slot(&mut primary, 103);
        let _m_enum = mock_get_blocks(&mut primary, 100, 102, &[100, 101, 102]);
        let _m_primary = mock_get_block_missing_meta(&mut primary, 100, 1);
        // Later slots resolve cleanly so the loop can advance past 100.
        let _m_p101 = mock_get_block_success(&mut primary, 101, 1);
        let _m_p102 = mock_get_block_success(&mut primary, 102, 1);
        // The fallback path asks for one slot's contents, so it must issue only a
        // getBlock: attempting a chain proof there would have no anchor to prove from.
        let fallback_enum = fallback
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlocks"
            })))
            .expect(0)
            .create();
        let m_fallback = mock_get_block_complete_withdraw(&mut fallback, 100, 1);

        let mut source = RpcPollingSource::new(
            primary.url(),
            Some(100),
            10,
            10,
            10,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Withdraw,
            None,
            Some(fallback.url()),
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        let mut saw_slot_100 = false;
        let mut saw_instruction = false;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(600);
        while tokio::time::Instant::now() < deadline && !(saw_slot_100 && saw_instruction) {
            match tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await {
                Ok(Some(ProcessorMessage::SlotComplete { slot: 100, .. })) => saw_slot_100 = true,
                Ok(Some(ProcessorMessage::Instruction(_))) => saw_instruction = true,
                Ok(Some(_)) => {}
                _ => {}
            }
        }
        cancel.cancel();
        let _ = handle.await;

        m_fallback.assert();
        fallback_enum.assert();
        assert!(
            saw_slot_100,
            "SlotComplete{{slot:100}} must be emitted after fallback recovery"
        );
        assert!(
            saw_instruction,
            "the fallback block's WithdrawFunds must be indexed"
        );
    }

    /// A primary whose meta omits `err` cannot prove the WithdrawFunds succeeded, so the
    /// slot must go to the fallback exactly like `meta: null`. Accepting the primary would
    /// index a withdrawal whose burn may have failed, and never contact the fallback.
    #[tokio::test]
    async fn missing_err_recovers_from_fallback() {
        let mut primary = Server::new_async().await;
        let mut fallback = Server::new_async().await;
        let slot = 100;

        let _m_slot = mock_get_slot(&mut primary, 101);
        let _m_enum = mock_get_blocks(&mut primary, slot, slot, &[slot]);
        let meta_without_err = json!({
            "logMessages": null,
            "innerInstructions": null,
            "loadedAddresses": { "writable": [], "readonly": [] }
        });
        let _m_primary = mock_withdraw_block(
            &mut primary,
            slot,
            WITHDRAW_HASH,
            vec![withdraw_block_transaction(meta_without_err)],
            1,
        );
        let m_fallback = mock_get_block_complete_withdraw(&mut fallback, slot, 1);

        let mut source = RpcPollingSource::new(
            primary.url(),
            Some(slot),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Withdraw,
            None,
            Some(fallback.url()),
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        let mut saw_slot_complete = false;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(600);
        while tokio::time::Instant::now() < deadline && !saw_slot_complete {
            if let Ok(Some(ProcessorMessage::SlotComplete {
                slot: completed, ..
            })) = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                saw_slot_complete = completed == slot;
            }
        }
        cancel.cancel();
        let _ = handle.await;

        m_fallback.assert();
        assert!(
            saw_slot_complete,
            "SlotComplete{{slot:{slot}}} must be emitted after fallback recovery"
        );
    }

    /// A malformed transaction fails the slot like missing meta does: with no fallback the
    /// slot never completes, and a fallback serving the block intact recovers it.
    #[tokio::test]
    async fn malformed_transaction_fails_closed_or_recovers_from_fallback() {
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 101);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let mut transaction = successful_withdraw();
        transaction["transaction"]["signatures"] = json!([bs58::encode([1u8; 63]).into_string()]);
        // A second fetch means the first attempt ran to its end and the source retried.
        let bad = mock_withdraw_block(&mut primary, 100, WITHDRAW_HASH, vec![transaction], 2);

        let messages =
            poll_slot_100(&primary, None, ProgramType::Withdraw, |_| bad.matched()).await;
        assert!(
            !completed(&messages, 100),
            "a malformed slot must not complete"
        );

        let mut fallback = Server::new_async().await;
        let m_fallback = mock_get_block_complete_withdraw(&mut fallback, 100, 1);
        let messages = poll_slot_100(&primary, Some(&fallback), ProgramType::Withdraw, |m| {
            completed(m, 100)
        })
        .await;
        m_fallback.assert();
        assert!(
            completed(&messages, 100),
            "the fallback's intact block completes the slot"
        );
        assert!(messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::Instruction(_))));
    }

    /// Serves an empty full-view block for `slot`, which only the signatures view can confirm.
    fn mock_empty_full_block(server: &mut Server, slot: u64) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [slot, { "transactionDetails": "full" }]
            })))
            .with_status(200)
            .with_body(
                json!({
                    "jsonrpc": "2.0",
                    "result": {
                        "blockhash": format!("TestBlockHash{slot}"),
                        "parentSlot": slot - 1,
                        "transactions": []
                    },
                    "id": 1
                })
                .to_string(),
            )
            .create()
    }

    /// Polls from slot 100 with `program_type` until `done` holds, or 10 s pass, and returns
    /// every message sent. Waiting on a condition instead of a fixed sleep keeps slow CI green.
    async fn poll_slot_100(
        primary: &Server,
        fallback: Option<&Server>,
        program_type: ProgramType,
        done: impl Fn(&[ProcessorMessage]) -> bool,
    ) -> Vec<ProcessorMessage> {
        poll_slot_100_at(primary.url(), fallback, program_type, done).await
    }

    /// `poll_slot_100` against any primary URL, such as a stall server in front of mockito.
    async fn poll_slot_100_at(
        primary_url: String,
        fallback: Option<&Server>,
        program_type: ProgramType,
        done: impl Fn(&[ProcessorMessage]) -> bool,
    ) -> Vec<ProcessorMessage> {
        let mut source = RpcPollingSource::new(
            primary_url,
            Some(100),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            program_type,
            None,
            fallback.map(|server| server.url()),
        );
        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();
        let mut messages = vec![];
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while !done(&messages) && tokio::time::Instant::now() < deadline {
            if let Ok(Some(message)) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                messages.push(message);
            }
        }
        cancel.cancel();
        let _ = handle.await;
        messages.extend(std::iter::from_fn(|| rx.try_recv().ok()));
        messages
    }

    fn completed(messages: &[ProcessorMessage], slot: u64) -> bool {
        messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::SlotComplete { slot: s, .. } if *s == slot))
    }

    async fn backfill_slot_100(
        server: &Server,
    ) -> (Result<u64, IndexerError>, Vec<ProcessorMessage>) {
        let poller = RpcPoller::new(
            server.url(),
            UiTransactionEncoding::Json,
            CommitmentLevel::Finalized,
        );
        let (tx, mut rx) = mpsc::channel(16);
        let result =
            fill_slot_range(&poller, None, 99, 100, 1, ProgramType::Withdraw, None, &tx).await;
        (result, std::iter::from_fn(|| rx.try_recv().ok()).collect())
    }

    #[test]
    fn malformed_v2_envelopes_reject_the_slot() {
        let tx = v2_transaction(successful_withdraw(), 4);
        for (path, replacement) in [
            ("/version", json!(3)),
            ("/transactionId", json!("01".repeat(31))),
            ("/transactionId", json!("zz".repeat(32))),
            (
                "/transaction/message/header/numRequiredSignatures",
                json!(1),
            ),
            ("/transaction/signatures/0/publicKey", json!(null)),
            ("/transaction/signatures/0/bump", json!(256)),
            (
                "/transaction/signatures/1/signature",
                json!("aa".repeat(63)),
            ),
            ("/transaction/signatures/1/scheme", json!("unknown")),
            ("/transaction/signatures", json!(["0".repeat(5099), "bad"])),
        ] {
            let mut bad = tx.clone();
            *bad.pointer_mut(path).unwrap() = replacement;
            let mut block = create_test_block();
            block
                .transactions
                .push(serde_json::from_value(bad).unwrap());
            assert!(
                matches!(
                    decoder::decode_slot(&block, 100, ProgramType::Withdraw, None),
                    Err(decoder::SlotRejection::Malformed { .. })
                ),
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn edgenet_v2_requires_a_matching_signatures_view() {
        use crate::test_utils::{pubkey::test_sig, rpc_mocks::mock_get_block_signatures};

        // Edgenet 5.0.0-alpha.2, slot 2160231. Use the observed index key and
        // replace the long base58 signer and unrelated instruction with fixtures.
        let key = "3986FpPKbGpZt2rXbLzr5AkHaLVsCHWdC63FkqHPVZsadRmwtmPuUuekGDYQp9miPtqykp3BwjDudsFSkZbVDAni".to_string();
        let legacy = test_sig("withdraw");
        let mut tx = successful_withdraw();
        tx["version"] = json!(2);
        tx["transaction"]["signatures"] = json!(["3".repeat(5099)]);
        tx["transaction"]["message"]["header"] = json!({
            "numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 1
        });
        let mut server = Server::new_async().await;
        let _blocks = mock_get_blocks(&mut server, 100, 100, &[100]);
        let _full = mock_withdraw_block(
            &mut server,
            100,
            WITHDRAW_HASH,
            vec![successful_withdraw(), tx],
            1,
        );
        let keys = vec![legacy.clone(), key.clone()];
        for (hash, signatures, valid) in [
            ("fork", keys.clone(), false),
            (WITHDRAW_HASH, vec![key.clone()], false),
            (WITHDRAW_HASH, vec![key.clone(), legacy.clone()], false),
            (
                WITHDRAW_HASH,
                vec![legacy.clone(), test_sig("bad padding")],
                false,
            ),
            (WITHDRAW_HASH, keys, true),
        ] {
            let view = mock_get_block_signatures(&mut server, 100, hash, signatures);
            let (result, messages) = backfill_slot_100(&server).await;
            view.assert();
            view.remove();
            if valid {
                assert_eq!(result.unwrap(), 1);
                let ProcessorMessage::Instruction(row) = &messages[1] else {
                    panic!("missing v2 withdrawal")
                };
                assert_eq!(row.signature.as_ref(), Some(&key));
                assert!(completed(&messages, 100));
            } else {
                assert!(matches!(
                    result,
                    Err(IndexerError::Backfill(BackfillError::Malformed {
                        slot: 100,
                        ..
                    }))
                ));
                assert!(messages.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn missing_v2_id_withholds_the_whole_slot_in_polling_and_backfill() {
        let mut server = Server::new_async().await;
        let _slot = mock_get_slot(&mut server, 101);
        let _blocks = mock_get_blocks(&mut server, 100, 100, &[100]);
        let mut v2 = v2_transaction(successful_withdraw(), 2);
        v2.as_object_mut().unwrap().remove("transactionId");
        let transactions = vec![successful_withdraw(), v2];
        let bad = mock_withdraw_block(&mut server, 100, WITHDRAW_HASH, transactions, 2);
        let live = poll_slot_100(&server, None, ProgramType::Withdraw, |_| bad.matched()).await;
        bad.assert();
        assert!(live.is_empty());

        let (result, backfilled) = backfill_slot_100(&server).await;
        assert!(matches!(
            result,
            Err(IndexerError::Backfill(BackfillError::Malformed {
                slot: 100,
                ..
            }))
        ));
        assert!(backfilled.is_empty());
    }

    #[tokio::test]
    async fn polling_and_backfill_agree_on_mixed_version_block() {
        use crate::test_utils::pubkey::test_sig;

        let mut server = Server::new_async().await;
        let _slot = mock_get_slot(&mut server, 101);
        let _blocks = mock_get_blocks(&mut server, 100, 100, &[100]);
        let signed = |version: serde_json::Value, label: &str| {
            let mut tx = successful_withdraw();
            tx["version"] = version;
            tx["transaction"]["signatures"] = json!([test_sig(label)]);
            tx
        };
        // A failed v2 still occupies its position in the block.
        let mut failed = v2_transaction(successful_withdraw(), 1);
        failed["meta"]["err"] = json!("AccountNotFound");
        let transactions = vec![
            signed(json!("legacy"), "legacy"),
            signed(json!(0), "v0"),
            failed,
            signed(json!(1), "v1"),
            v2_transaction(successful_withdraw(), 2),
        ];
        let block = mock_withdraw_block(&mut server, 100, WITHDRAW_HASH, transactions, 2);
        let no_extra_read = crate::test_utils::rpc_mocks::mock_get_block_signatures(
            &mut server,
            100,
            WITHDRAW_HASH,
            vec![],
        )
        .expect(0);
        let live = poll_slot_100(&server, None, ProgramType::Withdraw, |messages| {
            completed(messages, 100)
        })
        .await;

        let (result, backfilled) = backfill_slot_100(&server).await;
        assert_eq!(result.unwrap(), 1);
        block.assert();
        no_extra_read.assert();
        let mut key = [0xffu8; 64];
        key[..32].fill(2);
        let expected = [
            (0, test_sig("legacy")),
            (1, test_sig("v0")),
            (3, test_sig("v1")),
            (4, bs58::encode(key).into_string()),
        ];
        for messages in [live, backfilled] {
            assert_eq!(messages.len(), expected.len() + 1);
            for (message, (index, signature)) in messages.iter().zip(&expected) {
                let ProcessorMessage::Instruction(ix) = message else {
                    panic!("expected a withdrawal before slot completion, got {message:?}");
                };
                assert_eq!(
                    (ix.slot, ix.transaction_index, ix.instruction_index),
                    (100, *index, 0)
                );
                assert_eq!(ix.signature.as_ref(), Some(signature));
            }
            assert!(matches!(
                messages.last(),
                Some(ProcessorMessage::SlotComplete {
                    slot: 100,
                    program_type: ProgramType::Withdraw,
                    blockhash: Some(hash),
                }) if hash == WITHDRAW_HASH
            ));
        }
    }

    /// An escrow block served with no transactions, while its signatures view lists one,
    /// was truncated: the slot must not complete, and with no fallback it retries.
    #[tokio::test]
    async fn escrow_unconfirmed_empty_block_fails_closed() {
        use crate::test_utils::{pubkey::test_sig, rpc_mocks::mock_get_block_signatures};
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 101);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _full = mock_empty_full_block(&mut primary, 100);
        let confirm = mock_get_block_signatures(
            &mut primary,
            100,
            "TestBlockHash100",
            vec![test_sig("dropped")],
        )
        .expect_at_least(2);

        let messages =
            poll_slot_100(&primary, None, ProgramType::Escrow, |_| confirm.matched()).await;

        confirm.assert();
        assert!(
            !completed(&messages, 100),
            "an unproven empty block must not complete"
        );
    }

    /// The same truncated escrow block is recovered from a fallback that serves it in full.
    #[tokio::test]
    async fn escrow_unconfirmed_empty_block_recovers_from_fallback() {
        use crate::test_utils::{
            pubkey::test_sig,
            rpc_mocks::{mock_get_block_signatures, mock_get_block_with_deposit},
        };
        let mut primary = Server::new_async().await;
        let mut fallback = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 101);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _full = mock_empty_full_block(&mut primary, 100);
        let _confirm = mock_get_block_signatures(
            &mut primary,
            100,
            "TestBlockHash100",
            vec![test_sig("dropped")],
        );
        let m_fallback = mock_get_block_with_deposit(&mut fallback, 100, 99, 500);

        let messages = poll_slot_100(&primary, Some(&fallback), ProgramType::Escrow, |m| {
            completed(m, 100)
        })
        .await;

        m_fallback.assert();
        assert!(
            completed(&messages, 100),
            "the fallback's full block completes the slot"
        );
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, ProcessorMessage::Instruction(_))),
            "the deposit the primary dropped is indexed"
        );
    }

    /// A real empty escrow block confirms through its signatures view and completes.
    #[tokio::test]
    async fn escrow_confirmed_empty_block_completes() {
        use crate::test_utils::rpc_mocks::mock_get_block_signatures;
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 101);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _full = mock_empty_full_block(&mut primary, 100);
        let confirm = mock_get_block_signatures(&mut primary, 100, "TestBlockHash100", vec![])
            .expect_at_least(1);

        let messages =
            poll_slot_100(&primary, None, ProgramType::Escrow, |m| completed(m, 100)).await;

        confirm.assert();
        assert!(completed(&messages, 100));
    }

    /// The channel node builds both views from one list, so withdraw never pays for a confirm.
    #[tokio::test]
    async fn withdraw_empty_block_is_not_confirmed() {
        use crate::test_utils::rpc_mocks::mock_get_block_signatures;
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 101);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _full = mock_empty_full_block(&mut primary, 100);
        let confirm =
            mock_get_block_signatures(&mut primary, 100, "TestBlockHash100", vec![]).expect(0);

        let messages =
            poll_slot_100(&primary, None, ProgramType::Withdraw, |m| completed(m, 100)).await;

        confirm.assert();
        assert!(completed(&messages, 100));
    }

    /// One slot per poll puts every link across a batch boundary. Block 101 names parent 55
    /// after block 100 completed, so it contradicts the chain and must never complete.
    #[tokio::test]
    async fn a_contradicting_block_in_the_next_poll_never_completes() {
        use crate::test_utils::rpc_mocks::mock_get_block_at;
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 102);
        let _first = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _second = mock_get_blocks(&mut primary, 101, 101, &[101]);
        let _b100 = mock_get_block_at(&mut primary, 100, 99);
        let b101 = mock_get_block_at(&mut primary, 101, 55).expect_at_least(2);

        let messages =
            poll_slot_100(&primary, None, ProgramType::Withdraw, |_| b101.matched()).await;

        assert!(completed(&messages, 100), "block 100 links to the anchor");
        assert!(
            !completed(&messages, 101),
            "block 101 contradicts the block completed before it"
        );
    }

    /// Primary and fallback both return missing meta; the fallback is consulted
    /// but the slot still fails closed (behaves like the no-fallback case).
    #[tokio::test]
    async fn missing_meta_fallback_also_incomplete_fails_closed() {
        let mut primary = Server::new_async().await;
        let mut fallback = Server::new_async().await;

        let _m_slot = mock_get_slot(&mut primary, 105);
        let _m_enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let m_primary = mock_get_block_missing_meta(&mut primary, 100, 2);
        let m_fallback = mock_get_block_missing_meta(&mut fallback, 100, 1);

        let mut source = RpcPollingSource::new(
            primary.url(),
            Some(100),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Withdraw,
            None,
            Some(fallback.url()),
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        // Primary re-requested (no advance) and the fallback was consulted.
        m_primary.assert();
        m_fallback.assert();

        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        let emitted_slot_complete = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::SlotComplete { slot, .. } if *slot == 100));
        assert!(
            !emitted_slot_complete,
            "SlotComplete{{slot:100}} must not be emitted when both primary and fallback are incomplete"
        );
    }

    /// The fallback returns a complete block but for a different blockhash than the
    /// primary's (wrong cluster or divergent fork). It must be rejected, not indexed,
    /// and the slot fails closed (no SlotComplete, no advance).
    #[tokio::test]
    async fn missing_meta_fallback_wrong_blockhash_fails_closed() {
        let mut primary = Server::new_async().await;
        let mut fallback = Server::new_async().await;

        let _m_slot = mock_get_slot(&mut primary, 105);
        let _m_enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let m_primary = mock_get_block_missing_meta(&mut primary, 100, 2);
        let m_fallback = mock_withdraw_block(
            &mut fallback,
            100,
            "DifferentBlockHash2222222222222222222222222",
            vec![successful_withdraw()],
            1,
        );

        let mut source = RpcPollingSource::new(
            primary.url(),
            Some(100),
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Withdraw,
            None,
            Some(fallback.url()),
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        // Primary re-requested (no advance) and the fallback was consulted but rejected.
        m_primary.assert();
        m_fallback.assert();

        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        let emitted_slot_complete = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::SlotComplete { slot, .. } if *slot == 100));
        let emitted_instruction = messages
            .iter()
            .any(|m| matches!(m, ProcessorMessage::Instruction(_)));
        assert!(
            !emitted_slot_complete,
            "SlotComplete{{slot:100}} must not be emitted when the fallback blockhash differs"
        );
        assert!(
            !emitted_instruction,
            "a fallback block with a mismatched blockhash must not be indexed"
        );
    }

    /// A trailing run the endpoint cannot witness is undetermined, so live polling
    /// must fail closed and retry it rather than emit SlotComplete over it.
    #[tokio::test]
    async fn a_range_with_no_produced_block_does_not_emit_slot_complete_and_retries() {
        let mut server = Server::new_async().await;

        // Chain tip 105 => get_slots_to_process(100, 10) looks at [100..=104].
        let _m_slot = mock_get_slot(&mut server, 105);
        // Nothing produced in the range, so there is nothing provable to walk.
        // Expect >=2 enumerations, proving the range is retried rather than
        // advanced past.
        let m_enum = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlocks",
                "params": [100, 104]
            })))
            .with_status(200)
            .with_body(json!({ "jsonrpc": "2.0", "result": [], "id": 1 }).to_string())
            .expect_at_least(2)
            .create();
        // The empty window sends the poller looking past it, and nothing is
        // produced there either, so the range stays unclaimed.
        let m_witness = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlocksWithLimit"
            })))
            .with_status(200)
            .with_body(json!({ "jsonrpc": "2.0", "result": [], "id": 1 }).to_string())
            .expect_at_least(1)
            .create();
        let no_fetch = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(json!({
                "method": "getBlock",
                "params": [100]
            })))
            .expect(0)
            .create();

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            10,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        cancel.cancel();
        let _ = handle.await;

        m_enum.assert();
        m_witness.assert();
        no_fetch.assert();

        let mut messages = vec![];
        while let Ok(msg) = rx.try_recv() {
            messages.push(msg);
        }
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, ProcessorMessage::SlotComplete { .. })),
            "no SlotComplete may be emitted for an unwitnessed tail"
        );
    }

    /// An idle gap twice the batch size puts every producer outside the window.
    /// Treating the window as the search bound would leave the poller asking the
    /// same empty range forever while looking exactly like it was caught up.
    #[tokio::test]
    async fn polling_advances_across_an_idle_gap_wider_than_the_batch() {
        let mut server = Server::new_async().await;

        // Chain tip 150 with a batch of 10 => the window is [100..=109], empty.
        let _m_slot = mock_get_slot(&mut server, 150);
        let _m_window = mock_get_blocks(&mut server, 100, 109, &[]);
        // The next block sits twenty slots out, so the claimed range reaches it.
        let _m_next = mock_get_blocks_with_limit(&mut server, 100, &[120]);
        let _m_enum = mock_get_blocks(&mut server, 100, 120, &[120]);
        // Its parent names the anchor below the range, proving the gap empty.
        let _m_b120 = mock_get_block_at_parent(&mut server, 120, 99);

        let mut source = RpcPollingSource::new(
            server.url(),
            Some(100),
            10,
            10,
            10,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            ProgramType::Escrow,
            None,
            None,
        );

        let (tx, mut rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        let mut seen = std::collections::HashSet::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(1000);
        while seen.len() < 21 && tokio::time::Instant::now() < deadline {
            if let Ok(Some(ProcessorMessage::SlotComplete { slot, .. })) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                seen.insert(slot);
            }
        }
        cancel.cancel();
        let _ = handle.await;

        for slot in 100..=120u64 {
            assert!(
                seen.contains(&slot),
                "slot {slot} must be completed once the poller reaches past the window"
            );
        }
    }

    fn stall_test_source(
        url: String,
        from_slot: Option<u64>,
        program_type: ProgramType,
        fallback: Option<String>,
    ) -> RpcPollingSource {
        RpcPollingSource::new(
            url,
            from_slot,
            10,
            10,
            1,
            solana_transaction_status::UiTransactionEncoding::Json,
            solana_commitment_config::CommitmentLevel::Finalized,
            program_type,
            None,
            fallback,
        )
    }

    /// A poll whose response stalls times out and the retry completes the same slot, without a restart.
    #[tokio::test]
    async fn a_stalled_poll_recovers_without_a_restart() {
        use crate::test_utils::rpc_mocks::mock_get_block_at;
        use crate::test_utils::stall_server::{stall_server, Stall};
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 105);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _b100 = mock_get_block_at(&mut primary, 100, 99);
        // The first getSlot stalls; the retry opens a new connection that reaches mockito.
        let (url, _) = stall_server(Stall::AfterHeaders, 1, Some(primary.host_with_port())).await;

        // Longer than the helper's own 10s wait, which ends in an unbounded join.
        let messages = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            poll_slot_100_at(url, None, ProgramType::Withdraw, |m| completed(m, 100)),
        )
        .await
        .expect("the source stayed stuck on the stalled request");

        assert!(
            completed(&messages, 100),
            "slot 100 must complete after the retry"
        );
    }

    /// With no start slot, a stalled getSlot makes `start` fail instead of hanging.
    #[tokio::test]
    async fn start_fails_instead_of_hanging_when_get_slot_stalls() {
        use crate::indexer::datasource::rpc_polling::rpc::RPC_REQUEST_TIMEOUT;
        use crate::test_utils::stall_server::{stall_server, Stall};
        let (url, _) = stall_server(Stall::AfterHeaders, usize::MAX, None).await;
        let mut source = stall_test_source(url, None, ProgramType::Withdraw, None);
        let (tx, _rx) = mpsc::channel(64);

        let result = tokio::time::timeout(
            3 * RPC_REQUEST_TIMEOUT,
            source.start(tx, CancellationToken::new()),
        )
        .await
        .expect("start hung on the stalled getSlot");

        match result {
            Err(DataSourceError::Rpc(DataSourceRpcError::HttpRequest(e))) if e.is_timeout() => {}
            other => panic!("expected a getSlot timeout, got {:?}", other.map(|_| ())),
        }
    }

    /// A mock whose reply closes the connection, so each request opens a new one the stall server counts.
    fn closing_mock(
        server: &mut Server,
        request: serde_json::Value,
        result: serde_json::Value,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(request))
            .with_header("connection", "close")
            .with_body(json!({ "jsonrpc": "2.0", "result": result, "id": 1 }).to_string())
            .create()
    }

    /// Starts `source`, cancels once `accepted` reaches `pending_at`, and requires a stop well inside the deadline.
    async fn assert_cancel_interrupts_pending_read(
        mut source: RpcPollingSource,
        accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        pending_at: usize,
    ) {
        use crate::indexer::datasource::rpc_polling::rpc::RPC_REQUEST_TIMEOUT;
        use std::sync::atomic::Ordering;
        let (tx, _rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let handle = source.start(tx, cancel.clone()).await.unwrap();

        // Cancel only once the stalled request is pending, or the test would pass without one.
        tokio::time::timeout(3 * RPC_REQUEST_TIMEOUT, async {
            while accepted.load(Ordering::SeqCst) < pending_at {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the stalled request was never sent");
        cancel.cancel();

        // Only abandoning the request stops this fast; waiting for its deadline would not.
        tokio::time::timeout(RPC_REQUEST_TIMEOUT / 4, handle)
            .await
            .expect("cancel did not interrupt the pending request")
            .unwrap();
    }

    /// Cancelling during a stalled tip read stops the source at once.
    #[tokio::test]
    async fn cancel_during_a_stalled_request_stops_the_source() {
        use crate::test_utils::stall_server::{stall_server, Stall};
        let (url, accepted) = stall_server(Stall::AfterHeaders, usize::MAX, None).await;
        let source = stall_test_source(url, Some(100), ProgramType::Withdraw, None);
        assert_cancel_interrupts_pending_read(source, accepted, 1).await;
    }

    /// Cancelling during a stalled block batch read stops the source at once.
    #[tokio::test]
    async fn cancel_during_a_stalled_block_batch_stops_the_source() {
        use crate::test_utils::stall_server::{stall_server_after, Stall};
        let mut primary = Server::new_async().await;
        let _slot = closing_mock(&mut primary, json!({ "method": "getSlot" }), json!(105));
        let _enum = closing_mock(&mut primary, json!({ "method": "getBlocks" }), json!([100]));
        // getSlot and the window's getBlocks pass; the batch's own getBlocks stalls.
        let (url, accepted) =
            stall_server_after(Stall::AfterHeaders, 2, primary.host_with_port()).await;
        let source = stall_test_source(url, Some(100), ProgramType::Withdraw, None);
        assert_cancel_interrupts_pending_read(source, accepted, 3).await;
    }

    /// Cancelling during a stalled empty-block confirmation stops the source at once.
    #[tokio::test]
    async fn cancel_during_a_stalled_empty_block_confirm_stops_the_source() {
        use crate::test_utils::stall_server::{stall_server_after, Stall};
        let mut primary = Server::new_async().await;
        let _slot = closing_mock(&mut primary, json!({ "method": "getSlot" }), json!(105));
        let _enum = closing_mock(&mut primary, json!({ "method": "getBlocks" }), json!([100]));
        let _full = closing_mock(
            &mut primary,
            json!({ "method": "getBlock", "params": [100, { "transactionDetails": "full" }] }),
            json!({ "blockhash": "TestBlockHash100", "parentSlot": 99, "transactions": [] }),
        );
        // Everything up to the full block passes; the signatures-view confirm stalls.
        let (url, accepted) =
            stall_server_after(Stall::AfterHeaders, 4, primary.host_with_port()).await;
        let source = stall_test_source(url, Some(100), ProgramType::Escrow, None);
        assert_cancel_interrupts_pending_read(source, accepted, 5).await;
    }

    /// Cancelling during a stalled fallback refetch stops the source at once.
    #[tokio::test]
    async fn cancel_during_a_stalled_fallback_refetch_stops_the_source() {
        use crate::test_utils::stall_server::{stall_server, Stall};
        let mut primary = Server::new_async().await;
        let _slot = mock_get_slot(&mut primary, 105);
        let _enum = mock_get_blocks(&mut primary, 100, 100, &[100]);
        let _block = mock_get_block_missing_meta(&mut primary, 100, 1);
        let (fallback, accepted) = stall_server(Stall::AfterHeaders, usize::MAX, None).await;
        let source = stall_test_source(
            primary.url(),
            Some(100),
            ProgramType::Withdraw,
            Some(fallback),
        );
        assert_cancel_interrupts_pending_read(source, accepted, 1).await;
    }
}
