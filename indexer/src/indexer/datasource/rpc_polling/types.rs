use crate::indexer::datasource::common::tx_validation::{check_signature, SIGNATURE_LEN};
use crate::indexer::datasource::common::types::{CompiledInstruction, InnerInstructions};
use serde::Deserialize;
use serde_json::Value;
use solana_sdk::{message::MessageHeader, transaction::TransactionVersion};
use std::borrow::Cow;

/// RPC block response types
#[derive(Debug, Deserialize, Clone)]
pub struct RpcBlock {
    pub blockhash: String,
    #[serde(rename = "parentSlot")]
    pub parent_slot: u64,
    pub transactions: Vec<RpcTransactionWithMeta>,
}

/// A `getBlock` answer in the signatures view, which lists signatures instead of `transactions`.
#[derive(Debug, Deserialize, Clone)]
pub struct SignaturesBlock {
    pub blockhash: String,
    pub signatures: Vec<String>,
}

impl RpcBlock {
    /// Edgenet 5.0.0-alpha.2 supplies v2 index keys only in the signatures
    /// view. Bind the two replies to the same block and transaction positions.
    pub(super) fn attach_index_keys(&mut self, view: SignaturesBlock) -> Result<(), String> {
        if self.blockhash != view.blockhash || self.transactions.len() != view.signatures.len() {
            return Err("full and signatures views disagree on blockhash or count".into());
        }
        for (tx, key) in self.transactions.iter_mut().zip(view.signatures) {
            if !tx.succeeded() {
                continue;
            }
            if tx.needs_index_key() {
                let mut bytes = [0; SIGNATURE_LEN];
                if bs58::decode(key).onto(&mut bytes) != Ok(SIGNATURE_LEN)
                    || bytes[32..] != [0xff; 32]
                {
                    return Err("invalid v2 index key in signatures view".into());
                }
                tx.transaction_id = Some(hex::encode(&bytes[..32]));
            } else if tx.index_key()? != key {
                return Err("full and signatures views disagree on transaction order".into());
            }
        }
        Ok(())
    }
}

/// Outcome of fetching one slot's block. The domain has three states:
/// a proven-empty slot is safe to checkpoint past, but a slot the endpoint
/// cannot serve has unknown contents and must never
/// be checkpointed past. Transport and protocol failures stay on the outer
/// `Result::Err` so existing error handling is untouched.
#[derive(Debug, Clone)]
pub enum BlockFetch {
    Present(RpcBlock),
    /// A later block's `parentSlot` names the previous proven slot, which proves
    /// nothing was produced here: safe to advance.
    Skipped,
    /// A block exists at this slot and this endpoint will not serve it, so its
    /// contents are unknown: must not advance.
    Unavailable,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RpcTransactionWithMeta {
    pub version: Option<TransactionVersion>,
    #[serde(rename = "transactionId")]
    pub transaction_id: Option<String>,
    pub transaction: EncodedTransaction,
    pub meta: Option<TransactionMeta>,
}

impl RpcTransactionWithMeta {
    pub(super) fn succeeded(&self) -> bool {
        self.meta
            .as_ref()
            .is_some_and(|meta| matches!(meta.err, Reported::Present(None)))
    }

    fn is_v2(&self) -> bool {
        self.version == Some(TransactionVersion::Number(2))
    }

    pub(super) fn needs_index_key(&self) -> bool {
        self.is_v2()
            && self.succeeded()
            && self.transaction_id.is_none()
            && matches!(
                self.transaction.signatures.first(),
                Some(RpcSignature::Base58(_) | RpcSignature::EncodedMlDsa)
            )
    }

    pub(super) fn label(&self, position: usize) -> String {
        if self.is_v2() {
            if let Some(id) = &self.transaction_id {
                return id.clone();
            }
        } else if let Some(RpcSignature::Base58(signature)) = self.transaction.signatures.first() {
            return signature.clone();
        }
        format!("tx#{position}")
    }

    /// Preserve legacy/v0/v1 event IDs even if the node also reports a transactionId.
    /// For v2, match Agave's getBlock(signatures) key for every signer scheme.
    pub(super) fn index_key(&self) -> Result<Cow<'_, str>, String> {
        let signatures = &self.transaction.signatures;
        let first = signatures.first().ok_or("transaction has no signature")?;
        if !self.is_v2() {
            if let Some(TransactionVersion::Number(version @ 3..)) = self.version {
                return Err(format!("unsupported transaction version {version}"));
            }
            let RpcSignature::Base58(signature) = first else {
                return Err("expected a base58 signature before v2".into());
            };
            let mut bytes = [0; SIGNATURE_LEN];
            let len = bs58::decode(signature)
                .onto(&mut bytes)
                .map_err(|e| format!("signature is not base58: {e}"))?;
            check_signature(&bytes[..len])?;
            return Ok(Cow::Borrowed(signature));
        }

        let message = &self.transaction.message;
        let required = message
            .header
            .as_ref()
            .ok_or("v2 missing message header")?
            .num_required_signatures as usize;
        if signatures.len() != required || required > message.account_keys.len() {
            return Err("v2 signer count disagrees with message header or account keys".into());
        }
        let valid = match first {
            RpcSignature::Typed => signatures
                .iter()
                .all(|sig| matches!(sig, RpcSignature::Typed)),
            _ => signatures.iter().all(RpcSignature::is_encoded_v2),
        };
        if !valid {
            return Err("malformed v2 signer".into());
        }
        let id = self
            .transaction_id
            .as_deref()
            .ok_or("v2 missing transactionId")?;
        // solana_transaction::txid::index_key pads the 32-byte ID with 0xff.
        let mut key = [0xff; SIGNATURE_LEN];
        hex::decode_to_slice(id, &mut key[..32]).map_err(|_| "invalid v2 transactionId")?;
        Ok(Cow::Owned(bs58::encode(key).into_string()))
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct EncodedTransaction {
    pub signatures: Vec<RpcSignature>,
    pub message: EncodedMessage,
}

/// Only the pre-v2 first signature keys a row. Check typed signers as they arrive
/// so a block never retains the large ML-DSA signatures and public keys.
#[derive(Debug, Deserialize, Clone)]
#[serde(from = "Value")]
pub enum RpcSignature {
    Base58(String),
    EncodedMlDsa,
    Typed,
    Malformed,
}

impl RpcSignature {
    fn is_encoded_v2(&self) -> bool {
        match self {
            Self::EncodedMlDsa => true,
            Self::Base58(s) => {
                let mut bytes = [0; SIGNATURE_LEN + 1];
                // Ed25519, with or without the leading scheme tag.
                match bs58::decode(s).onto(&mut bytes) {
                    Ok(SIGNATURE_LEN) => true,
                    Ok(65) => bytes[0] == 0,
                    _ => false,
                }
            }
            _ => false,
        }
    }
}

impl From<Value> for RpcSignature {
    fn from(value: Value) -> Self {
        if let Value::String(signature) = value {
            // Edgenet slot 2160231: tag 1 followed by 3,733 bytes. Check the
            // alphabet in linear time instead of converting a 5 KB base58 integer.
            return match signature.len() {
                0..=89 => Self::Base58(signature),
                5099 if signature
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() && !b"0OIl".contains(&b)) =>
                {
                    Self::EncodedMlDsa
                }
                _ => Self::Malformed,
            };
        }
        let has_hex = |field: &str, bytes: usize| {
            value[field]
                .as_str()
                .is_some_and(|s| s.len() == 2 * bytes && s.bytes().all(|b| b.is_ascii_hexdigit()))
        };
        // Agave's JSON encoding of SIMD-0759 signers. The RPC node verifies
        // signatures. These checks only detect incomplete or malformed replies.
        let valid = match value["scheme"].as_str() {
            Some("ed25519") => has_hex("signature", 64),
            Some("mlDsa44") => {
                has_hex("signature", 2420)
                    && has_hex("publicKey", 1312)
                    && value["bump"].as_u64().is_some_and(|n| n <= u8::MAX.into())
            }
            _ => false,
        };
        if valid {
            Self::Typed
        } else {
            Self::Malformed
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct EncodedMessage {
    pub header: Option<MessageHeader>,
    #[serde(rename = "accountKeys")]
    pub account_keys: Vec<String>,
    pub instructions: Vec<CompiledInstruction>,
    /// Only a v0 message can load addresses from lookup tables.
    #[serde(rename = "addressTableLookups", default)]
    pub address_table_lookups: Option<Vec<solana_transaction_status::UiAddressTableLookup>>,
}

/// A meta key the node must always send, which may still be null. Plain `Option` reads
/// a missing key and an explicit null both as `None`, so a response that omits `err`
/// would pass for a success.
#[derive(Debug, Clone, Default)]
pub enum Reported<T> {
    #[default]
    Missing,
    Present(Option<T>),
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Reported<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Option::<T>::deserialize(deserializer).map(Self::Present)
    }
}

impl<T> Reported<T> {
    /// The value when the key was sent non-null; a missing key and a null both give `None`.
    pub fn present(&self) -> Option<&T> {
        match self {
            Self::Present(Some(value)) => Some(value),
            Self::Present(None) | Self::Missing => None,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct TransactionMeta {
    #[serde(default)]
    pub err: Reported<serde_json::Value>,
    #[serde(rename = "logMessages")]
    pub log_messages: Option<Vec<String>>,
    #[serde(rename = "innerInstructions", default)]
    pub inner_instructions: Reported<Vec<InnerInstructions>>,
    /// ALT keys for a v0 transaction, appended after the static keys (writable then readonly) to rebuild the full account list.
    /// Never null from a node, so missing and null are both incomplete.
    #[serde(rename = "loadedAddresses")]
    pub loaded_addresses: Option<solana_transaction_status::UiLoadedAddresses>,
}
