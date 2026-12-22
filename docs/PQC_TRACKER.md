# Post-quantum tracker

What we still have to make quantum-safe, what it waits on, and when to check again. Update a row
when its state changes.

**Where we are:** key exchange is hybrid-only (classic plus post-quantum) by default for SSH and for
TLS on the links we control, so traffic recorded there today stays private. Signatures are still
classic everywhere, and replacing them takes time. Two dates are the most urgent: Solana's
post-quantum signatures in February 2027 (below), and P-256, which browsers stop trusting for
certificate authorities on 2027-03-15
([Mozilla](https://groups.google.com/a/mozilla.org/g/dev-security-policy/c/Hz2eddjL68c)).

## Waiting on Solana

All our Solana keys and our users' wallets use Ed25519. Solana targets ML-DSA-44 signatures and
post-quantum finality on mainnet in **February 2027**
([Solana Foundation](https://solana.com/news/solana-accelerates-post-quantum-roadmap-to-february-including-consensus)).
Wallets are expected to move users from Ed25519 to ML-DSA-44 addresses with one button, and
exchanges and custodians move theirs automatically. From then on, users can deposit from and sign
with ML-DSA-44 addresses, so the indexer and the channel must read v2 by February. Nothing below has
started, because the v2 format is not final.

| Watch | State (2026-12-21) | What we do when it lands | Next check |
|---|---|---|---|
| **Key registry**: an existing address registers backup post-quantum keys | Solana says it opens in December 2026. The [repo](https://github.com/solana-program/pq-key-registry) is still a demo: not audited, no program ID | Register every mainnet key early: after a break, an attacker could register their own keys for an unregistered wallet (see [Remote signer keys](#remote-signer-keys)) | 2027-01-15 |
| **Typed signers**, [SIMD-0759](https://github.com/solana-foundation/solana-improvement-documents/pull/759): a new v2 transaction, with the same size limit as v1, signed with ML-DSA-44 from a new address | Merged 2026-12-17 with status "Idea": not yet approved or active. Solana targets February 2027. The format may still change in [sRFC #19](https://github.com/solana-foundation/SRFCs/discussions/19). Test on [edgenet](https://edgenet.solana.com/) | **By February 2027:** make the indexer read v2. RPC polling and backfill accept version 1 at most, so one v2 transaction from anyone fails the whole block and the indexer stops at that slot. Check the Yellowstone path too. Make the channel read v2 and check ML-DSA-44 signatures, or users who moved to an ML-DSA-44 address can't use it. **Then:** add v2 to the operator, and move each role to a new address ([key_rotation.md](runbooks/key_rotation.md)) | 2027-01-15 |
| **v1 size limit**, [SIMD-0742](https://github.com/solana-foundation/solana-improvement-documents/pull/742): v1 transactions grow from 4,096 B to 8,192 B in January 2027, then to 12 KB in February | Merged, not active. No SIMD for 12 KB yet | Raise our v1 limits to 12 KB | 2027-01-15 |
| **Transaction ID**, [discussion #763](https://github.com/solana-foundation/solana-improvement-documents/discussions/763): a hash of the message replaces the first signature | Closed 2026-12-17 with agreement: a 32-byte BLAKE3 hash of the message, for every version, even with Ed25519. Draft in [sRFC #19](https://github.com/solana-foundation/SRFCs/discussions/19). Signature lookups keep working for legacy, v0 and v1. RPC changes have no date | Stop using the first signature as the ID in the operator, indexer and channel RPC | 2027-01-15 |
| **Post-quantum finality**, [SIMD-0772](https://github.com/solana-foundation/solana-improvement-documents/pull/772): validators sign finalized blocks with ML-DSA-44 too, so a finalized block can't be reverted even if Ed25519 and BLS break | Draft, targets February 2027. Opt-in signal, maybe a new RPC commitment level or a Geyser notification | Decide whether the operator and indexer wait for it before acting on deposits | 2027-01-15 |
| **Confidential transfers** | No official plan; [token-2022#1691](https://github.com/solana-program/token-2022/issues/1691) has a community prototype. [Not for production right now](runbooks/confidential_transfers.md) | Decide whether to keep or deprecate the feature | 2027-03-31 |

### Our work once the scheme is final

1. **Channel signature checks.** Our largest item: Solana's upgrade does not reach our runtime, and a
   transaction's signature is the channel's only proof of who sent it.
   - Typed signers, needed by February 2027: read v2, check the key against the address, then the
     signature. No lookup needed.
   - Registry: it stores only a hash (Merkle root) of each wallet's keys, so a transaction has to carry
     the key and a proof. Index the roots from mainnet, and fetch a missing one once.
   - Code: `core/src/stages/sigverify.rs`, and wallet linking in `auth/src/routes/verify_wallet.rs`.
2. **Operator transactions.** Most still use the legacy format (1,232 B), and one ML-DSA-44 signature
   is 2,420 B. Move them to v2, public releases first. v1 has more room, but it accepts only Ed25519
   signatures.
3. **One-signer releases.** Two ML-DSA-44 signers leave too little room, so the operator pays the fee
   and its account must hold SOL.
4. **Storage forecast.** We store each transaction in full, about 520 B today. An ML-DSA-44 signature
   and key add about 3.7 KB, so history, WAL and backups could grow about 8 times. Update
   [Storage sizing](TECHNICAL_REQUIREMENTS.md#storage-sizing) and the retention advice.

The escrow program should need no change: it only checks whether an account signed.

### Remote signer keys

Keys in Vault and Turnkey can register without a seed phrase and keep their address. The registry's
[usage guide](https://github.com/solana-program/pq-key-registry/blob/main/docs/USAGE.md) covers
wallets that are "only an address" (setups 1a and 1b):

1. Create the post-quantum keys separately. Every key set must include an ML-DSA-44 key.
2. Choose a strong passphrase. It locks the registration, and without it we can't update or close it.
3. Build the registration offline, have Vault or Turnkey sign it with the current key, then submit it.
4. Back up the new secret keys, the key file and the passphrase offline. The signer's own backup does
   not cover them.

Now: test this on a local validator with throwaway keys. Register real keys only once the program is
audited and live on mainnet. No key export or rotation is needed for this.

| Watch | State (2026-12-16) | Next check |
|---|---|---|
| ML-DSA-44 signing in Vault | [Enterprise only](https://developer.hashicorp.com/vault/api-docs/secret/transit); confirm production support | 2027-01-31 |
| ML-DSA-44 signing in Turnkey | [Planned](https://www.turnkey.com/blog/project-q-post-quantum-cryptography), no date | 2027-01-31 |
| Post-quantum signers in `solana-keychain`, our signer library | Experimental, on a [separate branch](https://github.com/solana-foundation/solana-keychain/pull/388), not in a release. We are on 1.4.0 | 2027-01-31 |

## Classic TLS switches

TLS accepts only the hybrid by default. Each switch accepts classic again for a peer without it, and
is off by default (`private-channel-deploy/vars/common.yml`). If you turn one on, turn it off again
once the condition holds.

| Switch | Covers | Turn off again when | Next check |
|---|---|---|---|
| `tls_inbound_accept_classic` | Gateway (8899) and auth (8903) | Classic handshakes stay near zero for 30 days. Use the count, not the share, since our own probes inflate the hybrid side: `private_channel_gateway_tls_handshakes_total{group!="X25519MLKEM768"}` and auth's "TLS handshakes by key exchange group" log line | 2027-03-14 |
| `tls_outgoing_rustls_accept_classic` and `tls_outgoing_openssl_accept_classic` (together if the RPC provider is classic, since both reach it) | Yellowstone, Solana RPC, remote signers, webhooks | Every peer in use accepts the hybrid ([check a peer](#check-a-peer)). PagerDuty and Vault before 1.19 do not | 2027-03-14 |

## Waiting on others

| Watch | State | Unblocked by | Next check |
|---|---|---|---|
| PagerDuty alerts | `events.pagerduty.com` and `events.eu.pagerduty.com` refuse the hybrid (2026-12-16). With `notify_webhook` there, indexer and operator alerts (failed transactions, reconciliation halts) are lost with only a log error, while the deploy report can still arrive. Workaround: `tls_outgoing_openssl_accept_classic: true`, which also allows classic for signers and Solana RPC. Grafana alerts and Slack are not affected | The PagerDuty host in use [accepts the hybrid](#check-a-peer). Then turn the switch off | 2027-03-14 |
| S3 backups (k3s) | The backup plugin may use classic key exchange. Keep `k3s_backup_encryption` on | The plugin and the S3 endpoint negotiate the hybrid | 2027-03-14 |
| Login tokens (JWT) | EdDSA | The JWT library supports ML-DSA | 2027-06-14 |
| TLS certificates | ECDSA. ACME certificates use a P-256 key, which browsers still accept | Now: move the key to P-384 and check that no CA in the chain uses P-256. Later: public CAs issue post-quantum certificates | 2027-01-15 |
| SSH keys | Ed25519 | OpenSSH 10.6 or later (`ssh-mldsa44-ed25519`) on every host and client | 2027-06-14 |
| Image and release signing | Classic (Sigstore, GitHub) | Sigstore adds post-quantum signatures | 2027-06-14 |

Accepted and not tracked: database traffic inside the host, image pulls from ghcr.io and the localnet
validator image, which all still use classic key exchange.

## Check a peer

With the app image's `openssl` (3.5). A completed handshake means the peer accepts the hybrid:

```bash
docker run --rm --entrypoint openssl <app image> s_client -connect <host>:<port> -servername <host> -groups X25519MLKEM768 -tls1_3 -brief </dev/null
```

Accepted it on 2026-12-16: Solana's public mainnet and devnet RPC, Alchemy, Helius, Turnkey and Slack.
Vault accepts it from 1.19, so check your own. Yellowstone providers are not checked.
