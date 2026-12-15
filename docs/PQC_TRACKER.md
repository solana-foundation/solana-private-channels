# Post-quantum tracker

What is not post-quantum yet, and when to look again. Key exchange is hybrid (classic plus
ML-KEM or NTRU Prime) on every link we control, so traffic recorded today stays safe if either
half holds. What is left is links that still accept or use classic key exchange, and signatures,
which nothing here can make post-quantum yet. Update a row when its state changes, and move a
done item to the end with the date.

## Hybrid only, classic as an opt-out

Hybrid only by default since 2026-12-16. Each has a deploy switch, off by default
(`private-channel-deploy/vars/common.yml`), that accepts classic key exchange again in that
direction for a peer without the hybrid. An operator who turns one on turns it off again once
the "Unblocked by" column holds.

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| Inbound TLS on gateway (8899) and auth (8903) | 2026-12-14 | Only X25519MLKEM768 over TLS 1.3. Switch `tls_inbound_accept_classic` accepts classic and TLS 1.2 too | With the switch on, classic handshakes near zero for 30 days: `private_channel_gateway_tls_handshakes_total{group!="X25519MLKEM768"}` and the same groups in auth's "TLS handshakes by key exchange group" log line. Judge by that count, not by the share: our own probes (kubelet or the compose healthcheck, and the blackbox) add about 2 hybrid handshakes every 10 s per service, which hides classic clients in a share | 2027-03-14 |
| Outgoing TLS from rustls (gateway whitelist RPC client, Yellowstone) | 2026-12-14 | Only the hybrid. Switch `tls_outgoing_rustls_accept_classic` | The whitelist RPC and Yellowstone providers in use accept the hybrid (check below) | 2027-03-14 |
| Outgoing TLS from OpenSSL (signers, Solana RPC, webhooks, curl) | 2026-12-14 | Only the hybrid. Switch `tls_outgoing_openssl_accept_classic` | Every peer in use accepts the hybrid. PagerDuty does not, nor Vault before 1.19 (2026-12-16) | 2027-03-14 |

The two outgoing switches cover the same peers from different libraries (the RPC provider is
reached from both), so turn them on and off together.

## Waiting on the ecosystem

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| SSH host and user keys | 2026-12-14 | Ed25519. Key exchange is already hybrid-only | OpenSSH 10.6 (October 2026) enables the hybrid signature `ssh-mldsa44-ed25519`; hosts, control nodes and clients run it | 2027-06-14 |
| TLS certificate signatures | 2026-12-14 | ECDSA (Let's Encrypt, or the operator's CA) | Public CAs issue ML-DSA (or composite) certificates and clients accept them | 2027-06-14 |
| JWT login tokens | 2026-12-14 | EdDSA (`auth`, `gateway`) | The JWT library supports ML-DSA | 2027-06-14 |
| Image and release signing | 2026-12-14 | cosign keyless (Sigstore) and GitHub, classic | Sigstore adds post-quantum signatures | 2027-06-14 |

## Waiting on Solana

Every Solana key we use (escrow admin and operators, channel admin, program upgrade authority,
user wallets) is Ed25519. Solana aims to ship its first post-quantum release by 2027-03-31
([Anza, 2026-12-03](https://www.anza.xyz/blog/solanas-post-quantum-path-in-the-ai-era)). The
signature scheme is not final, so the work below has not started. The escrow program should need
no change for signatures: it only checks whether an account signed.

What Solana has to settle:

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| Key registry: an existing address registers backup post-quantum keys and keeps its address | 2026-12-15 | Announced, no SIMD. Ed25519 keeps signing until the network switches | A published spec, including whether keys held by Vault or Turnkey can register | 2027-01-15 |
| Typed signers, [SIMD-0759](https://github.com/solana-foundation/solana-improvement-documents/pull/759): a new v2 transaction (up to 8,192 B) that ML-DSA-44 keys can sign | 2026-12-15 | Open proposal. The address is derived from the post-quantum key, so it is a new address; existing accounts are not migrated | Accepted, then activated on mainnet | 2027-01-15 |
| v1 size limit, [SIMD-0742](https://github.com/solana-foundation/solana-improvement-documents/pull/742): the existing v1 transaction goes from 4,096 B to 8,192 B | 2026-12-15 | Merged 2026-11-30, not active on mainnet. Independent of SIMD-0759, which has its own limit | Its feature gate activates | 2027-01-15 |
| Transaction ID, [discussion #763](https://github.com/solana-foundation/solana-improvement-documents/discussions/763): a hash of the message replaces the first signature | 2026-12-15 | Under discussion, no SIMD. Must be active before SIMD-0759. As drafted it covers every new transaction, so it affects us even if we keep Ed25519 | A SIMD is accepted and the RPC change is agreed | 2027-01-15 |
| Recovery for keys with no seed (Vault, Turnkey) | 2026-12-15 | No published path | Solana publishes one, or the registry accepts these keys | 2027-01-15 |
| Confidential balances | 2026-12-14 | Twisted ElGamal on Ristretto, ZK ElGamal proof program; no post-quantum replacement. [Not for production right now](runbooks/confidential_transfers.md). Off until an admin configures a mint, which cannot be undone. Moving a balance back to public needs the same proof program | Solana and Token-2022 replace or turn off the proof program | 2027-03-31 |

What we do once it is settled:

| Work | Starts when |
|---|---|
| Write a registration runbook, then register every mainnet key | The registry spec is published |
| Move operator transactions off the legacy format (1,232 B), public releases first. One ML-DSA-44 signature is 2,420 B. Only confidential releases and some rebalances use v1 today | The signature scheme is final |
| One-signer release: the operator pays the fee, so its account must hold SOL. Two ML-DSA-44 signers leave about 720 B of 8,192 B for the message | After the move off legacy |
| Operator: a key scheme per role, and no fixed 64-byte signature in the size math (`indexer/src/operator/utils/`) | SIMD-0759 is accepted |
| Move each role to its new address with [key_rotation.md](runbooks/key_rotation.md) | SIMD-0759 is active and the signer backend supports ML-DSA-44 |
| Channel: support post-quantum signatures in our own checks (listed below), accept v2 transactions and mirror the registry. Our largest piece of work | The registry spec or SIMD-0759 is final |
| Stop using the first signature as the transaction ID in the operator, the indexer and the channel RPC | The transaction ID is decided |

Signature checks we run ourselves, which Solana's upgrade does not reach:

| Check | Where | Today | Change |
|---|---|---|---|
| Every transaction sent to the channel | `core/src/stages/sigverify.rs` | Ed25519 signature against the signer's address. The gateway takes `sendTransaction` without a login, so this is the only proof of who sent it | Verify ML-DSA-44 for typed signers, and registered keys through the registry mirror |
| `simulateTransaction` with `sigVerify` | `core/src/rpc/simulate_transaction_impl.rs` | Calls the same check | None of its own |
| Admin-only instructions (such as minting or freezing) | `core/src/stages/sigverify.rs` | A signer's address must be in the configured admin keys | Same logic; add the new admin address to the config |
| Linking a wallet to a user | `auth/src/routes/verify_wallet.rs` | Ed25519 signature over a one-time challenge | Accept post-quantum signatures, by the same rules as the channel |

Programs on the channel only see whether an account signed, so they need no change. Login tokens
(JWT) are in "Waiting on the ecosystem".

## Links still on classic key exchange

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| Barman Cloud plugin to the backup bucket (k3s) | 2026-12-14 | May use classic key exchange; accepted, keep `k3s_backup_encryption` on | The plugin and the S3 endpoint negotiate the hybrid | 2027-03-14 |
| sqlx to Postgres | 2026-12-14 | sqlx's rustls uses the ring provider (no hybrid); in-cluster or Docker network only | sqlx can use aws-lc-rs or the process default provider | 2027-03-14 |
| Image pulls from ghcr.io | 2026-12-14 | ghcr.io and github.com are classic-only (2026-12-14). The host's Docker or containerd pulls, not the app | GitHub offers the hybrid | 2027-03-14 |
| Webhooks to PagerDuty | 2026-12-14 | events.pagerduty.com is classic-only (2026-12-16): a `notify_webhook` there needs `tls_outgoing_openssl_accept_classic`. hooks.slack.com accepts the hybrid since | PagerDuty offers the hybrid | 2027-03-14 |
| Validator image | 2026-12-14 | Debian 12 (OpenSSL 3.0), localnet only | Move it to Debian 13 when its base allows | 2027-03-14 |

Checked hybrid-capable on 2026-12-16: api.mainnet-beta.solana.com, api.devnet.solana.com,
Alchemy (solana-mainnet.g.alchemy.com), Helius (mainnet.helius-rpc.com), Turnkey
(api.turnkey.com), Slack (hooks.slack.com). Vault accepts it from 1.19
(1.17 does not); a self-hosted Vault's version is the operator's to check. Yellowstone
providers are not checked.

## Options not built

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| ACME without port 80 | 2026-12-14 | ACME proves control over HTTP on port 80. A DNS check (domains only) would need no open port, but a DNS provider API token on the host | An operator that cannot open port 80 | 2027-06-14 |

## How to check a peer

With the app image's `openssl` (3.5), offering only the hybrid; a completed handshake means the
peer accepts it:

```bash
docker run --rm --entrypoint openssl <app image> s_client -connect <host>:<port> -servername <host> -groups X25519MLKEM768 -tls1_3 -brief </dev/null
```
