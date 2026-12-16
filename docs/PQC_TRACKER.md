# Post-quantum tracker

What we still have to make quantum-safe, what it waits on, and when to check again. Update a row
when its state changes.

**Where we are:** key exchange is hybrid (classic plus post-quantum) for SSH, and preferred for TLS,
so traffic recorded today stays private wherever the other side supports it. Signatures are still
classic everywhere, and replacing them takes time. P-256 is the most urgent: browsers stop trusting
certificate authorities that use it on 2027-03-15
([Mozilla](https://groups.google.com/a/mozilla.org/g/dev-security-policy/c/Hz2eddjL68c)).

## Waiting on Solana

All our Solana keys and our users' wallets use Ed25519. Solana targets its first post-quantum
release by **2027-03-31**
([Anza](https://www.anza.xyz/blog/solanas-post-quantum-path-in-the-ai-era)). Nothing below has
started, because the signature scheme is not final.

| Watch | State (2026-12-16) | What we do when it lands | Next check |
|---|---|---|---|
| **Key registry**: an existing address registers backup post-quantum keys | [v1 spec and demo program](https://github.com/solana-program/pq-key-registry) published. Not audited, no program ID | Register every mainnet key early: after a break, an attacker could register their own keys for an unregistered wallet (see [Remote signer keys](#remote-signer-keys)) | 2027-01-15 |
| **Typed signers**, [SIMD-0759](https://github.com/solana-foundation/solana-improvement-documents/pull/759): a new v2 transaction, up to 8,192 B, signed with ML-DSA-44 from a new address | Open proposal | Add v2 to the operator and the channel, then move each role to a new address ([key_rotation.md](runbooks/key_rotation.md)) | 2027-01-15 |
| **v1 size limit**, [SIMD-0742](https://github.com/solana-foundation/solana-improvement-documents/pull/742): v1 transactions grow from 4,096 B to 8,192 B | Merged, not active | Raise our v1 limits | 2027-01-15 |
| **Transaction ID**, [discussion #763](https://github.com/solana-foundation/solana-improvement-documents/discussions/763): a hash of the message replaces the first signature | Under discussion. May apply to every transaction, even with Ed25519 | Stop using the first signature as the ID in the operator, indexer and channel RPC | 2027-01-15 |
| **Confidential transfers** | No official plan; [token-2022#1691](https://github.com/solana-program/token-2022/issues/1691) has a community prototype. [Not for production right now](runbooks/confidential_transfers.md) | Decide whether to keep or deprecate the feature | 2027-03-31 |

### Our work once the scheme is final

1. **Channel signature checks.** Our largest item: Solana's upgrade does not reach our runtime, and a
   transaction's signature is the channel's only proof of who sent it.
   - Typed signers: check the key against the address, then the signature. No lookup needed.
   - Registry: it stores only a hash (Merkle root) of each wallet's keys, so a transaction has to carry
     the key and a proof. Index the roots from mainnet, and fetch a missing one once.
   - Code: `core/src/stages/sigverify.rs`, and wallet linking in `auth/src/routes/verify_wallet.rs`.
2. **Operator transactions.** Most still use the legacy format (1,232 B), and one ML-DSA-44 signature
   is 2,420 B. Move them to v1 or v2, public releases first.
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
| Post-quantum signers in `solana-keychain`, our signer library | [Merged as experimental](https://github.com/solana-foundation/solana-keychain/pull/381). We are on 1.4.0 | 2027-01-31 |

## Switches to turn on

TLS prefers the hybrid and still accepts classic. Each switch refuses classic, and is off by default
(`private-channel-deploy/vars/common.yml`).

| Switch | Covers | Turn on when | Next check |
|---|---|---|---|
| `tls_inbound_hybrid_only` | Gateway (8899) and auth (8903) | Classic handshakes stay near zero for 30 days. Use the count, not the share, since our own probes inflate the hybrid side: `private_channel_gateway_tls_handshakes_total{group!="X25519MLKEM768"}` and auth's "TLS handshakes by key exchange group" log line | 2027-03-14 |
| `tls_outgoing_rustls_hybrid_only` and `tls_outgoing_openssl_hybrid_only` (together) | Yellowstone, Solana RPC, remote signers, webhooks | Every peer in use accepts the hybrid ([check a peer](#check-a-peer)). Slack and PagerDuty do not yet | 2027-03-14 |

## Waiting on others

| Watch | State | Unblocked by | Next check |
|---|---|---|---|
| S3 backups (k3s) | The backup plugin may use classic key exchange. Keep `k3s_backup_encryption` on | The plugin and the S3 endpoint negotiate the hybrid | 2027-03-14 |
| Login tokens (JWT) | EdDSA | The JWT library supports ML-DSA | 2027-06-14 |
| TLS certificates | ECDSA. ACME certificates use a P-256 key, which browsers still accept | Now: move the key to P-384 and check that no CA in the chain uses P-256. Later: public CAs issue post-quantum certificates | 2027-01-15 |
| SSH keys | Ed25519 | OpenSSH 10.6 or later (`ssh-mldsa44-ed25519`) on every host and client | 2027-06-14 |
| Image and release signing | Classic (Sigstore, GitHub) | Sigstore adds post-quantum signatures | 2027-06-14 |

Accepted and not tracked: database traffic inside the host, image pulls from ghcr.io and the localnet
validator image, which all still use classic key exchange.

## Check a peer

From a Debian 13 container with `openssl` installed. A completed handshake means the peer accepts the
hybrid:

```bash
docker run --rm --entrypoint openssl <app image> s_client -connect <host>:<port> -servername <host> -groups X25519MLKEM768 -tls1_3 -brief </dev/null
```

Accepted it on 2026-12-14: Solana's public mainnet and devnet RPC, Alchemy, Helius and Turnkey. Check
your own Vault.
