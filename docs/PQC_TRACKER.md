# Post-quantum tracker

What is not post-quantum yet, and when to look again. Key exchange is hybrid (classic plus
ML-KEM or NTRU Prime) on every link we control, so traffic recorded today stays safe if either
half holds. What is left is links that still accept or use classic key exchange, and signatures,
which nothing here can make post-quantum yet. Update a row when its state changes, and move a
done item to the end with the date.

## Preferred, not enforced

Each has a deploy switch, off by default (`private-channel-deploy/vars/common.yml`).

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| Inbound TLS on gateway (8899) and auth (8903) | 2026-12-14 | Prefer X25519MLKEM768, accept classic and TLS 1.2. Switch `tls_inbound_hybrid_only` | Classic handshakes near zero for 30 days: `private_channel_gateway_tls_handshakes_total{group!="X25519MLKEM768"}` and the same groups in auth's "TLS handshakes by key exchange group" log line. Judge by that count, not by the share: our own probes (kubelet or the compose healthcheck, and the blackbox) add about 2 hybrid handshakes every 10 s per service, which hides classic clients in a share | 2027-03-14 |
| Outgoing TLS from rustls (gateway whitelist RPC client, Yellowstone) | 2026-12-14 | Prefer the hybrid, accept classic. Switch `tls_outgoing_rustls_hybrid_only` | The whitelist RPC and Yellowstone providers in use accept the hybrid (check below) | 2027-03-14 |
| Outgoing TLS from OpenSSL (signers, Solana RPC, webhooks, curl) | 2026-12-14 | Prefer the hybrid, accept classic. Switch `tls_outgoing_openssl_hybrid_only` | Every peer in use accepts the hybrid. Slack and PagerDuty do not (2026-12-14) | 2027-03-14 |

The two outgoing switches cover the same peers from different libraries (the RPC provider is
reached from both), so flip them together.

## Waiting on the ecosystem

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| SSH host and user keys | 2026-12-14 | Ed25519. Key exchange is already hybrid-only | OpenSSH 10.6 (October 2026) enables the hybrid signature `ssh-mldsa44-ed25519`; hosts, control nodes and clients run it | 2027-06-14 |
| TLS certificate signatures | 2026-12-14 | ECDSA (Let's Encrypt, or the operator's CA) | Public CAs issue ML-DSA (or composite) certificates and clients accept them | 2027-06-14 |
| JWT login tokens | 2026-12-14 | EdDSA (`auth`, `gateway`) | The JWT library supports ML-DSA | 2027-06-14 |
| Image and release signing | 2026-12-14 | cosign keyless (Sigstore) and GitHub, classic | Sigstore adds post-quantum signatures | 2027-06-14 |
| Confidential balances | 2026-12-14 | Twisted ElGamal on Ristretto, ZK ElGamal proof program; no post-quantum replacement | Solana and Token-2022 replace or turn off the proof program | 2027-06-14 |
| Solana keys and signatures | 2026-12-14 | Ed25519, not ours to change | Solana adopts post-quantum signatures | 2027-06-14 |

## Links still on classic key exchange

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| Barman Cloud plugin to the backup bucket (k3s) | 2026-12-14 | May use classic key exchange; accepted, keep `k3s_backup_encryption` on | The plugin and the S3 endpoint negotiate the hybrid | 2027-03-14 |
| sqlx to Postgres | 2026-12-14 | sqlx's rustls uses the ring provider (no hybrid); in-cluster or Docker network only | sqlx can use aws-lc-rs or the process default provider | 2027-03-14 |
| Image pulls from ghcr.io | 2026-12-14 | ghcr.io and github.com are classic-only (2026-12-14). The host's Docker or containerd pulls, not the app | GitHub offers the hybrid | 2027-03-14 |
| Webhooks to Slack and PagerDuty | 2026-12-14 | hooks.slack.com and events.pagerduty.com are classic-only (2026-12-14) | Both offer the hybrid | 2027-03-14 |
| Validator image | 2026-12-14 | Debian 12 (OpenSSL 3.0), localnet only | Move it to Debian 13 when its base allows | 2027-03-14 |

Checked hybrid-capable on 2026-12-14: api.mainnet-beta.solana.com, api.devnet.solana.com,
Alchemy (solana-mainnet.g.alchemy.com), Helius (mainnet.helius-rpc.com), Turnkey
(api.turnkey.com), Privy (api.privy.io). A self-hosted Vault is the operator's to check.

## Options not built

| Item | Added | State | Unblocked by | Revisit |
|---|---|---|---|---|
| ACME without port 80 | 2026-12-14 | ACME proves control over HTTP on port 80. A DNS check (domains only) would need no open port, but a DNS provider API token on the host | An operator that cannot open port 80 | 2027-06-14 |

## How to check a peer

From a Debian 13 container (OpenSSL 3.5, as in the app image, which has no `openssl` binary:
`apt-get install openssl`), offering only the hybrid; a completed handshake means the peer
accepts it:

```bash
echo | openssl s_client -connect <host>:443 -servername <host> -groups X25519MLKEM768 -brief
```
