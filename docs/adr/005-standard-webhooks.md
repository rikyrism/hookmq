# 005: Standard Webhooks signatures

Status: accepted

## Decision

Follow [Standard Webhooks v1](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md):

- headers `webhook-id`, `webhook-timestamp`, `webhook-signature`
- `v1,` + base64 HMAC-SHA256 over `{id}.{timestamp}.{body}`
- secrets are `whsec_` + base64 of 32 random bytes
- `webhook-id` is the message ID: stable across retries, which lets receivers use it as an idempotency key

Our implementation is tested against the reference library's test vector.

## Consequences

Receivers can verify with any Standard Webhooks library. Asymmetric `v2a` signatures are out of scope for now.
