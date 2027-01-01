# Approval nonces — how the main agent authorizes ONE send

`mac_send.py` can never create these files. Only the calling agent creates
a nonce, and only AFTER the owner approves a draft showing the exact
recipient and exact body.

Create `approvals/<random-id>.json`:

```json
{"to": "<exact recipient, byte-for-byte as it will be sent>",
 "body_sha256": "<hex sha256 of the exact body, UTF-8>",
 "created_epoch": <unix timestamp of the approval>,
 "nonce": "<random id, e.g. secrets.token_hex(8)>"}
```

Rules enforced by mac_send.py:
- Nonce must be ≤ 10 minutes old at send time (expired files are deleted).
- Recipient string and body hash must match the send request exactly —
  one changed character refuses the send.
- A real send deletes (consumes) the nonce BEFORE firing: one tap, one
  message. A failed send still consumes it; re-approval is required.
- `--dry-run` validates a nonce without consuming it.
