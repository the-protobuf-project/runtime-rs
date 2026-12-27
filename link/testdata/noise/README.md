# Noise test vectors for Link's handshake

The entries of the cacophony test-vector file for exactly the protocol name `Noise_NNpsk0_25519_ChaChaPoly_SHA256`
(spec section 10.1; revision 34 of the Noise Protocol Framework). **The file is data and must not be edited**:
`SHA256SUMS` records its hash and `tools/check_noise_vectors.sh` (run by `tools/check_vectors.sh`) fails when the file
differs. Every runtime runs these vectors before it uses Link's handshake (spec 10.1). Test data only; it never ships in a
runtime.

| | |
|---|---|
| File | `cacophony-NNpsk0_25519_ChaChaPoly_SHA256.json`: JSON, `{"vectors": [ENTRY, ...]}` |
| Entries | 1 |
| Source project | cacophony, https://github.com/haskell-cryptography/cacophony, file `vectors/cacophony.txt` (944 entries) |
| Commit | `8ee9d41e34a1a596cfa3ab12aa4069ff87dc1247` |
| Licence | The Unlicense (public domain dedication); no conditions |
| SHA-256 of the whole source file | `3bde7c09a6f349ee11c825c50fcc02649f8f02a47c857a459206b357f9386cae` |
| SHA-256 of this file | `377125b09d01a22860ffb92b28b57e2be8410cfb50425813ed5d34224a70916f` |

How the file was cut (jq 1.x; the entry itself is not changed, only the JSON is laid out by jq):

```
jq '[.vectors[] | select(.protocol_name == "Noise_NNpsk0_25519_ChaChaPoly_SHA256")] | {vectors: .}' cacophony.txt
```

The entry holds the prologue, the pre-shared key, both ephemeral private keys, the handshake hash and six messages
(payload and ciphertext). Messages 1 and 2 are the handshake; messages 3 to 6 are transport messages, the initiator
first, with empty associated data and a counter that counts from 0 in each direction.

The snow project (mcginty/snow, commit `b202ffcf26c9b8c64fd67f75a8897f4b29af365a`, Apache-2.0) has 408 entries and none
with this protocol name: it has `Noise_NNpsk0+psk2_*`, a different pattern, so nothing of snow is copied here.

The same entry is also in `vectors/third_party/noise/`, fetched earlier from the upstream master branch and used by
`vectors/tools/lk_noise_check.py`; the two entries are equal (JSON compared after sorting keys).
