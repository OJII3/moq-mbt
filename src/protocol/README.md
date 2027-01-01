# protocol

Draft 22 wire codec and message types shared by the other packages.

- Control, SETUP, subgroup, Object Datagram, FETCH, parameter, and property codecs: `encode_*` / `decode_*` (`encode_control`, `decode_control_with_context`, `encode_setup`, `decode_subgroup_header`, `encode_object_datagram`, ...).
- Message and frame value types (`ControlMessage`, `Setup`, `SubgroupHeader`, `SubgroupFrame`, `FetchHeader`, `ObjectDatagram`, `TrackName`, `MessageParameter`, ...).
- Authorization Token (`AuthToken`, Draft 22 §8.9): `encode_auth_token` / `decode_auth_token`, `auth_token_setup_option`, `setup_auth_tokens`, and `setup_max_auth_token_cache_size`. `MessageParameter::AuthorizationToken(AuthToken)` validates the Token structure while decoding; the Token Value is the remainder of the length-prefixed parameter or SETUP option.
- `Version` (`Draft22`), `alpn_for` / `alpn_bytes_for` (`moqt-22`), `http3_alpn` (`h3`), and `implementation_name` / `implementation_version` (kept in sync with `moon.mod` by `scripts/check-version-sync.sh`).
- Decoders borrow input only for the duration of the call; decoded values own their variable-length bytes.

Package `OJII3/moq-mbt/protocol` (`@protocol`). Targets: all supported targets.
Depends on `moq_primitives` and `moq_vi64`. Tests: `moon test src/protocol`.
