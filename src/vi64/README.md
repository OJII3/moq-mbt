# vi64

Draft 22 vi64 (1-9 bytes, full `UInt64`) and QUIC 62-bit varint codecs with proofs.

- `encode_vi64`, `decode_vi64`, `decode_vi64_view`, `write_vi64_at`, `encoded_width`, `decoded_width`, `Vi64Width`, `Vi64Width::from_encoded`, `Vi64Width::from_decoded`.
- `encode_quic_varint`, `decode_quic_varint` for the QUIC varint used by HTTP/3.

Package `OJII3/moq-mbt/vi64` (`@vi64`). Targets: all supported targets.
`proof_enabled = true`; `vi64.mbtp` holds hand-written proofs checked by `moon prove`.
No package dependencies.
