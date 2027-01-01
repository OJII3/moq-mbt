# http3

Sans-I/O HTTP/3 and WebTransport-over-HTTP/3 draft-02 state machines for the native relay and client.

- `Server` and `Client` accept QUIC stream/datagram callbacks (`on_stream_started`, `on_stream_data`, `on_stream_finished`, `on_stream_reset`, `on_stream_stopped`, `on_stream_closed`, `on_datagram`) and emit `Action`s (`Send`, `ResetStream`, `StopSending`, `CloseConnection`) and `Event`s.
- WebTransport framing and error-code helpers: `webtransport_uni_preamble`, `webtransport_bidi_preamble`, `http_datagram_prefix`, `close_webtransport_capsule`, `close_webtransport_data_frame`, `http3_error_to_webtransport`, `webtransport_error_to_http3`, `moq_code_to_webtransport_error_code`, `webtransport_error_code_to_moq_code`, `moq_code_application_error_code`.
- QPACK, Huffman, SETTINGS, and varint codecs used by the state machines; limits live in `constants.mbt`.

Package `OJII3/moq-mbt/http3` (`@http3`). Targets: all supported targets.
Depends on `moq_vi64` and `protocol`. WebTransport frame tests are in `webtransport_frames_test.mbt`.
