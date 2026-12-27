///|
/// HTTP/3 frame types (RFC 9114).
let h3_frame_data : UInt64 = 0x00UL

///|
let h3_frame_headers : UInt64 = 0x01UL

///|
let h3_frame_settings : UInt64 = 0x04UL

///|
/// HTTP/3 unidirectional stream types and the draft-02 WebTransport
/// bidirectional stream signal.
let h3_stream_control : UInt64 = 0x00UL

///|
let h3_stream_qpack_encoder : UInt64 = 0x02UL

///|
let h3_stream_qpack_decoder : UInt64 = 0x03UL

///|
let h3_stream_webtransport : UInt64 = 0x54UL

///|
let h3_signal_webtransport_bidi : UInt64 = 0x41UL

///|
/// HTTP/3 error codes (RFC 9114 §8.1).
let h3_stream_creation_error : UInt64 = 0x0103UL

///|
let h3_closed_critical_stream : UInt64 = 0x0104UL

///|
let h3_frame_unexpected : UInt64 = 0x0105UL

///|
let h3_excessive_load : UInt64 = 0x0107UL

///|
let h3_id_error : UInt64 = 0x0108UL

///|
let h3_settings_error : UInt64 = 0x0109UL

///|
let h3_missing_settings : UInt64 = 0x010aUL

///|
let h3_request_cancelled : UInt64 = 0x010cUL

///|
let h3_request_incomplete : UInt64 = 0x010dUL

///|
let h3_message_error : UInt64 = 0x010eUL

///|
let qpack_decompression_failed : UInt64 = 0x0200UL

///|
/// HTTP/3 WebTransport error code from WebTransport over HTTP/3 draft-02.
let h3_webtransport_buffered_stream_rejected : UInt64 = 0x3994bd84UL

///|
/// HTTP/3 settings identifiers.
let h3_settings_qpack_max_table_capacity : UInt64 = 0x01UL

///|
let h3_settings_qpack_blocked_streams : UInt64 = 0x07UL

///|
let h3_settings_enable_connect_protocol : UInt64 = 0x08UL

///|
let h3_settings_h3_datagram : UInt64 = 0x33UL

///|
let h3_settings_enable_webtransport : UInt64 = 0x2b603742UL

///|
/// Capsule type for CLOSE_WEBTRANSPORT_SESSION (draft-02).
let webtransport_close_session_capsule : UInt64 = 0x2843UL

///|
/// Maximum bytes buffered for a request field section.
let max_field_section_bytes : Int32 = 16384

///|
/// Maximum payload bytes of one control-stream frame.
let max_control_frame_bytes : Int32 = 16384

///|
/// Maximum UTF-8 bytes in a CLOSE_WEBTRANSPORT_SESSION reason.
let max_close_reason_bytes : Int32 = 1024

///|
/// Maximum payload bytes of a CLOSE_WEBTRANSPORT_SESSION capsule
/// (4-byte error code plus the bounded reason).
let max_close_capsule_bytes : Int32 = 1028

///|
/// Maximum number of WebTransport data streams buffered before the session is
/// accepted. Further streams are rejected with
/// H3_WEBTRANSPORT_BUFFERED_STREAM_REJECTED.
let max_buffered_streams : Int32 = 64

///|
/// Maximum application bytes buffered per WebTransport data stream before the
/// session is accepted.
let max_buffered_stream_bytes : Int32 = 65536

///|
/// Maximum application bytes buffered across all WebTransport data streams
/// before the session is accepted. Streams whose data would exceed this total
/// are rejected with H3_WEBTRANSPORT_BUFFERED_STREAM_REJECTED.
let max_buffered_total_bytes : Int32 = 1048576

///|
/// Maximum bytes needed for a WebTransport stream preamble (two QUIC varints).
let max_preamble_bytes : Int32 = 16
