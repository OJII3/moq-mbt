#!/usr/bin/env python3
"""Generate the shared C/MoonBit numeric contract for the native transport.

The tables below are the single source of truth for every numeric value that
crosses the C stub boundary: event kinds, server listen status codes, file and
TCP status codes, credential modes, stream send sentinels, TCP I/O results, and
MsQuic datagram send states. The generator writes both the C header and the
MoonBit module from the same tables so the two sides cannot drift.

Usage:
    python3 scripts/generate-native-contracts.py [--check]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
C_HEADER = ROOT / "src/native_transport/native_contracts_generated.h"
MBT_FILE = ROOT / "src/native_transport/native_contracts_generated.mbt"

# Event kind codes forwarded from msquic.c. 0 is reserved for "no event"
# (pop timeout), so codes start at 1.
EVENT_CODES = [
    "stream_data",
    "stream_peer_send_shutdown",
    "stream_peer_send_aborted",
    "stream_peer_receive_aborted",
    "stream_send_complete",
    "stream_send_shutdown_complete",
    "stream_shutdown_complete",
    "connection_connected",
    "connection_datagram_state_changed",
    "connection_datagram_received",
    "connection_datagram_send_state_changed",
    "connection_peer_shutdown",
    "connection_transport_shutdown",
    "connection_shutdown_complete",
    "connection_peer_stream_started",
    "event_queue_failed",
    "connection_peer_certificate_received",
]

# Event codes purged when MoonBit closes a stream handle. Connection-level
# events must never appear here.
PURGE_EVENT_CODES = [
    "stream_data",
    "stream_peer_send_shutdown",
    "stream_peer_send_aborted",
    "stream_send_complete",
    "stream_peer_receive_aborted",
    "stream_shutdown_complete",
    "stream_send_shutdown_complete",
]

SERVER_STATUS_CODES = [
    "ok",
    "cert_missing",
    "cert_inaccessible",
    "cert_not_file",
    "cert_unreadable",
    "key_missing",
    "key_inaccessible",
    "key_not_file",
    "key_unreadable",
    "invalid_host",
    "host_no_address",
    "out_of_memory",
    "msquic_open",
    "registration",
    "configuration",
    "credential",
    "listener_open",
    "listener_start",
    "invalid_argument",
]

FILE_STATUS_CODES = [
    ("ok", 0),
    ("open", 1),
    ("stat", 2),
    ("not_regular", 3),
    ("too_large", 4),
    ("read", 5),
    ("out_of_memory", 6),
    ("write", 7),
]

TCP_STATUS_CODES = [
    ("ok", 0),
    ("resolve", 1),
    ("bind", 2),
]

CREDENTIAL_MODES = [
    ("system", 0),
    ("roots", 1),
    ("fingerprints", 2),
    ("insecure", 3),
    ("roots_deferred", 4),
]

TCP_IO_RESULTS = [
    ("again", -1),
    ("error", -2),
    ("read_closed", 0),
]

SEND_RESULTS = [
    ("aborted", -2147483648),
]

# Mirrors MsQuic QUIC_DATAGRAM_SEND_STATE; msquic.c asserts the equality at
# compile time.
DATAGRAM_SEND_STATES = [
    ("sent", 1),
    ("lost_suspect", 2),
    ("lost_discarded", 3),
    ("acknowledged", 4),
    ("acknowledged_spurious", 5),
    ("canceled", 6),
]

# Status of the OpenSSL certificate-chain verification primitive. MoonBit
# decides the trust policy and maps these statuses to user-facing errors.
TLS_VERIFY_STATUS_CODES = [
    ("ok", 0),
    ("invalid_input", 1),
    ("allocation", 2),
    ("store_error", 3),
    ("leaf_parse", 4),
    ("chain_parse", 5),
    ("context", 6),
    ("param", 7),
    ("verify_failed", 8),
]

# Hostname matching flags passed from MoonBit; msquic.c asserts they match
# OpenSSL X509_CHECK_FLAG_* values at compile time.
TLS_HOST_FLAGS = [
    ("no_partial_wildcards", 4),
]


def check_tables() -> None:
    event_values = [index + 1 for index in range(len(EVENT_CODES))]
    assert len(set(EVENT_CODES)) == len(EVENT_CODES), "duplicate event code name"
    assert all(value > 0 and value <= 255 for value in event_values)
    for name in PURGE_EVENT_CODES:
        assert name in EVENT_CODES, f"unknown purge event code: {name}"
    assert "connection_connected" not in PURGE_EVENT_CODES
    for table_name, table in (
        ("server status", [(name, index) for index, name in enumerate(SERVER_STATUS_CODES)]),
        ("file status", FILE_STATUS_CODES),
        ("tcp status", TCP_STATUS_CODES),
        ("credential modes", CREDENTIAL_MODES),
        ("tcp io results", TCP_IO_RESULTS),
        ("send results", SEND_RESULTS),
        ("datagram send states", DATAGRAM_SEND_STATES),
        ("tls verify status", TLS_VERIFY_STATUS_CODES),
        ("tls host flags", TLS_HOST_FLAGS),
    ):
        names = [name for name, _ in table]
        values = [value for _, value in table]
        assert len(set(names)) == len(names), f"duplicate name in {table_name}"
        assert len(set(values)) == len(values), f"duplicate value in {table_name}"


def event_code_map() -> dict[str, int]:
    return {name: index + 1 for index, name in enumerate(EVENT_CODES)}


def generate_header() -> str:
    events = event_code_map()
    lines = [
        "/* Generated by scripts/generate-native-contracts.py. Do not edit. */",
        "#ifndef MOQ_NATIVE_CONTRACTS_GENERATED_H",
        "#define MOQ_NATIVE_CONTRACTS_GENERATED_H",
        "",
        "#include <stdint.h>",
        "",
        f"#define MOQ_EVENT_CODE_MAX {len(EVENT_CODES)}",
        "",
        "typedef struct moq_event_codes {",
    ]
    for name in EVENT_CODES:
        lines.append(f"    int32_t {name};")
    lines += [
        "} moq_event_codes;",
        "",
        "typedef struct moq_server_status_codes {",
    ]
    for name in SERVER_STATUS_CODES:
        lines.append(f"    int32_t {name};")
    lines += [
        "} moq_server_status_codes;",
        "",
        "static inline int32_t moq_read_i32_le(const uint8_t *p, int32_t offset) {",
        "    uint32_t v = (uint32_t)p[offset] |",
        "        ((uint32_t)p[offset + 1] << 8) |",
        "        ((uint32_t)p[offset + 2] << 16) |",
        "        ((uint32_t)p[offset + 3] << 24);",
        "    return (int32_t)v;",
        "}",
        "",
        "static inline int moq_event_code_valid(int32_t code) {",
        "    return code > 0 && code <= MOQ_EVENT_CODE_MAX;",
        "}",
        "",
        "static inline int moq_read_event_codes(const uint8_t *buf, int32_t len, moq_event_codes *out) {",
        "    if (!buf || len < (int32_t)sizeof(moq_event_codes)) return 0;",
        "    moq_event_codes codes;",
    ]
    for index, name in enumerate(EVENT_CODES):
        lines.append(f"    codes.{name} = moq_read_i32_le(buf, {index * 4});")
    lines.append("    const int32_t values[] = {")
    lines.append("        " + ", ".join(f"codes.{name}" for name in EVENT_CODES) + ",")
    lines.append("    };")
    lines.append("    const int32_t count = (int32_t)(sizeof(values) / sizeof(values[0]));")
    lines.append("    for (int32_t i = 0; i < count; i++) {")
    lines.append("        if (!moq_event_code_valid(values[i])) return 0;")
    lines.append("        for (int32_t j = i + 1; j < count; j++) {")
    lines.append("            if (values[i] == values[j]) return 0;")
    lines.append("        }")
    lines.append("    }")
    lines.append("    *out = codes;")
    lines.append("    return 1;")
    lines.append("}")
    lines.append("")
    lines.append("static inline int moq_read_server_status_codes(const uint8_t *buf, int32_t len, moq_server_status_codes *out) {")
    lines.append("    if (!buf || len < (int32_t)sizeof(moq_server_status_codes)) return 0;")
    lines.append("    moq_server_status_codes codes;")
    for index, name in enumerate(SERVER_STATUS_CODES):
        lines.append(f"    codes.{name} = moq_read_i32_le(buf, {index * 4});")
    lines += [
        "    *out = codes;",
        "    return 1;",
        "}",
        "",
        "_Static_assert(sizeof(moq_event_codes) == 4 * " + str(len(EVENT_CODES)) + ", \"event code layout\");",
        "_Static_assert(sizeof(moq_server_status_codes) == 4 * " + str(len(SERVER_STATUS_CODES)) + ", \"server status layout\");",
        "",
    ]
    for name, value in FILE_STATUS_CODES:
        lines.append(f"#define MOQ_FILE_STATUS_{name.upper()} {value}")
    lines.append("")
    for name, value in TCP_STATUS_CODES:
        lines.append(f"#define MOQ_TCP_STATUS_{name.upper()} {value}")
    lines.append("")
    lines.append("enum moq_credential_mode {")
    for name, value in CREDENTIAL_MODES:
        lines.append(f"    MOQ_CREDENTIAL_MODE_{name.upper()} = {value},")
    lines.append("};")
    lines.append("")
    for name, value in TCP_IO_RESULTS:
        lines.append(f"#define MOQ_TCP_IO_{name.upper()} ({value})")
    lines.append("")
    for name, value in SEND_RESULTS:
        lines.append(f"#define MOQ_SEND_{name.upper()} ({value})")
    lines.append("")
    for name, value in DATAGRAM_SEND_STATES:
        lines.append(f"#define MOQ_DATAGRAM_SEND_STATE_{name.upper()} {value}")
    lines.append("")
    for name, value in TLS_VERIFY_STATUS_CODES:
        lines.append(f"#define MOQ_TLS_VERIFY_STATUS_{name.upper()} {value}")
    lines.append("")
    for name, value in TLS_HOST_FLAGS:
        lines.append(f"#define MOQ_TLS_HOST_FLAG_{name.upper()} {value}")
    lines.append("")
    lines.append("#endif")
    lines.append("")
    return "\n".join(lines)


def generate_mbt() -> str:
    events = event_code_map()
    lines = [
        "// Generated by scripts/generate-native-contracts.py. Do not edit.",
        "",
        "///|",
        "/// Event kind codes sent from MoonBit to `msquic.c`.",
        "///",
        "/// The C stub receives these values when a connection or listener is",
        "/// created and tags every forwarded event with them. Field order is the",
        "/// order of `NativeEventCodes::to_bytes` and matches",
        "/// `struct moq_event_codes` in the generated C header. Codes start at 1",
        "/// because 0 means \"no event\" (timeout) in the pop result.",
        "priv struct NativeEventCodes {",
    ]
    for name in EVENT_CODES:
        lines.append(f"  {name} : Int32")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("fn NativeEventCodes::new() -> NativeEventCodes {")
    lines.append("  {")
    for name in EVENT_CODES:
        lines.append(f"    {name}: {events[name]},")
    lines.append("  }")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("/// Pack signed 32-bit values as little-endian bytes for a C stub argument.")
    lines.append("#trust_unsafe")
    lines.append("fn pack_i32_values(values : Array[Int32]) -> Bytes {")
    lines.append("  let data = FixedArray::make(values.length() * 4, b'\\x00')")
    lines.append("  for index, value in values {")
    lines.append("    let offset = index * 4")
    lines.append("    let bits = value.to_int64().reinterpret_as_uint64()")
    lines.append("    data[offset] = (bits & 0xffUL).to_byte()")
    lines.append("    data[offset + 1] = ((bits >> 8) & 0xffUL).to_byte()")
    lines.append("    data[offset + 2] = ((bits >> 16) & 0xffUL).to_byte()")
    lines.append("    data[offset + 3] = ((bits >> 24) & 0xffUL).to_byte()")
    lines.append("  }")
    lines.append("  data.unsafe_reinterpret_as_bytes()")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("fn NativeEventCodes::to_bytes(self : NativeEventCodes) -> Bytes {")
    lines.append("  pack_i32_values([")
    for name in EVENT_CODES:
        lines.append(f"    self.{name},")
    lines.append("  ])")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("/// Event codes purged from the native queue when a stream handle is closed.")
    lines.append("fn NativeEventCodes::purge_codes(self : NativeEventCodes) -> Bytes {")
    lines.append("  pack_i32_values([")
    for name in PURGE_EVENT_CODES:
        lines.append(f"    self.{name},")
    lines.append("  ])")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("/// Every event code in declaration order, for contract tests.")
    lines.append("#warnings(\"-unused_value\")")
    lines.append("fn NativeEventCodes::values(self : NativeEventCodes) -> Array[Int32] {")
    lines.append("  [")
    for name in EVENT_CODES:
        lines.append(f"    self.{name},")
    lines.append("  ]")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("/// Server listen status codes sent from MoonBit to `msquic.c`.")
    lines.append("///")
    lines.append("/// Field order is the order of `ServerStatusCodes::to_bytes` and matches")
    lines.append("/// `struct moq_server_status_codes` in the generated C header.")
    lines.append("priv struct ServerStatusCodes {")
    for name in SERVER_STATUS_CODES:
        lines.append(f"  {name} : Int32")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("fn ServerStatusCodes::new() -> ServerStatusCodes {")
    lines.append("  {")
    for index, name in enumerate(SERVER_STATUS_CODES):
        lines.append(f"    {name}: {index},")
    lines.append("  }")
    lines.append("}")
    lines.append("")
    lines.append("///|")
    lines.append("fn ServerStatusCodes::to_bytes(self : ServerStatusCodes) -> Bytes {")
    lines.append("  pack_i32_values([")
    for name in SERVER_STATUS_CODES:
        lines.append(f"    self.{name},")
    lines.append("  ])")
    lines.append("}")
    lines.append("")
    for name, value in FILE_STATUS_CODES:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let file_status_{name} : Int32 = {value}")
        lines.append("")
    for name, value in TCP_STATUS_CODES:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let tcp_status_{name} : Int32 = {value}")
        lines.append("")
    for name, value in CREDENTIAL_MODES:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let credential_mode_{name} : Int32 = {value}")
        lines.append("")
    for name, value in TCP_IO_RESULTS:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let tcp_io_{name} : Int32 = {value}")
        lines.append("")
    for name, value in SEND_RESULTS:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let native_send_{name}_status : Int32 = {value}")
        lines.append("")
    for name, value in DATAGRAM_SEND_STATES:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let datagram_send_state_{name}_code : Int32 = {value}")
        lines.append("")
    for name, value in TLS_VERIFY_STATUS_CODES:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let tls_verify_status_{name} : Int32 = {value}")
        lines.append("")
    for name, value in TLS_HOST_FLAGS:
        lines.append("///|")
        lines.append("#warnings(\"-unused_value\")")
        lines.append(f"let tls_host_flag_{name} : Int32 = {value}")
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    check_tables()
    header = generate_header()
    mbt = generate_mbt()
    if args.check:
        failed = False
        for path, expected in ((C_HEADER, header), (MBT_FILE, mbt)):
            if not path.exists():
                print(f"missing generated file: {path}", file=sys.stderr)
                failed = True
                continue
            actual = path.read_text()
            if actual != expected:
                print(
                    f"drift in {path} (run scripts/generate-native-contracts.py)",
                    file=sys.stderr,
                )
                failed = True
        return 1 if failed else 0
    C_HEADER.write_text(header)
    MBT_FILE.write_text(mbt)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
