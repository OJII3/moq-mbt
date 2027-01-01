#!/usr/bin/env python3
"""Generate src/driver/driver_operations_generated.mbt from the public Session API."""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SESSION_MBTI = ROOT / "src/session/pkg.generated.mbti"
SESSION_SRC_DIR = ROOT / "src/session"
OUTPUT = ROOT / "src/driver/driver_operations_generated.mbt"

SESSION_EXCLUSIONS = {
    "new": "constructs a raw Session; SessionDriver::new owns construction",
    "receive": "driver feeds events through SessionDriver::receive",
    "set_stream_delivery_capability": "transport capability configuration, not a session operation",
    "next_deadline_ms": "driver owns scheduling through SessionDriver::next_deadline_ms",
}

SESSION_SPECIAL_CASES = {
    "close": "close",
    "forget_desired_subscriptions": "forget_unit",
    "open_object_group": "wrap_group_writer",
    "open_next_object_group": "wrap_group_writer",
    "state": "direct",
    "is_closed": "driver_closed",
    "desired_subscriptions": "direct",
    "max_datagram_length": "direct",
    "track_for_request": "direct",
    "track_request_pending": "direct",
    "track_alias_for_request": "direct",
    "subscription_track": "direct",
    "subscribe_tracks_allows_track": "query",
    "fill_fetch_bounds": "direct",
    "fill_fetch_timeout_ms": "direct",
    "subscription_parameters": "direct",
    "subscription_properties": "direct",
    "goaway_received": "direct",
    "goaway_deadline_ms": "direct",
    "request_migration": "direct",
    "peer_max_request_updates": "direct",
    "local_max_request_updates": "direct",
    "local_max_filter_ranges": "direct",
    "peer_max_filter_ranges": "direct",
    "datagram_track": "direct",
    "next_group_id": "direct",
    "auth_tokens": "direct",
    "register_published_track": "query",
    "allocate_track_alias": "query",
    "allocate_group_id": "query",
    "expire_auth_token_alias": "query",
}

WRITER_EXCLUSIONS: dict[tuple[str, str], str] = {}

# Operations whose public `_effects` method is hand-written in src/session
# instead of generated from a `/// @effects-api` action-only method.
HAND_WRITTEN_EFFECTS = {
    ("Session", "subscribe_latest"),
    ("Session", "update_subscription_latest"),
}

WRITER_SPECIAL_CASES = {
    ("ObjectGroupWriter", "token"): "direct",
    ("ObjectGroupWriter", "group_id"): "direct",
    ("ObjectGroupWriter", "begin_object"): "wrap_object_writer",
}

RECEIVER_WRAPPERS = {
    "ObjectGroupWriter": ("SessionObjectGroupWriter", "@session.ObjectGroupWriter"),
    "ObjectWriter": ("SessionObjectWriter", "@session.ObjectWriter"),
}

WRITER_DIRECT_DOCS = {
    ("ObjectGroupWriter", "token"): "/// Return the current Object stream token without routing actions.",
    ("ObjectGroupWriter", "group_id"): "/// Return the writer's current Group ID without routing actions.",
}

# moon fmt keeps single-line wrapper calls up to 81 columns in this shape.
LINE_WIDTH = 81


@dataclass(frozen=True)
class MbtiMethod:
    receiver: str
    name: str
    param_types: tuple[str, ...]
    param_markers: tuple[str | None, ...]
    return_type: str


@dataclass(frozen=True)
class SourceParam:
    name: str
    marker: str | None
    default: str | None


def split_top_level(text: str, separator: str = ",") -> list[str]:
    parts: list[str] = []
    start = 0
    depth = 0
    quote: str | None = None
    escaped = False
    for index, char in enumerate(text):
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in ('"', "'"):
            quote = char
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == separator and depth == 0:
            parts.append(text[start:index].strip())
            start = index + 1
    tail = text[start:].strip()
    if tail or parts:
        parts.append(tail)
    return [part for part in parts if part]


def find_top_level(text: str, needle: str) -> int:
    depth = 0
    quote: str | None = None
    escaped = False
    for index, char in enumerate(text):
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in ('"', "'"):
            quote = char
        elif char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        elif char == needle and depth == 0:
            return index
    return -1


def find_matching_paren(text: str, open_index: int) -> int:
    depth = 0
    quote: str | None = None
    escaped = False
    for index in range(open_index, len(text)):
        char = text[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            continue
        if char in ('"', "'"):
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
    raise ValueError(f"unclosed '(' at offset {open_index}")


def parse_mbti_methods(text: str) -> list[MbtiMethod]:
    methods: list[MbtiMethod] = []
    pattern = re.compile(
        r"^pub fn (Session|ObjectGroupWriter|ObjectWriter)::([A-Za-z0-9_]+)\(",
        re.MULTILINE,
    )
    for match in pattern.finditer(text):
        receiver, name = match.group(1), match.group(2)
        open_index = match.end() - 1
        close_index = find_matching_paren(text, open_index)
        params_text = text[open_index + 1 : close_index]
        rest = text[close_index + 1 :]
        return_match = re.match(r"\s*->\s*([^\n]+)", rest)
        if return_match is None:
            raise ValueError(f"missing return type for {receiver}::{name}")
        return_type = return_match.group(1).strip()

        param_types: list[str] = []
        param_markers: list[str | None] = []
        for param in split_top_level(params_text):
            colon = find_top_level(param, ":")
            if colon == -1:
                param_types.append(param.strip())
                param_markers.append(None)
                continue
            left = param[:colon].strip()
            param_type = param[colon + 1 :].strip()
            marker = left[-1] if left and left[-1] in "?~" else None
            param_types.append(param_type)
            param_markers.append(marker)

        methods.append(
            MbtiMethod(
                receiver=receiver,
                name=name,
                param_types=tuple(param_types),
                param_markers=tuple(param_markers),
                return_type=return_type,
            )
        )
    return methods


def parse_source_params() -> dict[tuple[str, str], tuple[SourceParam, ...]]:
    declarations: dict[tuple[str, str], tuple[SourceParam, ...]] = {}
    pattern = re.compile(
        r"^pub fn (Session|ObjectGroupWriter|ObjectWriter)::([A-Za-z0-9_]+)\(",
        re.MULTILINE,
    )
    for path in sorted(SESSION_SRC_DIR.glob("*.mbt")):
        if path.name.endswith("_test.mbt") or path.name.endswith("_wbtest.mbt"):
            continue
        text = path.read_text(encoding="utf-8")
        for match in pattern.finditer(text):
            receiver, name = match.group(1), match.group(2)
            key = (receiver, name)
            if key in declarations:
                raise ValueError(f"duplicate source declaration for {receiver}::{name}")
            open_index = match.end() - 1
            close_index = find_matching_paren(text, open_index)
            params_text = text[open_index + 1 : close_index]
            params: list[SourceParam] = []
            for param in split_top_level(params_text):
                equals = find_top_level(param, "=")
                default = None
                declaration = param
                if equals != -1:
                    default = param[equals + 1 :].strip()
                    declaration = param[:equals].strip()
                colon = find_top_level(declaration, ":")
                if colon == -1:
                    raise ValueError(
                        f"cannot parse parameter {param!r} in {receiver}::{name} ({path})"
                    )
                left = declaration[:colon].strip()
                marker = left[-1] if left and left[-1] in "?~" else None
                param_name = left[:-1].strip() if marker is not None else left
                params.append(
                    SourceParam(name=param_name, marker=marker, default=default)
                )
            declarations[key] = tuple(params)
    return declarations


def parse_effects_api_methods() -> set[tuple[str, str]]:
    """Return the (receiver, name) pairs of private methods marked @effects-api."""
    marked: set[tuple[str, str]] = set()
    pattern = re.compile(
        r"^/// @effects-api\nfn (Session|ObjectGroupWriter|ObjectWriter)::([A-Za-z0-9_]+)\(",
        re.MULTILINE,
    )
    for path in sorted(SESSION_SRC_DIR.glob("*.mbt")):
        if path.name.endswith("_test.mbt") or path.name.endswith("_wbtest.mbt"):
            continue
        if path.name == "session_effects_generated.mbt":
            continue
        text = path.read_text(encoding="utf-8")
        for match in pattern.finditer(text):
            marked.add((match.group(1), match.group(2)))
    return marked


def parse_session_type_names(text: str) -> set[str]:
    names: set[str] = set()
    pattern = re.compile(
        r"^(?:pub(?:\([^)]*\))?\s+)?(?:struct|enum|type)\s+([A-Z][A-Za-z0-9_]*)",
        re.MULTILINE,
    )
    for match in pattern.finditer(text):
        names.add(match.group(1))
    return names


def make_type_qualifier(type_names: set[str]):
    if not type_names:
        return lambda value: value
    alternation = "|".join(
        re.escape(name) for name in sorted(type_names, key=len, reverse=True)
    )
    pattern = re.compile(rf"(?<![\w@.])({alternation})(?![\w])")

    def qualify(value: str) -> str:
        return pattern.sub(r"@session.\1", value)

    return qualify


def split_result_type(return_type: str) -> tuple[str, str] | None:
    if not (return_type.startswith("Result[") and return_type.endswith("]")):
        return None
    inner = return_type[len("Result[") : -1]
    parts = split_top_level(inner)
    if len(parts) != 2:
        return None
    return parts[0].strip(), parts[1].strip()


def split_tuple_type(type_text: str) -> tuple[str, ...] | None:
    if not (type_text.startswith("(") and type_text.endswith(")")):
        return None
    return tuple(part.strip() for part in split_top_level(type_text[1:-1]))


def classify_session_method(
    method: MbtiMethod, qualify, use_effects: bool
) -> tuple[str, str]:
    name = method.name
    return_type = method.return_type

    if name in SESSION_EXCLUSIONS:
        raise AssertionError("excluded method must not be classified")
    if name in SESSION_SPECIAL_CASES:
        kind = SESSION_SPECIAL_CASES[name]
        if kind == "close":
            if return_type != "SessionEffects":
                raise ValueError(
                    f"Session::{name} special case expects SessionEffects, got {return_type}"
                )
            return "close", "Result[Unit, SessionOperationError]"
        if kind == "forget_unit":
            if return_type != "Result[SessionEffects, SessionError]":
                raise ValueError(
                    f"Session::{name} special case expects Result[SessionEffects, SessionError], got {return_type}"
                )
            return "forget_unit", "Result[Unit, SessionOperationError]"
        if kind == "wrap_group_writer":
            result = split_result_type(return_type)
            if result is None or result[1] != "SessionError":
                raise ValueError(
                    f"Session::{name} special case expects Result[..., SessionError], got {return_type}"
                )
            tuple_parts = split_tuple_type(result[0])
            if tuple_parts is None or len(tuple_parts) != 2 or tuple_parts[1] != "SessionEffects" or tuple_parts[0] != "ObjectGroupWriter":
                raise ValueError(
                    f"Session::{name} special case expects Result[(ObjectGroupWriter, SessionEffects), SessionError], got {return_type}"
                )
            return "wrap_group_writer", "Result[SessionObjectGroupWriter, SessionOperationError]"
        if kind == "direct":
            if return_type.startswith("Result[") or return_type == "SessionEffects" or return_type == "Unit":
                raise ValueError(
                    f"Session::{name} direct special case has unexpected return type {return_type}"
                )
            return "direct", qualify(return_type)
        if kind == "driver_closed":
            if return_type != "Bool":
                raise ValueError(
                    f"Session::{name} driver_closed special case expects Bool, got {return_type}"
                )
            return "driver_closed", "Bool"
        if kind == "query":
            result = split_result_type(return_type)
            if result is None or result[1] != "SessionError":
                raise ValueError(
                    f"Session::{name} query special case expects Result[..., SessionError], got {return_type}"
                )
            return "query", f"Result[{qualify(result[0])}, SessionOperationError]"
        raise ValueError(f"unknown special case kind {kind!r} for Session::{name}")

    if not use_effects:
        raise ValueError(
            f"public Session method {name!r} has no @effects-api action-only method and is "
            "not in SESSION_SPECIAL_CASES or SESSION_EXCLUSIONS in "
            "scripts/generate-driver-operations.py; classify it explicitly"
        )

    result = split_result_type(return_type)
    if result is None:
        raise ValueError(
            f"Unsupported public Session method {name!r} (return type {return_type!r}): "
            "map it in SESSION_SPECIAL_CASES or add it to SESSION_EXCLUSIONS in "
            "scripts/generate-driver-operations.py"
        )
    ok_type, error_type = result
    if error_type != "SessionError":
        raise ValueError(
            f"Unsupported Session method {name!r} error type {error_type!r}; "
            "map it in SESSION_SPECIAL_CASES or add it to SESSION_EXCLUSIONS"
        )
    if ok_type == "SessionEffects":
        return "actions", "Result[Unit, SessionOperationError]"
    tuple_parts = split_tuple_type(ok_type)
    if tuple_parts is not None and len(tuple_parts) == 2 and tuple_parts[1] == "SessionEffects":
        value_type = tuple_parts[0]
        if value_type == "ObjectGroupWriter":
            raise ValueError(
                f"Session::{name} returns ObjectGroupWriter; map it in SESSION_SPECIAL_CASES"
            )
        return (
            "with_actions",
            f"Result[{qualify(value_type)}, SessionOperationError]",
        )
    if tuple_parts is not None:
        raise ValueError(
            f"Unsupported Session method {name!r} tuple result {ok_type!r}; "
            "map it in SESSION_SPECIAL_CASES or add it to SESSION_EXCLUSIONS"
        )
    return "query", f"Result[{qualify(ok_type)}, SessionOperationError]"


def classify_writer_method(
    method: MbtiMethod, qualify, use_effects: bool
) -> tuple[str, str]:
    key = (method.receiver, method.name)
    if key in WRITER_EXCLUSIONS:
        raise AssertionError("excluded method must not be classified")
    if key in WRITER_SPECIAL_CASES:
        kind = WRITER_SPECIAL_CASES[key]
        if kind == "direct":
            return "direct", qualify(method.return_type)
        if kind == "wrap_object_writer":
            result = split_result_type(method.return_type)
            if result is None or result[1] != "SessionError":
                raise ValueError(
                    f"{method.receiver}::{method.name} expects Result[..., SessionError], got {method.return_type}"
                )
            tuple_parts = split_tuple_type(result[0])
            if tuple_parts is None or len(tuple_parts) != 2 or tuple_parts[1] != "SessionEffects" or tuple_parts[0] != "ObjectWriter":
                raise ValueError(
                    f"{method.receiver}::{method.name} expects Result[(ObjectWriter, SessionEffects), SessionError], got {method.return_type}"
                )
            return "wrap_object_writer", "Result[SessionObjectWriter, SessionOperationError]"
        raise ValueError(f"unknown writer special case kind {kind!r} for {key}")

    if not use_effects:
        raise ValueError(
            f"public {method.receiver} method {method.name!r} has no @effects-api "
            "action-only method and is not in WRITER_SPECIAL_CASES or WRITER_EXCLUSIONS "
            "in scripts/generate-driver-operations.py; classify it explicitly"
        )

    result = split_result_type(method.return_type)
    if result is None:
        raise ValueError(
            f"Unsupported public {method.receiver} method {method.name!r} "
            f"(return type {method.return_type!r}): map it in WRITER_SPECIAL_CASES or "
            "add it to WRITER_EXCLUSIONS in scripts/generate-driver-operations.py"
        )
    ok_type, error_type = result
    if error_type != "SessionError":
        raise ValueError(
            f"Unsupported {method.receiver} method {method.name!r} error type {error_type!r}"
        )
    if ok_type == "SessionEffects":
        return "actions", "Result[Unit, SessionOperationError]"
    tuple_parts = split_tuple_type(ok_type)
    if tuple_parts is not None and len(tuple_parts) == 2 and tuple_parts[1] == "SessionEffects":
        value_type = tuple_parts[0]
        if value_type == "ObjectWriter" and method.receiver == "ObjectGroupWriter":
            return "wrap_object_writer", "Result[SessionObjectWriter, SessionOperationError]"
        raise ValueError(
            f"Unsupported {method.receiver} method {method.name!r} tuple result {ok_type!r}; "
            "map it in WRITER_SPECIAL_CASES or add it to WRITER_EXCLUSIONS"
        )
    if tuple_parts is not None:
        raise ValueError(
            f"Unsupported {method.receiver} method {method.name!r} tuple result {ok_type!r}"
        )
    raise ValueError(
        f"Unsupported {method.receiver} method {method.name!r} return type {method.return_type!r}; "
        "map it in WRITER_SPECIAL_CASES or add it to WRITER_EXCLUSIONS"
    )


def format_call(
    target: str, method: str, args: list[str], indent: int
) -> list[str]:
    prefix = " " * indent
    if not args:
        return [f"{prefix}{target}.{method}()"]
    one_line = f"{prefix}{target}.{method}({', '.join(args)})"
    if len(one_line) <= LINE_WIDTH:
        return [one_line]
    lines = [f"{prefix}{target}.{method}("]
    collapsed = f"{prefix}  {', '.join(args)},"
    has_label = any(arg.endswith("~") or arg.endswith("?") for arg in args)
    if not has_label and len(collapsed) <= LINE_WIDTH:
        lines.append(collapsed)
        lines.append(f"{prefix})")
        return lines
    for arg in args:
        lines.append(f"{prefix}  {arg},")
    lines.append(f"{prefix})")
    return lines


def build_params(
    method: MbtiMethod,
    source_params: tuple[SourceParam, ...],
    qualify,
) -> tuple[list[str], list[str]]:
    if len(method.param_types) != len(source_params):
        raise ValueError(
            f"parameter count mismatch for {method.receiver}::{method.name}: "
            f"mbti has {len(method.param_types)}, source has {len(source_params)}"
        )
    declaration_lines: list[str] = []
    call_args: list[str] = []
    for index, (param_type, mbti_marker, source) in enumerate(
        zip(method.param_types, method.param_markers, source_params)
    ):
        if index == 0:
            if source.name != "self":
                raise ValueError(
                    f"expected self as first parameter of {method.receiver}::{method.name}, got {source.name!r}"
                )
            if mbti_marker is not None:
                raise ValueError(
                    f"unexpected marker on self parameter of {method.receiver}::{method.name}"
                )
            continue
        if source.marker is not None and source.marker not in "~?":
            raise ValueError(
                f"unsupported parameter marker {source.marker!r} in {method.receiver}::{method.name}"
            )
        if source.default is not None and mbti_marker != "?":
            raise ValueError(
                f"parameter {source.name!r} of {method.receiver}::{method.name} has a default "
                f"but mbti marker is {mbti_marker!r}"
            )
        if source.default is None and source.marker is not None and mbti_marker != "~":
            raise ValueError(
                f"parameter {source.name!r} of {method.receiver}::{method.name} is labeled "
                f"without a default but mbti marker is {mbti_marker!r}"
            )
        qualified_type = qualify(param_type)
        if source.marker is not None:
            declaration = f"  {source.name}{source.marker} : {qualified_type}"
            if source.default is not None:
                declaration += f" = {source.default}"
            declaration += ","
            call_args.append(f"{source.name}~")
        else:
            declaration = f"  {source.name} : {qualified_type},"
            call_args.append(source.name)
        declaration_lines.append(declaration)
    return declaration_lines, call_args


def emit_run_wrapper(
    lines: list[str],
    wrapper: str,
    target: str,
    method: str,
    args: list[str],
) -> None:
    call = f"{target}.{method}({', '.join(args)})" if args else f"{target}.{method}()"
    one_line = f"  {wrapper}(fn() {{ {call} }})"
    if len(one_line) <= LINE_WIDTH:
        lines.append(one_line)
        return
    lines.append(f"  {wrapper}(fn() {{")
    lines.extend(format_call(target, method, args, 4))
    lines.append("  })")


def generate_session_method(
    method: MbtiMethod,
    source_params: tuple[SourceParam, ...],
    qualify,
    use_effects: bool,
) -> str:
    kind, return_type = classify_session_method(method, qualify, use_effects)
    param_lines, args = build_params(method, source_params, qualify)
    name = method.name
    call_name = name + "_effects" if use_effects else name

    if kind in ("actions", "with_actions", "wrap_group_writer", "close", "forget_unit"):
        doc = (
            f"/// Run `Session::{name}` through the driver, routing emitted actions "
            "and draining notices."
        )
    elif kind == "query":
        doc = "/// Run the session operation through the driver without routing emitted actions."
    elif kind == "driver_closed":
        doc = "/// Whether the owning driver or its session has reached a terminal closed state."
    else:
        doc = f"/// Forward `Session::{name}` to the underlying session state."

    one_line_signature = (
        f"pub fn SessionOperations::{name}(self : SessionOperations) -> {return_type} {{"
    )
    if not param_lines and len(one_line_signature) <= 80:
        lines = ["///|", doc, one_line_signature]
    else:
        lines = ["///|", doc, f"pub fn SessionOperations::{name}(", "  self : SessionOperations,"]
        lines.extend(param_lines)
        lines.append(f") -> {return_type} {{")

    if kind == "direct":
        lines.extend(format_call("self.session", name, args, 2))
    elif kind == "driver_closed":
        lines.append("  (self.is_driver_closed)()")
    elif kind == "actions":
        if not use_effects:
            raise AssertionError(f"missing effects variant for Session::{name}")
        lines.append("  let session = self.session")
        emit_run_wrapper(lines, "self.run_effects", "session", call_name, args)
    elif kind == "with_actions":
        if not use_effects:
            raise AssertionError(f"missing effects variant for Session::{name}")
        lines.append("  let session = self.session")
        emit_run_wrapper(lines, "self.run_with_effects", "session", call_name, args)
    elif kind == "query":
        lines.append("  let session = self.session")
        emit_run_wrapper(lines, "self.run_query", "session", name, args)
    elif kind == "close":
        lines.append("  let session = self.session")
        lines.append("  match (self.prepare)() {")
        lines.append("    Some(error) => Err(error)")
        lines.append("    None =>")
        if not use_effects:
            raise AssertionError(f"missing effects variant for Session::{name}")
        call_lines = format_call("session", call_name, args, 6)
        if len(call_lines) == 1:
            lines.append(f"      match (self.commit)({call_lines[0].strip()}) {{")
        else:
            lines.append("      match")
            lines.append("        (self.commit)(")
            lines.extend(
                "  " + line for line in format_call("session", call_name, args, 4)
            )
            lines.append("        ) {")
        lines.append("        None => Ok(())")
        lines.append("        Some(error) => Err(error)")
        lines.append("      }")
        lines.append("  }")
    elif kind == "forget_unit":
        if not use_effects:
            raise AssertionError(f"missing effects variant for Session::{name}")
        lines.append("  let session = self.session")
        emit_run_wrapper(lines, "self.run_effects", "session", call_name, args)
    elif kind == "wrap_group_writer":
        if not use_effects:
            raise AssertionError(f"missing effects variant for Session::{name}")
        lines.append("  let session = self.session")
        lines.append("  match")
        lines.append("    self.run_with_effects(fn() {")
        lines.extend(format_call("session", call_name, args, 6))
        lines.append("    }) {")
        lines.append("    Ok(writer) => Ok({ writer, operations: self, })")
        lines.append("    Err(error) => Err(error)")
        lines.append("  }")
    else:
        raise AssertionError(f"unhandled kind {kind}")
    lines.append("}")
    return "\n".join(lines)


def generate_writer_method(
    method: MbtiMethod,
    source_params: tuple[SourceParam, ...],
    qualify,
    use_effects: bool,
) -> str:
    kind, return_type = classify_writer_method(method, qualify, use_effects)
    param_lines, args = build_params(method, source_params, qualify)
    wrapper, _ = RECEIVER_WRAPPERS[method.receiver]
    name = method.name
    call_name = name + "_effects" if use_effects else name

    if kind == "direct":
        doc = WRITER_DIRECT_DOCS.get(
            (method.receiver, method.name),
            f"/// Forward `{method.receiver}::{method.name}` to the underlying writer.",
        )
    else:
        doc = (
            f"/// Run `{wrapper}::{name}` through the owning driver and route emitted actions."
        )

    lines = ["///|", doc, f"pub fn {wrapper}::{name}(", f"  self : {wrapper},"]
    lines.extend(param_lines)
    lines.append(f") -> {return_type} {{")

    if kind == "direct":
        lines.extend(format_call("self.writer", name, args, 2))
    elif kind == "actions":
        if not use_effects:
            raise AssertionError(f"missing effects variant for {method.receiver}::{name}")
        lines.append("  let writer = self.writer")
        emit_run_wrapper(
            lines, "self.operations.run_effects", "writer", call_name, args
        )
    elif kind == "wrap_object_writer":
        if not use_effects:
            raise AssertionError(f"missing effects variant for {method.receiver}::{name}")
        lines.append("  let writer = self.writer")
        lines.append("  let operations = self.operations")
        lines.append("  match")
        lines.append("    operations.run_with_effects(fn() {")
        lines.extend(format_call("writer", call_name, args, 6))
        lines.append("    }) {")
        lines.append("    Ok(object_writer) => Ok({ writer: object_writer, operations, })")
        lines.append("    Err(error) => Err(error)")
        lines.append("  }")
    else:
        raise AssertionError(f"unhandled writer kind {kind}")
    lines.append("}")
    return "\n".join(lines)


def generate() -> str:
    mbti_text = SESSION_MBTI.read_text(encoding="utf-8")
    all_methods = parse_mbti_methods(mbti_text)
    source_declarations = parse_source_params()
    qualify = make_type_qualifier(parse_session_type_names(mbti_text))

    mbti_keys = {(method.receiver, method.name) for method in all_methods}
    source_keys = set(source_declarations)
    if mbti_keys != source_keys:
        missing_in_source = sorted(mbti_keys - source_keys)
        missing_in_mbti = sorted(source_keys - mbti_keys)
        raise ValueError(
            "public Session/writer declarations differ between source and mbti; "
            f"missing in source: {missing_in_source}, missing in mbti: {missing_in_mbti}"
        )

    operations: list[tuple[MbtiMethod, bool, tuple[str, str]]] = []
    for method in all_methods:
        if method.name.endswith("_effects"):
            operation_name = method.name[: -len("_effects")]
            synthetic = MbtiMethod(
                receiver=method.receiver,
                name=operation_name,
                param_types=method.param_types,
                param_markers=method.param_markers,
                return_type=method.return_type,
            )
            operations.append((synthetic, True, (method.receiver, method.name)))
        else:
            operations.append((method, False, (method.receiver, method.name)))
    methods = [operation for operation, _, _ in operations]
    source_key_by_operation = {
        (operation.receiver, operation.name): source_key
        for operation, _, source_key in operations
    }
    effects_api_methods = parse_effects_api_methods()
    for operation, use_effects, source_key in operations:
        if (
            use_effects
            and (operation.receiver, operation.name) not in effects_api_methods
            and (operation.receiver, operation.name) not in HAND_WRITTEN_EFFECTS
        ):
            raise ValueError(
                f"public {operation.receiver}::{source_key[1]} has no matching private "
                f"{operation.receiver}::{operation.name} marked with /// @effects-api"
            )
        if not use_effects and (operation.receiver, operation.name) in effects_api_methods:
            raise ValueError(
                f"{operation.receiver}::{operation.name} is marked @effects-api but also "
                "declared public; remove one of the declarations"
            )

    session_names = {method.name for method in methods if method.receiver == "Session"}
    unknown_exclusions = sorted(set(SESSION_EXCLUSIONS) - session_names)
    if unknown_exclusions:
        raise ValueError(
            f"SESSION_EXCLUSIONS contains unknown methods: {unknown_exclusions}"
        )
    unknown_specials = sorted(set(SESSION_SPECIAL_CASES) - session_names)
    if unknown_specials:
        raise ValueError(
            f"SESSION_SPECIAL_CASES contains unknown methods: {unknown_specials}"
        )
    writer_keys = {
        (method.receiver, method.name)
        for method in methods
        if method.receiver != "Session"
    }
    unknown_writer_exclusions = sorted(set(WRITER_EXCLUSIONS) - writer_keys)
    if unknown_writer_exclusions:
        raise ValueError(
            f"WRITER_EXCLUSIONS contains unknown methods: {unknown_writer_exclusions}"
        )
    unknown_writer_specials = sorted(set(WRITER_SPECIAL_CASES) - writer_keys)
    if unknown_writer_specials:
        raise ValueError(
            f"WRITER_SPECIAL_CASES contains unknown methods: {unknown_writer_specials}"
        )

    blocks: list[str] = []
    blocks.append(
        "// Generated by scripts/generate-driver-operations.py. DO NOT EDIT.\n"
        "// Regenerate with: python3 scripts/generate-driver-operations.py"
    )

    session_methods = sorted(
        (method for method in methods if method.receiver == "Session"),
        key=lambda method: method.name,
    )
    for method in session_methods:
        if method.name in SESSION_EXCLUSIONS:
            continue
        key = (method.receiver, method.name)
        source_key = source_key_by_operation[key]
        source_params = source_declarations[source_key]
        blocks.append(
            generate_session_method(
                method,
                source_params,
                qualify,
                source_key[1].endswith("_effects"),
            )
        )

    writer_methods = sorted(
        (method for method in methods if method.receiver != "Session"),
        key=lambda method: (method.receiver, method.name),
    )
    for method in writer_methods:
        key = (method.receiver, method.name)
        if key in WRITER_EXCLUSIONS:
            continue
        source_key = source_key_by_operation[key]
        source_params = source_declarations[source_key]
        blocks.append(
            generate_writer_method(
                method,
                source_params,
                qualify,
                source_key[1].endswith("_effects"),
            )
        )

    return "\n\n".join(blocks) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="check that the checked-in generated file is up to date",
    )
    args = parser.parse_args(argv)

    try:
        generated = generate()
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    relative_output = OUTPUT.relative_to(ROOT)
    if args.check:
        if not OUTPUT.exists():
            print(
                f"error: {relative_output} is missing; run "
                "python3 scripts/generate-driver-operations.py",
                file=sys.stderr,
            )
            return 1
        current = OUTPUT.read_text(encoding="utf-8")
        if current != generated:
            print(
                f"error: {relative_output} is out of date; run "
                "python3 scripts/generate-driver-operations.py",
                file=sys.stderr,
            )
            return 1
        return 0

    OUTPUT.write_text(generated, encoding="utf-8", newline="\n")
    print(f"wrote {relative_output}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
