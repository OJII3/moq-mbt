#!/usr/bin/env python3
"""Generate src/session/session_effects_generated.mbt from the session action API.

The effects-returning methods are the public API. Each one wraps a
package-private action-only method marked with a `/// @effects-api` line above
its declaration, captures the notices emitted during that call, and returns
them together with the actions. Run `python3 scripts/generate-session-effects.py`
after changing a marked Session or writer method.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SESSION_SRC_DIR = ROOT / "src/session"
OUTPUT = ROOT / "src/session/session_effects_generated.mbt"
GENERATED_NAME = OUTPUT.name

EXCLUDED = {
    "new",
    "take_notices",
    "take_notices_while",
    "pending_notice_count",
    "desired_subscriptions",
    "state",
    "is_closed",
    "max_datagram_length",
    "track_for_request",
    "track_alias_for_request",
    "subscription_track",
    "fill_fetch_bounds",
    "subscribe_tracks_allows_track",
    "allocate_track_alias",
    "allocate_group_id",
    "expire_auth_token_alias",
    "register_published_track",
    "set_stream_delivery_capability",
    "next_deadline_ms",
    "auth_tokens",
    "datagram_track",
    "fill_fetch_timeout_ms",
    "goaway_deadline_ms",
    "goaway_received",
    "next_group_id",
    "peer_max_request_updates",
    "local_max_request_updates",
    "local_max_filter_ranges",
    "peer_max_filter_ranges",
    "request_migration",
    "subscription_parameters",
    "subscription_properties",
    "track_request_pending",
    "token",
    "group_id",
}

METHOD_PATTERN = re.compile(
    r"^fn (Session|ObjectGroupWriter|ObjectWriter)::([A-Za-z0-9_]+)\(",
    re.MULTILINE,
)
PUB_METHOD_PATTERN = re.compile(
    r"^pub fn (Session|ObjectGroupWriter|ObjectWriter)::([A-Za-z0-9_]+)\(",
    re.MULTILINE,
)
EFFECTS_API_MARKER = "/// @effects-api"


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


def call_arguments(params_text: str) -> list[str]:
    args: list[str] = []
    for param in split_top_level(params_text):
        declaration = param
        equals = find_top_level(param, "=")
        if equals != -1:
            declaration = param[:equals].strip()
        colon = find_top_level(declaration, ":")
        left = declaration[:colon].strip() if colon != -1 else declaration.strip()
        marker = left[-1] if left and left[-1] in "?~" else None
        name = left[:-1].strip() if marker is not None else left
        if name == "self":
            continue
        args.append(f"{name}{marker}" if marker is not None else name)
    return args


def replace_actions_type(return_type: str) -> str:
    return return_type.replace("Array[SessionAction]", "SessionEffects")


def result_parts(return_type: str) -> tuple[str, str] | None:
    if not (return_type.startswith("Result[") and return_type.endswith("]")):
        return None
    inner = return_type[len("Result[") : -1]
    parts = split_top_level(inner)
    if len(parts) != 2:
        return None
    return parts[0].strip(), parts[1].strip()


def method_kind(return_type: str) -> str | None:
    if return_type == "Array[SessionAction]":
        return "array"
    if return_type == "Unit":
        return "unit"
    parts = result_parts(return_type)
    if parts is None or parts[1] != "SessionError":
        return None
    ok_type = parts[0]
    if ok_type == "Array[SessionAction]":
        return "actions"
    if ok_type == "Unit":
        return "result_unit"
    if ok_type.startswith("(") and ok_type.endswith(")"):
        tuple_parts = split_top_level(ok_type[1:-1])
        if len(tuple_parts) >= 2 and tuple_parts[-1].strip() == "Array[SessionAction]":
            return "tuple"
    return None


def should_generate(receiver: str, name: str, return_type: str) -> bool:
    if name in EXCLUDED or name.endswith("_effects"):
        return False
    if receiver != "Session":
        return "SessionAction" in return_type
    if return_type == "Unit":
        return name == "forget_desired_subscriptions"
    if "SessionAction" in return_type:
        return True
    return return_type == "Result[Unit, SessionError]"


def append_match_open(lines: list[str], name: str, args: list[str], call: str) -> None:
    one_line = f"  match {call} {{"
    if len(one_line) <= 80:
        lines.append(one_line)
        return
    lines.append("  match")
    lines.append(f"    self.{name}(")
    for arg in args:
        lines.append(f"      {arg},")
    lines.append("    ) {")


def generate_block(
    receiver: str,
    name: str,
    declaration: str,
    params_text: str,
    return_type: str,
    kind: str,
) -> str:
    args = call_arguments(params_text)
    call = f"self.{name}({', '.join(args)})" if args else f"self.{name}()"
    is_session = receiver == "Session"
    if is_session:
        notice_start_expr = "self.notices.length()"
        rollback_expr = "self.rollback_notices(notice_start)"
        effects_expr = "self.effects_since(notice_start, {})"
    else:
        notice_start_expr = "self.session.notices.length()"
        rollback_expr = "self.session.rollback_notices(notice_start)"
        effects_expr = "self.session.effects_since(notice_start, {})"
    new_return_type = replace_actions_type(return_type)
    if kind in ("unit", "result_unit"):
        new_return_type = "Result[SessionEffects, SessionError]"

    header = declaration.replace(
        f"fn {receiver}::{name}(", f"pub fn {receiver}::{name}_effects(", 1
    )
    if "\n" not in header and len(header) + len(f" -> {new_return_type} {{") > 80:
        open_index = header.index("(")
        close_index = header.rindex(")")
        params = split_top_level(header[open_index + 1 : close_index])
        header = (
            header[: open_index + 1]
            + "\n"
            + "\n".join(f"  {param}," for param in params)
            + "\n)"
        )
    doc = (
        f"/// Effects-returning form of `{receiver}::{name}`. Notices emitted by "
        "the call are returned in the same `SessionEffects` value as the actions."
    )
    lines = ["///|", doc, header + f" -> {new_return_type} {{"]
    lines.append(f"  let notice_start = {notice_start_expr}")
    if kind == "array":
        lines.append(f"  let actions = {call}")
        lines.append(f"  {effects_expr.format('actions')}")
    elif kind == "actions":
        append_match_open(lines, name, args, call)
        lines.append(f"    Ok(actions) => Ok({effects_expr.format('actions')})")
        lines.append("    Err(error) => {")
        lines.append(f"      {rollback_expr}")
        lines.append("      Err(error)")
        lines.append("    }")
        lines.append("  }")
    elif kind == "tuple":
        append_match_open(lines, name, args, call)
        lines.append("    Ok((value, actions)) =>")
        lines.append(f"      Ok((value, {effects_expr.format('actions')}))")
        lines.append("    Err(error) => {")
        lines.append(f"      {rollback_expr}")
        lines.append("      Err(error)")
        lines.append("    }")
        lines.append("  }")
    elif kind == "result_unit":
        append_match_open(lines, name, args, call)
        lines.append(f"    Ok(_) => Ok({effects_expr.format('[]')})")
        lines.append("    Err(error) => {")
        lines.append(f"      {rollback_expr}")
        lines.append("      Err(error)")
        lines.append("    }")
        lines.append("  }")
    elif kind == "unit":
        lines.append(f"  {call}")
        lines.append(f"  Ok({effects_expr.format('[]')})")
    else:
        raise ValueError(f"unknown kind {kind}")
    lines.append("}")
    return "\n".join(lines)


def generate() -> str:
    blocks: list[str] = []
    seen: set[tuple[str, str]] = set()
    public_methods: set[tuple[str, str]] = set()
    marked_methods: set[tuple[str, str]] = set()
    for path in sorted(SESSION_SRC_DIR.glob("*.mbt")):
        if path.name.endswith("_test.mbt") or path.name.endswith("_wbtest.mbt"):
            continue
        if path.name == GENERATED_NAME:
            continue
        text = path.read_text(encoding="utf-8")
        for match in PUB_METHOD_PATTERN.finditer(text):
            receiver, name = match.group(1), match.group(2)
            if not name.endswith("_effects"):
                public_methods.add((receiver, name))
        for match in METHOD_PATTERN.finditer(text):
            line_start = text.rfind("\n", 0, match.start()) + 1
            previous_end = line_start - 1
            previous_start = text.rfind("\n", 0, previous_end) + 1
            if text[previous_start:previous_end].strip() != EFFECTS_API_MARKER:
                continue
            receiver, name = match.group(1), match.group(2)
            if (receiver, name) in seen:
                raise ValueError(f"duplicate declaration {receiver}::{name}")
            seen.add((receiver, name))
            marked_methods.add((receiver, name))
            open_index = match.end() - 1
            close_index = find_matching_paren(text, open_index)
            params_text = text[open_index + 1 : close_index]
            rest = text[close_index + 1 :]
            body_brace = rest.find("{")
            return_match = re.match(r"\s*->\s*(.*?)\s*$", rest[:body_brace], re.S)
            return_type = return_match.group(1).strip() if return_match else "Unit"
            if not should_generate(receiver, name, return_type):
                raise ValueError(
                    f"method {receiver}::{name} is marked @effects-api but not generated; "
                    "classify it explicitly"
                )
            kind = method_kind(return_type)
            if kind is None:
                raise ValueError(
                    f"unsupported return type for {receiver}::{name}: {return_type}"
                )
            declaration = text[match.start() : close_index + 1]
            blocks.append(
                generate_block(
                    receiver, name, declaration, params_text, return_type, kind
                )
            )
    for receiver, name in sorted(public_methods):
        if name in EXCLUDED:
            continue
        if (receiver, name) in marked_methods:
            raise ValueError(
                f"public method {receiver}::{name} is both public and marked @effects-api"
            )
        raise ValueError(
            f"public method {receiver}::{name} has no @effects-api marker and is not in "
            "EXCLUDED in scripts/generate-session-effects.py; mark the action-only "
            "method with /// @effects-api or add the query to EXCLUDED"
        )
    for receiver, name in sorted(marked_methods):
        if name in EXCLUDED:
            raise ValueError(
                f"method {receiver}::{name} is marked @effects-api but listed in EXCLUDED"
            )
    header = (
        "// Generated by scripts/generate-session-effects.py. DO NOT EDIT.\n"
        "// Regenerate with: python3 scripts/generate-session-effects.py"
    )
    return header + "\n\n" + "\n\n".join(blocks) + "\n"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="check that the checked-in generated file is up to date",
    )
    args = parser.parse_args(argv)
    generated = generate()
    relative_output = OUTPUT.relative_to(ROOT)
    if args.check:
        if not OUTPUT.exists():
            print(
                f"error: {relative_output} is missing; run "
                "python3 scripts/generate-session-effects.py",
                file=sys.stderr,
            )
            return 1
        if OUTPUT.read_text(encoding="utf-8") != generated:
            print(
                f"error: {relative_output} is out of date; run "
                "python3 scripts/generate-session-effects.py",
                file=sys.stderr,
            )
            return 1
        return 0
    OUTPUT.write_text(generated, encoding="utf-8", newline="\n")
    print(f"wrote {relative_output}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
