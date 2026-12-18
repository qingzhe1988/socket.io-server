#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required to verify project boundaries" >&2
  exit 2
fi

python3 - "$ROOT" <<'PY'
from __future__ import annotations

import os
import re
import sys

root = os.path.realpath(sys.argv[1])
errors: list[str] = []

EXCLUDED_SIBLING_MARKERS = ("queeny-", "scoket.io-client", "socket.io-client")
CORE_PROJECT = "src/SocketIoServer/SocketIoServer.csproj"
ALLOWED_PROJECTS = {
    CORE_PROJECT,
    "src/SocketIoServer.AspNetCore/SocketIoServer.AspNetCore.csproj",
    "src/SocketIoServer.Redis/SocketIoServer.Redis.csproj",
}
ALLOWED_TEST_REFERENCES = ALLOWED_PROJECTS
COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
TAG_RE = re.compile(r"<(PackageReference|ProjectReference|FrameworkReference)\b([^>]*)>", re.S | re.I)
ATTR_RE = re.compile(r"""\b(Include|Version)\s*=\s*(?:"([^"]*)"|'([^']*)')""", re.I)
CS_MODIFIERS = {
    "public", "private", "protected", "internal", "static", "readonly", "volatile",
    "new", "unsafe", "extern", "const", "required", "file", "sealed", "abstract",
    "partial", "virtual", "override", "async", "fixed",
}
CS_NON_FIELD_KEYWORDS = {
    "class", "struct", "interface", "record", "enum", "delegate", "event",
    "operator", "implicit", "explicit", "this",
}


def is_cs_identifier(text: str) -> bool:
    return bool(text) and (text[0].isalpha() or text[0] in "_@")


def skip_cs_char_literal(text: str, index: int) -> tuple[int, int]:
    newlines = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if ch == "\\":
            if index + 1 < length and text[index + 1] == "\n":
                newlines += 1
            index += 2
            continue
        if ch == "'":
            return index + 1, newlines
        if ch == "\n":
            return index, newlines + 1
        index += 1
    return index, newlines


def skip_cs_quoted_string(text: str, index: int, verbatim: bool, interpolated: bool) -> tuple[int, int]:
    newlines = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if interpolated and ch == "{":
            if index + 1 < length and text[index + 1] == "{":
                index += 2
                continue
            index += 1
            depth = 1
            while index < length and depth > 0:
                inner = text[index]
                if inner == "\n":
                    newlines += 1
                    index += 1
                    continue
                if inner == '"':
                    index, nested = skip_cs_quoted_string(text, index + 1, False, False)
                    newlines += nested
                    continue
                if inner == "'":
                    index, nested = skip_cs_char_literal(text, index + 1)
                    newlines += nested
                    continue
                if inner == "$" and index + 1 < length and text[index + 1] == '"':
                    index, nested = skip_cs_quoted_string(text, index + 2, False, True)
                    newlines += nested
                    continue
                if inner == "@" and index + 1 < length and text[index + 1] == '"':
                    index, nested = skip_cs_quoted_string(text, index + 2, True, False)
                    newlines += nested
                    continue
                if inner == "{":
                    depth += 1
                elif inner == "}":
                    depth -= 1
                index += 1
            continue
        if interpolated and ch == "}" and index + 1 < length and text[index + 1] == "}":
            index += 2
            continue
        if not verbatim and ch == "\\":
            if index + 1 < length and text[index + 1] == "\n":
                newlines += 1
            index += 2
            continue
        if verbatim and ch == '"' and index + 1 < length and text[index + 1] == '"':
            index += 2
            continue
        if ch == '"':
            return index + 1, newlines
        if ch == "\n":
            newlines += 1
        index += 1
    return index, newlines


def tokenize_csharp(text: str) -> list[tuple[str, int]]:
    tokens: list[tuple[str, int]] = []
    index = 0
    length = len(text)
    line = 1
    line_start = True
    while index < length:
        ch = text[index]
        if ch == "\n":
            line += 1
            index += 1
            line_start = True
            continue
        if ch.isspace():
            index += 1
            continue
        if line_start and ch == "#":
            while index < length and text[index] != "\n":
                index += 1
            continue
        line_start = False
        if ch == "/" and index + 1 < length and text[index + 1] == "/":
            while index < length and text[index] != "\n":
                index += 1
            continue
        if ch == "/" and index + 1 < length and text[index + 1] == "*":
            index += 2
            while index < length:
                if text[index] == "\n":
                    line += 1
                if text[index] == "*" and index + 1 < length and text[index + 1] == "/":
                    index += 2
                    break
                index += 1
            continue
        if ch == '"':
            index, newlines = skip_cs_quoted_string(text, index + 1, False, False)
            line += newlines
            continue
        if ch == "'":
            index, newlines = skip_cs_char_literal(text, index + 1)
            line += newlines
            continue
        if ch == "@" and index + 1 < length and text[index + 1] == '"':
            index, newlines = skip_cs_quoted_string(text, index + 2, True, False)
            line += newlines
            continue
        if ch == "$" and index + 1 < length and text[index + 1] == '"':
            index, newlines = skip_cs_quoted_string(text, index + 2, False, True)
            line += newlines
            continue
        if ch == "$" and index + 2 < length and text[index + 1] == "@" and text[index + 2] == '"':
            index, newlines = skip_cs_quoted_string(text, index + 3, True, True)
            line += newlines
            continue
        if ch == "@" and index + 2 < length and text[index + 1] == "$" and text[index + 2] == '"':
            index, newlines = skip_cs_quoted_string(text, index + 3, True, True)
            line += newlines
            continue
        if ch.isalpha() or ch in "_@":
            start = index
            if ch == "@":
                index += 1
            while index < length and (text[index].isalnum() or text[index] == "_"):
                index += 1
            tokens.append((text[start:index], line))
            continue
        if ch.isdigit():
            while index < length and (text[index].isalnum() or text[index] in "_."):
                index += 1
            continue
        if ch == "=" and index + 1 < length and text[index + 1] == ">":
            tokens.append(("=>", line))
            index += 2
            continue
        tokens.append((ch, line))
        index += 1
    return tokens


def find_static_mutable_fields(text: str) -> list[tuple[int, str]]:
    tokens = tokenize_csharp(text)
    results: list[tuple[int, str]] = []
    for index, (token, line) in enumerate(tokens):
        if token != "static":
            continue
        start = index
        while start > 0 and tokens[start - 1][0] in CS_MODIFIERS:
            start -= 1
        if start > 0 and tokens[start - 1][0] not in ("{", "}", ";", "]"):
            continue
        skip = any(tokens[m][0] in ("readonly", "const") for m in range(start, index))
        next_index = index + 1
        while next_index < len(tokens) and tokens[next_index][0] in CS_MODIFIERS:
            if tokens[next_index][0] in ("readonly", "const"):
                skip = True
            next_index += 1
        if skip or next_index >= len(tokens) or tokens[next_index][0] in CS_NON_FIELD_KEYWORDS:
            continue
        is_field = False
        identifier_count = 0
        angle = paren = bracket = 0
        name = ""
        for token_index in range(next_index, len(tokens)):
            current = tokens[token_index][0]
            if angle == 0 and paren == 0 and bracket == 0:
                if current in CS_NON_FIELD_KEYWORDS:
                    break
                if current == "(":
                    if identifier_count == 0:
                        paren += 1
                        continue
                    break
                if current in ("{", "=>", "}"):
                    break
                if current in ("=", ";", ","):
                    is_field = identifier_count >= 2
                    break
            if current == "(":
                paren += 1
            elif current == ")" and paren > 0:
                paren -= 1
            elif current == "[":
                bracket += 1
            elif current == "]" and bracket > 0:
                bracket -= 1
            elif current == "<" and paren == 0 and bracket == 0:
                angle += 1
            elif current == ">" and angle > 0 and paren == 0 and bracket == 0:
                angle -= 1
            if is_cs_identifier(current) and angle == 0 and bracket == 0:
                identifier_count += 1
                if paren == 0:
                    name = current
        if is_field:
            results.append((line, name))
    return results


def relative(path: str) -> str:
    try:
        return os.path.relpath(path, root).replace(os.sep, "/")
    except ValueError:
        return path


def blank_comments(text: str) -> str:
    def repl(match: re.Match[str]) -> str:
        return "".join("\n" if ch == "\n" else " " for ch in match.group(0))

    return COMMENT_RE.sub(repl, text)


def project_role(path: str) -> str:
    relpath = relative(path)
    if relpath.startswith("src/SocketIoServer/"):
        return "core"
    if relpath.startswith("src/SocketIoServer.AspNetCore/"):
        return "aspnetcore"
    if relpath.startswith("src/SocketIoServer.Redis/"):
        return "redis"
    if relpath.startswith("tests/"):
        return "tests"
    return "other"


def parse_attrs(text: str) -> dict[str, str]:
    attrs: dict[str, str] = {}
    for match in ATTR_RE.finditer(text):
        value = match.group(2) if match.group(2) is not None else match.group(3)
        attrs[match.group(1).lower()] = value
    return attrs


def report(path: str, line: int, message: str) -> None:
    errors.append(f"{relative(path)}:{line}: {message}")


projects: list[str] = []
for dirpath, dirnames, filenames in os.walk(root):
    dirnames[:] = sorted(d for d in dirnames if d not in {".git", ".vs", "artifacts", "bin", "obj", "node_modules"})
    for filename in sorted(filenames):
        if filename.endswith(".csproj"):
            projects.append(os.path.join(dirpath, filename))

for csproj in projects:
    relpath = relative(csproj)
    role = project_role(csproj)
    with open(csproj, encoding="utf-8") as handle:
        raw = handle.read()
    text = blank_comments(raw)

    for match in TAG_RE.finditer(text):
        tag = match.group(1).lower()
        line = text.count("\n", 0, match.start()) + 1
        attrs = parse_attrs(match.group(2))
        include = attrs.get("include", "").strip()

        if tag == "packagereference":
            if not include:
                report(csproj, line, "PackageReference is missing Include attribute")
                continue
            if role == "core":
                report(csproj, line, f"core project must have zero PackageReference (forbidden package '{include}')")
            elif role == "aspnetcore":
                report(csproj, line, f"AspNetCore project must use FrameworkReference only (forbidden PackageReference '{include}')")
            elif role == "redis":
                if include.lower() != "stackexchange.redis":
                    report(csproj, line, f"Redis project may only reference StackExchange.Redis (forbidden package '{include}')")
                else:
                    version = attrs.get("version", "").strip()
                    if version != "3.1.13":
                        report(csproj, line, f"Redis StackExchange.Redis version must be 3.1.13 (found '{version}')")
            else:
                lower_include = include.replace("\\", "/").lower()
                if any(marker in lower_include for marker in EXCLUDED_SIBLING_MARKERS):
                    report(csproj, line, f"forbidden external sibling PackageReference '{include}'")
            continue

        if tag == "frameworkreference":
            if not include:
                report(csproj, line, "FrameworkReference is missing Include attribute")
                continue
            if role == "core":
                report(csproj, line, f"core project must not have FrameworkReference (BCL-only, no ASP.NET) '{include}'")
            elif role == "aspnetcore":
                if include != "Microsoft.AspNetCore.App":
                    report(csproj, line, f"AspNetCore project may only use FrameworkReference Microsoft.AspNetCore.App (found '{include}')")
            elif role == "redis":
                report(csproj, line, f"Redis project must not have FrameworkReference (found '{include}')")
            continue

        # ProjectReference
        if not include:
            report(csproj, line, "ProjectReference is missing Include attribute")
            continue

        lower_include = include.replace("\\", "/").lower()
        target_unresolved = include if os.path.isabs(include) else os.path.join(os.path.dirname(csproj), include)
        target = os.path.realpath(os.path.normpath(target_unresolved))
        target_rel = relative(target)
        inside_root = target == root or target.startswith(root + os.sep)
        is_external_sibling = (
            not inside_root
            or any(marker in lower_include for marker in EXCLUDED_SIBLING_MARKERS)
            or not os.path.isfile(target)
        )

        if is_external_sibling:
            report(
                csproj,
                line,
                f"forbidden external sibling/missing ProjectReference '{include}' (resolved to '{target_rel}')",
            )
        elif role == "core":
            report(csproj, line, f"core project must not have ProjectReference (AspNetCore/Redis/external references forbidden): '{include}'")
        elif role == "aspnetcore":
            if target_rel != CORE_PROJECT:
                report(csproj, line, f"AspNetCore project may only reference core project (found '{include}')")
        elif role == "redis":
            if target_rel != CORE_PROJECT:
                report(csproj, line, f"Redis project may only reference core project; AspNetCore/other references are forbidden (found '{include}')")
        elif role == "tests":
            if target_rel not in ALLOWED_TEST_REFERENCES:
                report(csproj, line, f"test project may only reference core/AspNetCore/Redis projects (found '{include}')")

CORE_SOURCE_ROOT = os.path.join(root, "src", "SocketIoServer")
LEGACY_METRICS = os.path.realpath(os.path.join(CORE_SOURCE_ROOT, "Metrics", "RegistryMetrics.cs"))
SOURCE_RULES = (
    (
        re.compile(r"\bRegistryMetrics\b"),
        "static metrics coupling via RegistryMetrics is forbidden in core protocol/engine sources; use injected ISocketIoDiagnostics",
    ),
    (
        re.compile(r"\bTODO\b"),
        "obsolete TODO marker is forbidden in core sources",
    ),
    (
        re.compile(r"\bFIXME\b"),
        "obsolete FIXME marker is forbidden in core sources",
    ),
)
source_files_checked = 0

for dirpath, dirnames, filenames in os.walk(CORE_SOURCE_ROOT):
    dirnames[:] = sorted(d for d in dirnames if d not in {"bin", "obj"})
    for filename in sorted(filenames):
        if not filename.endswith(".cs"):
            continue
        path = os.path.join(dirpath, filename)
        if os.path.realpath(path) == LEGACY_METRICS:
            continue
        source_files_checked += 1
        with open(path, encoding="utf-8") as handle:
            raw_source = handle.read()
        for line_no, line in enumerate(raw_source.splitlines(), 1):
            for pattern, message in SOURCE_RULES:
                if pattern.search(line):
                    report(path, line_no, message)
        for line_no, field_name in find_static_mutable_fields(raw_source):
            report(
                path,
                line_no,
                f"static mutable field '{field_name}' is forbidden in core sources; "
                "use instance/adapter-owned state or an injected source",
            )

if errors:
    print(f"Project boundary verification FAILED ({len(errors)} violation(s)):", file=sys.stderr)
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    sys.exit(1)

print(
    f"Project boundary verification passed: checked {len(projects)} project(s) and "
    f"{source_files_checked} core source file(s); core has zero PackageReference, no forbidden "
    "project/framework/source references, and no static mutable fields."
)
PY
