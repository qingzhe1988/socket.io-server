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
            for line_no, line in enumerate(handle, 1):
                for pattern, message in SOURCE_RULES:
                    if pattern.search(line):
                        report(path, line_no, message)

if errors:
    print(f"Project boundary verification FAILED ({len(errors)} violation(s)):", file=sys.stderr)
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    sys.exit(1)

print(
    f"Project boundary verification passed: checked {len(projects)} project(s) and "
    f"{source_files_checked} core source file(s); core has zero PackageReference and no "
    "forbidden project/framework/source references."
)
PY
