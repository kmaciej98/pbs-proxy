#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0

"""Prints the licences of all libraries in the program.

    cargo metadata --locked --format-version 1 --filter-platform x86_64-unknown-linux-gnu | scripts/licenses.py

Fails if a library has a licence that is not on the list, or brings no licence
text and cannot be used under the Apache licence. Runs while the image is built.
"""

import json
import re
import sys
from pathlib import Path

ALLOWED = {
    "0BSD", "Apache-2.0", "Apache-2.0 WITH LLVM-exception", "BSD-2-Clause", "BSD-3-Clause", "CC0-1.0",
    "ISC", "MIT", "MIT-0", "MPL-2.0", "Unicode-3.0", "Unlicense", "Zlib",
}
APACHE = Path(__file__).parent.parent / "LICENSE"
LICENCE_FILE = re.compile(r"(licen[cs]e|copying|copyright|notice|unlicense)([-_.].*)?", re.I)


def is_allowed(expression, allowed=ALLOWED):
    """Whether an SPDX expression can be met with the allowed licences."""
    words = re.findall(r"[()]|AND\b|OR\b|[\w.-]+(?: WITH [\w.-]+)?", expression.replace("/", " OR "))
    return eval(" ".join(
        word.lower() if word in ("AND", "OR") else word if word in "()" else str(word in allowed) for word in words
    ))


def shipped(metadata):
    """The packages that end up in the program: no build or test tools."""
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    root = metadata["resolve"]["root"]
    found, todo = set(), [root]
    while todo:
        for dependency in nodes[todo.pop()]["deps"]:
            normal = any(kind["kind"] is None for kind in dependency["dep_kinds"])
            if normal and dependency["pkg"] not in found:
                found.add(dependency["pkg"])
                todo.append(dependency["pkg"])
    packages = [package for package in metadata["packages"] if package["id"] in found]
    return sorted(packages, key=lambda package: (package["name"], package["version"]))


def main():
    problems, texts, lines = [], {}, []
    for package in shipped(json.load(sys.stdin)):
        name = f"{package['name']} {package['version']}"
        licence = package["license"] or "none"
        if not is_allowed(licence):
            problems.append(f"{name}: the licence is not on the list: {licence}")
        lines.append(f"{name}: {licence}\n    {package['repository'] or 'https://crates.io/crates/' + package['name']}")
        # C libraries that a package brings along have their own files deeper in it.
        folder = Path(package["manifest_path"]).parent
        files = [file for file in sorted(folder.rglob("*"))
                 if file.is_file() and LICENCE_FILE.fullmatch(file.name) and file.suffix not in (".rs", ".c", ".h")]
        if not files and is_allowed(licence, {"Apache-2.0"}):
            files = [APACHE]
        if not files:
            problems.append(f"{name}: no licence text in the package ({licence})")
        for file in files:
            text = file.read_text(encoding="utf-8", errors="replace").strip()
            # zstd may be used under the BSD licence or this one; the package names only the first.
            if text.startswith("GNU GENERAL PUBLIC LICENSE") and "GPL" not in licence:
                continue
            texts.setdefault(re.sub(r"\s+", " ", text), (text, []))[1].append(name)
    if problems:
        sys.exit("\n".join(problems))

    print("pbs-proxy contains the following libraries. SQLite, which rusqlite brings along, is in the public domain.\n")
    print("Rust standard library: MIT OR Apache-2.0\n    https://github.com/rust-lang/rust")
    print("\n".join(lines))
    for text, names in texts.values():
        print("\n" + "=" * 80)
        print("\n".join(dict.fromkeys(names)))
        print("=" * 80 + "\n")
        print(text)


if __name__ == "__main__":
    main()
