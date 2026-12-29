#!/usr/bin/env python3
"""Checks the links between the user guide's pages (task 7.7).

Usage: python3 -I tools/check-wiki-links.py docs/wiki

The pages in docs/wiki are the user guide's source, written as GitHub wiki pages. They link to each other by page
name, as in [PostgreSQL](PostgreSQL#permissions). This finds links to pages that don't exist, and to headings that a
page doesn't have. tools/guide-site.py, which builds the guide's site, checks the links again in the built pages.

It also checks the versions in install commands (`--version 1.0.0-rc.1`): every page must name the same one, and it
must be a release of the version that Home.md says the pages describe.
"""

import pathlib
import re
import sys

LINK = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)\)")
HEADING = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$")
FENCE = re.compile(r"^\s*(```|~~~)")
PINNED = re.compile(r"\bKopiQueue[\w.]*\s+--version\s+(\S+)")
DESCRIBES = re.compile(r"These pages describe version (\d+\.\d+)\.")


def versions(pages: dict[str, pathlib.Path]) -> list[str]:
    """What is wrong with the versions that the install commands name."""
    pinned = [
        (f"{path.as_posix()}:{number}", match[1])
        for path in sorted(pages.values())
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1)
        for match in PINNED.finditer(line)
    ]
    home = pages.get("Home")
    described = DESCRIBES.search(home.read_text(encoding="utf-8")) if home else None
    if described is None:
        return ["Home.md doesn't say 'These pages describe version <major>.<minor>.'"]
    problems = [
        f"{where}: installs version {version}, but Home.md says the pages describe {described[1]}"
        for where, version in pinned
        if not re.match(re.escape(described[1]) + r"\.\d+(-|$)", version)
    ]
    if len({version for _, version in pinned}) > 1:
        problems += [f"{where}: installs version {version}; every page must name the same one" for where, version in pinned]
    return problems


def anchor(heading: str) -> str:
    """The anchor GitHub gives a heading: lower case, punctuation removed, spaces as hyphens."""
    text = re.sub(r"`|\*\*|__", "", heading).strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def prose(path: pathlib.Path) -> list[tuple[int, str]]:
    """The page's lines outside code blocks, numbered from 1."""
    lines, fenced = [], False
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced:
            lines.append((number, line))
    return lines


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    folder = pathlib.Path(sys.argv[1])
    pages = {p.stem: p for p in folder.glob("*.md")}
    anchors: dict[str, set[str]] = {}
    for name, path in pages.items():
        seen: dict[str, int] = {}
        found = set()
        for _, line in prose(path):
            if match := HEADING.match(line):
                base = anchor(match[1])
                count = seen.get(base, 0)
                seen[base] = count + 1
                found.add(base if count == 0 else f"{base}-{count}")
        anchors[name] = found

    problems = []
    for name, path in sorted(pages.items()):
        for number, line in prose(path):
            for target in LINK.findall(line):
                if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("/"):
                    continue  # an absolute URL, or a path on the site
                page, _, fragment = target.partition("#")
                page = page or name
                where = f"{path.as_posix()}:{number}"
                if page not in pages:
                    problems.append(f"{where}: no page '{page}' (link '{target}')")
                elif fragment and fragment.lower() not in anchors[page]:
                    problems.append(f"{where}: page '{page}' has no heading for '#{fragment}'")

    problems += versions(pages)
    for problem in problems:
        print(f"::error::{problem}")
    if not problems:
        print(f"{len(pages)} pages, every link between them resolves.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
