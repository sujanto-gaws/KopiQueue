"""Build the user guide's site: one copy of the guide per release, and one for the pages that aren't released (#277).

Usage (from the repo root; needs the repository's tags):
    python -I -X utf8 tools/guide-site.py                             # every release, and docs/wiki as it is on disk
    python -I -X utf8 tools/guide-site.py --unreleased-ref origin/main  # take the unreleased pages from a branch instead
    python -I -X utf8 tools/guide-site.py --releases "v1.0.0 v1.1.0"    # only these tags count as releases

The site is written to artifacts/guide-site/site. That whole artifacts/guide-site folder is replaced by each build.
To look at it: python -m http.server -d artifacts/guide-site/site, then open http://localhost:8000/.

    site/versions.json      what the version menu on every page reads
    site/index.html         goes to the latest release's guide
    site/latest/<page>      goes to the same page of the latest release, so links from outside don't name a version
    site/v1.0/              the guide for 1.0, from the newest v1.0.* tag
    site/main/              the pages that aren't released

Where the pages come from:
- docs/wiki stays the only source. Nothing is copied into the repository for a release.
- A release's pages are read from its tag, so every build makes every version again, and a deployment can't lose one.
  Each minor version has one copy, from its newest tag. 1.0.0 comes after 1.0.0-rc.1. Tags without docs/wiki have none.
- docs/guide-site/sources.json corrects a release's guide without a new release. An entry is used only while its
  version has a guide. For a version, such as "1.0", it can have either or both of:
    "commit" and "why": a full SHA to read the version's pages from instead of its tag. It must come after the tag. It
        describes the release only if nothing that changed the product's behaviour was documented in between, so choose
        the earliest commit that has the correction.
    "corrections": a list of {"page", "old", "new", "why"}. In that page, the text `old` becomes `new`. `old` must be
        there exactly once. Use these for what no commit has: a sentence that was only corrected after the pages had
        moved on to the next version. A correction must be true of the release, not only of main.
  A version with an entry is built as strictly as the unreleased pages, because the entry can be fixed.
- The unreleased pages are the files on disk, so CI checks the pages of a pull request. A deployment passes
  --unreleased-ref, because it can run from a release's tag, which is older than main.

How a page is made:
- The pages are written for a GitHub wiki: a file is a page, its name is its title, pages link to each other by name
  ([PostgreSQL](PostgreSQL#permissions)), Home.md is the first page and _Sidebar.md is the menu. This script turns
  those into what docfx needs. tools/check-wiki-links.py and tools/check-wiki-examples.py check the same files.
- docfx (pinned in .config/dotnet-tools.json) builds each copy with the settings in docs/guide-site.
- The unreleased pages are built with --warningsAsErrors, because a broken link is only a warning. A release's pages
  can't be changed, so their warnings are printed and the build goes on, unless the version is in sources.json.
- docfx doesn't check that a link's heading exists, and it could name a heading differently from GitHub, which
  check-wiki-links.py follows. So the built pages are read: every link between them must name a page and a heading
  that the site has. For the unreleased pages a broken one fails the build, and for a release's it's printed.
"""
import functools
import html
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGES = "docs/wiki"
SOURCE = os.path.join(ROOT, "docs", "guide-site")
OUTPUT = os.path.join(ROOT, "artifacts", "guide-site")
SITE = os.path.join(OUTPUT, "site")
UNRELEASED = "main"  # the folder of the unreleased pages
TAG = re.compile(r"v(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?")
LINK = re.compile(r"(?<!!)(\[[^\]]*\]\()([^)\s]+)(\))")
SIDEBAR_LINK = re.compile(r"\[([^\]]*)\]\(([^)\s]+)\)")
ABSOLUTE = re.compile(r"^[a-z][a-z0-9+.-]*:|^/")
FENCE = re.compile(r"^\s*(```|~~~)")
REDIRECT = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>KopiQueue user guide</title>
<link rel="canonical" href="{target}">
<meta http-equiv="refresh" content="0; url={target}">
<script>location.replace({script} + location.search + location.hash)</script>
</head>
<body><p>This page is at <a href="{target}">{target}</a>.</p></body>
</html>
"""


def option(name):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else None


def run(*command, cwd=ROOT):
    print("> " + " ".join(command), flush=True)
    if subprocess.run(command, cwd=cwd).returncode != 0:
        sys.exit(f"FAILED: {' '.join(command[:3])}")


def git(*arguments, check=True):
    result = subprocess.run(("git",) + arguments, cwd=ROOT, capture_output=True)
    if check and result.returncode != 0:
        sys.exit(f"FAILED: git {' '.join(arguments)}\n{result.stderr.decode(errors='replace')}")
    return result


# Which versions there are

def precedence(tag):
    """A key that sorts tags as SemVer does: 1.0.0-rc.1 < 1.0.0-rc.2 < 1.0.0 < 1.0.1."""
    major, minor, patch, prerelease = TAG.fullmatch(tag).groups()
    # A release sorts after its prereleases. In a prerelease, a number sorts before a word.
    parts = [(0, int(p), "") if p.isdigit() else (1, 0, p) for p in prerelease.split(".")] if prerelease else []
    return int(major), int(minor), int(patch), prerelease is None, parts


def releases(only):
    """The tag that each minor version's guide comes from, newest version first."""
    tags = [tag for tag in git("tag", "--list", "v*").stdout.decode().split() if TAG.fullmatch(tag)]
    if only is not None:
        tags = [tag for tag in tags if tag in only]
    newest = {}
    for tag in sorted(tags, key=precedence):
        if git("cat-file", "-e", f"{tag}:{PAGES}/Home.md", check=False).returncode == 0:
            newest[precedence(tag)[:2]] = tag
    return [newest[minor] for minor in sorted(newest, reverse=True)]


def overrides():
    """The entries of sources.json, by version."""
    path = os.path.join(SOURCE, "sources.json")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        entries = json.load(f)
    for name, entry in entries.items():
        if "commit" in entry and (not re.fullmatch(r"[0-9a-f]{40}", entry["commit"]) or not entry.get("why")):
            sys.exit(f"FAILED: sources.json, {name}: 'commit' must be a full SHA, and needs a 'why'")
        for correction in entry.get("corrections", []):
            if not all(isinstance(correction.get(key), str) and correction[key] for key in ("page", "old", "new", "why")):
                sys.exit(f"FAILED: sources.json, {name}: every correction needs 'page', 'old', 'new' and 'why'")
    return entries


def source_of(name, tag, entries):
    """Where a version's pages are read from: its tag, or the commit that sources.json names for it."""
    commit = entries.get(name, {}).get("commit")
    if commit is None:
        return tag
    if git("merge-base", "--is-ancestor", tag, commit, check=False).returncode != 0:
        sys.exit(f"FAILED: sources.json, {name}: {commit} isn't in this clone, or doesn't come after {tag}")
    return commit


def correct(name, files, entries):
    """Applies the version's corrections from sources.json to its pages."""
    for correction in entries.get(name, {}).get("corrections", []):
        page, old = correction["page"], correction["old"]
        text = files.get(page, b"").decode("utf-8-sig")
        if text.count(old) != 1:
            sys.exit(f"FAILED: sources.json, {name}: {page} has {old!r} {text.count(old)} time(s), not once")
        files[page] = text.replace(old, correction["new"]).encode("utf-8")
    return files


# Reading the pages

def read_ref(ref):
    """The files in docs/wiki at a tag or branch, by name."""
    archive = git("archive", "--format=tar", ref, PAGES).stdout
    files = {}
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        for member in tar.getmembers():
            # Only files directly in the folder, which is all a wiki has. The name is used as a path below.
            if member.isfile() and os.path.dirname(member.name) == PAGES:
                files[os.path.basename(member.name)] = tar.extractfile(member).read()
    return files


def read_disk():
    folder = os.path.join(ROOT, *PAGES.split("/"))
    files = {}
    for name in sorted(os.listdir(folder)):
        if os.path.isfile(os.path.join(folder, name)):
            with open(os.path.join(folder, name), "rb") as f:
                files[name] = f.read()
    return files


# Turning wiki pages into docfx's

def file_of(page):
    return "index.md" if page == "Home" else page + ".md"


def title_of(page):
    return "KopiQueue" if page == "Home" else page.replace("-", " ")


def convert_target(target, pages):
    """A link to another page by name becomes a link to its file. Anything else stays as it is."""
    if ABSOLUTE.match(target) or target.startswith("#"):
        return target
    page, hash_, fragment = target.partition("#")
    if page not in pages:
        return target  # docfx reports it
    return file_of(page) + hash_ + fragment.lower()


def convert_page(page, text, pages):
    """Adds the title, which a wiki takes from the file's name, and converts the links outside code."""
    lines, fenced = [f"# {title_of(page)}", ""], False
    for line in text.splitlines():
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced:
            # A link that's written inside a code span is text, so it stays as it is.
            spans = [m.span() for m in re.finditer(r"(`+)[^`]*\1", line)]
            line = LINK.sub(
                lambda m: m[0] if any(start < m.start() < end for start, end in spans)
                else m[1] + convert_target(m[2], pages) + m[3], line)
        lines.append(line)
    return "\n".join(lines) + "\n"


def convert_sidebar(text, pages):
    """The menu as docfx's toc.yml. In _Sidebar.md, a line in bold starts a group, and each list item is a link."""
    def entry(name, target, indent):
        href = convert_target(target, pages)
        return f"{indent}- name: {json.dumps(name)}\n{indent}  href: {json.dumps(href)}\n"

    toc, in_group = "", False
    for line in text.splitlines():
        line = line.strip()
        link = SIDEBAR_LINK.search(line)
        if line.startswith(("- ", "* ")) and link:
            toc += entry(link[1], link[2], "  " if in_group else "")
        elif line.startswith("**") and link:
            toc += entry(link[1], link[2], "")
            in_group = False
        elif line.startswith("**"):
            toc += f"- name: {json.dumps(line.strip('*').strip())}\n  items:\n"
            in_group = True
    return toc


# Building

def build_version(folder, label, files, strict):
    """Builds one copy of the guide into site/<folder>, and returns its pages' file names."""
    work = os.path.join(OUTPUT, "work", folder)
    os.makedirs(work)
    pages = {name[:-3] for name in files if name.endswith(".md") and not name.startswith("_")}
    for name, content in files.items():
        if name[:-3] in pages:
            text = convert_page(name[:-3], content.decode("utf-8-sig"), pages)
            with open(os.path.join(work, file_of(name[:-3])), "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
        elif not name.startswith("_"):
            with open(os.path.join(work, name), "wb") as f:  # an image, for example
                f.write(content)

    sidebar = files.get("_Sidebar.md")
    toc = convert_sidebar(sidebar.decode("utf-8-sig"), pages) if sidebar else ""
    if not toc:  # without a menu, list the pages
        toc = "".join(f"- name: {json.dumps(title_of(p))}\n  href: {json.dumps(file_of(p))}\n" for p in sorted(pages))
    with open(os.path.join(work, "toc.yml"), "w", encoding="utf-8", newline="\n") as f:
        f.write(toc)

    with open(os.path.join(SOURCE, "docfx.json"), encoding="utf-8") as f:
        settings = f.read()
    if "{label}" not in settings:
        sys.exit("FAILED: docs/guide-site/docfx.json doesn't have {label}")
    with open(os.path.join(work, "docfx.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(settings.replace("{label}", label))
    shutil.copytree(os.path.join(SOURCE, "template"), os.path.join(work, "template"))

    # docfx runs in the work folder. The tool manifest is still found, because that folder is inside the repository.
    strictness = ["--warningsAsErrors"] if strict else []
    run("dotnet", "docfx", "build", "docfx.json", "--disableGitFeatures", *strictness, cwd=work)
    shutil.move(os.path.join(work, "site"), os.path.join(SITE, folder))
    broken = broken_links(folder)
    for problem in broken:
        print("  " + problem)
    if broken and strict:
        sys.exit(f"FAILED: {len(broken)} broken link(s)")
    return sorted(file_of(page)[:-3] + ".html" for page in pages)


def broken_links(folder):
    """The links between the built pages of one copy that name a page or a heading it doesn't have."""
    site, ids, articles = os.path.join(SITE, folder), {}, {}
    for name in sorted(os.listdir(site)):
        if name.endswith(".html"):
            with open(os.path.join(site, name), encoding="utf-8") as f:
                page = f.read()
            ids[name] = set(re.findall(r'\bid="([^"]+)"', page))
            articles[name] = page[page.find("<article"):page.find("</article>")]
    broken = []
    for name, article in articles.items():
        for href in re.findall(r'<a [^>]*\bhref="([^"]+)"', article):
            target, _, fragment = html.unescape(href).partition("#")
            if ABSOLUTE.match(target) or not (target or fragment):
                continue
            if (target or name) not in ids or (fragment and fragment not in ids[target or name]):
                broken.append(f"{folder}/{name}: the link '{href}' names a page or a heading that isn't on the site")
    return broken


def write_redirect(path, target):
    """A page that goes to `target`, a URL relative to it, and keeps the query and the heading."""
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(REDIRECT.format(target=html.escape(target), script=json.dumps(target)))


def main():
    only = option("--releases")
    unreleased_ref = option("--unreleased-ref")
    tags = releases(None if only is None else set(only.replace(",", " ").split()))

    shutil.rmtree(OUTPUT, ignore_errors=True)
    os.makedirs(SITE)
    run("dotnet", "tool", "restore")

    versions, entries = [], overrides()
    for tag in tags:
        major, minor = precedence(tag)[:2]
        name = f"{major}.{minor}"
        source = source_of(name, tag, entries)
        corrections = len(entries.get(name, {}).get("corrections", []))
        print(f"\n{name}: from {tag}" + (f", with the pages of {source}" if source != tag else "")
              + (f", with {corrections} correction(s)" if corrections else ""), flush=True)
        files = correct(name, read_ref(source), entries)
        pages = build_version(f"v{name}", name, files, strict=name in entries)
        versions.append({"path": f"v{name}", "name": name, "release": tag[1:], "pages": pages})
    print(f"\nUnreleased: from {unreleased_ref or PAGES + ' on disk'}", flush=True)
    files = read_ref(unreleased_ref) if unreleased_ref else read_disk()
    pages = build_version(UNRELEASED, "(unreleased)", files, strict=True)
    versions.append({"path": UNRELEASED, "name": "Unreleased", "unreleased": True, "pages": pages})

    latest = versions[0]
    with open(os.path.join(SITE, "versions.json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump({"latest": latest["path"], "versions": versions}, f, indent=1)
        f.write("\n")
    write_redirect(os.path.join(SITE, "index.html"), latest["path"] + "/")
    os.makedirs(os.path.join(SITE, "latest"))
    for page in latest["pages"]:
        write_redirect(os.path.join(SITE, "latest", page), f"../{latest['path']}/{page}")

    print(f"\nOK: the guide is in {SITE}, in {len(versions)} version(s):")
    for version in versions:
        source = version.get("release", "not released")
        print(f"  {version['path']}/  {len(version['pages'])} pages, {source}" + (" (latest)" if version is latest else ""))


if __name__ == "__main__":
    main()
