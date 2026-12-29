"""Build the API reference with docfx, and check that it covers the public API (NFR-API-03, issue #196).

Usage (from the repo root, after `dotnet pack KopiQueue.slnx -c Release -o artifacts/packages`):
    python -I -X utf8 tools/api-reference.py                        # build the site, then check it
    python -I -X utf8 tools/api-reference.py --check                # only check the site that's already built
    python -I -X utf8 tools/api-reference.py --packages <folder>    # use the packages in another folder
    python -I -X utf8 tools/api-reference.py --build-only           # build the site, but don't check it

The site is written to artifacts/api-reference/site. That whole artifacts/api-reference folder is replaced by each build.

Building:
- takes KopiQueue's DLLs and XML docs (net10.0) from the packages themselves, so the reference describes what's released;
- runs docfx (pinned in .config/dotnet-tools.json) with --warningsAsErrors, because a broken link is only a warning;
- adds "(experimental)" to the menu for namespaces that have a page in LABELLED.

--build-only is for publishing the latest release's reference from a later commit, as docs-site.yml does when main
changes. The PublicAPI files there can describe a newer API than the packages have, so nothing is checked, and docfx's
warnings don't fail the build: a link to a type that the release doesn't have is left as text. The release itself was
checked when it was built.

Checking reads the site's HTML, so it checks what readers see. It fails unless:
- the site has exactly the API in the PublicAPI files: nothing missing, and nothing extra. Members are matched by type,
  name, number of type parameters and parameter names, and overloads that match on all of those are counted. Property
  accessors must match too. <Clone>$, which the compiler adds to records, is left out: C# code can't call it.
- every type and member shows its declaration. Enum values are a list instead.
- every type and member has a summary, except the ones the compiler adds: parameterless constructors, and the members of
  records in RECORD_MEMBERS. The build requires XML docs for every public member in the source (CS1591), so a member
  with an entry in the package's XML file was written by hand and needs a summary, whatever its kind.
- experimental APIs (KQ0001) are marked on the API or its type, and their namespace's page and menu entry say so too.
"""
import collections
import glob
import html
import json
import os
import re
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ElementTree
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE = os.path.join(ROOT, "docs", "api-reference")
OUTPUT = os.path.join(ROOT, "artifacts", "api-reference")
INPUT = os.path.join(OUTPUT, "in")
PACKAGES = os.path.abspath(sys.argv[sys.argv.index("--packages") + 1]) if "--packages" in sys.argv \
    else os.path.join(ROOT, "artifacts", "packages")
FRAMEWORK = "net10.0"  # both target frameworks share the same PublicAPI files
LABELLED = ["KopiQueue.Drivers"]
LABEL = " (experimental)"
EXPERIMENTAL = '[Experimental("KQ0001")]'
RECORD_MEMBERS = {"Equals", "GetHashCode", "ToString", "Deconstruct", "op_Equality", "op_Inequality"}
OPERATORS = {"==": "op_Equality", "!=": "op_Inequality"}
MODIFIERS = re.compile(r"^(static|abstract|virtual|override|const|readonly|sealed|extern) ")


# The PublicAPI files

def read_api():
    """The entries in every package's PublicAPI files, by package. Only packages with a public API are included."""
    api = {}
    for folder in sorted(glob.glob(os.path.join(ROOT, "src", "*", ""))):
        package = os.path.basename(os.path.dirname(folder))
        lines = []
        for name in ("PublicAPI.Shipped.txt", "PublicAPI.Unshipped.txt"):
            with open(os.path.join(folder, name), encoding="utf-8-sig") as f:
                lines += [line.strip() for line in f if line.strip() and not line.startswith("#")]
        removed = {line.removeprefix("*REMOVED*") for line in lines if line.startswith("*REMOVED*")}
        entries = [line for line in lines if not line.startswith("*REMOVED*") and line not in removed]
        if entries:
            api[package] = entries
    return api


def split(text, separator):
    """Splits at separators that aren't inside brackets or a string."""
    parts, depth, start, quoted = [], 0, 0, False
    for i, c in enumerate(text):
        if c == '"':
            quoted = not quoted
        elif quoted:
            continue
        elif c in "<([{":
            depth += 1
        elif c in ">)]}":
            depth -= 1
        elif c == separator and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    return parts + [text[start:]]


def name_and_arity(segment):
    """Job<TArgs> -> ("Job", 1)"""
    name, bracket, rest = segment.partition("<")
    return name, len(split(rest[:-1], ",")) if bracket else 0


def type_uid(segments):
    return ".".join(name + (f"`{arity}" if arity else "") for name, arity in map(name_and_arity, segments))


def parameter_names(text):
    return tuple(p.split(" = ")[0].split()[-1] for p in split(text, ",")) if text.strip() else ()


def parse_entry(entry):
    """Returns (key, accessor). The key is (type,) for a type, and (type, name, arity, parameter names) for a member."""
    text = entry.removeprefix("[KQ0001]").lstrip("~")
    while MODIFIERS.match(text):
        text = MODIFIERS.sub("", text, count=1)
    if " -> " not in text:
        return (type_uid(split(text, ".")),), None
    text = text.rsplit(" -> ", 1)[0]

    operator = re.match(r"^(.+?)\.operator (\S+?)\((.*)\)$", text)
    if operator:
        name = OPERATORS.get(operator[2], "operator " + operator[2])
        return (type_uid(split(operator[1], ".")), name, 0, parameter_names(operator[3])), None

    # A method has a parenthesis outside its type arguments. In a constant's value, it comes after " = ".
    depth, parenthesis = 0, None
    for i, c in enumerate(text):
        if c == "(" and depth == 0:
            parenthesis = i if " = " not in text[:i] else None
            break
        depth += (c == "<") - (c == ">")
    if parenthesis is None:
        segments = split(text.split(" = ")[0], ".")
        accessor = segments.pop() if segments[-1] in ("get", "set", "init") else None
        return (type_uid(segments[:-1]), segments[-1], 0, ()), accessor

    segments = split(text[:parenthesis], ".")
    name, arity = name_and_arity(segments[-1])
    if arity == 0 and name == name_and_arity(segments[-2])[0]:
        name = "#ctor"
    return (type_uid(segments[:-1]), name, arity, parameter_names(text[parenthesis + 1:text.rindex(")")])), None


# Building

def run(*command, cwd=ROOT):
    print("> " + " ".join(command), flush=True)
    if subprocess.run(command, cwd=cwd).returncode != 0:
        sys.exit(f"FAILED: {' '.join(command[:3])}")


def find_packages(names):
    """Each package's file, and their version. Fails unless there's exactly one of each, all with the same version."""
    files, versions = {}, set()
    for name in names:
        pattern = re.compile(re.escape(name) + r"\.(\d+\.\d+\.\d+.*)\.nupkg")
        found = [m for m in map(pattern.fullmatch, sorted(os.listdir(PACKAGES))) if m] if os.path.isdir(PACKAGES) else []
        if len(found) != 1:
            sys.exit(f"FAILED: expected one {name} package in {PACKAGES}, found {len(found)}. "
                     "Empty the folder and run dotnet pack again.")
        files[name] = os.path.join(PACKAGES, found[0][0])
        versions.add(found[0][1])
    if len(versions) != 1:
        sys.exit(f"FAILED: the packages have different versions: {', '.join(sorted(versions))}")
    return files, versions.pop()


def replace_in(path, old, new, count=None):
    with open(path, encoding="utf-8") as f:
        text = f.read()
    if old not in text or (count is not None and text.count(old) != count):
        sys.exit(f"FAILED: expected {old!r} in {path}" + (f" {count} time(s)" if count else ""))
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text.replace(old, new))


def build(names, strict=True):
    packages, version = find_packages(names)
    print(f"KopiQueue {version}, from {PACKAGES}")
    shutil.rmtree(OUTPUT, ignore_errors=True)

    run("dotnet", "publish", os.path.join(SOURCE, "Dependencies.csproj"), "-c", "Release", "-o", INPUT, "-v", "quiet")
    for path in glob.glob(os.path.join(INPUT, "KopiQueue*")):
        os.remove(path)
    for name, package in packages.items():
        with zipfile.ZipFile(package) as z:
            for extension in (".dll", ".xml"):
                with open(os.path.join(INPUT, name + extension), "wb") as f:
                    f.write(z.read(f"lib/{FRAMEWORK}/{name}{extension}"))

    for name in ("docfx.json", "index.md", "toc.yml", "drivers.md"):
        shutil.copy(os.path.join(SOURCE, name), OUTPUT)
    shutil.copytree(os.path.join(SOURCE, "template"), os.path.join(OUTPUT, "template"))
    for name in ("docfx.json", "index.md"):
        replace_in(os.path.join(OUTPUT, name), "{version}", version)

    run("dotnet", "tool", "restore")
    # docfx runs in the output folder. The tool manifest is still found, because that folder is inside the repository.
    strictness = ["--warningsAsErrors"] if strict else []
    run("dotnet", "docfx", "metadata", "docfx.json", "--disableGitFeatures", *strictness, cwd=OUTPUT)
    with open(os.path.join(OUTPUT, "api", "toc.yml"), encoding="utf-8") as f:
        menu = f.read()
    for namespace in LABELLED:
        # An older release might not have the namespace. That's only allowed with --build-only.
        if strict or f"- uid: {namespace}\n" in menu:
            replace_in(os.path.join(OUTPUT, "api", "toc.yml"), f"- uid: {namespace}\n  name: {namespace}\n",
                       f"- uid: {namespace}\n  name: {namespace}{LABEL}\n", count=1)
    run("dotnet", "docfx", "build", "docfx.json", "--disableGitFeatures", *strictness, cwd=OUTPUT)


# Checking

def text_of(fragment):
    return html.unescape(re.sub(r"<[^>]+>", "", fragment)).strip()


def first(pattern, text):
    found = re.search(pattern, text, re.S)
    return found[1] if found else ""


class Item:
    """A type or member on the site."""

    def __init__(self, uid, type_uid_, section):
        self.uid, self.type = uid, type_uid_
        self.summary = text_of(first(r'<div class="markdown (?:level1 )?summary">(.*?)</div>\s*<div class="markdown', section))
        self.declaration = text_of(first(r'<div class="codewrapper">\s*<pre><code[^>]*>(.*?)</code></pre>', section))
        parameters = first(r'<h4 class="section">Parameters</h4>\s*<dl class="parameters">(.*?)</dl>', section)
        names = tuple(html.unescape(n) for n in re.findall(r"<dt><code>([^<]*)</code>", parameters))
        if uid == type_uid_:
            self.name, self.key = None, (uid,)
        else:
            self.name, _, arity = uid[len(type_uid_) + 1:].split("(")[0].partition("``")
            self.key = (type_uid_, self.name, int(arity or 0), names)


def read_site(site):
    """Returns the types and members on the site, and each namespace's summary."""
    items, namespaces = [], {}
    for path in sorted(glob.glob(os.path.join(site, "api", "*.html"))):
        with open(path, encoding="utf-8") as f:
            page = f.read()
        owner = html.unescape(first(r'<article data-uid="([^"]+)">', page))
        if not owner:
            continue  # the menu
        article = first(r"<article [^>]*>(.*?)</article>", page)
        if text_of(first(r"<h1 [^>]*>(.*?)</h1>", article)).startswith("Namespace "):
            namespaces[owner] = text_of(first(r'<div class="markdown level0 summary">(.*?)</div>', article))
            continue
        # The parts of the page: before the first member, then each member's ID and section.
        parts = re.split(r'<h3 id="[^"]*" data-uid="([^"]+)">', article)
        items.append(Item(owner, owner, parts[0]))
        items += [Item(html.unescape(uid), owner, section) for uid, section in zip(parts[1::2], parts[2::2])]
        # Enum values are a list in the type's section, without IDs of their own.
        for value, description in re.findall(r'<dt id="[^"]+"><code>(\w+) = [^<]*</code></dt>\s*<dd>(.*?)</dd>', parts[0], re.S):
            item = Item(f"{owner}.{value}", owner, "")
            item.summary, item.declaration = text_of(description), value
            items.append(item)
    return items, namespaces


def check(api):
    site = os.path.join(OUTPUT, "site")
    items, namespaces = read_site(site)
    if not items:
        sys.exit(f"FAILED: no API pages in {site}. Build the site first.")
    types = {item.uid: item for item in items if item.name is None}
    by_key = collections.defaultdict(list)
    for item in items:
        by_key[item.key].append(item)
    problems = []

    # Coverage, in both directions
    expected, accessors, experimental, skipped, total = collections.Counter(), collections.defaultdict(set), {}, 0, 0
    for entries in api.values():
        for entry in entries:
            total += 1
            if ".<Clone>$() -> " in entry:
                skipped += 1
                continue
            key, accessor = parse_entry(entry)
            if accessor:
                accessors[key].add(accessor)
                expected[key] = 1
            else:
                expected[key] += 1
            if entry.startswith("[KQ0001]"):
                experimental[key] = entry
    for key in sorted(expected.keys() | by_key.keys(), key=str):
        wanted, found = expected[key], len(by_key.get(key, []))
        if wanted != found:
            problems.append(f"{key}: {wanted} in the PublicAPI files, but {found} on the site")
    for key, wanted in accessors.items():
        for item in by_key.get(key, []):
            found = set(re.findall(r"\b(get|set|init);", item.declaration))
            if found != wanted:
                problems.append(f"{item.uid}: accessors {sorted(wanted)} in the PublicAPI files, but {sorted(found)} on the site")

    problems += [f"{item.uid}: no declaration" for item in items if not item.declaration]

    # Summaries
    documented = set()
    for package in api:
        members = ElementTree.parse(os.path.join(INPUT, package + ".xml")).getroot().iter("member")
        documented |= {member.get("name").partition(":")[2] for member in members}
    records = {item.type for item in items if item.name == "op_Equality"}
    generated = 0
    for item in items:
        if item.summary:
            continue
        kind_allowed = (item.name == "#ctor" and not item.key[3]) or (item.type in records and item.name in RECORD_MEMBERS)
        if kind_allowed and item.uid not in documented:
            generated += 1
        else:
            problems.append(f"{item.uid}: no summary")

    # Experimental APIs
    for key, entry in experimental.items():
        for item in by_key.get(key, []):
            if EXPERIMENTAL not in item.declaration and EXPERIMENTAL not in types[item.type].declaration:
                problems.append(f"{item.uid}: experimental, but not marked")
    with open(os.path.join(site, "api", "toc.json"), encoding="utf-8") as f:
        menu = {entry["topicUid"]: entry["name"] for entry in json.load(f)["items"]}
    marked = {uid for uid, item in types.items() if EXPERIMENTAL in item.declaration}
    for namespace in sorted({uid.rpartition(".")[0] for uid in marked}):
        notice = namespaces.get(namespace, "")
        if not menu.get(namespace, "").endswith(LABEL):
            problems.append(f"{namespace}: has experimental types, but its menu entry doesn't end with {LABEL!r}")
        if "experimental" not in notice.lower():
            problems.append(f"{namespace}: has experimental types, but its page doesn't say so")
        for uid in types:
            if uid.rpartition(".")[0] == namespace and uid not in marked and uid.rpartition(".")[2] not in notice:
                problems.append(f"{uid}: not experimental, but its namespace's notice doesn't name it as an exception")

    print(f"PublicAPI entries: {total}, of which {skipped} are <Clone>$ and left out.")
    print(f"On the site: {len(types)} types and {len(items) - len(types)} members. "
          f"Without a summary, because the compiler adds them: {generated}.")
    print(f"Experimental types and members: {len(experimental)}.")
    for problem in problems:
        print("  " + problem)
    if problems:
        sys.exit(f"FAILED: {len(problems)} problem(s)")
    print("OK: the site matches the public API.")


if __name__ == "__main__":
    public_api = read_api()
    if "--build-only" in sys.argv:
        build(public_api, strict=False)
        sys.exit(0)
    if "--check" not in sys.argv:
        build(public_api)
    check(public_api)
