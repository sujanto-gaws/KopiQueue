#!/usr/bin/env python3
"""Checks that the user guide's C# examples compile (#275).

Usage: python3 -I tools/check-wiki-examples.py docs/wiki [--write-samples]

Every ```csharp block in the pages is built against the projects in src/, not against released packages, because
docs/wiki describes the next release. An error names the page and the line of the example.

How a block is built:

- A block that starts with a using directive is a whole program. It isn't built here. It must be the same, character
  for character, as a file under samples/, which the solution builds and the integration tests run. PROGRAMS lists
  them. --write-samples writes those files from the pages.
- Any other block is split into type declarations and statements. The declarations go into a namespace of their page,
  so the page's other blocks can use them. The statements become the body of an async method.
- Whatever else a block names comes from tools/wiki-examples/Prelude.cs: types such as SendEmailArgs, and variables
  such as client and builder. Add what a new example needs there.

A comment on the line above a block changes this. It doesn't show in the wiki:

  <!-- example: skip: why -->        don't build it, for example because it shows another library's API
  <!-- example: separate -->         its declarations are its own; use it where a page declares a type twice
  <!-- example: continues kq -->     the block is the rest of an expression that starts with the Prelude's kq
  <!-- example: variant sqlserver --> the block replaces part of the page's program; see VARIANTS

The split into declarations and statements is by brackets and line starts, not by a C# parser. A declaration starts
at a line that begins with an attribute or a modifier such as public, outside any bracket and after a complete
statement. If it gets a block wrong, the compiler's error says so, and the example can be laid out differently.
"""

import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "artifacts" / "wiki-examples"
PRELUDE = ROOT / "tools" / "wiki-examples" / "Prelude.cs"

# (page, which of its programs, counted from 0) -> the sample that must be the same as it.
PROGRAMS = {("Getting-Started", 0): "samples/GettingStarted/Program.cs"}

# A variant is a page's first program, changed as the page tells its reader to: without the lines that contain one of
# `without`, and with the statement that starts with `replaces` replaced by the block that has the marker.
VARIANTS = {
    ("Getting-Started", "sqlserver"): {
        "without": ["using Npgsql;", "NpgsqlDataSource"],
        "replaces": "builder.Services.AddKopiQueue(",
        "sample": "samples/GettingStarted.SqlServer/Program.cs",
    },
}

PROJECTS = ["KopiQueue", "KopiQueue.Npgsql", "KopiQueue.SqlServer", "KopiQueue.Hosting",
            "KopiQueue.EntityFrameworkCore", "KopiQueue.OpenTelemetry", "KopiQueue.Testing"]
PACKAGES = ["Microsoft.Extensions.Hosting", "Microsoft.EntityFrameworkCore.SqlServer", "OpenTelemetry.Extensions.Hosting"]
USINGS = ["System.Data.Common", "System.Text.Json.Nodes", "System.Text.Json.Serialization", "KopiQueue", "KopiQueue.Migrations",
          "KopiQueue.EntityFrameworkCore", "KopiQueue.Npgsql", "KopiQueue.SqlServer", "KopiQueue.Testing",
          "Microsoft.EntityFrameworkCore", "Microsoft.EntityFrameworkCore.Migrations",
          "Microsoft.Extensions.DependencyInjection", "Microsoft.Extensions.Hosting", "Microsoft.Extensions.Logging",
          "Npgsql", "OpenTelemetry.Metrics", "OpenTelemetry.Trace"]
# Warnings that come from wrapping a fragment in a method, not from the example.
NO_WARN = ["CS1998", "CS0162", "CS0168", "CS0219", "CS8321", "CS1591"]

FENCE = re.compile(r"^(```|~~~)\s*(\w*)\s*$")
MARKER = re.compile(r"^<!--\s*example:\s*(.+?)\s*-->$")
USING_DIRECTIVE = re.compile(r"^using\s+[\w.]+;")
DECLARATION = re.compile(r"^(\[|(public|internal|file|sealed|static|abstract|partial|record|class|interface|enum|struct)\b)")
DIAGNOSTIC = re.compile(r"^(.*?)\((\d+),(\d+)\): (error|warning) (\w+): (.*?)(?: \[[^\]]*\])?$")


class Block:
    def __init__(self, page: pathlib.Path, first: int, lines: list[str], marker: str | None):
        self.page, self.first, self.lines, self.marker = page, first, lines, marker

    @property
    def where(self) -> str:
        return f"{self.page.relative_to(ROOT).as_posix()}:{self.first}"

    @property
    def is_program(self) -> bool:
        first = next((line for line in self.lines if line.strip()), "")
        return bool(USING_DIRECTIVE.match(first))


def blocks(page: pathlib.Path) -> list[Block]:
    """The page's C# blocks, each with the number of its first line of code and the marker above it."""
    found, lines, number = [], page.read_text(encoding="utf-8").splitlines(), 0
    while number < len(lines):
        match = FENCE.match(lines[number])
        if match:
            end = next(i for i in range(number + 1, len(lines) + 1) if i == len(lines) or lines[i].startswith(match[1]))
            if match[2] == "csharp":
                marker = MARKER.match(lines[number - 1].strip()) if number else None
                found.append(Block(page, number + 2, lines[number + 1:end], marker[1] if marker else None))
            number = end
        number += 1
    return found


def split(lines: list[str]) -> list[tuple[bool, int, list[str]]]:
    """The block as runs of lines: (is a declaration, offset of its first line, the lines)."""
    runs: list[tuple[bool, int, list[str]]] = []
    depth, complete, declaring = 0, True, False
    for offset, line in enumerate(lines):
        text = line.strip()
        if text and not text.startswith("//") and depth == 0 and complete and not declaring and DECLARATION.match(text):
            declaring = True
        if runs and runs[-1][0] == declaring:
            runs[-1][2].append(line)
        else:
            runs.append((declaring, offset, [line]))
        if not text or text.startswith("//"):
            continue
        depth += sum(text.count(c) for c in "([{") - sum(text.count(c) for c in ")]}")
        complete = depth == 0 and text[-1] in ";}"
        if declaring and complete:
            declaring = False
    return runs


def identifier(name: str) -> str:
    return re.sub(r"\W", "_", name)


def numbered(block: Block, offset: int, lines: list[str]) -> list[str]:
    """The lines, between directives that make the compiler report them at their place in the page."""
    return [f'#line {block.first + offset} "{block.page.as_posix()}"', *lines, "#line default"]


def generate(by_page: dict[pathlib.Path, list[Block]]) -> str:
    out = ["// <auto-generated/> by tools/check-wiki-examples.py", "#nullable enable",
           f"#pragma warning disable {', '.join(NO_WARN)}", *(f"global using {u};" for u in USINGS), ""]
    for page, page_blocks in by_page.items():
        out += [f"namespace Guide.Pages.{identifier(page.stem)}", "{"]
        for block in page_blocks:
            separate = block.marker == "separate"
            if separate:
                out += [f"namespace Own{block.first}", "{"]
            continues = block.marker.split(None, 1)[1] if block.marker and block.marker.startswith("continues ") else None
            runs = [(False, 0, block.lines)] if continues else split(block.lines)
            statements = []
            for declaring, offset, lines in runs:
                if declaring:
                    out += numbered(block, offset, lines)
                elif any(line.strip() for line in lines):
                    statements += numbered(block, offset, lines)
            if statements:
                out += [f"internal sealed class Line{block.first} : Prelude", "{", "public async Task RunAsync()", "{",
                        "await Task.Yield();", *([f"_ = {continues}"] if continues else []), *statements,
                        *([";"] if continues else []), "}", "}"]
            if separate:
                out.append("}")
        out += ["}", ""]
    return "\n".join(out) + "\n"


def project() -> str:
    references = "\n".join(f'    <ProjectReference Include="{(ROOT / "src" / p / (p + ".csproj")).as_posix()}" />' for p in PROJECTS)
    packages = "\n".join(f'    <PackageReference Include="{p}" />' for p in PACKAGES)
    return f"""<Project Sdk="Microsoft.NET.Sdk">
  <!-- Generated by tools/check-wiki-examples.py. Don't edit it. -->
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <IsPackable>false</IsPackable>
    <GenerateDocumentationFile>false</GenerateDocumentationFile>
    <!-- The examples are checked by the compiler, with warnings as errors. The repository's style rules are for its
         own code: an example is laid out for its reader. -->
    <RunAnalyzers>false</RunAnalyzers>
    <EnforceCodeStyleInBuild>false</EnforceCodeStyleInBuild>
  </PropertyGroup>
  <ItemGroup>
{references}
{packages}
  </ItemGroup>
</Project>
"""


def variant(program: Block, replacement: Block, rule: dict) -> str | None:
    """The page's program, changed as the rule says, or None if the program no longer has what the rule changes."""
    lines = [line for line in program.lines if not any(text in line for text in rule["without"])]
    if len(lines) != len(program.lines) - len(rule["without"]):
        return None
    start = next((i for i, line in enumerate(lines) if line.startswith(rule["replaces"])), None)
    if start is None:
        return None
    end = next((i for i in range(start, len(lines)) if lines[i].rstrip().endswith(";")), None)
    if end is None:
        return None
    return "\n".join(lines[:start] + replacement.lines + lines[end + 1:]) + "\n"


def main() -> int:
    arguments = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write-samples" in sys.argv
    if len(arguments) != 1 or any(a.startswith("--") and a != "--write-samples" for a in sys.argv[1:]):
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    folder = pathlib.Path(arguments[0]).resolve()

    problems: list[str] = []
    by_page: dict[pathlib.Path, list[Block]] = {}
    samples: dict[str, tuple[str, str]] = {}  # sample path -> (what the page says, where)
    skipped: list[Block] = []
    total = 0
    for page in sorted(folder.glob("*.md")):
        programs: list[Block] = []
        for block in blocks(page):
            total += 1
            kind = (block.marker or "").split(":")[0].split()[0] if block.marker else ""
            if kind not in ("", "skip", "separate", "continues", "variant"):
                problems.append(f"{block.where}: unknown marker '{block.marker}'")
            elif kind == "skip":
                if ":" not in block.marker or not block.marker.split(":", 1)[1].strip():
                    problems.append(f"{block.where}: a skipped example needs a reason, as in 'skip: why'")
                skipped.append(block)
            elif kind == "variant":
                rule = VARIANTS.get((page.stem, block.marker.split()[-1]))
                text = variant(programs[0], block, rule) if rule and programs else None
                if text is None:
                    problems.append(f"{block.where}: the variant no longer fits the page's program; see VARIANTS in {pathlib.Path(__file__).name}")
                else:
                    samples[rule["sample"]] = (text, block.where)
            elif block.is_program:
                sample = PROGRAMS.get((page.stem, len(programs)))
                programs.append(block)
                if sample is None:
                    problems.append(f"{block.where}: a whole program needs a sample; add it to PROGRAMS in {pathlib.Path(__file__).name}")
                else:
                    samples[sample] = ("\n".join(block.lines) + "\n", block.where)
            else:
                by_page.setdefault(page, []).append(block)

    for sample in [*PROGRAMS.values(), *(rule["sample"] for rule in VARIANTS.values())]:
        if sample not in samples:
            problems.append(f"{sample}: no page has this program any more")
    for sample, (text, where) in samples.items():
        path = ROOT / sample
        if write:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8", newline="\n")
        elif not path.exists() or path.read_text(encoding="utf-8").replace("\r\n", "\n") != text:
            problems.append(f"{where}: {sample} isn't the same as this program. Change both, or run this script with --write-samples")

    OUT.mkdir(parents=True, exist_ok=True)
    for name, text in (("WikiExamples.csproj", project()), ("Examples.g.cs", generate(by_page)),
                       ("Prelude.cs", PRELUDE.read_text(encoding="utf-8"))):
        target = OUT / name
        if not target.exists() or target.read_text(encoding="utf-8") != text:
            target.write_text(text, encoding="utf-8", newline="\n")

    build = subprocess.run(["dotnet", "build", str(OUT / "WikiExamples.csproj"), "-c", "Release", "-nologo", "-v", "q", "--tl:off"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace")
    seen = set()
    for line in build.stdout.splitlines():
        match = DIAGNOSTIC.match(line.strip())
        if not match or line in seen:
            continue
        seen.add(line)
        # A CI build can report a mapped path, so the page is found by its name.
        page = folder / pathlib.PurePath(match[1].replace("\\", "/")).name
        if page.suffix == ".md" and page.exists():
            problems.append(f"{page.relative_to(ROOT).as_posix()}:{match[2]}: {match[5]}: {match[6]}")
        else:
            problems.append(f"{match[1]}({match[2]},{match[3]}): {match[5]}: {match[6]}")
    if build.returncode != 0 and not seen:
        problems.append("the build failed:\n" + build.stdout[-4000:] + build.stderr[-2000:])

    for problem in problems:
        location = re.match(r"^(\S+\.md):(\d+): (.*)$", problem, re.S)
        print(f"::error file={location[1]},line={location[2]}::{location[3]}" if location else f"::error::{problem}")
    for block in skipped:
        print(f"skipped {block.where}: {block.marker.split(':', 1)[-1].strip()}")
    if not problems:
        built = sum(len(b) for b in by_page.values())
        print(f"{total} examples: {built} compile, {len(samples)} are samples that the solution builds, {len(skipped)} skipped.")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
