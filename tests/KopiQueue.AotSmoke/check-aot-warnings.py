"""Checks the trim and AOT warnings of a KopiQueue.AotSmoke publish (plan task 7.5, NFR-COMP-06).

Usage: python3 -I check-aot-warnings.py <publish log> postgresql|sqlserver

KopiQueue itself must not cause any warning. The PostgreSQL build must have none at all. The SQL Server build may have
the warnings of Microsoft.Data.SqlClient and the System.Configuration code it uses, which aren't trim- or AOT-safe;
any other warning fails, so a new one from KopiQueue, or from another dependency, is never hidden among them.
"""
import re
import sys
from collections import Counter

# The member a warning is about follows its code, for example "warning IL2026: Microsoft.Data.SqlClient.X.Y(...)".
WARNING = re.compile(r"\b(?:warning|error) (IL\d{4}): ([^:(\s]+)")
THIRD_PARTY = {
    "postgresql": (),
    "sqlserver": ("Microsoft.Data.SqlClient.", "Microsoft.Data.SqlTypes.", "System.Configuration."),
}


def main(log_path, database):
    allowed = THIRD_PARTY[database]
    seen = set()
    by_source = Counter()
    unexpected = []
    with open(log_path, encoding="utf-8", errors="replace") as log:
        for line in log:
            match = WARNING.search(line)
            if not match:
                continue
            code, member = match.groups()
            if (code, member) in seen:
                continue  # each target framework and build pass repeats a warning
            seen.add((code, member))
            source = next((prefix.rstrip(".") for prefix in allowed if member.startswith(prefix)), None)
            if source is None:
                unexpected.append(line.strip())
            else:
                by_source[source] += 1

    for source, count in sorted(by_source.items()):
        print(f"allowed: {count} warning(s) in {source}")
    for line in unexpected:
        print(f"UNEXPECTED: {line}")
    if unexpected:
        print(f"{len(unexpected)} warning(s) not allowed for {database}.")
        return 1
    print(f"No trim or AOT warning from KopiQueue ({database}).")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[2] not in THIRD_PARTY:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
