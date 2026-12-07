"""Summarises the deadlock graphs mssql-deadlocks.sh read from SQL Server's system_health session (#229).

For each deadlock: when, the victim, each process's statement, isolation level and the lock it waited for, and each
locked resource with its owners and waiters. Deadlocks only between msdb's own sessions (its policy reader deadlocks
on its own) are counted but not shown. Prints Markdown, for the log and the job summary.
"""

import re
import sys
import xml.etree.ElementTree as ET


def one_line(text, limit=400):
    text = re.sub(r"\s+", " ", text or "").strip()
    return text if len(text) <= limit else text[: limit - 1] + "…"


def short(process_id):
    return process_id.replace("process", "p")


def summarise(when, graph):
    victims = {v.get("id") for v in graph.iterfind("victim-list/victimProcess")}
    processes = graph.findall("process-list/process")
    lines = [f"Deadlock at {when}Z, {len(processes)} processes, victim {', '.join(short(v) for v in victims)}"]
    for p in processes:
        pid = p.get("id", "?")
        lines.append(
            f"  {short(pid)}{' (victim)' if pid in victims else ''}: spid {p.get('spid')}, {p.get('isolationlevel')}, "
            f"db {p.get('currentdbname')}, transaction {p.get('transactionname')}, "
            f"waits {p.get('waittime')} ms for {p.get('lockMode')} on {p.get('waitresource')}")
        for frame in p.iterfind("executionStack/frame"):
            text = one_line(frame.text)
            if text and text.lower() != "unknown":
                lines.append(f"    statement (line {frame.get('line')}): {text}")
        lines.append(f"    batch: {one_line(p.findtext('inputbuf'), 200)}")
    resources = graph.find("resource-list")
    for r in resources if resources is not None else []:
        owners = ", ".join(f"{short(o.get('id', '?'))} {o.get('mode')}" for o in r.iterfind("owner-list/owner"))
        waiters = ", ".join(
            f"{short(w.get('id', '?'))} {w.get('mode')} ({w.get('requestType')})" for w in r.iterfind("waiter-list/waiter"))
        where = r.get("objectname") or r.get("dbid") or "?"
        index = f", index {r.get('indexname')}" if r.get("indexname") else ""
        lines.append(f"  {r.tag} on {where}{index}, mode {r.get('mode')}: held by {owners or '-'}; wanted by {waiters or '-'}")
    return lines, {p.get("currentdbname") for p in processes}


def main(path):
    text = open(path, encoding="utf-8", errors="replace").read()
    events = re.search(r"^@@EVENTS (\d+)\s*$", text, flags=re.MULTILINE)
    parts = re.split(r"^@@DEADLOCK (\S+)\s*$", text[events.end():] if events else text, flags=re.MULTILINE)
    graphs = list(zip(parts[1::2], parts[2::2]))
    shown, msdb_only, unreadable = [], 0, 0
    for when, body in graphs:
        try:
            graph = ET.fromstring(body.strip())
        except ET.ParseError:
            unreadable += 1
            continue
        lines, databases = summarise(when, graph)
        if databases == {"msdb"}:
            msdb_only += 1
        else:
            shown.append(lines)

    print(f"### SQL Server deadlocks: {len(shown)} in the tests' databases"
          f" ({msdb_only} in msdb only, {unreadable} unreadable),"
          f" of {events.group(1) if events else 'an unknown number of'} system_health events read")
    if shown:
        print("```")
        for lines in shown:
            print("\n".join(lines))
            print()
        print("```")


if __name__ == "__main__":
    main(sys.argv[1])
