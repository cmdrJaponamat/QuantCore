"""Exact-ID targeted lookup. Never materialize the archive or article text."""

import argparse
import json
import resource
import time
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import httpx

from scripts.archive.pilot_gkg_audit import (
    AUDIT_POLICY,
    SUFFIXES,
    check_policy,
    fetch,
    parse_mention,
    rows,
    web_fingerprint,
)
from scripts.archive.score_expert_events import checksum, review, verify


def index(path, days):
    result = {day: {} for day in days}
    with path.open() as stream:
        for line in stream:
            fields = line.split()
            name = line.split("/")[-1].strip()
            if (
                len(fields) == 3
                and name[:8] in result
                and name[:14].isdigit()
                and name[14:] == ".export.CSV.zip"
                and fields[0].isdigit()
            ):
                result[name[:8]][name[:14]] = int(fields[0])
    return result


def project(row):
    if len(row) != 27:
        raise ValueError("GKG_WIDTH")

    def names(i):
        return sorted({x.rsplit(",", 1)[0] for x in row[i].split(";") if x})

    return dict(
        themes=names(8),
        organizations=names(14),
        persons=names(12),
        locations=sorted({x.split("#")[2] for x in row[10].split(";") if x.count("#") >= 2}),
        gcam=dict(x.split(":", 1) for x in row[17].split(",") if ":" in x),
    )


def lookup(r, files, get, archive, tried=()):
    day = r["event_day"].replace("-", "")
    key = str(r["source_id"])
    if "slot" in r:
        slots = [r["slot"]]
        guess = 0
    else:
        path = archive / r["event_day"][:7] / day / "events.parquet"
        if checksum(path) != r["parquet"]:
            raise ValueError("SOURCE_CHANGED")
        low, high, rank, total = duckdb.execute(
            """select min(source_id),max(source_id),
        countif(diff>1 and source_id<=?),countif(diff>1) from
        (select source_id,source_id-lag(source_id) over(order by source_id) diff
        from read_parquet(?))""",
            [int(key), str(path)],
        ).fetchone()
        slots = sorted(files)
        progress = (int(key) - low) / (high - low)
        guess = (
            rank
            if total == len(slots) - 1
            else min(
                range(len(slots)),
                key=lambda i: abs(
                    (sum(files[k] for k in slots[:i]) + files[slots[i]] / 2) / sum(files.values())
                    - progress
                ),
            )
        )
    lo, hi = 0, len(slots) - 1
    if tried:
        positions = [slots.index(s) for s in tried]
        if positions[-1] > positions[0]:
            guess = lo = max(positions) + 1
        else:
            guess = hi = min(positions) - 1
    for _ in range(5):
        if lo > hi:
            break
        slot = slots[guess]
        mentions = get(slot, "B")
        hits = {}
        ids = []
        for m in mentions:
            if len(m) != 16 or not m[0].isdigit():
                continue
            if m[1] == slot:
                ids.append(int(m[0]))
            if m[0] == key and (fp := web_fingerprint(m[3], m[5])):
                item = parse_mention(m)
                if m[2] <= slot and ("doc" not in r or fp == r["doc"]):
                    hits[fp] = item.confidence
        if hits:
            docs = {}
            for g in get(slot, "C"):
                if len(g) == 27 and g[1] == slot and (fp := web_fingerprint(g[2], g[4])) in hits:
                    value = project(g)
                    if fp in docs and docs[fp] != value:
                        value = None
                    docs[fp] = value
            return dict(slot=slot, hits=hits, docs=docs)
        if not ids or min(ids) <= int(key) <= max(ids):
            break
        if int(key) < min(ids):
            hi = guess - 1
            guess = max(lo, guess - 1)
        else:
            lo = guess + 1
            guess = min(hi, guess + 1)
    return dict(hits={}, docs={})


def run(work, out, resume=False, extend=False):
    verify(work)
    selected = [r for r, level, _ in review(work)[700:] if level == "UNKNOWN"]
    if len(selected) != 188:
        raise ValueError("SAMPLE_CHANGED")
    now = datetime.now(UTC)
    check_policy(AUDIT_POLICY, now, now)
    files = index(out / "index", {r["event_day"].replace("-", "") for r in selected})
    archive = work.parent / "gdelt-event-archive-2010-2022/events"
    start = time.monotonic()
    cpu = time.process_time()
    wire = (out / "index").stat().st_size
    limit = 2**30
    elapsed = consumed = 0
    if resume or extend:
        completed = [json.loads(p.read_bytes()) for p in out.glob("[0-9]*.json")]
        latest = max(completed, key=lambda x: x["wall"])
        wire, elapsed, consumed = latest["wire"], latest["wall"], latest["cpu"]
        limit += 600 * 2**20
        if wire > limit - 12 * 2**20:
            raise ValueError("PROBE_LIMIT")
    with httpx.Client(timeout=22) as client:
        for r in sorted(selected, key=lambda x: (int(x["i"]) % 10, x["i"])):
            target = out / f"{r['i']}.json"
            tried = []
            if extend:
                previous = json.loads(target.read_bytes())
                if (
                    previous["hits"]
                    or len(previous["receipts"]) != 5
                    or target.with_suffix(".first").exists()
                ):
                    continue
                tried = [entry[0][:14] for entry in previous["receipts"]]
            elif target.exists():
                if resume:
                    continue
                raise ValueError("EXISTING_RUN")
            receipts = []

            def get(slot, stage):
                nonlocal wire
                member = slot + SUFFIXES[stage]
                with TemporaryDirectory(dir=out) as tmp:
                    path, size, sha = fetch(client, member, Path(tmp), limit - wire)
                    wire += size
                    receipts.append([member, size, sha, datetime.now(UTC).isoformat()])
                    yield from rows(path, member)

            try:
                result = lookup(r, files[r["event_day"].replace("-", "")], get, archive, tried)
            except (httpx.HTTPError, ValueError) as exc:
                result = dict(error=type(exc).__name__, hits={}, docs={})
            if extend:
                receipts = previous["receipts"] + receipts
                target.rename(target.with_suffix(".first"))
            target.write_text(
                json.dumps(
                    dict(
                        **result,
                        receipts=receipts,
                        wire=wire,
                        wall=elapsed + time.monotonic() - start,
                        cpu=consumed + time.process_time() - cpu,
                        rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    )
                )
            )
            if wire > limit - 12 * 2**20:
                break


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--allow-network", action="store_true", required=True)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--extend", action="store_true")
    args = parser.parse_args()
    run(args.work, args.out, args.resume, args.extend)
