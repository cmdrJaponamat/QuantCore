"""Capture source hashes and a reviewer-curated, versioned official calendar sample."""

import argparse
import json
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from quantcore.research.event_windows import CalendarRevision

# This allowlist is scoped to the named publishers' own indicators/notices and exact pilot paths.
POLICIES = {
    "www.federalreserve.gov": "frb-own-materials-public-domain",
    "www.bls.gov": "bls-own-statistics-public-domain",
    "www.bea.gov": "bea-own-statistics-public-domain",
    "www.ecb.europa.eu": "ecb-own-releases-attribution",
}
MAX_RESPONSE = 2 * 1024**2
MAX_INPUT = 24


def capture(entries: list[dict], client: httpx.Client) -> tuple[list[CalendarRevision], int]:
    if not 0 < len(entries) <= MAX_INPUT:
        raise ValueError("CALENDAR_PILOT_ENTRY_BUDGET")
    provenance = {}
    rows = []
    total_bytes = 0
    for entry in entries:
        url = entry["source_url"]
        parts = urlsplit(url)
        if parts.scheme != "https" or parts.netloc not in POLICIES:
            raise ValueError("CALENDAR_PILOT_SOURCE")
        if url not in provenance:
            body = bytearray()
            with client.stream("GET", url) as response:
                response.raise_for_status()
                for part in response.iter_bytes(chunk_size=65536):
                    if len(body) + len(part) > MAX_RESPONSE:
                        raise ValueError("CALENDAR_PILOT_BYTE_BUDGET")
                    body.extend(part)
                received = datetime.now(UTC)
            if not body:
                raise ValueError("CALENDAR_PILOT_EMPTY_RESPONSE")
            total_bytes += len(body)
            provenance[url] = sha256(body).hexdigest(), received
        digest, received = provenance[url]
        rows.append(
            CalendarRevision.model_validate(
                entry
                | {
                    "source_sha256": digest,
                    "received_at": received,
                    "policy_id": POLICIES[parts.netloc],
                }
            )
        )
    return rows, total_bytes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curation", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--allow-network", action="store_true")
    args = parser.parse_args()
    output = args.output.resolve()
    if not args.allow_network or any((p / ".git").exists() for p in (output, *output.parents)):
        parser.error("OFFICIAL_CALENDAR_REQUIRES_OPT_IN_AND_EXTERNAL_OUTPUT")
    entries = json.loads(args.curation.read_bytes())
    with httpx.Client(timeout=15, headers={"User-Agent": "QuantCore Research Pilot/1"}) as client:
        rows, size = capture(entries, client)
    with output.open("x", encoding="utf-8") as file:
        for row in rows:
            file.write(row.model_dump_json() + "\n")
    print(
        json.dumps(
            {
                "revisions": len(rows),
                "bytes": size,
                "events": len({r.event_id for r in rows}),
                "pit_eligible": False,
            }
        )
    )


if __name__ == "__main__":
    main()
