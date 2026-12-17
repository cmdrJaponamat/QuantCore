"""Inspect a selected SavedVariables snapshot without displaying personal identifiers."""

import json
from argparse import ArgumentParser
from pathlib import Path

from pydantic_settings import SettingsError

from quantcore.connectors.wow_forever.bridge import WoWBridge
from quantcore.connectors.wow_forever.contracts import BridgeError
from quantcore.connectors.wow_forever.files import BridgeSettings


def main() -> int:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="Explicit _forever_ directory")
    parser.add_argument("--file", required=True, type=Path, help="The selected SavedVariables file")
    args = parser.parse_args()
    try:
        preview = WoWBridge(BridgeSettings(roots=(args.root,))).preview(args.root, args.file)
    except BridgeError as error:
        print(json.dumps({"status": error.code.value}))
        return 2
    except (ValueError, SettingsError):
        print(json.dumps({"status": "INVALID_CONFIGURATION"}))
        return 2
    result = preview.model_dump(mode="json", exclude={"character", "fingerprint"})
    result["age_seconds"] = (preview.read_at - preview.observed_at).total_seconds()
    print(json.dumps({"status": "OK", **result}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
