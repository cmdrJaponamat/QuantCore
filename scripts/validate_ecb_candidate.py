"""Verify the frozen ECB dataset and score retrospective candidate predictions."""

import argparse
import json
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from quantcore.research.baselines import HOLDOUT_START, VALIDATION_START
from quantcore.research.validation import (
    PROTOCOL,
    Experiment,
    Prediction,
    evaluate,
    load_dataset,
    prepare_batches,
)

MAX_PREDICTIONS_BYTES = 16 * 1024**2
ZERO_CONFIG = sha256(b"task033-zero-smoke-v1").hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--expect-sha256", required=True)
    parser.add_argument("--scope", choices=("individual", "pooled"), default="pooled")
    parser.add_argument("--horizon", type=int, choices=(1, 5, 20), default=1)
    parser.add_argument("--candidate-id", default="zero-smoke")
    parser.add_argument("--candidate-config-sha256", default=ZERO_CONFIG)
    parser.add_argument("--without-peer-factor", action="store_true")
    parser.add_argument("--seed", type=int, default=35)
    parser.add_argument("--predictions", type=Path)
    args = parser.parse_args()
    if args.predictions and (
        args.candidate_id == "zero-smoke" or args.candidate_config_sha256 == ZERO_CONFIG
    ):
        parser.error("Provide the recorded candidate ID and configuration SHA-256.")
    if not args.predictions and args.candidate_id != "zero-smoke":
        parser.error("A named candidate requires its prediction file.")
    experiment = Experiment(
        dataset_sha256=args.expect_sha256,
        scope=args.scope,
        horizon=args.horizon,
        candidate_id=args.candidate_id,
        candidate_config_sha256=args.candidate_config_sha256,
        use_peer_factor=not args.without_peer_factor,
        seed=args.seed,
    )
    dataset = load_dataset(args.root, expected_sha256=experiment.dataset_sha256)
    batch_counts = {}
    replay = []
    for year in range(VALIDATION_START.year, HOLDOUT_START.year):
        batches = prepare_batches(dataset, experiment, year)
        batch_counts[year] = {
            "units": len(batches),
            "fit_rows": sum(len(batch.train) for batch in batches),
            "prediction_rows": sum(len(batch.predict) for batch in batches),
        }
        if not args.predictions:
            replay.extend(
                Prediction(
                    experiment_id=experiment.experiment_id,
                    instrument=row.instrument,
                    origin=row.origin,
                    value=0.0,
                )
                for batch in batches
                for row in batch.predict
            )
    candidate_file_sha256 = None
    if args.predictions:
        with args.predictions.open("rb") as stream:
            body = stream.read(MAX_PREDICTIONS_BYTES + 1)
        if len(body) > MAX_PREDICTIONS_BYTES:
            raise ValueError("prediction_file_too_large")
        replay = [Prediction.model_validate_json(line) for line in body.splitlines()]
        candidate_file_sha256 = sha256(body).hexdigest()
    result = evaluate(dataset, experiment, tuple(replay))
    print(
        json.dumps(
            {
                "protocol": PROTOCOL,
                "experiment": experiment.model_dump(mode="json"),
                "prediction_file_sha256": candidate_file_sha256,
                "batches": batch_counts,
                "evaluation": asdict(result),
            },
            indent=2,
            allow_nan=False,
        )
    )


if __name__ == "__main__":
    main()
