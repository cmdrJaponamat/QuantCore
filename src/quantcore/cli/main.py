"""Installed QuantCore CLI. Business operations live in application services."""

import argparse
import logging
import sqlite3
import sys
from contextlib import ExitStack
from pathlib import Path

from pydantic import ValidationError
from pydantic_settings import SettingsError

from quantcore import __version__
from quantcore.cli.configuration import Configuration, load_configuration
from quantcore.cli.i18n import Translator
from quantcore.cli.rendering import ExitCode, Renderer
from quantcore.collector.models import CollectionMode
from quantcore.config import Settings
from quantcore.core.enums import Resolution
from quantcore.core.errors import AdapterError
from quantcore.observability.inspection import CheckLevel, Health, Inspector
from quantcore.observability.logging import configure_operational_logging, event
from quantcore.storage.base import StorageError, StoragePolicyError
from quantcore.storage.retention import RetentionMode

_LOG = logging.getLogger(__name__)


class InvalidArguments(Exception):
    pass


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, translate: Translator, **kwargs) -> None:
        super().__init__(*args, **kwargs, add_help=False)
        self.translate = translate
        self._positionals.title = translate("help.arguments")
        self._optionals.title = translate("help.options")
        self.add_argument("-h", "--help", action="help", help=translate("help.help"))

    def error(self, _: str) -> None:
        raise InvalidArguments()

    def format_help(self) -> str:
        return super().format_help().replace("usage: ", self.translate("help.usage") + " ", 1)


def _globals(parser: Parser) -> None:
    for flag, options in (
        ("config", {"type": Path}),
        ("format", {"choices": ("text", "json")}),
        ("locale", {}),
        ("db", {"type": Path}),
        ("state", {"type": Path}),
        ("log-level", {"choices": ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")}),
    ):
        parser.add_argument(
            "--" + flag,
            help=parser.translate("option." + flag),
            default=argparse.SUPPRESS,
            **options,
        )


def _parser(translate: Translator) -> Parser:
    root = Parser(prog="quantcore", translate=translate, description=translate("command.root"))
    _globals(root)
    root.add_argument("--version", action="store_true", help=translate("option.version"))

    def children(parser: Parser):
        return parser.add_subparsers(
            title=translate("help.commands"), metavar=translate("help.command")
        )

    def add(group, name: str, action: str) -> Parser:
        child = group.add_parser(
            name,
            translate=translate,
            help=translate(f"command.{action}"),
            description=translate(f"command.{action}"),
        )
        _globals(child)
        child.set_defaults(action=action, help_parser=child)
        return child

    def option(parser: Parser, name: str, **kwargs) -> None:
        parser.add_argument("--" + name, help=translate("option." + name), **kwargs)

    groups = children(root)
    config = children(add(groups, "config", "config"))
    add(config, "validate", "config.validate")
    add(config, "show", "config.show")
    for action in ("collect", "backfill"):
        parser = add(groups, action, action)
        option(parser, "source", choices=("synthetic", "umbral", "ccxt"), required=True)
        option(parser, "mode", choices=("dry-run", "persist"), default="dry-run")
        option(parser, "allow-network", action="store_true")
        if action == "backfill":
            option(parser, "start", required=True)
            option(parser, "end", required=True)
            option(parser, "resolution", choices=tuple(Resolution))
            option(parser, "instrument", action="append", default=[])
            option(parser, "resume-id")
            option(parser, "checkpoint-dir", type=Path)
            option(parser, "batch-size", type=int)
            option(parser, "request-budget", type=int)
    scheduler = children(add(groups, "scheduler", "scheduler"))
    run = add(scheduler, "run", "scheduler.run")
    option(run, "allow-network", action="store_true")
    option(run, "max-iterations", type=int)
    option(run, "duration", type=float)
    option(run, "trigger", action="append", default=[])
    option(run, "resume", action="append", default=[])
    retention = children(add(groups, "retention", "retention"))
    for mode in ("plan", "execute"):
        parser = add(retention, mode, f"retention.{mode}")
        option(parser, "raw-dir", type=Path)
        option(parser, "exports-dir", type=Path)
        option(parser, "batch-size", type=int)
    for action in ("status", "health", "metrics", "doctor"):
        parser = add(groups, action, action)
        if action == "health":
            option(parser, "active-job")
            option(parser, "allow-network", action="store_true")
    return root


def _option(argv: list[str], flag: str) -> str | None:
    value = None
    for index, token in enumerate(argv):
        if token.startswith(flag + "="):
            value = token.partition("=")[2]
        elif token == flag and index + 1 < len(argv):
            value = argv[index + 1]
    return value


def _from_status(status: str, *, default: ExitCode = ExitCode.OK) -> ExitCode:
    return {
        "FAILED": ExitCode.FAILED,
        "TIMED_OUT": ExitCode.FAILED,
        "INTERRUPTED": ExitCode.INTERRUPTED,
        "POLICY_BLOCKED": ExitCode.POLICY,
        "PARTIAL": ExitCode.PARTIAL,
        "PENDING": ExitCode.PARTIAL,
    }.get(status, default)


def _network_authorized(args: argparse.Namespace, settings: Settings) -> None:
    if args.source != "synthetic" and not settings.network_enabled(args.allow_network):
        raise ValueError("NETWORK_DISABLED")


def _diagnose(args: argparse.Namespace, context: Configuration, output: Renderer) -> ExitCode:
    action = args.action
    if action == "health" and args.active_job:
        if context.launch is None:
            raise ValueError("SCHEDULER_CONFIGURATION_REQUIRED")
        from quantcore.observability.probe import probe

        result = probe(
            context.launch,
            args.active_job,
            allow_network=context.settings.network_enabled(args.allow_network),
        )
        output.emit(action, result.status, result)
        return ExitCode.OK if result.status == Health.HEALTHY else ExitCode.FAILED
    inspector = Inspector(
        context.settings,
        context.market_path,
        context.state_path,
        context.launch.scheduler if context.launch else None,
    )
    if action == "doctor":
        report = inspector.doctor()
        failed = any(check.level == CheckLevel.ERROR for check in report.checks)
        output.emit(action, "FAILED" if failed else "SUCCESS", report)
        return ExitCode.FAILED if failed else ExitCode.OK
    if action == "metrics":
        data = inspector.metrics()
    else:
        status = inspector.status()
        data = (
            status
            if action == "status"
            else {
                "schema_version": status.schema_version,
                "state": status.state,
                "generated_at": status.generated_at.isoformat(),
                "sources": [source.model_dump(mode="json") for source in status.sources],
            }
        )
    output.emit(action, "SUCCESS", data)
    return ExitCode.OK


def _dispatch(args: argparse.Namespace, context: Configuration, output: Renderer) -> ExitCode:
    action = args.action
    settings = context.settings
    path = context.market_path
    if action in ("status", "health", "metrics", "doctor"):
        return _diagnose(args, context, output)
    if action in ("config.validate", "config.show"):
        if action == "config.validate":
            # Validate environment-only settings without starting their adapters.
            from quantcore.adapters.crypto.config import CCXTSettings
            from quantcore.adapters.umbral.config import UmbralSettings

            if "ccxt" not in context.adapters:
                CCXTSettings()
            if "umbral" not in context.adapters:
                UmbralSettings()
        if context.launch:
            from quantcore.scheduler.runtime import bind_jobs

            with ExitStack() as stack:
                bind_jobs(context.launch, stack, False, settings, validate_only=True)
        output.emit(action, "SUCCESS", context.effective())
        return ExitCode.OK
    if action in ("collect", "backfill"):
        _network_authorized(args, settings)
    if action != "retention.plan":
        configure_operational_logging(settings)
    from quantcore.cli import actions

    if action == "collect":
        reports = actions.collect(
            actions.CollectionOptions(
                source=args.source,
                mode=CollectionMode(args.mode.replace("-", "_").upper()),
            ),
            settings,
            path,
            binding=context.adapters.get(args.source),
        )
        worst = next(
            (
                kind
                for kind in ("FAILED", "POLICY_BLOCKED", "PARTIAL")
                if any(report.status == kind for report in reports)
            ),
            reports[0].status,
        )
        if args.source == "umbral":
            from quantcore.adapters.umbral.config import ATTRIBUTION, ATTRIBUTION_URL

            attribution = {"name": ATTRIBUTION, "url": ATTRIBUTION_URL}
        else:
            attribution = None
        output.emit(
            action,
            worst,
            {
                "reports": [
                    report.model_dump(
                        mode="json", exclude={"safe_error_message", "snapshot_identity"}
                    )
                    for report in reports
                ],
                "attribution": attribution,
            },
        )
        return _from_status(worst)
    if action == "backfill":
        report = actions.backfill(
            actions.BackfillOptions(
                source=args.source,
                mode=CollectionMode(args.mode.replace("-", "_").upper()),
                interval={"start": args.start, "end": args.end},
                resolution=args.resolution,
                instruments=tuple(args.instrument),
                checkpoint_dir=args.checkpoint_dir,
                resume_id=args.resume_id,
                batch_size=args.batch_size,
                request_budget=args.request_budget,
            ),
            settings,
            path,
            binding=context.adapters.get(args.source),
        )
        output.emit(action, report.status, report)
        return _from_status(report.status)
    if action in ("retention.plan", "retention.execute"):
        mode = RetentionMode.PLAN if action == "retention.plan" else RetentionMode.EXECUTE
        report = actions.retention(
            mode,
            settings,
            path,
            raw_dir=args.raw_dir,
            exports_dir=args.exports_dir,
            batch_size=args.batch_size,
        )
        output.emit(action, report.status, report)
        return _from_status(report.status)
    if context.launch is None:
        raise ValueError("SCHEDULER_CONFIGURATION_REQUIRED")
    from quantcore.scheduler.runtime import RunOptions, run_scheduler

    result = run_scheduler(
        context.launch,
        settings,
        RunOptions(
            allow_network=args.allow_network,
            duration=args.duration,
            max_iterations=args.max_iterations,
            trigger=tuple(args.trigger),
            resume=tuple(args.resume),
        ),
        lambda report: output.emit("scheduler.attempt", report.status, report),
    )
    output.emit(action, result.status, result, code=result.code)
    return _from_status(result.status)


def main(argv: list[str] | None = None) -> int:
    tokens = sys.argv[1:] if argv is None else argv
    locale = _option(tokens, "--locale")
    format_name = _option(tokens, "--format") or "text"
    context = None
    config_error = None
    overrides = {
        field: value
        for field, flag in (
            ("locale", "--locale"),
            ("storage_path", "--db"),
            ("state_path", "--state"),
            ("log_level", "--log-level"),
        )
        if (value := _option(tokens, flag)) is not None
    }
    try:
        path = _option(tokens, "--config")
        context = load_configuration(Path(path) if path else None, overrides)
        settings = context.settings
        translate = Translator(settings.locale, settings.fallback_locale, settings.locale_dir)
    except (OSError, ValueError, SettingsError) as error:
        config_error = error
        defaults = Settings.model_fields
        translate = Translator(
            locale or defaults["locale"].default, defaults["fallback_locale"].default
        )
    output = Renderer(format_name, translate, sys.stdout)
    parser = _parser(translate)
    action = "root"
    try:
        args = parser.parse_args(tokens)
        if args.version:
            if format_name == "json":
                output.emit("version", "SUCCESS", {"version": __version__})
            else:
                print(f"QuantCore {__version__}")
            return ExitCode.OK
        action = getattr(args, "action", "root")
        if action in ("root", "config", "scheduler", "retention"):
            getattr(args, "help_parser", parser).print_help()
            return ExitCode.OK
        if config_error:
            raise config_error
        assert context is not None
        return _dispatch(args, context, output)
    except SystemExit as error:
        return int(error.code)
    except InvalidArguments:
        output.emit(action, "FAILED", code="INVALID_ARGUMENTS")
        return ExitCode.INVALID
    except ValidationError as error:
        fields = set(Settings.model_fields) | {
            "interval",
            "start",
            "end",
            "resolution",
            "batch_size",
            "request_budget",
            "locale",
            "mode",
        }
        issues = [
            {
                "field": next((part for part in item["loc"] if part in fields), None),
                "type": item["type"],
            }
            for item in error.errors(include_context=False, include_input=False, include_url=False)
        ]
        output.emit(action, "FAILED", {"issues": issues}, code="INVALID_CONFIGURATION")
        return ExitCode.INVALID
    except (ValueError, KeyError, SettingsError, AdapterError) as error:
        # Only known constant codes are copied, never source exceptions or validation messages.
        codes = {
            "NETWORK_DISABLED",
            "MISSING_SOURCE_BINDING",
            "SCHEDULER_CONFIGURATION_REQUIRED",
            "PROBE_COLLECTION_JOB_REQUIRED",
            "CHECKPOINT_DIRECTORY_REQUIRED",
            "UNKNOWN_INSTRUMENT",
            "INSTRUMENT_REQUIRED",
        }
        code = (
            str(error)
            if type(error) is ValueError and str(error) in codes
            else "INVALID_CONFIGURATION"
        )
        output.emit(action, "FAILED", code=code)
        return ExitCode.INVALID
    except StoragePolicyError:
        output.emit(action, "POLICY_BLOCKED", code="POLICY")
        return ExitCode.POLICY
    except (OSError, sqlite3.Error, StorageError) as error:
        code = (
            "STORAGE_WRITER_BUSY"
            if type(error) is StorageError and str(error) == "STORAGE_WRITER_BUSY"
            else "OPERATIONAL_FAILURE"
        )
        # A bad config path is a validation failure, with no path disclosed.
        if error is config_error:
            output.emit(action, "FAILED", code="INVALID_CONFIGURATION")
            return ExitCode.INVALID
        if action not in (
            "status",
            "health",
            "metrics",
            "doctor",
            "config.validate",
            "config.show",
        ):
            event(_LOG, logging.ERROR, "COMMAND_FAILED", error_code=code)
        output.emit(action, "FAILED", code=code)
        return ExitCode.FAILED

    except Exception:
        # Keep unexpected library exceptions out of user-visible diagnostics.
        output.emit(action, "FAILED", code="OPERATIONAL_FAILURE")
        return ExitCode.FAILED
