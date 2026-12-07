"""Manual release decisions, health assessment, and opt-in history alerts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def _add_alert_policy_options(command: argparse.ArgumentParser) -> None:
    """Keep live and replay policy arguments identical, without implicit files."""
    command.add_argument("--policy-file", type=Path, help="Versioned JSON alert policy")
    command.add_argument("--last", type=int, help="Recent assessments (1-1000); overrides policy")
    command.add_argument("--max-assessment-age-hours", type=float)
    command.add_argument("--alert-after-unhealthy", type=int)
    command.add_argument("--max-unhealthy-share-percent", type=float)
    command.add_argument("--max-missing-pay-increase-pp", type=float)
    command.add_argument("--max-cumulative-missing-pay-drift-pp", type=float)


def main(argv: list[str] | None = None) -> None:
    """Report active status or preview/apply one explicitly versioned decision."""
    parser = argparse.ArgumentParser(
        prog="data-platform-lab ons-pay-release",
        description="Review and optionally apply a pinned local ONS pay release decision.",
    )
    parser.add_argument("--data-root", type=Path, default=Path("../data"))
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("status", help="Validate and show active release history (read-only)")

    assess = actions.add_parser("assess", help="Check active health and advise on rollback")
    assess.add_argument("--max-source-age-days", type=int)
    assess.add_argument("--max-refresh-age-hours", type=float)
    assess.add_argument("--max-missing-pay-percent", type=float)
    assess.add_argument("--format", choices=("json", "prometheus"), default="json")
    assess.add_argument("--textfile", type=Path, help="Explicit atomic Prometheus textfile export")
    assess.add_argument(
        "--record", action="store_true", help="Explicitly archive this assessment as immutable JSON"
    )

    trends = actions.add_parser("trends", help="Read validated historical assessments")
    trends.add_argument("--last", type=int, default=50, help="Recent assessments (1-1000)")
    trends.add_argument("--generation", type=int, help="Restrict the time series to one release")
    trends.add_argument("--format", choices=("json", "csv"), default="json")

    alerts = actions.add_parser("alerts", help="Read-only history-based quality alert policies")
    _add_alert_policy_options(alerts)
    alerts.add_argument("--format", choices=("json", "prometheus"), default="json")
    alerts.add_argument("--textfile", type=Path, help="Explicit atomic Prometheus textfile export")

    replay = actions.add_parser("replay-alerts", help="Replay verified historical quality checks")
    _add_alert_policy_options(replay)
    replay.add_argument("--replay-last", type=int, default=50, help="Output checkpoints (1-1000)")
    replay.add_argument("--format", choices=("json", "csv"), default="json")

    compare_policies = actions.add_parser(
        "compare-alert-policies", help="Compare two policies at the same verified checkpoints"
    )
    compare_policies.add_argument("--baseline-policy-file", required=True, type=Path)
    compare_policies.add_argument("--candidate-policy-file", required=True, type=Path)
    compare_policies.add_argument(
        "--replay-last", type=int, default=50, help="Paired output checkpoints (1-1000)"
    )
    compare_policies.add_argument(
        "--gate-file", type=Path, help="Optional explicit comparison acceptance gate JSON"
    )
    compare_policies.add_argument("--format", choices=("json", "csv"), default="json")

    validate_policy = actions.add_parser(
        "validate-alert-policy", help="Validate a policy file without requiring a release"
    )
    validate_policy.add_argument("--policy-file", type=Path, required=True)

    validate_gate = actions.add_parser(
        "validate-alert-comparison-gate",
        help="Validate an acceptance gate without reading release history",
    )
    validate_gate.add_argument("--gate-file", type=Path, required=True)

    activate = actions.add_parser("activate", help="Preview or apply an exact candidate")
    activate.add_argument("--candidate-registry-commit", required=True)
    activate.add_argument("--candidate-source-sha256", required=True)
    activate.add_argument("--model-version", type=int, choices=(1,), default=1)
    activate.add_argument("--expected-generation", type=int, required=True)
    activate.add_argument("--reason", required=True)
    activate.add_argument("--bootstrap", action="store_true", help="Explicit first activation")
    activate.add_argument("--max-added-rows", type=int)
    activate.add_argument("--max-removed-rows", type=int)
    activate.add_argument("--max-revised-rows", type=int)
    activate.add_argument("--max-newly-missing-pay-rows", type=int)
    activate.add_argument("--max-missing-pay-increase-pp", type=float)
    activate.add_argument("--max-absolute-pay-revision-gbp", type=float)
    activate.add_argument("--apply", action="store_true", help="Write a reviewed decision")

    rollback = actions.add_parser("rollback", help="Preview or apply a prior active version")
    rollback.add_argument("--to-generation", type=int, required=True)
    rollback.add_argument("--expected-generation", type=int, required=True)
    rollback.add_argument("--reason", required=True)
    rollback.add_argument("--apply", action="store_true", help="Write a reviewed rollback")
    args = parser.parse_args(argv)
    if (
        args.action in {"assess", "alerts"}
        and args.textfile is not None
        and args.format != "prometheus"
    ):
        parser.error("--textfile requires --format prometheus")

    if args.action == "validate-alert-policy":
        # Pure policy validation needs neither an active release nor the
        # optional serving/database dependency.
        from data_platform_pipelines.ons_pay.monitoring.alert_policy import (
            AlertPolicyError,
            load_alert_policy,
        )

        try:
            policy = load_alert_policy(args.policy_file)
        except AlertPolicyError as exc:
            parser.error(str(exc))
        print(json.dumps({"policy": policy.to_dict(), "policy_sha256": policy.sha256}, indent=2))
        return

    if args.action == "validate-alert-comparison-gate":
        # Gate configuration is independent of the serving/database extra.
        from data_platform_pipelines.ons_pay.monitoring.alert_comparison_gate import (
            AlertComparisonGateError,
            load_alert_comparison_gate,
        )

        try:
            validated_gate = load_alert_comparison_gate(args.gate_file)
        except AlertComparisonGateError as exc:
            parser.error(str(exc))
        print(
            json.dumps(
                {"gate": validated_gate.to_dict(), "gate_sha256": validated_gate.sha256},
                indent=2,
            )
        )
        return

    # The optional serving dependency is loaded only when this command runs.
    try:
        from data_platform_pipelines.ons_pay.catalog import VintageKey
        from data_platform_pipelines.ons_pay.monitoring.alert_comparison import (
            compare_ons_pay_alert_policies,
            format_alert_policy_comparison_csv,
        )
        from data_platform_pipelines.ons_pay.monitoring.alert_comparison_gate import (
            AlertComparisonGateError,
            evaluate_alert_comparison_gate,
            load_alert_comparison_gate,
        )
        from data_platform_pipelines.ons_pay.monitoring.alert_policy import (
            AlertPolicy,
            AlertPolicyError,
            load_alert_policy,
        )
        from data_platform_pipelines.ons_pay.monitoring.history_alerts import (
            HistoryAlertError,
            evaluate_ons_pay_history_alerts,
            format_history_alerts_prometheus,
        )
        from data_platform_pipelines.ons_pay.monitoring.history_replay import (
            format_history_replay_csv,
            replay_ons_pay_history_alerts,
        )
        from data_platform_pipelines.ons_pay.monitoring.monitor import MonitorError
        from data_platform_pipelines.ons_pay.monitoring.release_health import (
            ReleaseHealthError,
            assess_ons_pay_release,
            format_release_prometheus,
        )
        from data_platform_pipelines.ons_pay.monitoring.release_history import (
            ReleaseHealthArchive,
            ReleaseHistoryError,
            format_trends_csv,
        )
        from data_platform_pipelines.ons_pay.release_store import ReleaseError, ReleaseStore
    except ModuleNotFoundError:
        parser.error("install the serving extra first: poetry install --extras serving")

    store = ReleaseStore(args.data_root)
    try:
        if args.action == "compare-alert-policies":
            baseline_policy = load_alert_policy(args.baseline_policy_file)
            candidate_policy = load_alert_policy(args.candidate_policy_file)
            gate = (
                load_alert_comparison_gate(args.gate_file) if args.gate_file is not None else None
            )
            comparison = compare_ons_pay_alert_policies(
                data_root=args.data_root,
                baseline=baseline_policy,
                candidate=candidate_policy,
                replay_last=args.replay_last,
            )
            gate_evaluation = (
                evaluate_alert_comparison_gate(report=comparison, gate=gate)
                if gate is not None
                else None
            )
            if args.format == "csv":
                print(format_alert_policy_comparison_csv(comparison), end="")
            else:
                body = comparison.to_dict()
                if gate_evaluation is not None:
                    body["acceptance_gate"] = gate_evaluation.to_dict()
                print(json.dumps(body, indent=2))
            if not comparison.points or (
                gate_evaluation is not None and gate_evaluation.status == "fail"
            ):
                raise SystemExit(1)
            return
        if args.action == "replay-alerts":
            base_policy = load_alert_policy(args.policy_file) if args.policy_file else AlertPolicy()
            effective = base_policy.with_overrides(
                last=args.last,
                max_assessment_age_hours=args.max_assessment_age_hours,
                alert_after_unhealthy=args.alert_after_unhealthy,
                max_unhealthy_share_percent=args.max_unhealthy_share_percent,
                max_missing_pay_increase_pp=args.max_missing_pay_increase_pp,
                max_cumulative_missing_pay_drift_pp=args.max_cumulative_missing_pay_drift_pp,
            )
            replay_report = replay_ons_pay_history_alerts(
                data_root=args.data_root, policy=effective, replay_last=args.replay_last
            )
            if args.format == "csv":
                print(format_history_replay_csv(replay_report), end="")
            else:
                print(json.dumps(replay_report.to_dict(), indent=2))
            if not replay_report.points:
                raise SystemExit(1)
            return
        if args.action == "alerts":
            policy = load_alert_policy(args.policy_file) if args.policy_file else AlertPolicy()
            alerts_report = evaluate_ons_pay_history_alerts(
                data_root=args.data_root,
                policy=policy,
                last=args.last,
                max_assessment_age_hours=args.max_assessment_age_hours,
                alert_after_unhealthy=args.alert_after_unhealthy,
                max_unhealthy_share_percent=args.max_unhealthy_share_percent,
                max_missing_pay_increase_pp=args.max_missing_pay_increase_pp,
                max_cumulative_missing_pay_drift_pp=args.max_cumulative_missing_pay_drift_pp,
            )
            if args.format == "prometheus":
                metrics = format_history_alerts_prometheus(alerts_report)
                if args.textfile is not None:
                    from data_platform_core.observability.textfile import (
                        TextfileExportError,
                        write_prometheus_textfile,
                    )

                    try:
                        write_prometheus_textfile(path=args.textfile, metrics=metrics)
                    except TextfileExportError as exc:
                        parser.error(str(exc))
                print(metrics, end="")
            else:
                print(json.dumps(alerts_report.to_dict(), indent=2))
            if alerts_report.status != "ok":
                raise SystemExit(1)
            return
        if args.action == "trends":
            trends_report = ReleaseHealthArchive(args.data_root).trends(
                last=args.last, generation=args.generation
            )
            if args.format == "csv":
                print(format_trends_csv(trends_report), end="")
            else:
                print(json.dumps(trends_report.to_dict(), indent=2))
            return
        if args.action == "assess":
            report = assess_ons_pay_release(
                data_root=args.data_root,
                max_source_age_days=args.max_source_age_days,
                max_refresh_age_hours=args.max_refresh_age_hours,
                max_missing_pay_percent=args.max_missing_pay_percent,
            )
            record_sha256 = (
                ReleaseHealthArchive(args.data_root).record(report) if args.record else None
            )
            if args.format == "prometheus":
                metrics = format_release_prometheus(report)
                if args.textfile is not None:
                    from data_platform_core.observability.textfile import (
                        TextfileExportError,
                        write_prometheus_textfile,
                    )

                    try:
                        write_prometheus_textfile(path=args.textfile, metrics=metrics)
                    except TextfileExportError as exc:
                        parser.error(str(exc))
                print(metrics, end="")
            else:
                body = report.to_dict()
                if record_sha256 is not None:
                    body["record_sha256"] = record_sha256
                print(json.dumps(body, indent=2))
            if report.active_monitor.status != "healthy":
                raise SystemExit(1)
            return
        if args.action == "status":
            state = store.status()
            print(json.dumps({"active": state.to_dict() if state is not None else None}, indent=2))
            return
        if args.action == "activate":
            candidate = VintageKey(
                args.model_version, args.candidate_registry_commit, args.candidate_source_sha256
            )
            limits = {
                "max_added_rows": args.max_added_rows,
                "max_removed_rows": args.max_removed_rows,
                "max_revised_rows": args.max_revised_rows,
                "max_newly_missing_pay_rows": args.max_newly_missing_pay_rows,
                "max_missing_pay_increase_pp": args.max_missing_pay_increase_pp,
                "max_absolute_pay_revision_gbp": args.max_absolute_pay_revision_gbp,
            }
            if args.apply:
                plan = store.activate(
                    candidate=candidate,
                    expected_generation=args.expected_generation,
                    reason=args.reason,
                    bootstrap=args.bootstrap,
                    **limits,
                )
            else:
                plan = store.plan_activate(
                    candidate=candidate,
                    expected_generation=args.expected_generation,
                    bootstrap=args.bootstrap,
                    **limits,
                )
        elif args.apply:
            plan = store.rollback(
                to_generation=args.to_generation,
                expected_generation=args.expected_generation,
                reason=args.reason,
            )
        else:
            plan = store.plan_rollback(
                to_generation=args.to_generation, expected_generation=args.expected_generation
            )
    except (
        ReleaseError,
        ReleaseHealthError,
        ReleaseHistoryError,
        HistoryAlertError,
        AlertPolicyError,
        AlertComparisonGateError,
        MonitorError,
    ) as exc:
        parser.error(str(exc))

    print(json.dumps(plan.to_dict(), indent=2))
    if not plan.eligible:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
