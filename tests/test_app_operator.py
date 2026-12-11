from __future__ import annotations

import argparse

import pytest

import app_operator as top_level_app_operator
from vulcano_telemetry import app_operator


def test_help_does_not_load_settings_or_start_runtime(monkeypatch, capsys) -> None:
    def unexpected(*args, **kwargs):
        raise AssertionError("--help must not initialize runtime resources")

    monkeypatch.setattr(app_operator.Settings, "from_env", unexpected)
    monkeypatch.setattr(app_operator, "configure_logging", unexpected)
    monkeypatch.setattr(app_operator, "CoreSQS", unexpected)

    with pytest.raises(SystemExit) as result:
        app_operator.main(["--help"])

    assert result.value.code == 0
    output = capsys.readouterr()
    assert "produce-sqs" in output.out
    assert "start-receiver" in output.out
    assert "start-dispatcher" in output.out
    assert output.err == ""


def test_help_is_in_spanish_and_keeps_identifiers(capsys) -> None:
    with pytest.raises(SystemExit) as result:
        app_operator.main(["--help"])

    assert result.value.code == 0
    output = capsys.readouterr()
    assert "uso:" in output.out
    assert "argumentos posicionales" in output.out
    assert "opciones" in output.out
    assert "produce-sqs" in output.out
    assert "start-receiver" in output.out
    assert "start-dispatcher" in output.out


def test_missing_subcommand_error_is_in_spanish(capsys) -> None:
    with pytest.raises(SystemExit) as result:
        app_operator.main([])

    assert result.value.code == 2
    assert "se requiere un subcomando" in capsys.readouterr().err


def test_unknown_subcommand_error_is_in_spanish(capsys) -> None:
    with pytest.raises(SystemExit) as result:
        app_operator.main(["subcomando-inexistente"])

    assert result.value.code == 2
    assert "subcomando inválido" in capsys.readouterr().err


def test_package_does_not_shadow_common_standard_library_modules() -> None:
    module_names = {
        "asyncio",
        "http",
        "json",
        "logging",
        "queue",
        "time",
        "typing",
    }
    package_names = {
        "app_operator",
        "config",
        "core_sqs",
        "dispatcher",
        "event_schema",
        "exceptions",
        "logging_engine",
        "sanitizer",
        "webhook_crypto",
        "webhook_receiver",
    }

    assert package_names.isdisjoint(module_names)


def test_required_top_level_entrypoint_delegates_to_package_cli() -> None:
    assert top_level_app_operator.main is app_operator.main


def test_operator_module_reexports_dispatch_webhook() -> None:
    from vulcano_telemetry.app_operator import dispatch_webhook
    from vulcano_telemetry.dispatcher import dispatch_webhook as dispatcher_dispatch_webhook

    assert dispatch_webhook is dispatcher_dispatch_webhook
    assert callable(dispatch_webhook)


def test_cli_accepts_values_validated_by_sanitizers() -> None:
    parser = app_operator.build_parser()

    args = parser.parse_args(
        [
            "start-dispatcher",
            "--queue",
            "vulcano-events-queue",
            "--dlq",
            "vulcano-events-dlq",
            "--sqs-endpoint",
            "http://localhost:4566",
            "--wait-time",
            "10",
            "--url",
            "https://collector.example/webhook",
        ]
    )

    assert args.queue == "vulcano-events-queue"
    assert args.dlq == "vulcano-events-dlq"
    assert args.sqs_endpoint == "http://localhost:4566"
    assert args.wait_time == 10
    assert args.url == "https://collector.example/webhook"


@pytest.mark.parametrize(
    "arguments",
    [
        ["produce-sqs", "--queue", "cola-invalida"],
        ["produce-sqs", "--dlq", "no-es-dlq"],
        ["start-dispatcher", "--wait-time", "0"],
        ["start-dispatcher", "--url", "ftp://collector.example/webhook"],
    ],
)
def test_cli_rejects_values_rejected_by_sanitizers(arguments, capsys) -> None:
    parser = app_operator.build_parser()

    with pytest.raises(SystemExit) as result:
        parser.parse_args(arguments)

    assert result.value.code == 2
    assert "error:" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["start-receiver", "start-dispatcher"])
def test_cli_rejects_secret_argument(command, capsys) -> None:
    parser = app_operator.build_parser()

    with pytest.raises(SystemExit) as result:
        parser.parse_args([command, "--secret", "offline-test-secret"])

    assert result.value.code == 2
    assert "error:" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["start-receiver", "start-dispatcher"])
def test_subcommand_help_does_not_offer_secret(command, capsys) -> None:
    with pytest.raises(SystemExit) as result:
        app_operator.main([command, "--help"])

    assert result.value.code == 0
    output = capsys.readouterr()
    assert "--secret" not in output.out


def test_cli_overrides_are_passed_to_settings_environment(monkeypatch) -> None:
    monkeypatch.setenv("VULCANO_QUEUE_NAME", "vulcano-env-queue")
    monkeypatch.setenv("VULCANO_WEBHOOK_SECRET", "environment-secret")
    args = argparse.Namespace(
        queue="vulcano-cli-queue",
        dlq="vulcano-cli-dlq",
        sqs_endpoint="http://localhost:4566",
        secret="offline-test-secret",
        wait_time=7,
        url="https://collector.example/webhook",
    )

    environment = app_operator._environment_with_cli_overrides(args)

    assert environment["VULCANO_QUEUE_NAME"] == "vulcano-cli-queue"
    assert environment["VULCANO_DLQ_NAME"] == "vulcano-cli-dlq"
    assert environment["VULCANO_SQS_ENDPOINT_URL"] == "http://localhost:4566"
    assert environment["VULCANO_WEBHOOK_SECRET"] == "environment-secret"
    assert environment["VULCANO_RECEIVER_WAIT_TIME_SECONDS"] == "7"
    assert environment["VULCANO_DESTINATION_URL"] == "https://collector.example/webhook"
