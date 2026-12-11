from __future__ import annotations

import ast
from pathlib import Path

SOURCE_ROOT = Path(__file__).parents[1] / "src"


def _source_paths() -> list[Path]:
    return sorted(SOURCE_ROOT.rglob("*.py"))


def _parse(source_path: Path) -> ast.Module:
    return ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))


def _qualified_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        owner = _qualified_name(node.value)
        return f"{owner}.{node.attr}" if owner is not None else node.attr
    return None


def _named_function(
    tree: ast.AST, name: str
) -> ast.FunctionDef | ast.AsyncFunctionDef:
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    raise AssertionError(f"No se encontró la función {name}")


def test_runtime_avoids_broad_exception_catches_and_finally_control_flow() -> None:
    violations: list[str] = []
    for source_path in _source_paths():
        tree = _parse(source_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.ExceptHandler):
                if node.type is None:
                    violations.append(f"bare except en {source_path}:{node.lineno}")
                elif isinstance(node.type, ast.Name) and node.type.id == "BaseException":
                    violations.append(f"BaseException capturada en {source_path}:{node.lineno}")
                if all(isinstance(statement, ast.Pass) for statement in node.body):
                    violations.append(f"except-pass prohibido en {source_path}:{node.lineno}")
            if isinstance(node, (ast.Try, ast.TryStar)):
                forbidden = (ast.Return, ast.Break, ast.Continue)
                if any(
                    isinstance(child, forbidden)
                    for statement in node.finalbody
                    for child in ast.walk(statement)
                ):
                    violations.append(
                        f"return/break/continue en finally en {source_path}:{node.lineno}"
                    )

    assert not violations, "Violaciones de manejo de excepciones:\n" + "\n".join(violations)


def test_custom_exceptions_inherit_exception_not_baseexception() -> None:
    source_path = SOURCE_ROOT / "vulcano_telemetry" / "exceptions.py"
    tree = _parse(source_path)
    classes = {
        node.name: node for node in tree.body if isinstance(node, ast.ClassDef)
    }
    assert classes, "No se encontraron excepciones de dominio"

    def inherits_exception(
        node: ast.ClassDef, seen: frozenset[str] = frozenset()
    ) -> bool:
        if node.name in seen:
            return False
        parents = seen | {node.name}
        for base in node.bases:
            if not isinstance(base, ast.Name):
                continue
            if base.id == "Exception":
                return True
            parent = classes.get(base.id)
            if parent is not None and inherits_exception(parent, parents):
                return True
        return False

    for name, node in classes.items():
        assert not any(
            isinstance(base, ast.Name) and base.id == "BaseException" for base in node.bases
        ), f"{name} hereda directamente de BaseException"
        assert inherits_exception(node), f"{name} no hereda de Exception"


def test_boto3_uses_configurable_localstack_endpoint() -> None:
    source_path = SOURCE_ROOT / "vulcano_telemetry" / "core_sqs.py"
    tree = _parse(source_path)
    get_client = _named_function(tree, "get_sqs_client")
    endpoint_assignments = [
        node
        for node in ast.walk(get_client)
        if isinstance(node, ast.Assign)
        and isinstance(node.value, ast.Name)
        and node.value.id == "endpoint_url"
        and any(
            isinstance(target, ast.Subscript)
            and isinstance(target.value, ast.Name)
            and target.value.id == "parameters"
            and isinstance(target.slice, ast.Constant)
            and target.slice.value == "endpoint_url"
            for target in node.targets
        )
    ]
    assert endpoint_assignments, "get_sqs_client debe propagar endpoint_url a boto3.client"

    core_sqs_class = next(
        node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "CoreSQS"
    )
    initializer = _named_function(core_sqs_class, "__init__")
    client_calls = [
        node
        for node in ast.walk(initializer)
        if isinstance(node, ast.Call) and _qualified_name(node.func) == "get_sqs_client"
    ]
    assert client_calls, "CoreSQS debe crear el cliente mediante get_sqs_client"
    assert all(
        call.args and _qualified_name(call.args[0]) == "settings.sqs_endpoint_url"
        for call in client_calls
    ), "CoreSQS debe usar el endpoint configurable de Settings"


def test_hmac_uses_raw_bytes_compare_digest_before_json_parsing() -> None:
    crypto_path = SOURCE_ROOT / "vulcano_telemetry" / "webhook_crypto.py"
    crypto_tree = _parse(crypto_path)
    assert any(
        isinstance(node, ast.Call) and _qualified_name(node.func) == "hmac.compare_digest"
        for node in ast.walk(crypto_tree)
    ), "La comparación HMAC debe usar hmac.compare_digest"

    receiver_path = SOURCE_ROOT / "vulcano_telemetry" / "webhook_receiver.py"
    receive_webhook = _named_function(_parse(receiver_path), "receive_webhook")
    verify_calls = [
        node
        for node in ast.walk(receive_webhook)
        if isinstance(node, ast.Call)
        and _qualified_name(node.func) == "asyncio.to_thread"
        and node.args
        and _qualified_name(node.args[0]) == "verify_signature"
    ]
    assert len(verify_calls) == 1, "receive_webhook debe verificar la firma una vez"
    verify_call = verify_calls[0]
    assert any(
        isinstance(argument, ast.Name) and argument.id == "raw_body"
        for argument in verify_call.args[1:]
    ), "verify_signature debe recibir los bytes crudos"

    parse_calls = [
        node
        for node in ast.walk(receive_webhook)
        if isinstance(node, ast.Call) and _qualified_name(node.func) == "parse_event"
    ]
    assert parse_calls, "receive_webhook debe parsear el evento después de autenticarlo"
    assert all(
        call.lineno > verify_call.lineno for call in parse_calls
    ), "El JSON debe parsearse después de verify_signature"
    json_calls = [
        node
        for node in ast.walk(receive_webhook)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "json"
    ]
    assert all(
        call.lineno > verify_call.lineno for call in json_calls
    ), ".json() no puede ejecutarse antes de verify_signature"


def test_log_disk_io_is_configured_through_queue_handler_and_listener() -> None:
    logging_path = SOURCE_ROOT / "vulcano_telemetry" / "logging_engine.py"
    configure_logging = _named_function(_parse(logging_path), "configure_logging")
    calls = [node for node in ast.walk(configure_logging) if isinstance(node, ast.Call)]
    queue_handler_calls = [
        node
        for node in calls
        if _qualified_name(node.func) in {"AsyncQueueHandler", "logging.handlers.QueueHandler"}
    ]
    listener_calls = [
        node for node in calls if _qualified_name(node.func) == "logging.handlers.QueueListener"
    ]
    assert queue_handler_calls, "Los loggers deben emitir mediante QueueHandler"
    assert listener_calls, "El archivo de log debe pertenecer a QueueListener"
    assert any(
        any(
            isinstance(argument, ast.Name) and argument.id == "file_handler"
            for argument in call.args
        )
        for call in listener_calls
    ), "QueueListener debe recibir el handler de archivo"
    assert any(
        _qualified_name(node.func) == "active_logger.addHandler"
        and any(
            isinstance(argument, ast.Name) and argument.id == "queue_handler"
            for argument in node.args
        )
        for node in calls
    ), "El logger activo debe recibir queue_handler"

    direct_file_handlers = {
        "GzipRotatingFileHandler",
        "logging.FileHandler",
        "logging.handlers.RotatingFileHandler",
        "logging.handlers.TimedRotatingFileHandler",
        "logging.handlers.WatchedFileHandler",
    }
    for source_path in _source_paths():
        if source_path == logging_path:
            continue
        for node in ast.walk(_parse(source_path)):
            if isinstance(node, ast.Call):
                assert _qualified_name(node.func) not in direct_file_handlers, (
                    f"Handler de archivo fuera de QueueListener en "
                    f"{source_path}:{node.lineno}"
                )


def test_log_timestamps_are_iso_8601_utc() -> None:
    logging_path = SOURCE_ROOT / "vulcano_telemetry" / "logging_engine.py"
    tree = _parse(logging_path)
    formatter_class = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "AsyncJSONFormatter"
    )
    format_method = _named_function(formatter_class, "format")
    calls = [node for node in ast.walk(format_method) if isinstance(node, ast.Call)]
    assert any(
        _qualified_name(node.func) == "datetime.fromtimestamp"
        and any(
            keyword.arg == "tz" and _qualified_name(keyword.value) == "timezone.utc"
            for keyword in node.keywords
        )
        for node in calls
    ), "El timestamp debe construirse con timezone.utc"
    assert any(
        isinstance(node.func, ast.Attribute) and node.func.attr == "isoformat" for node in calls
    ), "El timestamp debe serializarse con datetime.isoformat"
    assert any(
        isinstance(node.func, ast.Attribute)
        and node.func.attr == "replace"
        and len(node.args) == 2
        and all(isinstance(argument, ast.Constant) for argument in node.args)
        and node.args[0].value == "+00:00"
        and node.args[1].value == "Z"
        for node in calls
    ), "El timestamp ISO 8601 debe terminar en Z"
