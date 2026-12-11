<div align="center">

## 🎥 Defensa del proyecto

[![▶️ Ver los videos de defensa](https://img.shields.io/badge/%E2%96%B6%EF%B8%8F%20VER%20LOS%20VIDEOS%20DE%20DEFENSA-FF0000?style=for-the-badge&logo=googledrive&logoColor=white)](https://drive.google.com/drive/u/3/folders/1rDFdAHbBhI5RSkYE1CJYVVU0i8Wk5yF5)

**Demo en vivo · Arquitectura · Decisiones de diseño**

---

</div>

<div align="center">

# 🌋 Vulcano Pay

### TP-2 · Sistema de procesamiento de eventos

**Webhooks HMAC-SHA256 · AWS SQS · LocalStack · Observabilidad JSON**

![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![AWS SQS](https://img.shields.io/badge/Messaging-AWS%20SQS-FF9900?logo=amazonaws&logoColor=white)
![LocalStack](https://img.shields.io/badge/LocalStack-local-5D5FEF)
![HMAC](https://img.shields.io/badge/Security-HMAC--SHA256-6A5ACD)

</div>

Vulcano Pay recibe eventos de pago mediante webhooks, verifica su autenticidad y los encola para que un worker los entregue a un destino configurado. LocalStack emula SQS durante el desarrollo, mientras que los logs JSON se escriben de forma no bloqueante y se archivan comprimidos con Gzip.

## 🏦 Contexto de producción

Vulcano Pay es una plataforma financiera que notifica en tiempo real eventos de pago y liquidación a terceros —pasarelas de pago, bancos socios y clientes corporativos— mediante webhooks HTTP. En producción, **AWS SQS** desacopla la recepción de la emisión para absorber picos de tráfico sin perder notificaciones; en desarrollo y pruebas, **LocalStack** emula AWS en `http://localhost:4566` con las mismas colas.

| Componente | Responsabilidad |
|---|---|
| Receptor FastAPI | Valida HMAC-SHA256 sobre los bytes crudos del body y la ventana temporal contra replay; responde `202` solo después de encolar en `vulcano-events-queue`. |
| Dispatcher SQS | Hace long polling de la cola, firma los bytes exactos encolados, reemite al destino y elimina el mensaje solo tras un `2xx`. |
| Fallos y DLQ | Las entregas fallidas no se eliminan ni se reintentan en la aplicación: SQS las reentrega y al alcanzar `maxReceiveCount` pasan a `vulcano-events-dlq` por `RedrivePolicy`. Los mensajes venenosos siguen el mismo camino. Ante errores transitorios de **recepción** SQS, cada poller aplica backoff exponencial acotado (1 s, 2 s, 4 s… tope 30 s) y solo termina tras 5 fallos consecutivos; un `delete` fallido tras una entrega exitosa se registra y el mensaje se reentrega (al-least-once). |
| Respuestas | `202` aceptado, `401` firma o timestamp inválidos, `400` JSON inválido, `503` fallo al publicar en SQS. |
| Observabilidad | Logs JSON no bloqueantes con `QueueHandler`/`QueueListener` y rotación Gzip. |

El secreto HMAC se configura **solo** por entorno (`VULCANO_WEBHOOK_SECRET`); la CLI no acepta `--secret`.

## 🧭 Contenido

- [Contexto de producción](#-contexto-de-producción)
- [Arquitectura](#-arquitectura)
- [Contratos principales](#-contratos-principales)
- [Inicio rápido](#-inicio-rápido)
- [CLI](#-cli)
- [Configuración](#-configuración)
- [Pruebas y reproducción](#-pruebas-y-reproducción)
- [Roles de calidad y caos](#-roles-de-calidad-y-caos)
- [Estructura del proyecto](#-estructura-del-proyecto)
- [Alcance y mejora futura](#-alcance-y-mejora-futura)

## 🏗️ Arquitectura

```mermaid
flowchart LR
    Producer["Sistema emisor"] -->|POST /webhook<br/>body crudo + firma| Receiver["Receptor FastAPI"]
    Receiver -->|202 después de SendMessage| Queue[["SQS Standard<br/>vulcano-events-queue"]]
    Queue -->|Long Polling| Worker["Webhook Dispatcher"]
    Worker -->|POST firmado<br/>mismos bytes| Destination["Destino configurado"]
    Worker -->|Borrar solo tras éxito| Queue
    Queue -->|maxReceiveCount alcanzado| DLQ[["vulcano-events-dlq"]]
    Queue -.->|Fallo: no borrar<br/>SQS vuelve a entregar| Worker

    Receiver --> LogQueue[("QueueHandler")]
    Worker --> LogQueue
    LogQueue --> Listener["QueueListener"]
    Listener --> Logs["JSON rotado<br/>2 MiB · 3 archivos .gz"]
```

La separación entre el receptor y el worker permite aceptar la notificación sin realizar la entrega externa dentro de la misma solicitud HTTP. Boto3 es síncrono: sus llamadas se ejecutan en hilos de trabajo; `asyncio.TaskGroup` supervisa los pollers del dispatcher.

> **Nota sobre versiones:** `ExceptionGroup` y `except*` corresponden a **PEP 654** y requieren Python 3.11 o superior. **PEP 765** trata sobre `return`, `break` y `continue` dentro de `finally` (Python 3.14) y no está relacionado con el manejo de errores de este proyecto.

## 🔐 Contratos principales

| Componente | Contrato |
|---|---|
| Receptor | `POST /webhook`; verifica la firma antes de parsear el JSON. Devuelve `202` solo si SQS aceptó el mensaje. |
| Firma | `X-Webhook-Signature: t=<timestamp>,v1=<hex>`; HMAC-SHA256 sobre `f"{timestamp}.".encode() + raw_body`. |
| Evento | JSON con `event_id`, `event_type`, `occurred_at`, `trace_id` y `payload`. |
| SQS | Cola principal `vulcano-events-queue`, DLQ `vulcano-events-dlq`; atributos `TraceId`, `EventTopic` y `Timestamp`. |
| Worker | Hace un intento HTTP por recepción y borra el mensaje solo tras una respuesta exitosa. Si falla, lo deja para redelivery de SQS. |
| Logs | JSON UTC mediante `QueueHandler`/`QueueListener`; archivos de 2 MiB y hasta 3 respaldos Gzip con renombrado atómico. |

### Respuestas HTTP

| Situación | Respuesta |
|---|---:|
| Firma ausente/inválida o timestamp fuera de tolerancia | `401 Unauthorized` |
| JSON inválido o evento incompleto | `400 Bad Request` |
| Publicación exitosa en SQS | `202 Accepted` |
| Error al publicar en SQS | `503 Service Unavailable` |

### Ejemplo de evento

```json
{
  "event_id": "evt-1",
  "event_type": "payment.settled",
  "occurred_at": "2026-11-02T12:00:00Z",
  "trace_id": "trace-1",
  "payload": {
    "transaction_id": "tx-123",
    "amount": 350.00,
    "currency": "ARS"
  }
}
```

## 🚀 Inicio rápido

### 1. Preparar Python y configuración

Se recomienda Python 3.14, que es la versión objetivo de la rúbrica:

```bash
python3.14 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env
```

Editá `.env` y reemplazá `VULCANO_WEBHOOK_SECRET` por una clave local segura. La CLI no acepta `--secret`: el secreto se toma únicamente de `VULCANO_WEBHOOK_SECRET` en el entorno. El ejemplo incluye `test/test` únicamente para LocalStack; **no uses esos valores para AWS real**.

Exportá las variables en la terminal:

```bash
set -a
. ./.env
set +a
```

### 2. Iniciar LocalStack y crear las colas

Iniciá LocalStack en `http://localhost:4566`. El script requiere AWS CLI disponible en el `PATH` y configura la cola, la visibilidad y la política de redrive:

```bash
bash scripts/localstack_bootstrap.sh
```

Valores locales predeterminados: `VisibilityTimeout=30` segundos, `maxReceiveCount=5` y `WaitTimeSeconds=10`. La rúbrica no fija estos números; están documentados como valores del proyecto.

### 3. Iniciar los procesos

El receptor escucha por defecto en `0.0.0.0:8000`. El destino HTTP también debe estar activo en `VULCANO_DESTINATION_URL` (por defecto, `http://localhost:8080/webhook`). Ejecutá cada proceso en una terminal diferente:

```bash
PYTHONPATH=src .venv/bin/python -m app_operator start-dispatcher
```

```bash
PYTHONPATH=src .venv/bin/python -m app_operator start-receiver
```

Para comprobar la ayuda sin iniciar clientes ni servicios:

```bash
PYTHONPATH=src .venv/bin/python -m app_operator --help
```

## 🧰 CLI

| Subcomando | Uso |
|---|---|
| `produce-sqs` | Publica un evento validado directamente en SQS. No prueba la firma del receptor. |
| `start-receiver` | Inicia el servidor local `POST /webhook`. |
| `start-dispatcher` | Ejecuta los pollers SQS y envía los eventos al destino configurado. |

Ejemplo de publicación directa:

```bash
PYTHONPATH=src .venv/bin/python -m app_operator produce-sqs \
  --event-json '{"event_id":"evt-1","event_type":"payment.settled","occurred_at":"2026-11-02T12:00:00Z","trace_id":"trace-1","payload":{"transaction_id":"tx-123"}}'
```

Un emisor genera la firma así; `raw_body` debe contener exactamente los bytes que enviará:

```python
signature = generate_signature(secret, timestamp, raw_body)
header = f"t={timestamp},v1={signature}"
```

## ⚙️ Configuración

| Variable | Valor local | Propósito |
|---|---|---|
| `VULCANO_WEBHOOK_SECRET` | Requerida; reemplazar el placeholder | Clave HMAC. No se acepta como argumento CLI. |
| `VULCANO_SQS_ENDPOINT_URL` | `http://localhost:4566` | Endpoint de LocalStack. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `test` / `test` para LocalStack | Credenciales simuladas; remoto AWS usa el credential chain de Boto3. |
| `AWS_DEFAULT_REGION` | `us-east-1` | Región SQS. |
| `VULCANO_QUEUE_NAME` / `VULCANO_DLQ_NAME` | `vulcano-events-queue` / `vulcano-events-dlq` | Cola principal y DLQ. |
| `VULCANO_SQS_VISIBILITY_TIMEOUT_SECONDS` | `30` | Ventana antes de que un mensaje fallido vuelva a estar visible. |
| `VULCANO_SQS_MAX_RECEIVE_COUNT` | `5` | Umbral de redrive a la DLQ. |
| `VULCANO_RECEIVER_WAIT_TIME_SECONDS` | `10` | Long polling, válido entre 1 y 20 segundos. |
| `VULCANO_DESTINATION_URL` | `http://localhost:8080/webhook` | Destino fuera del mensaje SQS. |
| `VULCANO_TOLERANCE_SEC` | `300` | Tolerancia temporal de la firma. |
| `VULCANO_MAX_BODY_BYTES` | `1048576` | Tamaño máximo del body del webhook; se rechaza con `413` antes de autenticar. |
| `VULCANO_LOG_PATH` | `logs/vulcano_events.log` | Archivo activo de logs JSON. |

Las variables de cola y destino se validan antes de iniciar cada comando. Para destinos distintos por cliente, se debe resolver un identificador mediante configuración confiable; no se debe aceptar una URL arbitraria incluida en un evento.

## 📊 Observabilidad

Los logs se envían a disco exclusivamente a través de `QueueHandler` y `QueueListener`. Cada línea JSON incluye timestamp ISO 8601 UTC, nivel, evento, mensaje, proceso e hilo; agrega `TraceId`, `MessageId` y `WebhookId` cuando corresponda. Las excepciones se serializan recursivamente con sus grupos y notas.

El sistema **no registra** el body, secretos ni el valor utilizable de `X-Webhook-Signature`: registra la presencia literal del header en el campo `X-Webhook-Signature` con los valores `present` o `absent` (nunca el valor de la firma), junto con `signature_header_present` y `signature_valid`. Los logs rotan antes de superar los 2 MiB, conservan tres respaldos y comprimen cada archivo `.log.gz` mediante un temporal y un renombrado atómico.

## 🧪 Pruebas y reproducción

Todos los comandos se ejecutan desde la raíz del repositorio y asumen el entorno del [Inicio rápido](#-inicio-rápido). Para las pruebas con LocalStack, el servicio debe estar activo en `http://localhost:4566` con SQS habilitado.

### ⚡ Suite completa

```bash
.venv/bin/ruff check src tests
.venv/bin/pytest -q -m "not localstack"
```

Resultado esperado: `All checks passed!` y `110 passed, 3 deselected`. Los 3 deseleccionados son las pruebas que requieren LocalStack.

### 💥 Simulación de caos

Los tres casos offline no necesitan LocalStack: firma alterada, clave incorrecta y timestamp de una hora.

```bash
.venv/bin/pytest -v \
  tests/test_chaos.py::test_altered_signed_body_is_rejected_without_enqueue \
  tests/test_chaos.py::test_wrong_signing_key_is_rejected_without_enqueue \
  tests/test_chaos.py::test_one_hour_stale_signature_is_rejected_without_enqueue
```

Resultado esperado: `3 passed`. En los tres casos el receptor responde `401` y no publica en SQS.

La excepción interna `WebhookTimestampError` se verifica directamente con:

```bash
.venv/bin/pytest -v tests/test_webhook_crypto.py::test_rejects_old_and_future_timestamps
```

Resultado esperado: `2 passed`.

Para comprobar que una firma inválida y un timestamp vencido no se distinguen desde afuera:

```bash
.venv/bin/pytest -v tests/test_webhook_receiver.py::test_invalid_signature_and_stale_timestamp_responses_are_identical
```

Resultado esperado: `1 passed`.

### ☠️ Mensaje venenoso y DLQ

La prueba de DLQ es opt-in y requiere LocalStack. Si no lo tenés corriendo, podés levantarlo con Docker:

```bash
docker run --rm -d --name vulcano-localstack \
  -p 4566:4566 \
  -e SERVICES=sqs \
  localstack/localstack:latest

curl -fsS http://localhost:4566/_localstack/health
```

Asegurate de tener exportadas las variables de `.env` (`set -a; . ./.env; set +a`). La prueba usa `VULCANO_WEBHOOK_SECRET`, `VULCANO_SQS_ENDPOINT_URL` y credenciales `test/test`; no hace falta ejecutar `scripts/localstack_bootstrap.sh` porque el fixture crea colas aisladas.

```bash
VULCANO_RUN_LOCALSTACK_TESTS=1 .venv/bin/pytest -v -m localstack \
  tests/test_chaos.py::test_poison_sqs_message_is_left_for_localstack_dlq_redrive
```

Resultado esperado con LocalStack activo: `1 passed`. El fixture usa `maxReceiveCount=1` y `visibility_timeout=0`; el mensaje inválido no se borra y SQS lo deriva a la DLQ. Si LocalStack no está disponible, la prueba falla visiblemente; no se silencia el error.

### 🔍 Validación forense

```bash
.venv/bin/pytest -v tests/test_forensic_log.py
```

Resultado esperado: `3 passed`. La suite descomprime el `.log.gz`, parsea el JSON y valida:

- timestamp ISO 8601 UTC;
- `TraceId`, `MessageId` y `WebhookId`;
- el campo literal `X-Webhook-Signature` con `present`/`absent`;
- `signature_header_present` y `signature_valid`;
- la excepción anidada sin filtrar mensajes ni trazas;
- que el valor de la firma, el secreto y el body crudo no aparezcan;
- los defaults de rotación: 2 MiB y 3 respaldos.

<details>
<summary>Ver demo en vivo del archivo <code>.log.gz</code></summary>

```bash
PYTHONPATH=src .venv/bin/python - <<'PY'
import gzip
import json
import logging
import tempfile
from pathlib import Path

from vulcano_telemetry.logging_engine import configure_logging

log_path = Path(tempfile.mkdtemp()) / "defense.log"
logger = logging.getLogger("defense-forensic")
runtime = configure_logging(
    str(log_path), max_bytes=1, backup_count=3, logger=logger
)
try:
    logger.error(
        "delivery receipt failed",
        extra={
            "event": "delivery_receipt_failed",
            "TraceId": "trace-defense",
            "MessageId": "message-defense",
            "WebhookId": "webhook-defense",
            "signature_header_present": True,
            "signature_valid": False,
        },
    )
    logger.info("force rotation", extra={"event": "rotation_triggered"})
finally:
    runtime.close()

archive_path = log_path.with_name(log_path.name + ".1.gz")
with gzip.open(archive_path, "rt", encoding="utf-8") as archive:
    record = json.loads(archive.readline())

print("Archivo:", archive_path)
print("Timestamp UTC:", record["timestamp"])
print("TraceId:", record["TraceId"])
print("MessageId:", record["MessageId"])
print("X-Webhook-Signature:", record["X-Webhook-Signature"])
print("signature_valid:", record["signature_valid"])
PY
```

Salida esperada:

```text
Archivo: /tmp/.../defense.log.1.gz
Timestamp UTC: 2026-...Z
TraceId: trace-defense
MessageId: message-defense
X-Webhook-Signature: present
signature_valid: False
```

</details>

### ✅ Resumen de resultados

| Comando | Resultado esperado |
|---|---|
| `ruff check src tests` | `All checks passed!` |
| `pytest -q -m "not localstack"` | `110 passed, 3 deselected` |
| Caos offline (3 tests) | `3 passed` |
| `test_rejects_old_and_future_timestamps` | `2 passed` |
| Test anti-oráculo | `1 passed` |
| DLQ con LocalStack | `1 passed` |
| `tests/test_forensic_log.py` | `3 passed` |

## 🧪 Roles de calidad y caos

### Ingeniero de Simulación de Caos y Pruebas Forenses

**Simulación de caos (`tests/test_chaos.py`)**

- Firma alterada y clave incorrecta: respuesta `401 Unauthorized`, sin publicar en SQS.
- Timestamp de hace una hora: `401 Unauthorized`; internamente se lanza `WebhookTimestampError`.
- Mensaje venenoso: no se elimina; SQS lo reentrega y lo deriva a `vulcano-events-dlq` por `RedrivePolicy`.
- La prueba de DLQ es opt-in (`VULCANO_RUN_LOCALSTACK_TESTS=1`) y usa colas aisladas con `maxReceiveCount=1` para que el redrive sea rápido; el default local documentado sigue siendo `5`.

**Validación forense (`tests/test_forensic_log.py`)**

- Descomprime `.log.gz` y valida timestamp UTC, `TraceId`, `MessageId`, `WebhookId`, `signature_header_present`, `signature_valid` y la presencia de `X-Webhook-Signature` (`present`/`absent`).
- Confirma que el valor de `X-Webhook-Signature`, el secreto y el body crudo no aparecen en el log.
- La consigna permite responder `401` o `403` para firma inválida o timestamp vencido; este contrato eligió `401` para ambos casos.
- Los comandos exactos para reproducir estos escenarios están en [Pruebas y reproducción](#-pruebas-y-reproducción).

## ✅ Cumplimiento de consigna (§3)

La auditoría estática recorre `src/**/*.py` y se complementa con las pruebas offline de comportamiento. El guard de excepciones se ejecuta sobre todo el código y no se relaja para ocultar hallazgos.

| Criterio | Implementación y evidencia | Guard test |
|---|---|---|
| Excepciones seguras | Las excepciones de dominio heredan de `Exception` (`vulcano_telemetry/exceptions.py`) y no hay `except` bare, capturas directas de `BaseException` ni bloques `except: pass`. | `test_runtime_avoids_broad_exception_catches_and_finally_control_flow`; `test_custom_exceptions_inherit_exception_not_baseexception` |
| PEP 765 | El guard recorre todos los `finally` y rechaza `return`, `break` y `continue`; la auditoría no encontró ocurrencias. | `test_runtime_avoids_broad_exception_catches_and_finally_control_flow` |
| Endpoint LocalStack configurable | `Settings.sqs_endpoint_url` se carga desde `VULCANO_SQS_ENDPOINT_URL` (`config.py`) y llega a `boto3.client` mediante `get_sqs_client` (`core_sqs.py`). | `test_boto3_uses_configurable_localstack_endpoint` |
| HMAC sobre bytes crudos | `receive_webhook` verifica `raw_body` antes de `parse_event` (`webhook_receiver.py`); la comparación usa `hmac.compare_digest` (`webhook_crypto.py`). | `test_hmac_uses_raw_bytes_compare_digest_before_json_parsing` |
| I/O de logs desacoplado | El logger recibe `AsyncQueueHandler`; `QueueListener` posee el handler de archivo (`logging_engine.py`). Ningún otro módulo instancia handlers de archivo directamente. | `test_log_disk_io_is_configured_through_queue_handler_and_listener` |
| Fecha ISO 8601 UTC | `AsyncJSONFormatter` usa `datetime.fromtimestamp(..., tz=timezone.utc)`, `isoformat` y sufijo `Z` (`logging_engine.py`). | `test_log_timestamps_are_iso_8601_utc` |

## 🗂️ Estructura del proyecto

```text
src/
├── app_operator.py              # Punto de entrada CLI
└── vulcano_telemetry/
    ├── __init__.py              # API pública del paquete
    ├── app_operator.py          # Coordinación y manejo de ExceptionGroup
    ├── config.py                # Configuración de entorno
    ├── core_sqs.py              # Productor, consumidor y DLQ Boto3
    ├── dispatcher.py            # Long polling y envío HTTP
    ├── event_schema.py          # Validación del evento sin reserializar el body
    ├── exceptions.py            # Excepciones semánticas
    ├── logging_engine.py        # Logging JSON asíncrono y Gzip
    ├── sanitizer.py             # Validadores CLI/configuración
    ├── webhook_crypto.py        # HMAC-SHA256 y timestamp
    └── webhook_receiver.py      # Receptor FastAPI
tests/
├── test_chaos.py
├── test_forensic_log.py
└── ...
```

## 💡 Alcance y mejora futura

Esta entrega sigue la consigna: los reintentos y la DLQ son responsabilidad de SQS; no se agrega un loop de reintentos en la aplicación ni un store SQLite de idempotencia. Como SQS Standard ofrece entrega *at-least-once*, un mismo `event_id` puede llegar más de una vez.

**Mejora posible, no implementada:** pedir al destino que deduplique usando `event_id` como clave de idempotencia. Sería valioso para notificaciones de pago porque reduce efectos duplicados; requiere soporte en cada destino y no convierte por sí solo una llamada HTTP externa en una operación *exactly-once*. Los detalles están en [la especificación](docs/requirements.md).
