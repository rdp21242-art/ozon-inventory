"""Anycubic Cloud -> Cloudflare Worker production event bridge.

Read-only integration: it never sends commands to a printer.
Uses Anycubic Cloud project history for durable completed-job ingestion; current printer state is polled separately.
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

import aiohttp
from anycubic_cloud_api import AnycubicAPI, AnycubicAuthMode

LOG = logging.getLogger("anycubic-bridge")
MODEL_MAP = {
    20024: "kobra3",    # Anycubic Kobra 3
    20027: "kobra3v2",  # Anycubic Kobra 3 V2
}


def required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Не задана переменная окружения {name}")
    return value


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def project_state(project: Any, printer: Any) -> str:
    """Track active printing and confirmed successful completion only."""
    available = bool(getattr(printer, "is_available", False))

    if project is None:
        return "idle" if available else "unknown"

    progress = int(getattr(project, "progress_percentage", 0) or 0)
    progress = max(0, min(100, progress))

    failed = bool(getattr(project, "print_failed", False))
    complete = bool(getattr(project, "print_complete", False))
    paused = bool(getattr(project, "print_is_paused", False))
    in_progress = bool(getattr(project, "print_in_progress", False))
    label = str(getattr(project, "print_status", "") or "").lower()

    # Canceled/failed jobs are not production results and must not be
    # reported as a printer failure. If Cloud says the printer is available,
    # treat it as idle; otherwise keep it unknown.
    if failed or label in {"cancelled", "canceled", "failed", "error", "aborted"}:
        return "idle" if available else "unknown"

    # Count completion only when Cloud confirms success AND progress is 100%.
    if progress >= 100 and (
        complete or label in {"complete", "completed", "finished", "finish", "done", "success"}
    ):
        return "completed"

    if paused or label in {"paused", "pause"}:
        return "paused"

    if in_progress:
        return "printing"

    return "idle" if available else "unknown"


async def post_event(session: aiohttp.ClientSession, worker_url: str, bridge_token: str, payload: dict[str, Any]) -> None:
    url = worker_url.rstrip("/") + "/api/printer/event"
    headers = {"X-Bridge-Token": bridge_token}
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            async with session.post(url, json=payload, headers=headers, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                raw = await resp.text()
                if resp.status >= 500 or resp.status == 429:
                    raise RuntimeError(f"Worker временно ответил HTTP {resp.status}: {raw[:300]}")
                if resp.status >= 400:
                    raise RuntimeError(f"Worker отклонил событие HTTP {resp.status}: {raw[:300]}")
                LOG.info("Worker принял событие: %s / %s / %s%%", payload["printer_id"], payload["state"], payload["progress"])
                return
        except Exception as exc:
            last_error = exc
            if attempt < 2:
                await asyncio.sleep(2 ** attempt)
    raise RuntimeError(f"Не удалось передать событие в Worker: {last_error}")


def project_finished_at(project: Any) -> str | None:
    """Return the Cloud finish/creation timestamp; unknown dates are rejected."""
    value = getattr(project, "finished_timestamp", None) or getattr(project, "created_timestamp", None)
    if value is None or value == "":
        return None
    try:
        if isinstance(value, datetime):
            dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        elif isinstance(value, (int, float)) or str(value).strip().replace(".", "", 1).isdigit():
            number = float(value)
            if number > 10_000_000_000:
                number /= 1000
            dt = datetime.fromtimestamp(number, tz=timezone.utc)
        else:
            raw = str(value).strip().replace("Z", "+00:00")
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    except (TypeError, ValueError, OverflowError, OSError):
        LOG.warning("Не удалось разобрать время задания Anycubic %s; задание пропущено", getattr(project, "id", "?"))
        return None


def slicer_weight(project: Any, job_id: str) -> float | None:
    """Extract only explicit gram-valued filament fields from the Cloud project."""
    weight_fields = (
        "slice_total_filament_used", "slice_total_filament_used_g",
        "slice_filament_used", "slice_filament_used_g",
        "total_filament_used", "total_filament_used_g",
        "filament_used_g", "filament_weight_g", "slice_weight_g",
    )
    for field in weight_fields:
        try:
            raw = getattr(project, field, None)
            if raw is None or raw == "":
                continue
            candidate = float(raw)
            if 0 < candidate < 10000:
                return round(candidate, 2)
        except (TypeError, ValueError, OverflowError):
            continue
    LOG.info("Для Cloud job %s вес слайсера не найден", job_id)
    return None


async def fetch_project_history(api: Any) -> list[Any]:
    """Read recent project-history pages; stop on empty/repeated page.

    list_all_projects() is available in Anycubic Cloud API 0.4.38. The bounded
    page count protects the bridge from an unexpectedly large account history.
    Re-reading pages is intentional: Worker uses a deterministic print ID and
    INSERT OR IGNORE, so retries/backfills cannot create duplicate receipts.
    """
    max_pages = max(1, min(20, int(os.getenv("HISTORY_PAGES", "10"))))
    projects: list[Any] = []
    seen: set[str] = set()
    previous_page_signature: tuple[str, ...] | None = None

    for page in range(1, max_pages + 1):
        batch = await api.list_all_projects(page=page)
        if isinstance(batch, dict):
            # raw_data=False should return AnycubicProject objects. Do not guess
            # at undocumented raw response keys; fail visibly instead.
            raise RuntimeError("list_all_projects вернул raw dict вместо списка проектов")
        if not isinstance(batch, list):
            raise RuntimeError(f"list_all_projects вернул неожиданный тип: {type(batch).__name__}")
        if not batch:
            break
        signature = tuple(str(getattr(x, "id", "")) for x in batch)
        if signature and signature == previous_page_signature:
            LOG.warning("Anycubic повторил страницу истории %s; прекращаю пагинацию", page)
            break
        previous_page_signature = signature
        new_on_page = 0
        for project in batch:
            project_id = str(getattr(project, "id", "") or "")
            if not project_id or project_id in seen:
                continue
            seen.add(project_id)
            projects.append(project)
            new_on_page += 1
        LOG.info("Anycubic: страница истории %s, проектов %s, новых %s", page, len(batch), new_on_page)
        if new_on_page == 0:
            break

    if len(projects) and len(projects) >= max_pages:
        LOG.info("История ограничена HISTORY_PAGES=%s; при необходимости лимит можно увеличить до 20", max_pages)
    return projects


async def collect_and_send(api: Any, session: aiohttp.ClientSession, worker_url: str, bridge_token: str) -> None:
    printers = await api.list_my_printers(ignore_init_errors=True)
    if not printers:
        raise RuntimeError("Anycubic Cloud вернул пустой список принтеров")

    printer_by_cloud_id: dict[str, tuple[Any, str, int, str]] = {}
    for printer in printers:
        machine_type = int(getattr(printer, "machine_type", 0) or 0)
        local_id = MODEL_MAP.get(machine_type)
        cloud_id = str(getattr(printer, "id", "") or "")
        name = getattr(printer, "name", None) or getattr(printer, "model", None) or f"printer-{cloud_id or '?'}"
        if not local_id:
            LOG.warning("Принтер не сопоставлен: %s (machine_type=%s, cloud_id=%s). Событие не отправлено.", name, machine_type, cloud_id or "?")
            continue
        printer_by_cloud_id[cloud_id] = (printer, local_id, machine_type, str(name))

    if not printer_by_cloud_id:
        raise RuntimeError("Не найдено ни одного принтера с поддерживаемой моделью 20024/20027")

    # 1. Durable backfill: read project history, not only the latest job.
    history_sent = 0
    history_failed = 0
    history_too_old = 0
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    try:
        history = await fetch_project_history(api)
        LOG.info("Anycubic: получено проектов из истории: %s", len(history))
    except Exception as exc:
        history = []
        LOG.exception("Не удалось получить историю проектов Anycubic; текущие состояния всё равно будут опрошены: %s", exc)

    for project in history:
        cloud_printer_id = str(getattr(project, "printer_id", "") or "")
        mapped = printer_by_cloud_id.get(cloud_printer_id)
        if not mapped:
            continue
        printer, local_id, machine_type, name = mapped
        progress = max(0, min(100, int(getattr(project, "progress_percentage", 0) or 0)))
        state = project_state(project, printer)
        # Only completed, non-failed, 100% jobs become receipts. History may
        # contain cancelled/failed/running jobs; those are never ingested.
        if state != "completed" or progress < 100:
            continue
        job_id = str(getattr(project, "id", "") or "")
        if not job_id:
            LOG.warning("Пропускаю завершённый проект без ID (принтер %s)", local_id)
            continue
        finished_at = project_finished_at(project)
        if not finished_at:
            LOG.info("Пропускаю задание %s: Anycubic не передал корректную дату", job_id)
            continue
        finished_dt = datetime.fromisoformat(finished_at.replace("Z", "+00:00"))
        if finished_dt < cutoff:
            history_too_old += 1
            continue
        file_name = str(getattr(project, "name", "") or "")[:240]
        payload = {
            "printer_id": local_id,
            "state": "completed",
            "progress": 100,
            "confirmed_success": True,
            "slicer_total_g": slicer_weight(project, job_id),
            "file_name": file_name,
            "job_id": job_id,
            "job_in_progress": False,
            "occurred_at": finished_at,
            "source": "anycubic-cloud-project-history",
            "cloud_printer_name": name[:120],
            "machine_type": machine_type,
            "cloud_printer_id": cloud_printer_id,
        }
        try:
            await post_event(session, worker_url, bridge_token, payload)
            history_sent += 1
        except Exception as exc:
            history_failed += 1
            LOG.exception("Не удалось передать историческую печать %s (%s): %s", job_id, local_id, exc)

    LOG.info("История Anycubic за последние 24 часа: отправлено %s, старых пропущено %s, ошибок доставки %s", history_sent, history_too_old, history_failed)

    # 2. Current live state: keep printer_state accurate after historical
    # events have been replayed. This does not create receipts for non-finished jobs.
    mapped_count = 0
    for printer, local_id, machine_type, name in printer_by_cloud_id.values():
        try:
            project = await api.get_latest_project(printer_id=printer.id)
        except Exception as exc:
            LOG.exception("Не удалось получить текущее задание принтера %s (%s): %s", name, local_id, exc)
            continue
        state = project_state(project, printer)
        progress = max(0, min(100, int(getattr(project, "progress_percentage", 0) or 0))) if project else 0
        file_name = str(getattr(project, "name", "") or "")[:240] if project else ""
        job_id = str(getattr(project, "id", "") or "") if project else f"{local_id}:idle"
        payload = {
            "printer_id": local_id,
            "state": state,
            "progress": progress,
            "confirmed_success": state == "completed" and progress >= 100,
            "slicer_total_g": slicer_weight(project, job_id) if project else None,
            "file_name": file_name,
            "job_id": job_id,
            "job_in_progress": state in {"printing", "paused"},
            "occurred_at": utc_now(),
            "source": "anycubic-cloud-live-state",
            "cloud_printer_name": name[:120],
            "machine_type": machine_type,
            "cloud_printer_id": str(getattr(printer, "id", "")),
        }
        try:
            await post_event(session, worker_url, bridge_token, payload)
            mapped_count += 1
        except Exception as exc:
            LOG.exception("Не удалось передать текущее состояние принтера %s (%s): %s", name, local_id, exc)

    if mapped_count == 0 and not history_sent:
        raise RuntimeError("Не удалось передать ни историю, ни текущее состояние принтеров. Проверь ошибки выше.")
    LOG.info("Опрос завершён: история=%s завершённых заданий; текущие состояния=%s из %s принтеров", history_sent, mapped_count, len(printer_by_cloud_id))

async def main() -> None:
    token = required("ANYCUBIC_TOKEN")
    worker_url = required("WORKER_URL")
    bridge_token = required("PRINTER_BRIDGE_TOKEN")
    poll_seconds = max(60, min(1200, int(os.getenv("POLL_SECONDS", "600"))))

    timeout = aiohttp.ClientTimeout(total=35, connect=15, sock_read=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        # The package uses the Slicer Next token and its own maintained auth
        # implementation. No token is printed to logs.
        api = AnycubicAPI(session=session, cookie_jar=session.cookie_jar)
        api.set_authentication(auth_token=token, auth_mode=AnycubicAuthMode.SLICER)
        LOG.info("Проверяю авторизацию Anycubic Cloud…")
        valid = await api.check_api_tokens()
        if not valid:
            raise RuntimeError("Anycubic Cloud не принял токен. Получи свежий токен Slicer Next и обнови ANYCUBIC_TOKEN в Railway.")
        LOG.info("Авторизация Anycubic Cloud успешна. Интервал опроса (POLL_SECONDS): %s сек.", poll_seconds)

        while True:
            started = asyncio.get_running_loop().time()
            try:
                await collect_and_send(api, session, worker_url, bridge_token)
            except Exception as exc:
                # Keep the process alive and retry next cycle. Do not log
                # request headers, token values, or the whole auth object.
                LOG.exception("Ошибка цикла опроса: %s", exc)
            elapsed = asyncio.get_running_loop().time() - started
            await asyncio.sleep(max(5, poll_seconds - elapsed))


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        LOG.info("Остановлено")
    except Exception as exc:
        LOG.error("Мост не запущен: %s", exc)
        raise
