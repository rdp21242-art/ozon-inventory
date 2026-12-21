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


async def fetch_project_history(api: Any, cutoff: datetime) -> list[Any]:
    """Fetch only recent projects from newest-first Anycubic history pages.

    Pages are requested only after an explicit user command. Once a complete
    page contains only dated projects older than the 24-hour cutoff, pagination
    stops and no older pages are requested. Unknown dates do not trigger an
    early stop because a newer project cannot safely be ruled out.
    """
    max_pages = max(1, min(20, int(os.getenv("HISTORY_PAGES", "10"))))
    projects: list[Any] = []
    seen: set[str] = set()
    previous_page_signature: tuple[str, ...] | None = None
    reached_cutoff = False

    for page in range(1, max_pages + 1):
        batch = await api.list_all_projects(page=page)
        if isinstance(batch, dict):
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
        page_has_recent = False
        page_has_unknown_date = False
        for project in batch:
            project_id = str(getattr(project, "id", "") or "")
            if not project_id or project_id in seen:
                continue
            seen.add(project_id)
            finished_at = project_finished_at(project)
            if not finished_at:
                page_has_unknown_date = True
                continue
            finished_dt = datetime.fromisoformat(finished_at.replace("Z", "+00:00"))
            if finished_dt >= cutoff:
                projects.append(project)
                new_on_page += 1
                page_has_recent = True
        LOG.info("Anycubic: страница истории %s, проектов в окне 24 ч %s из %s", page, new_on_page, len(batch))
        if new_on_page == 0 and not page_has_unknown_date:
            reached_cutoff = True
            LOG.info("Anycubic: достигнута граница 24 часов; следующие страницы не запрашиваются")
            break
        if len(seen) and new_on_page == 0 and page_has_unknown_date:
            LOG.warning("Anycubic: на странице есть проекты без даты; продолжаю ограниченную пагинацию")

    if not reached_cutoff and page == max_pages and projects:
        LOG.warning("История ограничена HISTORY_PAGES=%s; достигнут лимит страниц до границы 24 часов", max_pages)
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

    # Current live state is polled independently of the manual history backfill.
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

    if mapped_count == 0:
        raise RuntimeError("Не удалось передать текущее состояние принтеров. Проверь ошибки выше.")
    LOG.info("Опрос состояния завершён: %s из %s принтеров", mapped_count, len(printer_by_cloud_id))
    return mapped_count

async def fetch_history_command(session: aiohttp.ClientSession, worker_url: str, bridge_token: str) -> dict[str, Any] | None:
    url = worker_url.rstrip('/') + '/api/printer/history/next'
    async with session.get(url, headers={'X-Bridge-Token': bridge_token}, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        raw = await resp.text()
        if resp.status >= 400:
            raise RuntimeError(f'Worker history queue HTTP {resp.status}: {raw[:300]}')
        data = await resp.json()
        return data.get('request') if isinstance(data, dict) else None


async def finish_history_command(session: aiohttp.ClientSession, worker_url: str, bridge_token: str,
                                 request_id: str, status: str, projects_found: int,
                                 events_sent: int, error: str | None = None) -> None:
    url = worker_url.rstrip('/') + '/api/printer/history/complete'
    payload = {'request_id': request_id, 'status': status, 'projects_found': projects_found,
               'events_sent': events_sent, 'error': (error or '')[:500]}
    async with session.post(url, json=payload, headers={'X-Bridge-Token': bridge_token},
                            timeout=aiohttp.ClientTimeout(total=20)) as resp:
        raw = await resp.text()
        if resp.status >= 400:
            raise RuntimeError(f'Worker history completion HTTP {resp.status}: {raw[:300]}')


async def process_history_request(api: Any, session: aiohttp.ClientSession, worker_url: str,
                                  bridge_token: str, request: dict[str, Any]) -> None:
    request_id = str(request.get('id') or '')
    projects_found = 0
    events_sent = 0
    try:
        printers = await api.list_my_printers(ignore_init_errors=True)
        printer_by_cloud_id: dict[str, tuple[Any, str, int, str]] = {}
        for printer in printers or []:
            machine_type = int(getattr(printer, 'machine_type', 0) or 0)
            local_id = MODEL_MAP.get(machine_type)
            cloud_id = str(getattr(printer, 'id', '') or '')
            name = getattr(printer, 'name', None) or getattr(printer, 'model', None) or f'printer-{cloud_id or "?"}'
            if local_id:
                printer_by_cloud_id[cloud_id] = (printer, local_id, machine_type, str(name))
        if not printer_by_cloud_id:
            raise RuntimeError('Не найдены поддерживаемые принтеры Anycubic Kobra 3 / Kobra 3 V2.')

        cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
        history = await fetch_project_history(api, cutoff)
        # fetch_project_history already stops at the 24-hour boundary; keep this final guard too.
        for project in history:
            projects_found += 1
            cloud_printer_id = str(getattr(project, 'printer_id', '') or '')
            mapped = printer_by_cloud_id.get(cloud_printer_id)
            if not mapped:
                continue
            printer, local_id, machine_type, name = mapped
            progress = max(0, min(100, int(getattr(project, 'progress_percentage', 0) or 0)))
            if project_state(project, printer) != 'completed' or progress < 100:
                continue
            job_id = str(getattr(project, 'id', '') or '')
            if not job_id:
                continue
            finished_at = project_finished_at(project)
            if not finished_at:
                continue
            finished_dt = datetime.fromisoformat(finished_at.replace('Z', '+00:00'))
            if finished_dt < cutoff:
                continue
            payload = {
                'printer_id': local_id, 'state': 'completed', 'progress': 100,
                'confirmed_success': True, 'slicer_total_g': slicer_weight(project, job_id),
                'file_name': str(getattr(project, 'name', '') or '')[:240], 'job_id': job_id,
                'job_in_progress': False, 'occurred_at': finished_at,
                'source': 'anycubic-cloud-project-history', 'cloud_printer_name': name[:120],
                'machine_type': machine_type, 'cloud_printer_id': cloud_printer_id,
            }
            await post_event(session, worker_url, bridge_token, payload)
            events_sent += 1
        await finish_history_command(session, worker_url, bridge_token, request_id, 'completed', projects_found, events_sent)
        LOG.info('Ручная загрузка истории за 24 часа завершена: проектов проверено %s, событий отправлено %s', projects_found, events_sent)
    except Exception as exc:
        LOG.exception('Ошибка ручной загрузки истории Anycubic (%s): %s', request_id, exc)
        await finish_history_command(session, worker_url, bridge_token, request_id, 'failed', projects_found, events_sent, str(exc))


async def history_command_loop(api: Any, session: aiohttp.ClientSession, worker_url: str,
                               bridge_token: str, poll_seconds: int = 15) -> None:
    while True:
        try:
            request = await fetch_history_command(session, worker_url, bridge_token)
            if request:
                if str(request.get('request_type') or 'history') == 'refresh':
                    request_id = str(request.get('id') or '')
                    try:
                        sent = await collect_and_send(api, session, worker_url, bridge_token)
                        await finish_history_command(session, worker_url, bridge_token, request_id, 'completed', sent or 0, sent or 0)
                        LOG.info("Ручное обновление статусов завершено: отправлено состояний %s", sent or 0)
                    except Exception as exc:
                        LOG.exception("Ручное обновление статусов не удалось: %s", exc)
                        await finish_history_command(session, worker_url, bridge_token, request_id, 'failed', 0, 0, str(exc))
                else:
                    await process_history_request(api, session, worker_url, bridge_token, request)
        except Exception as exc:
            LOG.warning('Проверка команды ручной истории не удалась: %s', exc)
        await asyncio.sleep(poll_seconds)


async def printer_state_loop(api: Any, session: aiohttp.ClientSession, worker_url: str,
                             bridge_token: str, poll_seconds: int) -> None:
    while True:
        started = asyncio.get_running_loop().time()
        try:
            await collect_and_send(api, session, worker_url, bridge_token)
        except Exception as exc:
            LOG.exception('Ошибка опроса состояния принтеров: %s', exc)
        elapsed = asyncio.get_running_loop().time() - started
        await asyncio.sleep(max(5, poll_seconds - elapsed))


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

        LOG.info('История Anycubic автоматически не загружается. Команды ручного обновления проверяются раз в 15 секунд.')
        await asyncio.gather(
            printer_state_loop(api, session, worker_url, bridge_token, poll_seconds),
            history_command_loop(api, session, worker_url, bridge_token, 15),
        )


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
