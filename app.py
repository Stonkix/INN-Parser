"""
app.py — Flask веб-интерфейс для парсера ИНН ФНС
Запуск: python app.py
Открыть: http://localhost:5000
"""

import os
import io
import threading
import time
import sqlite3
import queue
import shutil

from flask import Flask, render_template, request, jsonify, send_file
from werkzeug.utils import secure_filename

# Импортируем логику парсера и загрузчика
import sys
sys.path.insert(0, os.path.dirname(__file__))

from dump_only_parser import (
    fns_connect, enrich_from_fns, egrul_get_status,
    save_results, load_processed_inns, is_valid_inn,
    Stats, FNS_DB, OUTPUT_FILE
)
from fns_loader import (
    db_connect as fns_db_connect,
    create_tables, DATASETS, LOADER_MAP,
    resolve_dataset_url, extract_date, build_download_candidates, HTTP_HEADERS,
    set_parse_progress_callback
)

import requests as req_lib
import pandas as pd

app = Flask(__name__)
FNS_DUMPS_DIR = "fns_dumps"
os.makedirs(FNS_DUMPS_DIR, exist_ok=True)
app.config["UPLOAD_FOLDER"] = "uploads"
app.config["MAX_CONTENT_LENGTH"] = 50 * 1024 * 1024  # 50 MB

os.makedirs("uploads", exist_ok=True)

# ── Глобальное состояние задач ────────────────────────────────────────────

_parse_job = {
    "running": False,
    "total": 0,
    "done": 0,
    "found": 0,
    "not_found": 0,
    "start_time": None,
    "use_egrul": True,
    "source_mode": "both",
    "delay_mode": "standard",
    "egrul_delay": 2.0,
    "extra_output_dir": "",
    "log": [],
    "error": None,
    "finished": False,
    "output_file": None,
}
_parse_lock = threading.Lock()

_dump_job = {
    "running": False,
    "datasets": {},   # key -> {"status": "idle|loading|done|error", "date": str, "rows": int}
    "log": [],
    "error": None,
}
_dump_lock = threading.Lock()
_picker_lock = threading.Lock()


def _log_parse(msg: str, level: str = "info"):
    with _parse_lock:
        _parse_job["log"].append({"t": time.strftime("%H:%M:%S"), "msg": msg, "level": level})
        if len(_parse_job["log"]) > 200:
            _parse_job["log"] = _parse_job["log"][-200:]


def _log_dump(msg: str, level: str = "info"):
    with _dump_lock:
        _dump_job["log"].append({"t": time.strftime("%H:%M:%S"), "msg": msg, "level": level})
        if len(_dump_job["log"]) > 200:
            _dump_job["log"] = _dump_job["log"][-200:]


# ── Инициализация статусов дампов ─────────────────────────────────────────

def _init_dump_statuses():
    try:
        if not os.path.exists(FNS_DB):
            for key, ds in DATASETS.items():
                _dump_job["datasets"][key] = {"status": "empty", "date": extract_date(ds["url"]), "rows": 0, "label": ds["label"], "download_pct": 0, "downloaded_mb": 0, "total_mb": 0, "parse_rows": 0, "parse_pct": 0}
            return
        con = sqlite3.connect(FNS_DB)
        for key, ds in DATASETS.items():
            table = ds["table"]
            try:
                row = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                cnt = row[0] if row else 0
            except Exception:
                cnt = 0
            _dump_job["datasets"][key] = {
                "status": "done" if cnt > 0 else "empty",
                "date": extract_date(ds["url"]),
                "rows": cnt,
                "label": ds["label"],
                "download_pct": 0,
                "downloaded_mb": 0,
                "total_mb": 0,
                "parse_rows": 0,
                "parse_pct": 0,
            }
        con.close()
    except Exception as e:
        for key, ds in DATASETS.items():
            _dump_job["datasets"][key] = {"status": "empty", "date": extract_date(ds["url"]), "rows": 0, "label": ds["label"], "parse_rows": 0, "parse_pct": 0}


_init_dump_statuses()


# ── Парсинг ИНН (фоновый поток) ───────────────────────────────────────────

def _normalize_source_mode(raw: str | None) -> str | None:
    if not raw:
        return None
    value = raw.strip().lower()
    aliases = {
        "both": "both",
        "all": "both",
        "dumps": "dumps",
        "dump": "dumps",
        "site": "site",
        "fns_site": "site",
        "fns-site": "site",
    }
    return aliases.get(value)


def _run_parse(filepath: str, source_mode: str, output_file: str, egrul_delay: float, extra_output_dir: str | None):
    global _parse_job
    fns_con = None
    egrul_session = None
    try:
        use_dumps = source_mode in ("dumps", "both")
        use_site = source_mode in ("site", "both")

        if use_dumps:
            fns_con = fns_connect()
            if fns_con is None:
                with _parse_lock:
                    _parse_job["error"] = "fns_data.db не найдена. Сначала обновите дампы ФНС или выберите режим site."
                    _parse_job["running"] = False
                    _parse_job["finished"] = True
                return
            _log_parse("fns_data.db подключена", "ok")
        else:
            _log_parse("Режим dumps отключён: работаем только по сайту ФНС", "info")

        ext = os.path.splitext(filepath)[1].lower()
        if ext in (".xlsx", ".xls"):
            df_input = pd.read_excel(filepath, dtype=str)
        else:
            df_input = pd.read_csv(filepath, dtype=str)

        col = None
        for c in df_input.columns:
            if c.strip().lstrip("\ufeff").upper() in ("ИНН", "INN", "ИНН ЮЛ", "ИНН ИП"):
                col = c
                break
        if col is None:
            with _parse_lock:
                _parse_job["error"] = f"Колонка ИНН не найдена. Колонки в файле: {list(df_input.columns)}"
                _parse_job["running"] = False
                _parse_job["finished"] = True
            if fns_con is not None:
                fns_con.close()
                fns_con = None
            return

        all_inns = df_input[col].dropna().str.strip().unique().tolist()
        invalid = [i for i in all_inns if not is_valid_inn(i)]
        all_inns = [i for i in all_inns if is_valid_inn(i)]

        if invalid:
            _log_parse(f"Невалидных ИНН: {len(invalid)} — пропускаем", "warn")

        processed = load_processed_inns(output_file)
        to_process = [i for i in all_inns if i not in processed]

        with _parse_lock:
            _parse_job["total"] = len(to_process)

        _log_parse(f"Уникальных ИНН: {len(all_inns)}, уже обработано: {len(processed)}, осталось: {len(to_process)}", "info")

        if not to_process:
            _log_parse("Все ИНН уже обработаны!", "ok")
            with _parse_lock:
                _parse_job["running"] = False
                _parse_job["finished"] = True
            if fns_con is not None:
                fns_con.close()
                fns_con = None
            return

        egrul_session = req_lib.Session() if use_site else None
        if use_site:
            _log_parse("Режим сайта ФНС (ЕГРЮЛ) включён", "ok")
        else:
            _log_parse("Режим сайта ФНС отключён", "info")

        results = []
        BATCH_SAVE = 500
        EGRUL_DELAY = egrul_delay

        for inn in to_process:
            with _parse_lock:
                if not _parse_job["running"]:
                    break

            row = {"inn": inn}
            if use_dumps and fns_con is not None:
                row = enrich_from_fns(inn, fns_con)

            if use_site and egrul_session is not None:
                egrul_data = egrul_get_status(inn, egrul_session)
                row.update(egrul_data)
                time.sleep(EGRUL_DELAY)

            found = len(row) > 1
            results.append(row)

            with _parse_lock:
                _parse_job["done"] += 1
                if found:
                    _parse_job["found"] += 1
                else:
                    _parse_job["not_found"] += 1
                done_now = _parse_job["done"]

            if done_now % 50 == 0:
                _log_parse(f"Обработано {done_now}/{len(to_process)}", "info")

            if len(results) >= BATCH_SAVE:
                save_results(results, output_file)
                results = []

        if results:
            save_results(results, output_file)

        with _parse_lock:
            final_found = _parse_job["found"]
            final_nf = _parse_job["not_found"]

        _log_parse(f"Готово! Найдено: {final_found}, не найдено: {final_nf}. Файл: {output_file}", "ok")

    except Exception as e:
        _log_parse(f"Ошибка: {e}", "error")
        with _parse_lock:
            _parse_job["error"] = str(e)
    finally:
        if egrul_session:
            egrul_session.close()
        if fns_con is not None:
            fns_con.close()
        if extra_output_dir:
            try:
                target_dir = os.path.abspath(extra_output_dir)
                os.makedirs(target_dir, exist_ok=True)
                src = os.path.abspath(output_file)
                if os.path.exists(src):
                    dst = os.path.join(target_dir, os.path.basename(src))
                    shutil.copy2(src, dst)
                    _log_parse(f"Копия результата сохранена: {dst}", "ok")
            except Exception as e:
                _log_parse(f"Не удалось сохранить копию результата: {e}", "warn")
        with _parse_lock:
            _parse_job["running"] = False
            _parse_job["finished"] = True
            _parse_job["output_file"] = output_file


# ── Обновление дампов (фоновый поток) ────────────────────────────────────

def _download_with_progress(url: str, key: str, label: str) -> bytes:
    """Скачивает ZIP, пишет прогресс в _dump_job, сохраняет файл в fns_dumps/."""
    import urllib.request as ulr

    filename = url.split("/")[-1]
    save_path = os.path.join(FNS_DUMPS_DIR, filename)

    chunk_size = 256 * 1024  # 256 KB
    buf = io.BytesIO()

    req = ulr.Request(url, headers=HTTP_HEADERS)
    with ulr.urlopen(req, timeout=180) as resp:
        total = int(resp.headers.get("Content-Length", 0))
        downloaded = 0

        with _dump_lock:
            _dump_job["datasets"][key]["total_mb"] = round(total / 1024 / 1024, 1) if total else 0
            _dump_job["datasets"][key]["downloaded_mb"] = 0
            _dump_job["datasets"][key]["download_pct"] = 0

        while True:
            chunk = resp.read(chunk_size)
            if not chunk:
                break
            buf.write(chunk)
            downloaded += len(chunk)

            pct = int(downloaded / total * 100) if total else 0
            with _dump_lock:
                _dump_job["datasets"][key]["download_pct"] = pct
                _dump_job["datasets"][key]["downloaded_mb"] = round(downloaded / 1024 / 1024, 1)

    # Сохраняем zip на диск
    zip_bytes = buf.getvalue()
    try:
        with open(save_path, "wb") as f:
            f.write(zip_bytes)
        _log_dump(f"Сохранён: fns_dumps/{filename}", "info")
    except Exception as e:
        _log_dump(f"Не удалось сохранить zip: {e}", "warn")

    return zip_bytes


def _run_dump_update(keys_to_update: list):
    con = None
    producer = None
    task_queue = queue.Queue(maxsize=2)
    sentinel = object()
    try:
        con = fns_db_connect()
        create_tables(con)

        def producer_worker():
            for key in keys_to_update:
                with _dump_lock:
                    if not _dump_job["running"]:
                        break
                if key not in DATASETS:
                    _log_dump(f"Неизвестный ключ дампа: {key}", "warn")
                    continue

                ds = DATASETS[key]
                dataset_id = ds.get("dataset_id", "")
                fallback_url = ds["url"]

                with _dump_lock:
                    _dump_job["datasets"][key]["status"] = "resolving"
                    _dump_job["datasets"][key]["download_pct"] = 0
                    _dump_job["datasets"][key]["parse_rows"] = 0
                    _dump_job["datasets"][key]["parse_pct"] = 0

                _log_dump(f"Получаем актуальную ссылку: {ds['label']}", "info")
                actual_url, meta_version = resolve_dataset_url(dataset_id, fallback_url)

                if actual_url != fallback_url:
                    _log_dump(f"↳ Новая ссылка: {actual_url.split('/')[-1]}", "ok")
                else:
                    _log_dump("↳ Используем ссылку из конфига (meta.json недоступен)", "warn")

                with _dump_lock:
                    _dump_job["datasets"][key]["status"] = "loading"
                    if meta_version:
                        _dump_job["datasets"][key]["date"] = meta_version

                try:
                    last_error = None
                    used_url = actual_url
                    zip_bytes = None
                    for cand_url in build_download_candidates(dataset_id, actual_url, fallback_url):
                        try:
                            if cand_url != actual_url:
                                _log_dump(f"↳ retry ссылка: {cand_url.split('/')[-1]}", "warn")
                            used_url = cand_url
                            zip_bytes = _download_with_progress(cand_url, key, ds["label"])
                            last_error = None
                            break
                        except Exception as e:
                            last_error = e
                            continue

                    if zip_bytes is None:
                        raise last_error or RuntimeError("Не удалось скачать дамп")

                    with _dump_lock:
                        _dump_job["datasets"][key]["status"] = "queued"
                        _dump_job["datasets"][key]["download_pct"] = 100

                    task_queue.put((key, ds, zip_bytes, used_url, meta_version))
                except Exception as e:
                    with _dump_lock:
                        _dump_job["datasets"][key]["status"] = "error"
                    _log_dump(f"Ошибка {ds['label']}: {e}", "error")
                    continue

            task_queue.put(sentinel)

        producer = threading.Thread(target=producer_worker, daemon=True)
        producer.start()

        while True:
            item = task_queue.get()
            if item is sentinel:
                break
            key, ds, zip_bytes, used_url, meta_version = item
            with _dump_lock:
                _dump_job["datasets"][key]["status"] = "parsing"
                _dump_job["datasets"][key]["parse_rows"] = 0
                _dump_job["datasets"][key]["parse_pct"] = 0

            def parse_progress(records_count: int, percent: int, _k=key):
                with _dump_lock:
                    if _k in _dump_job["datasets"]:
                        _dump_job["datasets"][_k]["parse_rows"] = records_count
                        _dump_job["datasets"][_k]["parse_pct"] = percent

            try:
                _log_dump(f"Парсинг XML: {ds['label']}", "info")
                set_parse_progress_callback(parse_progress)
                loader = LOADER_MAP[ds["loader"]]
                loader(zip_bytes, con)
                set_parse_progress_callback(None)

                row = con.execute(f"SELECT COUNT(*) FROM {ds['table']}").fetchone()
                cnt = row[0] if row else 0

                with _dump_lock:
                    _dump_job["datasets"][key]["status"] = "done"
                    _dump_job["datasets"][key]["rows"] = cnt
                    _dump_job["datasets"][key]["parse_rows"] = cnt
                    _dump_job["datasets"][key]["parse_pct"] = 100
                    _dump_job["datasets"][key]["date"] = meta_version or extract_date(used_url)

                _log_dump(f"✓ {ds['label']}: {cnt:,} записей", "ok")
            except Exception as e:
                set_parse_progress_callback(None)
                with _dump_lock:
                    _dump_job["datasets"][key]["status"] = "error"
                _log_dump(f"Ошибка {ds['label']}: {e}", "error")

        _log_dump("Все дампы обновлены", "ok")

    except Exception as e:
        _log_dump(f"Критическая ошибка: {e}", "error")
    finally:
        set_parse_progress_callback(None)
        if producer is not None and producer.is_alive():
            producer.join(timeout=1.0)
        if con is not None:
            con.close()
        with _dump_lock:
            _dump_job["running"] = False


# ── HTTP маршруты ──────────────────────────────────────────────────────────

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/fs/pick-folder", methods=["POST"])
def pick_folder():
    # Открывает системный диалог выбора папки на машине, где запущен Flask.
    try:
        with _picker_lock:
            import tkinter as tk
            from tkinter import filedialog

            root = tk.Tk()
            root.withdraw()
            try:
                root.attributes("-topmost", True)
            except Exception:
                pass
            folder = filedialog.askdirectory(title="Выберите папку для выгрузки результата")
            root.destroy()

        if not folder:
            return jsonify({"error": "Папка не выбрана"}), 400
        return jsonify({"ok": True, "path": folder})
    except Exception as e:
        return jsonify({"error": f"Не удалось открыть диалог выбора папки: {e}"}), 500


@app.route("/api/parse/start", methods=["POST"])
def parse_start():
    global _parse_job
    with _parse_lock:
        if _parse_job["running"]:
            return jsonify({"error": "Парсинг уже запущен"}), 400

    if "file" not in request.files:
        return jsonify({"error": "Файл не передан"}), 400

    file = request.files["file"]
    if not file.filename:
        return jsonify({"error": "Файл не выбран"}), 400

    raw_source_mode = request.form.get("source_mode")
    source_mode = _normalize_source_mode(raw_source_mode)
    if raw_source_mode and source_mode is None:
        return jsonify({"error": "Некорректный source_mode. Допустимо: dumps, site, both"}), 400
    if source_mode is None:
        # Обратная совместимость со старым чекбоксом use_egrul
        use_egrul = request.form.get("use_egrul", "1") == "1"
        source_mode = "both" if use_egrul else "dumps"
    use_egrul = source_mode in ("site", "both")
    output_name = request.form.get("output", "results_fns.xlsx")
    extra_output_dir = (request.form.get("extra_output_dir", "") or "").strip()
    delay_mode = (request.form.get("delay_mode", "standard") or "standard").strip().lower()
    if delay_mode not in ("standard", "fast"):
        return jsonify({"error": "Некорректный delay_mode. Допустимо: standard, fast"}), 400
    egrul_delay = 1.0 if delay_mode == "fast" else 2.0

    filename = secure_filename(file.filename)
    filepath = os.path.join(app.config["UPLOAD_FOLDER"], filename)
    file.save(filepath)

    with _parse_lock:
        _parse_job = {
            "running": True,
            "total": 0,
            "done": 0,
            "found": 0,
            "not_found": 0,
            "start_time": time.time(),
            "use_egrul": use_egrul,
            "source_mode": source_mode,
            "delay_mode": delay_mode,
            "egrul_delay": egrul_delay,
            "extra_output_dir": extra_output_dir,
            "log": [],
            "error": None,
            "finished": False,
            "output_file": None,
        }

    t = threading.Thread(target=_run_parse, args=(filepath, source_mode, output_name, egrul_delay, extra_output_dir), daemon=True)
    t.start()

    return jsonify({"ok": True})


@app.route("/api/parse/stop", methods=["POST"])
def parse_stop():
    with _parse_lock:
        _parse_job["running"] = False
    return jsonify({"ok": True})


@app.route("/api/parse/status")
def parse_status():
    with _parse_lock:
        data = dict(_parse_job)
        data["log"] = list(data["log"])
    return jsonify(data)


@app.route("/api/parse/download")
def parse_download():
    with _parse_lock:
        outfile = _parse_job.get("output_file") or OUTPUT_FILE
    if os.path.exists(outfile):
        return send_file(os.path.abspath(outfile), as_attachment=True)
    return jsonify({"error": "Файл не найден"}), 404


@app.route("/api/dumps/status")
def dumps_status():
    with _dump_lock:
        return jsonify({
            "running": _dump_job["running"],
            "datasets": dict(_dump_job["datasets"]),
            "log": list(_dump_job["log"]),
        })


@app.route("/api/dumps/update", methods=["POST"])
def dumps_update():
    with _dump_lock:
        if _dump_job["running"]:
            return jsonify({"error": "Обновление уже запущено"}), 400

    body = request.get_json(silent=True) or {}
    keys = body.get("keys") or list(DATASETS.keys())
    force_update = bool(body.get("force", False))
    if not isinstance(keys, list):
        return jsonify({"error": "keys должен быть массивом"}), 400
    keys = [k for k in keys if isinstance(k, str)]
    invalid_keys = [k for k in keys if k not in DATASETS]
    if invalid_keys:
        return jsonify({"error": f"Неизвестные ключи: {', '.join(invalid_keys)}"}), 400

    # Предварительная проверка актуальности (до запуска фонового обновления)
    if not force_update:
        up_to_date = []
        for key in keys:
            ds = DATASETS[key]
            latest_url, _ = resolve_dataset_url(ds.get("dataset_id", ""), ds["url"])
            latest_date = extract_date(latest_url)
            with _dump_lock:
                current_date = (_dump_job["datasets"].get(key, {}) or {}).get("date", "")
                current_status = (_dump_job["datasets"].get(key, {}) or {}).get("status", "")
            if latest_date and current_date and latest_date == current_date and current_status == "done":
                up_to_date.append({"key": key, "label": ds["label"], "date": latest_date})

        if up_to_date:
            return jsonify({
                "need_confirm": True,
                "message": "Некоторые выбранные дампы уже актуальны. Обновить принудительно?",
                "up_to_date": up_to_date,
            })

    with _dump_lock:
        _dump_job["running"] = True
        _dump_job["log"] = []
        _dump_job["error"] = None
        for key in keys:
            if key in _dump_job["datasets"]:
                _dump_job["datasets"][key]["status"] = "queued"
                _dump_job["datasets"][key]["parse_rows"] = 0
                _dump_job["datasets"][key]["parse_pct"] = 0

    t = threading.Thread(target=_run_dump_update, args=(keys,), daemon=True)
    t.start()

    return jsonify({"ok": True})


if __name__ == "__main__":
    print("ФНС Парсер → http://localhost:5000")
    app.run(debug=False, host="0.0.0.0", port=5000)
