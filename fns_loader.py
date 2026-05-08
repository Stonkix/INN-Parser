"""
fns_loader.py — загрузка открытых данных ФНС в SQLite для обогащения результатов парсера
──────────────────────────────────────────────────────────────────────────────────────────
Запуск: python fns_loader.py
Данные сохраняются в fns_data.db (SQLite), парсер подхватывает их автоматически.

Наборы:
  62 — Доходы и расходы (бухотчётность)
  63 — Уплаченные налоги
  64 — Задолженность по налогам
  68 — Среднесписочная численность
  59 — Специальные налоговые режимы
  30 — Реестр МСП
"""

import os
import io
import sys
import json
import argparse
import re
from datetime import datetime
import sqlite3
import zipfile
import urllib.request
from xml.etree import ElementTree as ET

from rich.console import Console
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn, DownloadColumn, TransferSpeedColumn
from rich.panel import Panel
from rich.prompt import Confirm

console = Console()

FNS_DB = "fns_data.db"

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept": "*/*",
}

_PARSE_PROGRESS_CALLBACK = None


def set_parse_progress_callback(callback):
    """
    callback(records_count: int, percent: int) -> None
    Используется UI-слоем для live-прогресса XML-парсинга.
    """
    global _PARSE_PROGRESS_CALLBACK
    _PARSE_PROGRESS_CALLBACK = callback

DATASETS = {
    "revexp": {
        "label": "62 — Доходы и расходы (бухотчётность)",
        "url":   "https://file.nalog.ru/opendata/7707329152-revexp/data-20251225-structure-20180110.zip",
        "dataset_id": "7707329152-revexp",
        "table": "fns_revexp",
        "loader": "load_revexp",
    },
    "paytax": {
        "label": "63 — Уплаченные налоги",
        "url":   "https://file.nalog.ru/opendata/7707329152-paytax/data-20260401-structure-20180110.zip",
        "dataset_id": "7707329152-paytax",
        "table": "fns_paytax",
        "loader": "load_paytax",
    },
    "debtam": {
        "label": "64 — Задолженность по налогам",
        "url":   "https://file.nalog.ru/opendata/7707329152-debtam/data-20260325-structure-20181201.zip",
        "dataset_id": "7707329152-debtam",
        "table": "fns_debtam",
        "loader": "load_debtam",
    },
    "sshr": {
        "label": "68 — Среднесписочная численность",
        "url":   "https://file.nalog.ru/opendata/7707329152-sshr2019/data-20260401-structure-20200408.zip",
        "dataset_id": "7707329152-sshr2019",
        "table": "fns_sshr",
        "loader": "load_sshr",
    },
    "snr": {
        "label": "59 — Специальные налоговые режимы",
        "url":   "https://file.nalog.ru/opendata/7707329152-snr/data-20260325-structure-20230425.zip",
        "dataset_id": "7707329152-snr",
        "table": "fns_snr",
        "loader": "load_snr",
    },
    "rsmp": {
        "label": "30 — Реестр МСП",
        "url":   "https://file.nalog.ru/opendata/7707329152-rsmp/data-10042026-structure-10062025.zip",
        "dataset_id": "7707329152-rsmp",
        "table": "fns_rsmp",
        "loader": "load_rsmp",
    },
    "snrip": {
        "label": "59ИП — Спецрежимы ИП",
        "url":   "https://file.nalog.ru/opendata/7707329152-snrip/data-20260325-structure-20241025.zip",
        "dataset_id": "7707329152-snrip",
        "table": "fns_snrip",
        "loader": "load_snrip",
    },
}

DATASET_KEYS = list(DATASETS.keys())


# ── DDL ───────────────────────────────────────────────────────────────────

DDL = {
    # 62: Документ → СведНП[@ИННЮЛ] + СведДохРасх[@СумДоход, @СумРасход]
    "fns_revexp": """
        CREATE TABLE IF NOT EXISTS fns_revexp (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,   -- ДатаСост документа
            income      REAL,   -- СумДоход — сумма доходов
            expense     REAL    -- СумРасход — сумма расходов
        )
    """,
    # 63: Документ → СведНП[@ИННЮЛ] + СвУплСумНал[@НаимНалог, @СумУплНал] (много строк → суммируем)
    "fns_paytax": """
        CREATE TABLE IF NOT EXISTS fns_paytax (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,
            tax_total   REAL    -- сумма всех уплаченных налогов и сборов
        )
    """,
    # 64: Документ → СведНП[@ИННЮЛ] + СведНедоим[@НаимНалог, @СумНедНалог, @СумПени, @СумШтраф, @ОбщСумНедоим]
    "fns_debtam": """
        CREATE TABLE IF NOT EXISTS fns_debtam (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,
            debt_total  REAL,   -- итого ОбщСумНедоим по всем налогам
            debt_tax    REAL,   -- итого СумНедНалог
            debt_pen    REAL,   -- итого СумПени
            debt_fine   REAL    -- итого СумШтраф
        )
    """,
    # 68: Документ → СведНП[@ИННЮЛ] + СведССЧР[@КолРаб]
    "fns_sshr": """
        CREATE TABLE IF NOT EXISTS fns_sshr (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,
            employees   INTEGER -- КолРаб — среднесписочная численность
        )
    """,
    # 59: Документ → СведНП[@ИННЮЛ] + СведСНР[@ПризнЕСХН, @ПризнУСН, @ПризнАУСН, @ПризнСРП]
    "fns_snr": """
        CREATE TABLE IF NOT EXISTS fns_snr (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,
            usn         INTEGER DEFAULT 0,  -- ПризнУСН
            ausn        INTEGER DEFAULT 0,  -- ПризнАУСН (автоматизированная УСН)
            eshn        INTEGER DEFAULT 0,  -- ПризнЕСХН
            srp         INTEGER DEFAULT 0   -- ПризнСРП (соглашение о разделе продукции)
        )
    """,
    # 59ИП: Документ[@ДатаСост] → СведНП[@ИННФЛ] + СведСНР[@ПризнСНР] (1-5, несколько строк)
    "fns_snrip": """
        CREATE TABLE IF NOT EXISTS fns_snrip (
            inn         TEXT PRIMARY KEY,
            date_doc    TEXT,
            usn         INTEGER DEFAULT 0,
            eshn        INTEGER DEFAULT 0,
            ausn        INTEGER DEFAULT 0,
            psn         INTEGER DEFAULT 0,
            srp         INTEGER DEFAULT 0
        )
    """,
    # 30: Документ[@КатСубМСП, @ДатаВклМСП, @ССЧР] → ОргВклМСП[@ИННЮЛ] или ИПВклМСП[@ИННФЛ]
    "fns_rsmp": """
        CREATE TABLE IF NOT EXISTS fns_rsmp (
            inn         TEXT PRIMARY KEY,
            category    TEXT,   -- КатСубМСП: 1=МИКРО, 2=МАЛОЕ, 3=СРЕДНЕЕ
            org_type    TEXT,   -- ЮЛ / ИП
            name        TEXT,   -- НаимОрг / ФИО ИП
            region_code TEXT,   -- КодРегион из СведМН
            okved       TEXT,   -- КодОКВЭД из СвОКВЭД/СвОКВЭДОсн
            included_dt TEXT,   -- ДатаВклМСП
            employees   INTEGER -- ССЧР (если есть в реестре МСП)
        )
    """,
}


# ── Подключение к БД ──────────────────────────────────────────────────────

def db_connect() -> sqlite3.Connection:
    con = sqlite3.connect(FNS_DB)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA cache_size=-64000")  # 64 MB
    return con


def create_tables(con: sqlite3.Connection, rebuild: bool = False):
    """Создаёт таблицы; при rebuild=True пересоздаёт с нуля."""
    if rebuild:
        for table in DDL:
            con.execute(f"DROP TABLE IF EXISTS {table}")
    for ddl in DDL.values():
        con.execute(ddl)
    con.commit()


def table_has_data(con: sqlite3.Connection, table: str) -> bool:
    try:
        row = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        return row[0] > 0
    except Exception:
        return False


def _open_url(url: str, timeout: int = 20):
    req = urllib.request.Request(url, headers=HTTP_HEADERS)
    return urllib.request.urlopen(req, timeout=timeout)


def _parse_data_token(token: str):
    """Пытается разобрать токен даты (YYYYMMDD или DDMMYYYY)."""
    if not token or len(token) != 8 or not token.isdigit():
        return None
    for fmt in ("%Y%m%d", "%d%m%Y"):
        try:
            return datetime.strptime(token, fmt).date()
        except ValueError:
            continue
    return None


def extract_date(url: str) -> str:
    """Вытаскивает дату из URL вида data-XXXXXXXX-... с валидацией."""
    m = re.search(r"data-(\d{8})", url)
    if m:
        dt = _parse_data_token(m.group(1))
        if dt:
            return dt.strftime("%d.%m.%Y")
    return "—"


def _url_date_key(url: str) -> int:
    m = re.search(r"data-(\d{8})", url)
    if m:
        dt = _parse_data_token(m.group(1))
        if dt:
            return int(dt.strftime("%Y%m%d"))
    return 0


def _normalize_version(value: str) -> str:
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", value or "")
    if m:
        return f"{m.group(3)}.{m.group(2)}.{m.group(1)}"
    return value or ""


def _extract_zip_candidates(text: str, dataset_id: str) -> list[str]:
    """
    Достаёт кандидаты ZIP-архивов для конкретного dataset_id из текста (HTML/JSON).
    """
    if not text:
        return []
    pattern = rf"https?://(?:file|data)\.nalog\.ru/opendata/{re.escape(dataset_id)}/data-[^\"'\s<>]+?\.zip"
    urls = re.findall(pattern, text, flags=re.IGNORECASE)
    # Сохраняем порядок, убираем дубли
    seen = set()
    out = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def _resolve_from_dataset_page(dataset_id: str, timeout: int = 20) -> tuple[str, str]:
    """
    Fallback: парсит HTML-страницу набора данных и ищет data-*.zip ссылки.
    """
    page_urls = (
        f"https://www.nalog.gov.ru/opendata/{dataset_id}/",
        f"https://www.nalog.gov.ru/rn77/opendata/{dataset_id}/",
        f"https://www.nalog.gov.ru/opendata/{dataset_id}/print/",
        f"https://www.nalog.gov.ru/rn77/opendata/{dataset_id}/print/",
        f"https://nalog.gov.ru/opendata/{dataset_id}/",
    )
    for page_url in page_urls:
        try:
            with _open_url(page_url, timeout=timeout) as resp:
                html = resp.read().decode("utf-8", errors="ignore")

            candidates = _extract_zip_candidates(html, dataset_id)
            if candidates:
                candidates.sort(key=_url_date_key, reverse=True)
                return candidates[0], extract_date(candidates[0])
        except Exception:
            continue
    return "", ""


def resolve_dataset_url(dataset_id: str, fallback_url: str, timeout: int = 20) -> tuple[str, str]:
    """
    Возвращает актуальную ссылку ZIP из meta.json.
    Сначала пробует file.nalog.ru, потом data.nalog.ru. При ошибке — fallback.
    """
    for host in ("file.nalog.ru", "data.nalog.ru"):
        meta_url = f"https://{host}/opendata/{dataset_id}/meta.json"
        try:
            with _open_url(meta_url, timeout=timeout) as resp:
                meta = json.loads(resp.read().decode("utf-8"))

            distributions = meta.get("distribution", [])
            if isinstance(distributions, dict):
                distributions = [distributions]

            candidates: list[str] = []
            for item in distributions:
                if not isinstance(item, dict):
                    continue
                url = (item.get("accessURL") or item.get("downloadURL") or "").strip()
                if url.endswith(".zip"):
                    candidates.append(url)
                    continue
                # Иногда ссылка может быть закодирована/вложена в текстовые поля
                candidates.extend(_extract_zip_candidates(url, dataset_id))

            if candidates:
                candidates.sort(key=_url_date_key, reverse=True)
                return candidates[0], _normalize_version(meta.get("modified", ""))
        except Exception:
            continue

    # Fallback 1: парсим страницу набора на nalog.gov.ru
    page_url, page_version = _resolve_from_dataset_page(dataset_id, timeout=timeout)
    if page_url:
        return page_url, page_version

    return fallback_url, ""


def swap_file_data_host(url: str) -> str:
    if "://file.nalog.ru/" in url:
        return url.replace("://file.nalog.ru/", "://data.nalog.ru/", 1)
    if "://data.nalog.ru/" in url:
        return url.replace("://data.nalog.ru/", "://file.nalog.ru/", 1)
    return url


def build_download_candidates(dataset_id: str, resolved_url: str, fallback_url: str) -> list[str]:
    """
    Формирует список ссылок для retry:
    - текущий resolved URL и его зеркало
    - fallback URL и его зеркало
    - повторный resolve URL и его зеркало
    """
    candidates = [
        resolved_url,
        swap_file_data_host(resolved_url),
        fallback_url,
        swap_file_data_host(fallback_url),
    ]
    re_resolved_url, _ = resolve_dataset_url(dataset_id, fallback_url)
    candidates.extend([re_resolved_url, swap_file_data_host(re_resolved_url)])

    out: list[str] = []
    seen = set()
    for c in candidates:
        if not c or c in seen:
            continue
        seen.add(c)
        out.append(c)
    return out


def parse_dataset_keys(raw: str | None) -> list[str]:
    if not raw or raw.strip().lower() in ("all", "*"):
        return DATASET_KEYS.copy()
    keys = [k.strip() for k in raw.split(",") if k.strip()]
    invalid = [k for k in keys if k not in DATASETS]
    if invalid:
        raise ValueError(f"Неизвестные ключи: {', '.join(invalid)}")
    return keys


# ── Скачивание ────────────────────────────────────────────────────────────

def download_zip(url: str, label: str) -> bytes:
    """Скачивает ZIP в память с прогресс-баром."""
    console.print(f"  [cyan]↓[/] {label}")
    buf = io.BytesIO()
    with _open_url(url, timeout=120) as resp:
        total = int(resp.headers.get("Content-Length", 0))
        chunk_size = 1024 * 256  # 256 KB
        downloaded = 0
        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            TransferSpeedColumn(),
            console=console,
            transient=True,
        ) as progress:
            task = progress.add_task("Скачивание...", total=total or None)
            while True:
                chunk = resp.read(chunk_size)
                if not chunk:
                    break
                buf.write(chunk)
                downloaded += len(chunk)
                progress.update(task, advance=len(chunk))
    buf.seek(0)
    return buf.read()


# ── Потоковый парсинг XML из ZIP ─────────────────────────────────────────

def inspect_xml_structure(zip_bytes: bytes):
    """
    Печатает первые ~20 элементов XML дерева для диагностики структуры.
    Вызывается автоматически когда загрузчик получает 0 записей.
    """
    buf = io.BytesIO(zip_bytes)
    with zipfile.ZipFile(buf) as zf:
        xml_names = [n for n in zf.namelist() if n.lower().endswith(".xml")]
        if not xml_names:
            return
        with zf.open(xml_names[0]) as f:
            console.print("\n  [yellow]── Структура XML (первые элементы) ──[/]")
            printed = 0
            depth_tags = []
            for event, elem in ET.iterparse(f, events=("start", "end")):
                local = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
                if event == "start":
                    depth_tags.append(local)
                    indent = "  " * (len(depth_tags) - 1)
                    attrs  = dict(elem.attrib)
                    # Показываем только первые 5 атрибутов чтобы не спамить
                    attr_preview = {k: v for k, v in list(attrs.items())[:5]}
                    console.print(f"  {indent}[cyan]<{local}[/] {attr_preview}")
                    printed += 1
                    if printed >= 40:
                        console.print("  [dim]... (truncated)[/]")
                        break
                elif event == "end":
                    if depth_tags:
                        depth_tags.pop()


def iter_xml_records(zip_bytes: bytes, tag: str, debug: bool = False):
    """
    Открывает ZIP из байт, итерирует ВСЕ XML-файлы внутри и
    возвращает элементы с нужным тегом (без загрузки всего файла в память).
    """
    buf = io.BytesIO(zip_bytes)
    with zipfile.ZipFile(buf) as zf:
        xml_names = [n for n in zf.namelist() if n.lower().endswith(".xml")]
        if not xml_names:
            console.print("  [red]XML-файл не найден в архиве[/]")
            return
        console.print(f"  [dim]XML-файлов в архиве: {len(xml_names)}[/]")
        seen = 0
        hook_step = 5000
        total_xml_size = sum(zf.getinfo(n).file_size for n in xml_names) or 1
        processed_before = 0
        for xml_name in xml_names:
            zi = zf.getinfo(xml_name)
            with zf.open(xml_name) as f:
                context = ET.iterparse(f, events=("end",))
                for event, elem in context:
                    local = elem.tag.split("}")[-1] if "}" in elem.tag else elem.tag
                    if local == tag:
                        seen += 1
                        if _PARSE_PROGRESS_CALLBACK and seen % hook_step == 0:
                            try:
                                pct = int(min(100, ((processed_before + f.tell()) / total_xml_size) * 100))
                                _PARSE_PROGRESS_CALLBACK(seen, pct)
                            except Exception:
                                pass
                        yield elem
                        elem.clear()
            processed_before += zi.file_size
        if _PARSE_PROGRESS_CALLBACK:
            try:
                _PARSE_PROGRESS_CALLBACK(seen, 100)
            except Exception:
                pass


def _f(elem, attr: str) -> str | None:
    """Безопасно достаёт атрибут XML-элемента."""
    v = elem.get(attr)
    return v.strip() if v and v.strip() else None


def _float(elem, attr: str) -> float | None:
    v = _f(elem, attr)
    if v is None:
        return None
    try:
        return float(v.replace(",", "."))
    except ValueError:
        return None


def _int(elem, attr: str) -> int | None:
    v = _f(elem, attr)
    if v is None:
        return None
    try:
        return int(float(v.replace(",", ".")))
    except ValueError:
        return None


# ── Загрузчики по наборам ─────────────────────────────────────────────────
# Структура взята из официальных XSD-схем ФНС.
# Все файлы: Файл → Документ → СведНП[@ИННЮЛ] + данные в дочернем элементе.
# ИНН лежит в СведНП, а НЕ в самом теге Документ!

BATCH = 5000


def _check_count(count: int, table: str, zip_bytes: bytes, expected_tag: str):
    if count > 0:
        console.print(f"  [green]✓[/] {table}: {count:,} записей")
    else:
        console.print(f"  [red]✗[/] {table}: 0 записей — структура не распознана (ожидался <{expected_tag}>)")
        console.print("  [yellow]Анализирую структуру файла...[/]")
        inspect_xml_structure(zip_bytes)


def load_revexp(zip_bytes: bytes, con: sqlite3.Connection):
    """
    62 — Доходы и расходы
    Документ[@ДатаСост] → СведНП[@ИННЮЛ] + СведДохРасх[@СумДоход, @СумРасход]
    """
    con.execute("DELETE FROM fns_revexp")
    batch, count = [], 0
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np = doc.find("СведНП")
        sv_dr = doc.find("СведДохРасх")
        if sv_np is None or sv_dr is None:
            continue
        inn = sv_np.get("ИННЮЛ") or sv_np.get("ИННФЛ")
        if not inn:
            continue
        def fv(attr):
            v = sv_dr.get(attr)
            return float(v.replace(",", ".")) if v else None
        batch.append((inn, doc.get("ДатаСост"), fv("СумДоход"), fv("СумРасход")))
        if len(batch) >= BATCH:
            con.executemany("INSERT OR REPLACE INTO fns_revexp VALUES (?,?,?,?)", batch)
            con.commit(); count += len(batch); batch = []
    if batch:
        con.executemany("INSERT OR REPLACE INTO fns_revexp VALUES (?,?,?,?)", batch)
        con.commit(); count += len(batch)
    _check_count(count, "fns_revexp", zip_bytes, "СведДохРасх")


def load_paytax(zip_bytes: bytes, con: sqlite3.Connection):
    """
    63 — Уплаченные налоги
    Документ[@ДатаСост] → СведНП[@ИННЮЛ] + СвУплСумНал[@СумУплНал] (несколько на документ)
    Суммируем все налоги в одно число tax_total.
    """
    con.execute("DELETE FROM fns_paytax")
    data: dict[str, tuple] = {}
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np = doc.find("СведНП")
        if sv_np is None:
            continue
        inn = sv_np.get("ИННЮЛ") or sv_np.get("ИННФЛ")
        if not inn:
            continue
        total = sum(
            float(sv.get("СумУплНал", "0").replace(",", "."))
            for sv in doc.findall("СвУплСумНал")
            if sv.get("СумУплНал")
        )
        data[inn] = (inn, doc.get("ДатаСост"), round(total, 2))
    batch = list(data.values())
    for i in range(0, len(batch), BATCH):
        con.executemany("INSERT OR REPLACE INTO fns_paytax VALUES (?,?,?)", batch[i:i+BATCH])
        con.commit()
    _check_count(len(batch), "fns_paytax", zip_bytes, "СвУплСумНал")


def load_debtam(zip_bytes: bytes, con: sqlite3.Connection):
    """
    64 — Задолженность
    Документ[@ДатаСост] → СведНП[@ИННЮЛ] + СведНедоим[@ОбщСумНедоим, @СумНедНалог, @СумПени, @СумШтраф]
    Суммируем по всем строкам СведНедоим.
    """
    con.execute("DELETE FROM fns_debtam")
    data: dict[str, list] = {}
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np = doc.find("СведНП")
        if sv_np is None:
            continue
        inn = sv_np.get("ИННЮЛ") or sv_np.get("ИННФЛ")
        if not inn:
            continue
        if inn not in data:
            data[inn] = [inn, doc.get("ДатаСост"), 0.0, 0.0, 0.0, 0.0]
        for sv in doc.findall("СведНедоим"):
            def fv(attr):
                v = sv.get(attr)
                return float(v.replace(",", ".")) if v else 0.0
            data[inn][2] += fv("ОбщСумНедоим")
            data[inn][3] += fv("СумНедНалог")
            data[inn][4] += fv("СумПени")
            data[inn][5] += fv("СумШтраф")
    batch = [tuple(r) for r in data.values()]
    for i in range(0, len(batch), BATCH):
        con.executemany("INSERT OR REPLACE INTO fns_debtam VALUES (?,?,?,?,?,?)", batch[i:i+BATCH])
        con.commit()
    _check_count(len(batch), "fns_debtam", zip_bytes, "СведНедоим")


def load_sshr(zip_bytes: bytes, con: sqlite3.Connection):
    """
    68 — Среднесписочная численность
    Документ[@ДатаСост] → СведНП[@ИННЮЛ] + СведССЧР[@КолРаб]
    """
    con.execute("DELETE FROM fns_sshr")
    batch, count = [], 0
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np    = doc.find("СведНП")
        sv_sschr = doc.find("СведССЧР")
        if sv_np is None or sv_sschr is None:
            continue
        inn = sv_np.get("ИННЮЛ") or sv_np.get("ИННФЛ")
        if not inn:
            continue
        kol = sv_sschr.get("КолРаб")
        batch.append((inn, doc.get("ДатаСост"), int(kol) if kol is not None else None))
        if len(batch) >= BATCH:
            con.executemany("INSERT OR REPLACE INTO fns_sshr VALUES (?,?,?)", batch)
            con.commit(); count += len(batch); batch = []
    if batch:
        con.executemany("INSERT OR REPLACE INTO fns_sshr VALUES (?,?,?)", batch)
        con.commit(); count += len(batch)
    _check_count(count, "fns_sshr", zip_bytes, "СведССЧР")


def load_snr(zip_bytes: bytes, con: sqlite3.Connection):
    """
    59 — Спецрежимы
    Документ[@ДатаСост] → СведНП[@ИННЮЛ] + СведСНР[@ПризнУСН, @ПризнАУСН, @ПризнЕСХН, @ПризнСРП]
    """
    con.execute("DELETE FROM fns_snr")
    batch, count = [], 0
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np  = doc.find("СведНП")
        sv_snr = doc.find("СведСНР")
        if sv_np is None or sv_snr is None:
            continue
        inn = sv_np.get("ИННЮЛ") or sv_np.get("ИННФЛ")
        if not inn:
            continue
        batch.append((
            inn, doc.get("ДатаСост"),
            1 if sv_snr.get("ПризнУСН")  == "1" else 0,
            1 if sv_snr.get("ПризнАУСН") == "1" else 0,
            1 if sv_snr.get("ПризнЕСХН") == "1" else 0,
            1 if sv_snr.get("ПризнСРП")  == "1" else 0,
        ))
        if len(batch) >= BATCH:
            con.executemany("INSERT OR REPLACE INTO fns_snr VALUES (?,?,?,?,?,?)", batch)
            con.commit(); count += len(batch); batch = []
    if batch:
        con.executemany("INSERT OR REPLACE INTO fns_snr VALUES (?,?,?,?,?,?)", batch)
        con.commit(); count += len(batch)
    _check_count(count, "fns_snr", zip_bytes, "СведСНР")


def load_rsmp(zip_bytes: bytes, con: sqlite3.Connection):
    """
    30 — Реестр МСП
    Документ[@КатСубМСП, @ДатаВклМСП, @ССЧР] →
        ОргВклМСП[@ИННЮЛ, @НаимОрг] ИЛИ ИПВклМСП[@ИННФЛ] + ФИОИП
        + СведМН[@КодРегион]
        + СвОКВЭД/СвОКВЭДОсн[@КодОКВЭД]
    """
    con.execute("DELETE FROM fns_rsmp")
    batch, count = [], 0
    cat_map = {"1": "МИКРО", "2": "МАЛОЕ", "3": "СРЕДНЕЕ"}

    for doc in iter_xml_records(zip_bytes, "Документ"):
        inn, name, org_type = None, None, None

        org = doc.find("ОргВклМСП")
        ip  = doc.find("ИПВклМСП")
        if org is not None:
            inn      = org.get("ИННЮЛ")
            name     = org.get("НаимОргСокр") or org.get("НаимОрг")
            org_type = "ЮЛ"
        elif ip is not None:
            inn      = ip.get("ИННФЛ")
            org_type = "ИП"
            fio_el   = ip.find("ФИОИП")
            if fio_el is not None:
                name = " ".join(filter(None, [
                    fio_el.get("Фамилия"), fio_el.get("Имя"), fio_el.get("Отчество")
                ]))
        if not inn:
            continue

        # Регион
        region_code = None
        sv_mn = doc.find("СведМН")
        if sv_mn is not None:
            region_code = sv_mn.get("КодРегион")

        # ОКВЭД основной
        okved = None
        sv_okved = doc.find("СвОКВЭД")
        if sv_okved is not None:
            osn = sv_okved.find("СвОКВЭДОсн")
            if osn is not None:
                okved = osn.get("КодОКВЭД")

        emp_raw   = doc.get("ССЧР")
        batch.append((
            inn,
            cat_map.get(doc.get("КатСубМСП", ""), doc.get("КатСубМСП")),
            org_type, name, region_code, okved,
            doc.get("ДатаВклМСП"),
            int(emp_raw) if emp_raw else None,
        ))
        if len(batch) >= BATCH:
            con.executemany("INSERT OR REPLACE INTO fns_rsmp VALUES (?,?,?,?,?,?,?,?)", batch)
            con.commit(); count += len(batch); batch = []
    if batch:
        con.executemany("INSERT OR REPLACE INTO fns_rsmp VALUES (?,?,?,?,?,?,?,?)", batch)
        con.commit(); count += len(batch)
    _check_count(count, "fns_rsmp", zip_bytes, "ОргВклМСП/ИПВклМСП")


def load_snrip(zip_bytes: bytes, con: sqlite3.Connection):
    """
    59ИП — Спецрежимы ИП
    Документ[@ДатаСост] → СведНП[@ИННФЛ] + СведСНР[@ПризнСНР] (1..5, несколько строк на ИНН)
    ПризнСНР: 1=УСН, 2=ЕСХН, 3=АУСН, 4=ПСН, 5=СРП
    """
    con.execute("DELETE FROM fns_snrip")
    # Накапливаем флаги по ИНН: один ИП может иметь несколько СведСНР
    data: dict[str, list] = {}  # inn -> [inn, date_doc, usn, eshn, ausn, psn, srp]
    for doc in iter_xml_records(zip_bytes, "Документ"):
        sv_np = doc.find("СведНП")
        if sv_np is None:
            continue
        inn = sv_np.get("ИННФЛ")
        if not inn:
            continue
        if inn not in data:
            data[inn] = [inn, doc.get("ДатаСост"), 0, 0, 0, 0, 0]
        for sv in doc.findall("СведСНР"):
            code = sv.get("ПризнСНР")
            if code == "1": data[inn][2] = 1
            elif code == "2": data[inn][3] = 1
            elif code == "3": data[inn][4] = 1
            elif code == "4": data[inn][5] = 1
            elif code == "5": data[inn][6] = 1
    batch = [tuple(r) for r in data.values()]
    BATCH = 5000
    count = 0
    for i in range(0, len(batch), BATCH):
        con.executemany("INSERT OR REPLACE INTO fns_snrip VALUES (?,?,?,?,?,?,?)", batch[i:i+BATCH])
        con.commit(); count += len(batch[i:i+BATCH])
    _check_count(count, "fns_snrip", zip_bytes, "СведСНР")


# ── Диспетчер ─────────────────────────────────────────────────────────────

LOADER_MAP = {
    "load_revexp": load_revexp,
    "load_paytax": load_paytax,
    "load_debtam": load_debtam,
    "load_sshr":   load_sshr,
    "load_snr":    load_snr,
    "load_rsmp":   load_rsmp,
    "load_snrip":  load_snrip,
}


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Загрузчик открытых данных ФНС")
    parser.add_argument(
        "--datasets",
        default="all",
        help="Какие дампы обновлять: all или список через запятую (например: revexp,paytax)",
    )
    parser.add_argument("--list", action="store_true", help="Показать доступные ключи дампов и выйти")
    parser.add_argument("--force", action="store_true", help="Обновлять без подтверждения, даже если уже есть данные")
    parser.add_argument("--no-resolve", action="store_true", help="Не запрашивать meta.json, использовать URL из конфига")
    parser.add_argument("--rebuild", action="store_true", help="Пересоздать все таблицы перед загрузкой")
    return parser


def _print_datasets_catalog():
    console.print("[bold]Доступные дампы:[/]")
    for key, ds in DATASETS.items():
        console.print(f"  [cyan]{key}[/] -> {ds['label']}  [dim]({ds['dataset_id']})[/]")


def main(argv: list[str] | None = None):
    args = _build_arg_parser().parse_args(argv)

    if args.list:
        _print_datasets_catalog()
        return

    try:
        selected_keys = parse_dataset_keys(args.datasets)
    except ValueError as e:
        console.print(f"[bold red]Ошибка:[/] {e}")
        _print_datasets_catalog()
        return

    console.print(Panel(
        "[bold]Загрузчик открытых данных ФНС[/]\n"
        "Данные сохраняются в [cyan]fns_data.db[/]\n"
        f"Выбрано дампов: [bold]{len(selected_keys)}[/]",
        border_style="blue",
    ))

    con = db_connect()
    create_tables(con, rebuild=args.rebuild)

    for key in selected_keys:
        ds = DATASETS[key]
        table = ds["table"]
        has_data = table_has_data(con, table)

        status = "[green]есть данные[/]" if has_data else "[yellow]пусто[/]"
        console.print(f"\n[bold]{ds['label']}[/] ({key}) [{status}]")

        if has_data and not args.force:
            if not Confirm.ask("  Перезагрузить?", default=False):
                console.print("  [dim]Пропускаем[/]")
                continue

        url = ds["url"]
        if not args.no_resolve:
            actual_url, meta_version = resolve_dataset_url(ds["dataset_id"], ds["url"])
            url = actual_url
            if actual_url != ds["url"]:
                console.print(f"  [green]↳ актуальный релиз:[/] {actual_url.split('/')[-1]}")
            else:
                console.print("  [yellow]↳ meta.json недоступен, используем URL из конфига[/]")
            if meta_version:
                console.print(f"  [dim]↳ modified: {meta_version}[/]")
        else:
            console.print("  [dim]↳ резолв через meta.json отключён[/]")

        last_error = None
        for cand_url in build_download_candidates(ds["dataset_id"], url, ds["url"]):
            try:
                if cand_url != url:
                    console.print(f"  [dim]↳ retry: {cand_url.split('/')[-1]}[/]")
                zip_bytes = download_zip(cand_url, ds["label"])
                loader = LOADER_MAP[ds["loader"]]
                loader(zip_bytes, con)
                row = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                cnt = row[0] if row else 0
                console.print(f"  [green]✓[/] Загружено строк: [bold]{cnt:,}[/]")
                last_error = None
                break
            except Exception as e:
                last_error = e
                continue

        if last_error is not None:
            console.print(f"  [red]Ошибка:[/] {last_error}")

    con.close()
    console.print("\n[bold green]✓ Готово![/] База [cyan]fns_data.db[/] обновлена.")
    console.print("Теперь запускай [bold]dump_only_parser.py[/] — он обогатит результаты.")


if __name__ == "__main__":
    main()

