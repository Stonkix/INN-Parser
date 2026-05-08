"""
dump_only_parser.py — обогащение ИНН из дампов ФНС + статус с egrul.nalog.ru
─────────────────────────────────────────────────────────────────────────────
Не требует токенов Dadata.

Настройка (.env):
  INPUT_FILE   = inns.xlsx          # xlsx/csv с колонкой ИНН
  OUTPUT_FILE  = results_fns.xlsx   # выходной файл
  FNS_DB       = fns_data.db        # путь к базе ФНС
  SOURCE_MODE  = both                # dumps | site | both
  USE_EGRUL    = 1                   # legacy-переключатель (если SOURCE_MODE не задан)
  EGRUL_DELAY  = 2                   # задержка между запросами к egrul (секунд)
"""

import os
import time
import argparse
import sqlite3
import threading

import requests
import pandas as pd
from dotenv import load_dotenv
from rich.console import Console
from rich.panel import Panel
from rich.live import Live
from rich.table import Table
from rich.columns import Columns
from rich import box

load_dotenv()

INPUT_FILE  = os.getenv("INPUT_FILE",  "inns.xlsx")
OUTPUT_FILE = os.getenv("OUTPUT_FILE", "results_fns.xlsx")
COLUMN_NAME = os.getenv("COLUMN_NAME", "ИНН")
FNS_DB       = os.getenv("FNS_DB",       "fns_data.db")
EGRUL_DELAY  = float(os.getenv("EGRUL_DELAY", "2"))   # задержка между запросами к egrul.nalog.ru

BATCH_SAVE   = 500

console = Console()

SOURCE_MODES = {"dumps", "site", "both"}


def normalize_source_mode(raw: str | None) -> str | None:
    if not raw:
        return None
    value = raw.strip().lower()
    aliases = {
        "dumps": "dumps",
        "dump": "dumps",
        "site": "site",
        "both": "both",
        "all": "both",
        "fns_site": "site",
        "fns-site": "site",
    }
    return aliases.get(value)


# ── ЕГРЮЛ (egrul.nalog.ru) ────────────────────────────────────────────────

_EGRUL_BASE = "https://egrul.nalog.ru"
_EGRUL_HEADERS = {
    "User-Agent":       "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) "
                        "Chrome/147.0.0.0 Safari/537.36",
    "Accept":           "application/json, text/javascript, */*; q=0.01",
    "Referer":          "https://egrul.nalog.ru/index.html",
    "X-Requested-With": "XMLHttpRequest",
}
_EGRUL_STATUS_MAP = {
    "1": "Ликвидирован",
    "2": "Ликвидируется",
    "3": "Банкротство",
    "4": "Реорганизация",
    "5": "Прекратил деятельность",
}
_EGRUL_TYPE_MAP = {"ul": "ЮЛ", "fl": "ИП", "ip": "ИП"}


def egrul_get_status(inn: str, session: requests.Session) -> dict:
    """Запрашивает статус организации с egrul.nalog.ru. Возвращает dict с полями egrul_*."""
    try:
        resp = session.post(
            f"{_EGRUL_BASE}/",
            data={"vyp3CaptchaToken": "", "page": "", "query": inn,
                  "region": "", "PreventChromeAutocomplete": ""},
            headers={**_EGRUL_HEADERS, "Content-Type": "application/x-www-form-urlencoded"},
            timeout=10,
        )
        resp.raise_for_status()
        token = resp.json().get("t")
        if not token:
            return {}
    except Exception:
        return {}

    time.sleep(0.3)

    try:
        ts = int(time.time() * 1000)
        resp = session.get(
            f"{_EGRUL_BASE}/search-result/{token}",
            params={"r": ts, "_": ts},
            headers=_EGRUL_HEADERS,
            timeout=10,
        )
        resp.raise_for_status()
        rows = resp.json().get("rows", [])
    except Exception:
        return {}

    if not rows:
        return {"egrul_status": "Не найдено"}

    row = next((r for r in rows if r.get("i") == inn), rows[0])

    s = row.get("s")
    e = row.get("e")
    if s is not None:
        status = _EGRUL_STATUS_MAP.get(str(s), f"Неизвестно ({s})")
        end_date = ""
    elif e is not None:
        status   = "Прекратил деятельность"
        end_date = e
    else:
        status   = "Действует"
        end_date = ""

    return {
        "egrul_status":   status,
        "egrul_end_date": end_date,
        "egrul_name":     row.get("c") or row.get("n", ""),
        "egrul_type":     _EGRUL_TYPE_MAP.get(row.get("k", ""), row.get("k", "")),
        "egrul_ogrn":     row.get("o", ""),
        "egrul_reg_date": row.get("r", ""),
        "egrul_region":   row.get("rn", ""),
        "egrul_manager":  row.get("g", ""),
    }


# ── ФНС ──────────────────────────────────────────────────────────────────

def fns_connect() -> sqlite3.Connection | None:
    if not os.path.exists(FNS_DB):
        return None
    try:
        con = sqlite3.connect(FNS_DB, check_same_thread=False)
        con.row_factory = sqlite3.Row
        return con
    except Exception:
        return None


def _fns_row(con: sqlite3.Connection, table: str, inn: str) -> dict:
    try:
        row = con.execute(f"SELECT * FROM {table} WHERE inn=?", (inn,)).fetchone()
        return dict(row) if row else {}
    except Exception:
        return {}


def enrich_from_fns(inn: str, fns_con: sqlite3.Connection) -> dict:
    result = {"inn": inn}

    r = _fns_row(fns_con, "fns_revexp", inn)
    if r:
        result["fns_date"]    = r.get("date_doc")
        result["fns_income"]  = r.get("income")
        result["fns_expense"] = r.get("expense")

    r = _fns_row(fns_con, "fns_paytax", inn)
    if r:
        result["fns_tax_total"] = r.get("tax_total")

    r = _fns_row(fns_con, "fns_debtam", inn)
    if r:
        result["fns_debt_total"] = r.get("debt_total")
        result["fns_debt_tax"]   = r.get("debt_tax")
        result["fns_debt_pen"]   = r.get("debt_pen")
        result["fns_debt_fine"]  = r.get("debt_fine")

    r = _fns_row(fns_con, "fns_sshr", inn)
    if r:
        result["fns_employees"] = r.get("employees")

    r = _fns_row(fns_con, "fns_snr", inn)
    if r:
        result["fns_usn"]  = bool(r.get("usn"))
        result["fns_ausn"] = bool(r.get("ausn"))
        result["fns_eshn"] = bool(r.get("eshn"))
        result["fns_srp"]  = bool(r.get("srp"))

    # 59ИП — спецрежимы ИП (12-значный ИНН)
    r = _fns_row(fns_con, "fns_snrip", inn)
    if r:
        result["fns_usn"]  = bool(r.get("usn"))
        result["fns_ausn"] = bool(r.get("ausn"))
        result["fns_eshn"] = bool(r.get("eshn"))
        result["fns_psn"]  = bool(r.get("psn"))
        result["fns_srp"]  = bool(r.get("srp"))

    r = _fns_row(fns_con, "fns_rsmp", inn)
    if r:
        result["fns_smb_category"] = r.get("category")
        result["fns_smb_type"]     = r.get("org_type")
        result["fns_smb_okved"]    = r.get("okved")
        result["fns_smb_included"] = r.get("included_dt")
        result["fns_smb_region"]   = r.get("region_code")
        if "fns_employees" not in result and r.get("employees"):
            result["fns_employees"] = r.get("employees")

    return result


# ── Маппинг колонок ────────────────────────────────────────────────────

COLUMN_LABELS = {
    "inn":               "ИНН",
    # ЕГРЮЛ — статус (первые колонки, самые важные)
    "egrul_status":      "Статус",
    "egrul_end_date":    "Дата окончания деятельности",
    "egrul_name":        "Название",
    "egrul_type":        "Тип (ЮЛ/ИП)",
    "egrul_ogrn":        "ОГРН",
    "egrul_reg_date":    "Дата регистрации",
    "egrul_region":      "Регион",
    "egrul_manager":     "Руководитель",
    # ФНС дампы
    "fns_tax_total":     "Уплачено налогов (руб.)",
    "fns_debt_total":    "Задолженность итого (руб.)",
    "fns_debt_tax":      "Задолженность по налогам (руб.)",
    "fns_debt_pen":      "Задолженность пени (руб.)",
    "fns_debt_fine":     "Задолженность штрафы (руб.)",
    "fns_usn":           "УСН",
    "fns_ausn":          "АУСН",
    "fns_eshn":          "ЕСХН",
    "fns_psn":           "ПСН (патент)",
    "fns_srp":           "СРП",
    "fns_date":          "Дата отчётности (ФНС)",
    "fns_income":        "Доходы (руб.)",
    "fns_expense":       "Расходы (руб.)",
    "fns_smb_category":  "Категория МСП (ФНС)",
    "fns_smb_type":      "Тип субъекта МСП",
    "fns_smb_okved":     "ОКВЭД (МСП)",
    "fns_smb_included":  "Дата включения в МСП",
    "fns_smb_region":    "Код региона",
    "fns_employees":     "Среднесписочная численность сотрудников",
}

_OUTPUT_COLS = [ru for ru in COLUMN_LABELS.values() if ru is not None]
_BOOL_RU     = {True: "Правда", False: "Ложь"}
_BOOL_KEYS   = {"fns_usn", "fns_ausn", "fns_eshn", "fns_psn", "fns_srp"}


# ── Сохранение ────────────────────────────────────────────────────────

def save_results(data_list: list, filename: str):
    if not data_list:
        return

    rows = []
    for item in data_list:
        row = {}
        for key in COLUMN_LABELS:
            val = item.get(key)
            if key in _BOOL_KEYS and val is not None:
                val = _BOOL_RU.get(val, val)
            row[key] = val
        rows.append(row)

    df = pd.DataFrame(rows)
    df.rename(columns={k: v for k, v in COLUMN_LABELS.items() if v is not None}, inplace=True)
    df = df.reindex(columns=_OUTPUT_COLS)

    ext = os.path.splitext(filename)[1].lower()
    if ext in (".xlsx", ".xlsm"):
        if os.path.isfile(filename):
            from openpyxl import load_workbook
            wb = load_workbook(filename)
            ws = wb.active
            for row in df.itertuples(index=False, name=None):
                ws.append(list(row))
            wb.save(filename)
        else:
            from openpyxl import Workbook
            from openpyxl.styles import Font, PatternFill, Alignment
            wb = Workbook()
            ws = wb.active
            ws.title = "Результаты ФНС"
            header_fill = PatternFill("solid", start_color="1F4E79")
            header_font = Font(bold=True, color="FFFFFF", name="Arial", size=10)
            for col_idx, col_name in enumerate(df.columns, 1):
                cell = ws.cell(row=1, column=col_idx, value=col_name)
                cell.fill = header_fill
                cell.font = header_font
                cell.alignment = Alignment(horizontal="center", wrap_text=True)
            for row in df.itertuples(index=False, name=None):
                ws.append(list(row))
            col_widths = {
                "ИНН": 14,
                "Статус": 24, "Дата окончания деятельности": 24, "Название": 35, "Тип (ЮЛ/ИП)": 10,
                "ОГРН": 16, "Дата регистрации": 16, "Регион (ЕГРЮЛ)": 20,
                "Руководитель": 30,
                "Уплачено налогов (руб.)": 22, "Задолженность итого (руб.)": 24,
                "Задолженность по налогам (руб.)": 26, "Задолженность пени (руб.)": 22,
                "Задолженность штрафы (руб.)": 24,
                "УСН": 8, "АУСН": 8, "ЕСХН": 8, "ПСН (патент)": 12, "СРП": 8,
                "Дата отчётности (ФНС)": 20, "Доходы (руб.)": 20, "Расходы (руб.)": 20,
                "Категория МСП (ФНС)": 18, "Тип субъекта МСП": 16,
                "ОКВЭД (МСП)": 12, "Дата включения в МСП": 20, "Код региона": 12,
                "Среднесписочная численность сотрудников": 26,
            }
            for col_idx, col_name in enumerate(df.columns, 1):
                ws.column_dimensions[ws.cell(1, col_idx).column_letter].width = col_widths.get(col_name, 16)
            ws.freeze_panes = "A2"
            wb.save(filename)
    else:
        file_exists = os.path.isfile(filename)
        df.to_csv(filename, mode="a", index=False,
                  header=not file_exists, encoding="utf-8-sig")


def load_processed_inns(output_file: str | None = None) -> set[str]:
    processed: set[str] = set()
    target = output_file or OUTPUT_FILE
    if os.path.exists(target):
        try:
            ext = os.path.splitext(target)[1].lower()
            if ext in (".xlsx", ".xlsm"):
                df = pd.read_excel(target, dtype=str, usecols=["ИНН"])
                processed |= set(df["ИНН"].dropna().tolist())
            else:
                df = pd.read_csv(target, dtype={"ИНН": str}, usecols=["ИНН"])
                processed |= set(df["ИНН"].dropna().tolist())
        except Exception:
            pass
    return processed


def is_valid_inn(inn: str) -> bool:
    return inn.isdigit() and len(inn) in (10, 12)


# ── Статистика и дашборд ──────────────────────────────────────────────────

class Stats:
    def __init__(self, total: int):
        self.total      = total
        self.done       = 0
        self.found      = 0
        self.not_found  = 0
        self.start_time = time.time()
        self._lock      = threading.Lock()

    def inc(self, found: bool):
        with self._lock:
            self.done += 1
            if found:
                self.found += 1
            else:
                self.not_found += 1

    def rate(self) -> tuple[float, float]:
        elapsed = max(time.time() - self.start_time, 1)
        rpm = self.done / elapsed * 60
        return rpm, rpm * 60

    def eta(self) -> str:
        rpm, _ = self.rate()
        if rpm == 0:
            return "—"
        remaining = self.total - self.done
        h, m = divmod(int(remaining / rpm), 60)
        return f"{h}ч {m}м" if h else f"{m}м"


def build_dashboard(stats: Stats, source_mode: str, interrupted: bool = False) -> Panel:
    rpm, rph = stats.rate()
    pct = stats.done / stats.total * 100 if stats.total else 0

    bar_len = 32
    filled  = int(bar_len * pct / 100)
    bar     = "█" * filled + "░" * (bar_len - filled)

    t = Table(box=None, show_header=False, padding=(0, 1))
    t.add_column(style="bold cyan", width=22)
    t.add_column()

    t.add_row("Прогресс",    f"[bold green]{bar}[/] {pct:.1f}%")
    t.add_row("Обработано",  f"[bold]{stats.done}[/] / {stats.total}")
    t.add_row("Найдено",     f"[green]{stats.found}[/]")
    t.add_row("Не найдено",  f"[yellow]{stats.not_found}[/]")
    t.add_row("Скорость",    f"[cyan]{rpm:.1f}[/]/мин   [cyan]{rph:.0f}[/]/час")
    t.add_row("Осталось",    f"[magenta]{stats.eta()}[/]")

    if source_mode == "both":
        source = "ФНС дампы + сайт ФНС (ЕГРЮЛ)"
    elif source_mode == "site":
        source = "Только сайт ФНС (ЕГРЮЛ)"
    else:
        source = "Только ФНС дампы"
    status_str = "[bold red]⏹ Прерван (Ctrl+C)[/]" if interrupted else "[bold green]▶ Выполняется[/]"

    return Panel(
        t,
        title=f"[bold]ФНС Парсер[/]  [dim]{source}[/]  {status_str}",
        subtitle=f"[dim]{time.strftime('%H:%M:%S')}[/]",
        border_style="red" if interrupted else "blue",
    )


# ── main ──────────────────────────────────────────────────────────────

def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Парсер ИНН по данным ФНС")
    parser.add_argument("--input", default=INPUT_FILE, help="Входной файл xlsx/csv с колонкой ИНН")
    parser.add_argument("--output", default=OUTPUT_FILE, help="Файл результата xlsx/csv")
    parser.add_argument(
        "--source-mode",
        choices=["dumps", "site", "both"],
        default=None,
        help="Источник данных: dumps | site | both",
    )
    return parser


def _resolve_source_mode(cli_mode: str | None) -> str:
    if cli_mode:
        return cli_mode
    env_mode = normalize_source_mode(os.getenv("SOURCE_MODE"))
    if env_mode:
        return env_mode
    # Обратная совместимость со старым USE_EGRUL
    use_egrul = os.getenv("USE_EGRUL", "1").strip().lower() not in ("0", "false", "no")
    return "both" if use_egrul else "dumps"


def main(argv: list[str] | None = None):
    args = _build_arg_parser().parse_args(argv)
    source_mode = _resolve_source_mode(args.source_mode)
    use_dumps = source_mode in ("dumps", "both")
    use_site = source_mode in ("site", "both")

    console.print(Panel(
        "[bold]ФНС-парсер[/]\n"
        f"Вход: [cyan]{args.input}[/]  →  Выход: [cyan]{args.output}[/]\n"
        f"Режим источников: [cyan]{source_mode}[/]\n"
        f"База ФНС: [cyan]{FNS_DB}[/]",
        border_style="blue"
    ))

    if not os.path.exists(args.input):
        console.print(f"[bold red]Файл не найден:[/] {args.input}")
        return

    fns_con = None
    if use_dumps:
        fns_con = fns_connect()
        if fns_con is None:
            console.print(
                f"[bold red]fns_data.db не найдена:[/] {FNS_DB}\n"
                "Либо запусти [bold]fns_loader.py[/], либо используй `--source-mode site`."
            )
            return
        console.print("[green]✓[/] fns_data.db подключена")
    else:
        console.print("[yellow]![/] Режим dumps отключён")

    ext = os.path.splitext(args.input)[1].lower()
    if ext in (".xlsx", ".xls"):
        df_input = pd.read_excel(args.input, dtype=str)
    else:
        df_input = pd.read_csv(args.input, dtype=str)

    col = None
    for c in df_input.columns:
        if c.strip().lstrip("\ufeff").upper() in ("ИНН", "INN", "ИНН ЮЛ", "ИНН ИП"):
            col = c
            break
    if col is None:
        console.print(f"[bold red]Колонка с ИНН не найдена.[/] Колонки: {list(df_input.columns)}")
        return

    all_inns = df_input[col].dropna().str.strip().unique().tolist()
    console.print(f"Уникальных ИНН: [bold]{len(all_inns)}[/]")

    invalid = [inn for inn in all_inns if not is_valid_inn(inn)]
    all_inns = [inn for inn in all_inns if is_valid_inn(inn)]
    if invalid:
        console.print(f"[yellow]Невалидных ИНН:[/] {len(invalid)} — пропускаем")

    processed = load_processed_inns(args.output)
    console.print(f"Уже обработано: [bold]{len(processed)}[/]")

    to_process = [inn for inn in all_inns if inn not in processed]
    console.print(f"Осталось: [bold]{len(to_process)}[/]")

    if not to_process:
        console.print("[bold green]Всё уже обработано![/]")
        if fns_con is not None:
            fns_con.close()
        return

    if use_site:
        console.print(
            f"[green]✓[/] Режим сайта ФНС включён — статусы с egrul.nalog.ru "
            f"(задержка [bold]{EGRUL_DELAY}с[/])"
        )
        egrul_session = requests.Session()
    else:
        console.print("[yellow]![/] Режим сайта ФНС отключён")
        egrul_session = None

    stats       = Stats(total=len(to_process))
    results     = []
    interrupted = False

    try:
        with Live(console=console, refresh_per_second=2, screen=False) as live:
            for inn in to_process:
                live.update(build_dashboard(stats, source_mode))

                row = {"inn": inn}
                if use_dumps and fns_con is not None:
                    row = enrich_from_fns(inn, fns_con)

                if use_site and egrul_session is not None:
                    egrul_data = egrul_get_status(inn, egrul_session)
                    row.update(egrul_data)
                    time.sleep(EGRUL_DELAY)

                found = len(row) > 1
                stats.inc(found=found)
                results.append(row)

                if len(results) >= BATCH_SAVE:
                    save_results(results, args.output)
                    results = []

            live.update(build_dashboard(stats, source_mode))

    except KeyboardInterrupt:
        interrupted = True
        console.print(build_dashboard(stats, source_mode, interrupted=True))

    finally:
        if results:
            save_results(results, args.output)
        if fns_con is not None:
            fns_con.close()
        if egrul_session:
            egrul_session.close()

    if interrupted:
        console.print(
            f"\n[bold yellow]⏹ Прервано.[/] Сохранено: [bold]{stats.done}[/] из {stats.total}  "
            f"Файл: [cyan]{args.output}[/]\n"
            f"При следующем запуске продолжит с места остановки."
        )
    else:
        console.print(
            f"\n[bold green]✓ Готово![/] Обработано: [bold]{stats.total}[/]  "
            f"Найдено: [bold green]{stats.found}[/]  "
            f"Не найдено: [bold yellow]{stats.not_found}[/]\n"
            f"Результаты: [bold cyan]{args.output}[/]"
        )


if __name__ == "__main__":
    main()
