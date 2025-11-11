#!/usr/bin/env python3
"""
Baixador de CSVs da Binance (data.binance.vision)

Funcionalidades:
 - Usa data UTC atual
 - INTERVALS = ['1m','5m','15m','30m','1h','2h']
 - Baixa arquivos mensais (todos os meses do ano corrente exceto o mês atual)
   e diários (todos os dias do mês atual exceto hoje)
 - Verifica se o CSV já existe no diretório {SYMBOL.upper()}/{INTERVAL}
 - Verifica existência do arquivo no servidor antes de baixar (HEAD)
 - Timeout de download: até 120 segundos de read timeout
 - Descompacta o zip e remove o arquivo .zip após extração
"""

import os
import requests
import shutil
import zipfile
from datetime import datetime, timezone
import calendar
from pathlib import Path
from typing import List, Tuple
import pandas as pd
import re

# Configurações
INTERVALS = ['1m', '5m', '15m', '30m', '1h', '2h']
TIMEOUT = (10, 120)  # (connect_timeout, read_timeout) -> read_timeout até 120s
BASE_LISTING_URL = "https://data.binance.vision"  # base
# Templates corrigidos (assumidos)
MONTHLY_URL_TPL = (
    "https://data.binance.vision/data/spot/monthly/klines/{SYMBOL}/{INTERVAL}/"
    "{SYMBOL}-{INTERVAL}-{YEAR}-{MM}.zip"
)
DAILY_URL_TPL = (
    "https://data.binance.vision/data/spot/daily/klines/{SYMBOL}/{INTERVAL}/"
    "{SYMBOL}-{INTERVAL}-{YEAR}-{MM}-{DD}.zip"
)
CSV_DATA_DIR = '../binance_backtest/data'
TOP10_DATA_DIR = '../top10_binance_90d/data'
TOP10_FILE_PREFIX = 'top10_binance_90d'
EMA_RSI_MACD_DIR = '../binance_backtest/EMA+RSI+MACD'
SOURCE_IPYNB_PATH = Path(f"{EMA_RSI_MACD_DIR}/ZECUSDT")
IPYNB_FILE = 'backtest_ZECUSDT_15m.ipynb'

def now_utc_date():
    """Retorna data/hora atual em UTC"""
    return datetime.now(timezone.utc)

def get_months(current_month: int) -> List[str]:
    """Retorna lista de meses (format %m) do ano corrente até o mês anterior"""
    months = [f"{month:02d}" for month in range(1, current_month)]
    return months

def get_days(today_day: int) -> List[str]:
    """Retorna lista de dias (format %d) do mês corrente até o dia anterior"""
    days = [f"{day:02d}" for day in range(1, today_day)]
    return days

def make_target_dir(symbol: str, interval: str) -> Path:
    """Cria e retorna o Path do diretório {SYMBOL.upper()}/{INTERVAL}"""
    path = Path(f"{CSV_DATA_DIR}/{symbol.upper()}/{interval}") 
    path.mkdir(parents=True, exist_ok=True)
    return path

def csv_filename_from_zipname(zip_name: str) -> str:
    """Dado zip foo.zip retorna foo.csv (substitui extensão)."""
    return Path(zip_name).with_suffix('.csv').name

def file_already_exists(target_dir: Path, file_name: str) -> bool:
    """Verifica se CSV já existe no diretório."""
    return (target_dir / file_name).exists()

def url_exists(url: str, session: requests.Session) -> bool:
    """Faz HEAD no URL para checar existência (retorna True se status_code == 200)."""
    try:
        resp = session.head(url, timeout=TIMEOUT)
        return resp.status_code == 200
    except requests.RequestException as e:
        print(f"[WARN] HEAD falhou para {url}: {e}")
        return False

def download_file(url: str, dest_path: Path, session: requests.Session) -> bool:
    """Faz download streaming do URL para dest_path. Retorna True se OK."""
    try:
        with session.get(url, stream=True, timeout=TIMEOUT) as r:
            r.raise_for_status()
            with open(dest_path, 'wb') as f:
                shutil.copyfileobj(r.raw, f)
        return True
    except requests.RequestException as e:
        print(f"[ERROR] Download falhou para {url}: {e}")
        if dest_path.exists():
            dest_path.unlink(missing_ok=True)
        return False

def extract_zip(zip_path: Path, dest_dir: Path) -> List[Path]:
    """Extrai zip_path em dest_dir. Retorna lista de arquivos extraídos."""
    extracted = []
    try:
        with zipfile.ZipFile(zip_path, 'r') as z:
            z.extractall(dest_dir)
            extracted = [dest_dir / name for name in z.namelist()]
    except zipfile.BadZipFile as e:
        print(f"[ERROR] Zip inválido {zip_path}: {e}")
    return extracted

def process_monthly(session: requests.Session, symbol: str, interval: str, year: int, months: List[str], target_dir: Path):
    """Processa downloads mensais para um symbol/interval."""

    csv_files = []
    for mm in months:
        zip_name = f"{symbol.upper()}-{interval}-{year}-{mm}.zip"
        csv_name = csv_filename_from_zipname(zip_name)
        if file_already_exists(target_dir, csv_name):
            print(f"[SKIP] {target_dir / csv_name} já existe. Pulando.")
            csv_files.append(csv_name)
            continue

        url = MONTHLY_URL_TPL.format(SYMBOL=symbol.upper(), INTERVAL=interval, YEAR=year, MM=mm)
        print(f"[CHECK] Verificando URL: {url}")
        if not url_exists(url, session):
            print(f"[NOT FOUND] {url} não disponível. Pulando.")
            continue

        zip_path = target_dir / zip_name
        print(f"[DOWN] Baixando {url} -> {zip_path}")
        ok = download_file(url, zip_path, session)
        if not ok:
            print(f"[ERROR] Falha no download de {url}. Pulando.")
            continue         

        print(f"[UNZIP] Extraindo {zip_path} para {target_dir}")
        extracted = extract_zip(zip_path, target_dir)
        # Remover o zip
        try:
            zip_path.unlink(missing_ok=True)
        except Exception as e:
            print(f"[WARN] Não foi possível remover {zip_path}: {e}")

        if extracted:
            print(f"[OK] Extraído: {[p.name for p in extracted]}")
            csv_files.append(csv_name)
        else:
            print(f"[WARN] Nenhum arquivo extraído de {zip_name}")
        
    return csv_files

def process_daily(session: requests.Session, symbol: str, interval: str, year: int, month: int, days: List[str], target_dir: Path):
    """Processa downloads diários para um symbol/interval."""

    mm = f"{month:02d}"
    csv_files = []
    for dd in days:
        zip_name = f"{symbol.upper()}-{interval}-{year}-{mm}-{dd}.zip"
        csv_name = csv_filename_from_zipname(zip_name)
        if file_already_exists(target_dir, csv_name):
            print(f"[SKIP] {target_dir / csv_name} já existe. Pulando.")
            csv_files.append(csv_name)
            continue

        url = DAILY_URL_TPL.format(SYMBOL=symbol.upper(), INTERVAL=interval, YEAR=year, MM=mm, DD=dd)
        print(f"[CHECK] Verificando URL: {url}")
        if not url_exists(url, session):
            print(f"[NOT FOUND] {url} não disponível. Pulando.")
            continue

        zip_path = target_dir / zip_name
        print(f"[DOWN] Baixando {url} -> {zip_path}")
        ok = download_file(url, zip_path, session)
        if not ok:
            print(f"[ERROR] Falha no download de {url}. Pulando.")
            continue

        print(f"[UNZIP] Extraindo {zip_path} para {target_dir}")
        extracted = extract_zip(zip_path, target_dir)
        try:
            zip_path.unlink(missing_ok=True)
        except Exception as e:
            print(f"[WARN] Não foi possível remover {zip_path}: {e}")

        if extracted:
            print(f"[OK] Extraído: {[p.name for p in extracted]}")
            csv_files.append(csv_name)
        else:
            print(f"[WARN] Nenhum arquivo extraído de {zip_name}")        
        
    return csv_files

def extract_periods(filenames):
    """
    Extracts the month or day numbers from a list of filenames.
    Example:
        ['2ZUSDT-1m-2025-08.csv']        → '08'
        ['2ZUSDT-1m-2025-08.csv','2ZUSDT-1m-2025-09.csv'] → '08,09'
        ['2ZUSDT-1m-2025-11-01.csv', ...] → '01,02,03,04,05,06,07,08,09'
    """
    periods = set()

    for name in filenames:
        # Match either month (2025-08) or day (2025-11-01)
        match = re.search(r"2025-(\d{2})(?:-(\d{2}))?", name)
        if match:
            # If there's a day (group 2), use it; otherwise, use month (group 1)
            period = match.group(2) if match.group(2) else match.group(1)
            periods.add(period)

    # Sort numerically and join with commas
    return ",".join(sorted(periods, key=lambda x: int(x)))

def process_csv(utc_date, symbols):
    """Executa uma rodada de checagem/baixamento (rodar uma vez por dia)."""
    year = utc_date.year
    current_month = utc_date.month
    current_day = utc_date.day

    monthly_months = get_months(current_month)
    daily_days = get_days(current_day)

    print(f"[INFO] UTC now: {utc_date.isoformat()}")
    print(f"[INFO] Year: {year}, current_month: {current_month}, current_day: {current_day}")
    print(f"[INFO] Monthly months to download: {monthly_months}")
    print(f"[INFO] Daily days to download (month {current_month}): {daily_days[:10]} ... total {len(daily_days)}")

    processed_data = []
    with requests.Session() as session:
        session.headers.update({"User-Agent": "binance-csv-downloader/1.0 (+https://example)"})

        for symbol in symbols:
            for interval in INTERVALS:
                print(f"\n=== Processing {symbol.upper()} / {interval} ===")
                target_dir = make_target_dir(symbol, interval)
                # Monthly
                monthly_csv_files = process_monthly(session, symbol, interval, year, monthly_months, target_dir)
                # Daily (current month)
                daily_csv_files = process_daily(session, symbol, interval, year, current_month, daily_days, target_dir)
                processed_data.append({
                    'symbol': symbol.upper(),
                    'interval': interval,
                    'months': extract_periods(monthly_csv_files),
                    'days': extract_periods(daily_csv_files)
                })

    print("[DONE] Rodada completa.")
    return processed_data

def get_symbols(utc_date):
    formatted_date = utc_date.strftime("%Y%m%d")
    csv_path = f"{TOP10_DATA_DIR}/{TOP10_FILE_PREFIX}_{formatted_date}.csv"
    df = pd.read_csv(csv_path)
    symbols = df['symbol'].astype(str).str.lower().tolist()
    return symbols

def make_ipynb_dir(symbol: str, dir: str) -> Path:
    path = Path(f"{dir}/{symbol.upper()}") 
    path.mkdir(parents=True, exist_ok=True)
    return path

def copy_and_replace(source, target, replacements):
    # Ensure the target directory exists
    os.makedirs(os.path.dirname(target), exist_ok=True)

    # Copy the original file
    shutil.copyfile(source, target)

    # Read the copied content
    with open(target, "r", encoding="utf-8") as f:
        content = f.read()

    for old, new in replacements.items():    
        content = re.sub(re.escape(old), new, content, count=1)

    with open(target, "w", encoding="utf-8") as f:
        f.write(content)

    print(f"✅ File '{target}' created and first occurrences replaced successfully.")

def extract_first_params(file_path):
    """
    Reads the file and extracts the first occurrence of SYMBOL_PARAM,
    INTERVAL_PARAM, MONTHS_PARAM, and DAYS_PARAM.
    Returns a dict with the found values.
    """
    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    # Regex pattern to match the lines inside the file
    pattern = re.compile(r"(\b[A-Z_]+_PARAM\b)\s*=\s*'([^']+)'")

    params = {}
    for key, value in pattern.findall(content):
        if key not in params:  # take only the first occurrence
            params[key] = value

        # Stop if we already have all 4 keys
        if len(params) == 4:
            break

    return params

def create_ipynb_files(processed_data):
    file_exists = file_already_exists(SOURCE_IPYNB_PATH, IPYNB_FILE)
    if file_exists and len(processed_data) > 0:
        source_ipynb_path = SOURCE_IPYNB_PATH / IPYNB_FILE
        params = extract_first_params(source_ipynb_path)

        for data in processed_data:
            path = make_ipynb_dir(data['symbol'], EMA_RSI_MACD_DIR)
            target_ipynb_file = f"backtest_{data['symbol']}_{data['interval']}.ipynb"
            if not file_already_exists(path, target_ipynb_file):                
                target_ipynb_path = path / target_ipynb_file               
                
                replacements = {
                    f"SYMBOL_PARAM = '{params['SYMBOL_PARAM']}'": f"SYMBOL_PARAM = '{data['symbol']}'",
                    f"INTERVAL_PARAM = '{params['INTERVAL_PARAM']}'": f"INTERVAL_PARAM = '{data['interval']}'",
                    f"MONTHS_PARAM = '{params['MONTHS_PARAM']}'": f"MONTHS_PARAM = '{data['months']}'",
                    f"DAYS_PARAM = '{params['DAYS_PARAM']}'": f"DAYS_PARAM = '{data['days']}'"
                }
                copy_and_replace(source_ipynb_path, target_ipynb_path, replacements)

if __name__ == "__main__":
    utc_date = now_utc_date()
    symbols = get_symbols(utc_date)
    processed_data = process_csv(utc_date, symbols)
    create_ipynb_files(processed_data)       
    
        


    
