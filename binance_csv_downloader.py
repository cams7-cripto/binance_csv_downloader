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
CSV_DATA_DIR = '../notebooks/data' # Diretório raiz para salvar os dados
TOP10_DATA_DIR = '../top10_binance_90d/data' # Diretório alternativo para salvar os dados
TOP10_FILE_PREFIX = 'top10_binance_90d'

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

def file_already_exists(target_dir: Path, csv_name: str) -> bool:
    """Verifica se CSV já existe no diretório."""
    return (target_dir / csv_name).exists()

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

def process_monthly(session: requests.Session, symbol: str, interval: str,
                    year: int, months: List[str]):
    """Processa downloads mensais para um symbol/interval."""
    target_dir = make_target_dir(symbol, interval)

    for mm in months:
        zip_name = f"{symbol.upper()}-{interval}-{year}-{mm}.zip"
        csv_name = csv_filename_from_zipname(zip_name)
        if file_already_exists(target_dir, csv_name):
            print(f"[SKIP] {target_dir / csv_name} já existe. Pulando.")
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
        else:
            print(f"[WARN] Nenhum arquivo extraído de {zip_name}")

def process_daily(session: requests.Session, symbol: str, interval: str,
                  year: int, month: int, days: List[str]):
    """Processa downloads diários para um symbol/interval."""
    target_dir = make_target_dir(symbol, interval)
    mm = f"{month:02d}"
    for dd in days:
        zip_name = f"{symbol.upper()}-{interval}-{year}-{mm}-{dd}.zip"
        csv_name = csv_filename_from_zipname(zip_name)
        if file_already_exists(target_dir, csv_name):
            print(f"[SKIP] {target_dir / csv_name} já existe. Pulando.")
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
        else:
            print(f"[WARN] Nenhum arquivo extraído de {zip_name}")

def run_once(now, symbols):
    """Executa uma rodada de checagem/baixamento (rodar uma vez por dia)."""
    year = now.year
    current_month = now.month
    current_day = now.day

    monthly_months = get_months(current_month)
    daily_days = get_days(current_day)

    print(f"[INFO] UTC now: {now.isoformat()}")
    print(f"[INFO] Year: {year}, current_month: {current_month}, current_day: {current_day}")
    print(f"[INFO] Monthly months to download: {monthly_months}")
    print(f"[INFO] Daily days to download (month {current_month}): {daily_days[:10]} ... total {len(daily_days)}")

    with requests.Session() as session:
        session.headers.update({"User-Agent": "binance-csv-downloader/1.0 (+https://example)"})

        for symbol in symbols:
            for interval in INTERVALS:
                print(f"\n=== Processing {symbol.upper()} / {interval} ===")
                # Monthly
                process_monthly(session, symbol, interval, year, monthly_months)
                # Daily (current month)
                process_daily(session, symbol, interval, year, current_month, daily_days)

    print("[DONE] Rodada completa.")

def get_symbols(now):
    formatted_date = now.strftime("%Y%m%d")
    csv_path = f"{TOP10_DATA_DIR}/{TOP10_FILE_PREFIX}_{formatted_date}.csv"
    df = pd.read_csv(csv_path)
    symbols = df['symbol'].astype(str).str.lower().tolist()
    return symbols

if __name__ == "__main__":
    now = now_utc_date()
    symbols = get_symbols(now)
    run_once(now, symbols)