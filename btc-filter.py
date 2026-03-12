from binance.client import Client
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import time

# Binance API ve Gizli Anahtarınız
api_key = 'YOUR_API_KEY_HERE'
api_secret = 'YOUR_API_SECRET_HERE'

# Binance Client'ı başlat
client = Client(api_key, api_secret)

def get_historical_klines(symbol, interval, start_str, end_str=None):
    """Belirli bir sembol için tarihsel mum verilerini çeker."""
    klines = client.futures_historical_klines(symbol, interval, start_str, end_str)
    if klines:
        data = pd.DataFrame(klines, columns=['open_time', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'quote_asset_volume', 'number_of_trades', 'taker_buy_base_asset_volume', 'taker_buy_quote_asset_volume', 'ignore'])
        data['open_time'] = pd.to_datetime(data['open_time'], unit='ms')
        data['close_time'] = pd.to_datetime(data['close_time'], unit='ms')
        data['open'] = pd.to_numeric(data['open'])
        data['high'] = pd.to_numeric(data['high'])
        data['low'] = pd.to_numeric(data['low'])
        data['close'] = pd.to_numeric(data['close'])
        data['volume'] = pd.to_numeric(data['volume'])
        return data
    else:
        return pd.DataFrame()

def get_btc_price_at_date(date_str):
    """Verilen tarihdeki BTC fiyatını döner."""
    date = datetime.strptime(date_str, "%d/%m/%Y %H.%M")
    end_time = date + timedelta(minutes=5)
    start_time = date - timedelta(minutes=5)
    
    start_str = start_time.strftime('%Y-%m-%d %H:%M:%S')
    end_str = end_time.strftime('%Y-%m-%d %H:%M:%S')
    
    df = get_historical_klines("BTCUSDT", "5m", start_str, end_str)
    
    if df.empty:
        print("No data found for the given time range.")
        return None
    
    price_at_date = df.loc[df['close_time'] <= end_time, 'close'].iloc[-1]
    return price_at_date

def track_btc_price(entry_date_str, exit_date_str):
    """BTC fiyatını belirli aralıklarla takip eder ve %2 düşüş olup olmadığını kontrol eder."""
    entry_date = datetime.strptime(entry_date_str, "%d/%m/%Y %H.%M")
    exit_date = datetime.strptime(exit_date_str, "%d/%m/%Y %H.%M")
    entry_price = get_btc_price_at_date(entry_date_str)
    
    if entry_price is None:
        raise Exception(f"Entry BTC price not available for date: {entry_date_str}")
    
    current_date = entry_date
    while current_date <= exit_date:
        current_price = get_btc_price_at_date(current_date.strftime('%d/%m/%Y %H.%M'))
        if current_price is None:
            current_date += timedelta(minutes=5)
            continue
        
        price_drop_percentage = (entry_price - current_price) / entry_price * 100
        if price_drop_percentage >= 2:
            return current_price, True
        current_date += timedelta(minutes=5)
        time.sleep(1)  # Binance API rate limits'ine uymak için

    return entry_price, False

def process_signal(line):
    parts = line.strip().split(" | ")
    entry_date_str = parts[1].split(" : ")[1].strip()
    exit_date_str = None

    if "SL tetiklendi" in line:
        exit_date_part = line.split("SL tetiklendi")[0].split(" | ")[-1].strip()
        try:
            exit_date_str = datetime.strptime(exit_date_part, "%d/%m/%Y %H.%M").strftime("%d/%m/%Y %H.%M")
        except ValueError:
            exit_date_str = datetime.strptime(exit_date_part, "%Y-%m-%d %H:%M:%S UTC").strftime("%d/%m/%Y %H.%M")
    elif "TP tetiklendi" in line:
        exit_date_part = line.split("TP tetiklendi")[0].split(" | ")[-1].strip()
        try:
            exit_date_str = datetime.strptime(exit_date_part, "%d/%m/%Y %H.%M").strftime("%d/%m/%Y %H.%M")
        except ValueError:
            exit_date_str = datetime.strptime(exit_date_part, "%Y-%m-%d %H:%M:%S UTC").strftime("%d/%m/%Y %H.%M")

    if exit_date_str is None:
        raise ValueError("Çıkış tarihi bulunamadı.")

    entry_price_str = parts[3].split(" : ")[1].strip()
    exit_price_str = None
    if "SL tetiklendi (fiyat:" in line:
        exit_price_str = line.split("SL tetiklendi (fiyat:")[1].split(")")[0].strip()
    elif "TP tetiklendi (fiyat:" in line:
        exit_price_str = line.split("TP tetiklendi (fiyat:")[1].split(")")[0].strip()

    if not exit_price_str:
        raise ValueError("Çıkış fiyatı bulunamadı.")

    entry_price = float(entry_price_str)
    exit_price = float(exit_price_str)
    sl_triggered = "SL GELDİ" in line
    tp_triggered = "TP GELDİ" in line
    tp_type = None
    if "DİREKT TP" in line:
        tp_type = "direct"
    elif "1.ORTALAMADAN SONRA TP" in line:
        tp_type = "first_avg"
    elif "2.ORTALAMADAN SONRA TP" in line:
        tp_type = "second_avg"

    try:
        # BTC fiyatını takip et ve %2 düşüş kontrolü yap
        btc_drop_price, btc_drop_triggered = track_btc_price(entry_date_str, exit_date_str)

        if btc_drop_triggered:
            exit_price = float(btc_drop_price)
            exit_date_str = datetime.now().strftime('%d/%m/%Y %H.%M')
            line += f" | BTC düştü İşlem kapatıldı | BTC Kapatma Fiyatı: {exit_price}"

        pnl = (exit_price - entry_price) / entry_price * 20  # 20x long işlem kar/zarar hesaplaması

        results = {
            "line": line,
            "btc_drop_triggered": btc_drop_triggered,
            "entry_price": entry_price,
            "exit_price": exit_price,
            "pnl": pnl,
            "tp_type": tp_type,
            "sl_triggered": sl_triggered
        }
        return results

    except Exception as e:
        with open("error_log.txt", "a") as error_log:
            error_log.write(f"Error processing signal {line.strip()}: {str(e)}\n")
        return {
            "line": line,
            "error": str(e)
        }

def process_signals(input_file, output_file):
    total_trades = 0
    entered_trades = 0
    sl = 0
    direct_tp = 0
    first_avg_tp = 0
    second_avg_tp = 0

    print("Reading input file")
    with open(input_file, "r", encoding="utf-8") as infile:
        lines = infile.readlines()

    with ThreadPoolExecutor(max_workers=7) as executor:
        futures = [executor.submit(process_signal, line) for line in lines]
        
        with open(output_file, "w", encoding="utf-8") as outfile:
            for future in as_completed(futures):
                result = future.result()
                
                if "error" in result:
                    error_line = f"{result['line'].strip()} | Hata: {result['error']}"
                    outfile.write(error_line + "\n")
                    print(error_line)
                    continue
                
                line = result["line"]
                btc_drop_triggered = result["btc_drop_triggered"]
                entry_price = result["entry_price"]
                exit_price = result["exit_price"]
                pnl = result["pnl"]
                tp_type = result["tp_type"]
                sl_triggered = result["sl_triggered"]
                
                total_trades += 1
                if btc_drop_triggered:
                    entered_trades += 1
                    output_line = f"{line.strip()} | KAR/ZARAR: {pnl:.2f}% (BTC DÜŞTÜ)"
                else:
                    output_line = f"{line.strip()} | KAR/ZARAR: {pnl:.2f}%"
                
                if sl_triggered:
                    sl += 1
                if tp_type == "direct":
                    direct_tp += 1
                elif tp_type == "first_avg":
                    first_avg_tp += 1
                elif tp_type == "second_avg":
                    second_avg_tp += 1
                
                outfile.write(output_line + "\n")
                print(output_line)
            
            # Toplamları dosyaya yaz
            outfile.write(f"\nTOPLAM İŞLEM SAYISI: {total_trades}\n")
            outfile.write(f"TOPLAM GİRİLEN İŞLEM: {entered_trades}\n")
            outfile.write(f"GİRİLEN İŞLEMLERDE TOPLAM SL SAYISI: {sl}\n")
            outfile.write(f"GİRİLEN İŞLEMLERDE DİREKT TP SAYISI: {direct_tp}\n")
            outfile.write(f"GİRİLEN İŞLEMLERDE 1.ORTALAMADAN SONRA TP SAYISI: {first_avg_tp}\n")
            outfile.write(f"GİRİLEN İŞLEMLERDE 2.ORTALAMADAN SONRA TP SAYISI: {second_avg_tp}\n")

# Dosya yolları
input_file = "input.txt"
output_file = "BTC-Drop-Filter.txt"

# İşlem sinyallerini işleyip sonuçları yaz
process_signals(input_file, output_file)
