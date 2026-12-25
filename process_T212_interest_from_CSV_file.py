#!/usr/bin/env python3
import csv
import sys
import os
import re
from datetime import datetime, timedelta, time
from decimal import Decimal, getcontext, InvalidOperation, ROUND_HALF_UP

# Local imports
from currency_converter import look_for_currency_rate

# Set global Decimal precision
getcontext().prec = 28

VALID_ACTION = "Interest on cash"

def convert_date(time_str, currency):
    VALID_CURRENCIES = ["EUR", "BGN"]
    try:
        date_part = time_str[:10]
        time_part = time_str[11:]
        date_obj = datetime.strptime(date_part, "%Y-%m-%d")
        time_obj = datetime.strptime(time_part, "%H:%M:%S").time()
        dt_utc = datetime.combine(date_obj, time_obj)
        dt_bulgaria = dt_utc + timedelta(hours=3)

        if dt_utc.time() >= time(20, 59, 59):
            if (currency not in VALID_CURRENCIES) or (date_obj.month == 12 and date_obj.day == 31):
                print(f"WARNING: UTC time {dt_utc.strftime('%Y-%m-%d %H:%M:%S')} is at/after 20:59:59;")
                print(f"         local Bulgaria time: {dt_bulgaria.strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"         (date is changed if we assume the offset is 3 hours)")
                print(f"         POSSIBLY THE SCRIPT IS USING A WRONG DATE FOR THE CURRENCY RATE")
        return date_obj.strftime("%d.%m.%Y")
    except Exception as e:
        print(f"ERROR: Invalid date format or conversion failed: {e}")
        sys.exit(1)

def print_usage():
    script_name = os.path.basename(sys.argv[0])
    print(f"Usage:  {script_name} [mode=sheet|total] <input_csv> [output_csv]")
    print("  mode         Optional. 'sheet' to generate spreadsheet-style output, 'total' (default) for summary.")
    print("  input_csv    Required. Path to the input CSV file.")
    print("  output_csv   Optional. Path to the output CSV file.")

def parse_arguments(args):
    mode = "total"
    input_file = None
    output_file = None
    remaining = []
    
    for arg in args:
        if arg.startswith("mode="):
            mode = arg.split("=", 1)[1].strip().lower()
        else:
            remaining.append(arg)
    
    args = remaining
    
    if len(args) < 1:
        print("ERROR: Input CSV file is required.\n")
        print_usage()
        sys.exit(1)
    
    input_file = args[0]
    
    if len(args) > 1:
        output_file = args[1]
    
    if mode not in ("sheet", "total"):
        print(f"ERROR: Invalid mode '{mode}'. Mode must be 'sheet' or 'total'.\n")
        print_usage()
        sys.exit(1)
    
    return input_file, output_file, mode

def process_csv(input_filename, output_filename=None, mode="total"):
    try:
        if output_filename and os.path.exists(output_filename):
            print(f"ERROR: Output file {output_filename} already exists. Aborting to prevent overwrite.")
            sys.exit(1)

        with open(input_filename, newline='', encoding='utf-8') as file:
            reader = csv.DictReader(file)
            required_columns = ["Action", "Time", "Currency (Total)", "Total"]
            for col in required_columns:
                if col not in reader.fieldnames:
                    print(f"ERROR: Missing required column: {col}")
                    sys.exit(1)

            processed_rows = []
            total_less = Decimal("0.00")
            total_more = Decimal("0.00")

            for row in reader:
                if row["Action"] != VALID_ACTION:
                    print(f"WARNING: Skipping row with unexpected action: {row['Action']} (expected: {VALID_ACTION})")
                    continue
                try:
                    currency = row["Currency (Total)"].strip()
                    amount = Decimal(row["Total"])
                    date_str = convert_date(row["Time"], currency)
                    rate = look_for_currency_rate(currency, date_str)
                    eur_less = (amount * rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    eur_more = (amount * rate).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)

                    total_less += eur_less
                    total_more += eur_more

                    processed_rows.append({
                        "date": date_str,
                        "amount": amount,
                        "currency": currency,
                        "rate": rate,
                        "eur_less": eur_less,
                        "eur_more": eur_more
                    })
                except Exception as e:
                    print(f"ERROR processing row: {row}")
                    print(str(e))
                    sys.exit(1)

            print(f"Total (rounded to 0.01): {total_less}")
            print(f"Total (more precise, rounded to 0.000001): {total_more}")
            total_more_rounded = total_more.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            print(f"The above number rounded to 0.01: {total_more_rounded}")

            accepted_total = max(total_less, total_more_rounded)
            print(f"Accepted final total (larger value): {accepted_total}")

            if mode == "sheet":
                if not output_filename:
                    print("ERROR: Output file required for sheet mode.")
                    sys.exit(1)
                with open(output_filename, "w", newline='', encoding='utf-8') as out_file:
                    writer = csv.writer(out_file)
                    writer.writerow(["Date", "Value in currency", "Currency code", "Currency rate", "Value in EUR (0.01)", "Value in EUR (0.000001)"])
                    for r in processed_rows:
                        writer.writerow([
                            r["date"],
                            r["amount"],
                            r["currency"],
                            r["rate"],
                            r["eur_less"],
                            r["eur_more"]
                        ])
                    print(f"Sheet saved to: {output_filename}")
            elif mode == "total" and output_filename:
                with open(output_filename, "w", encoding='utf-8') as out_file:
                    out_file.write(f"{accepted_total}\n")

            print(f"💰 Total EUR: {accepted_total}")

    except Exception as e:
        print(f"ERROR: Failed to process CSV: {e}")
        sys.exit(1)

def main():
    input_file, output_file, mode = parse_arguments(sys.argv[1:])
    process_csv(input_file, output_file, mode)

if __name__ == "__main__":
    main()

