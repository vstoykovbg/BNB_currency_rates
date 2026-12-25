#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Изтегляне на валутни курсове от БНБ.

Изходният курс е:
- до 31.12.2025 г.: BGN за 1 единица чуждестранна валута;
- от 01.01.2026 г.: EUR за 1 единица чуждестранна валута.

За 1 януари първо се проверява файлът за януари. Декември на
предходната година се изтегля само ако в януарските данни липсва
курс за 1 януари.
"""

import argparse
import calendar
import csv
import random
import sys
import time
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from io import StringIO

import requests


BNB_URL = (
    "https://www.bnb.bg/Statistics/StExternalSector/StExchangeRates/"
    "StERForeignCurrencies/index.htm"
)
REQUEST_TIMEOUT = 30


def get_month_start_end_dates(year, month):
    """Връща първата и последната дата на месеца."""
    first_day = datetime(year, month, 1)
    last_day = datetime(year, month, calendar.monthrange(year, month)[1])
    return first_day, last_day


def expected_csv_format(year):
    """Форматът се определя от годината, а не чрез търсене в редовете."""
    return "old" if year <= 2025 else "new"


def validate_first_line(first_line, start_date, end_date):
    """Проверява описателния първи ред на CSV файла."""
    text = ",".join(first_line).strip().lstrip("\ufeff")

    if start_date.year <= 2025:
        expected_start = "Курсове на българския лев"
    else:
        expected_start = "Валутни курсове на чуждестранни валути"

    expected_period = (
        f"{start_date:%d.%m.%Y} до {end_date:%d.%m.%Y}"
    )

    if expected_start not in text:
        raise ValueError(
            f"Непознато описание на CSV файла. Очаквах '{expected_start}', "
            f"получих: {text!r}"
        )

    if expected_period not in text:
        raise ValueError(
            f"Неправилен период в CSV файла. Очаквах '{expected_period}', "
            f"получих: {text!r}"
        )


def validate_headers(headers, year):
    """Проверява колоните според годината на изтегляните данни."""
    headers = [item.strip().lstrip("\ufeff") for item in headers]

    if year <= 2025:
        expected = ["Период", "Код", "за", "в BGN", "за 1 BGN"]
        if headers[:5] != expected:
            raise ValueError(
                f"Непознати заглавия за {year} г. "
                f"Очаквах {expected}, получих {headers}."
            )
    else:
        expected = [
            "Период",
            "Код",
            "Валута за 1 евро",
            "Евро за единица валута",
        ]
        if headers[:4] != expected:
            raise ValueError(
                f"Непознати заглавия за {year} г. "
                f"Очаквах {expected}, получих {headers}."
            )


def download_data(start_date, end_date, currency):
    """Изтегля CSV данните от БНБ за зададения период."""
    params = {
        "downloadOper": "true",
        "group1": "second",
        "periodStartDays": f"{start_date.day:02d}",
        "periodStartMonths": f"{start_date.month:02d}",
        "periodStartYear": str(start_date.year),
        "periodEndDays": f"{end_date.day:02d}",
        "periodEndMonths": f"{end_date.month:02d}",
        "periodEndYear": str(end_date.year),
        "valutes": currency,
        "search": "true",
        "showChart": "false",
        "showChartButton": "true",
        "type": "CSV",
    }

    print(
        f"Изтегляне на {currency}: "
        f"{start_date:%d.%m.%Y} – {end_date:%d.%m.%Y}"
    )

    # Кратка пауза между заявките към БНБ.
    sleep_seconds = random.uniform(1.0, 3.0)
    print(f"Изчакване {sleep_seconds:.2f} секунди...")
    time.sleep(sleep_seconds)

    response = requests.get(
        BNB_URL,
        params=params,
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    response.encoding = response.apparent_encoding or "utf-8"

    reader = csv.reader(StringIO(response.text), delimiter=",")

    try:
        first_line = next(reader)
        headers = next(reader)
    except StopIteration as exc:
        raise ValueError("CSV файлът от БНБ е празен или непълен.") from exc

    validate_first_line(first_line, start_date, end_date)
    validate_headers(headers, start_date.year)

    rows = list(reader)
    print(f"Получени са {len(rows)} реда.")
    return rows


def parse_csv_data(data_lines, currency, year):
    """
    Преобразува редовете в речник дата -> курс.

    За години до 2025 г. курсът е BGN за 1 единица валута:
        колона 'в BGN' / колона 'за'.

    От 2026 г. курсът е EUR за 1 единица валута:
        колона 'Евро за единица валута'.
    """
    rates = {}
    csv_format = expected_csv_format(year)

    for row in data_lines:
        if not row or len(row) < 4:
            continue

        date_text = row[0].strip()
        currency_code = row[1].strip()

        try:
            date_obj = datetime.strptime(date_text, "%d.%m.%Y")
        except ValueError:
            # Празни редове или редове, които не са записи с дата.
            continue

        if currency_code != currency:
            print(
                f"Предупреждение: очаквана валута {currency}, "
                f"получена {currency_code} на {date_text}. Редът се пропуска."
            )
            continue

        try:
            if csv_format == "old":
                if len(row) < 4:
                    continue

                quantity = Decimal(row[2].strip())
                rate_bgn = Decimal(row[3].strip())

                if quantity == 0:
                    raise InvalidOperation

                rate = rate_bgn / quantity

            else:
                # В новия формат това е четвъртата колона (индекс 3).
                # Тя съдържа EUR за 1 единица чуждестранна валута.
                rate = Decimal(row[3].strip())

            if not rate.is_finite() or rate <= 0:
                raise InvalidOperation

            rates[date_obj.strftime("%d.%m.%Y")] = rate

        except (InvalidOperation, ValueError, IndexError):
            print(
                f"Предупреждение: невалиден курс за {currency} "
                f"на {date_text}. Редът се пропуска."
            )

    return rates


def fill_gaps_with_previous_rate(rates, start_date, end_date):
    """
    Попълва липсващите календарни дни с последния известен курс.

    Ако няма курс към началната дата или преди нея, датите до първия
    наличен курс остават без стойност и се извежда предупреждение.
    """
    filled_rates = {}
    last_rate = None
    current_date = start_date

    while current_date <= end_date:
        date_text = current_date.strftime("%d.%m.%Y")

        if date_text in rates:
            last_rate = rates[date_text]

        if last_rate is not None:
            filled_rates[date_text] = last_rate
        else:
            print(
                f"Предупреждение: няма наличен курс за {date_text} "
                "или за по-ранна дата."
            )

        current_date += timedelta(days=1)

    return filled_rates


def download_and_process_exchange_rate_data(year, currency):
    """Изтегля и обработва курсовете за цялата календарна година."""
    currency = currency.upper()

    # 1. Първо теглим януари на текущата година.
    january_start, january_end = get_month_start_end_dates(year, 1)
    january_rows = download_data(january_start, january_end, currency)
    january_rates = parse_csv_data(january_rows, currency, year)

    combined_rates = {}

    # 2. Декември от предходната година е необходим само ако
    #    в януарския файл няма курс за 1 януари.
    january_first_text = january_start.strftime("%d.%m.%Y")

    if january_first_text in january_rates:
        print(
            f"Наличен е курс за {january_first_text}; "
            "декември от предходната година няма да се тегли."
        )
    elif year == 2026:
        # От 01.01.2026 г. отчетната валута вече е EUR.
        # Не използваме курс от декември 2025 г., защото той е в BGN.
        print(
            f"Няма курс за {january_first_text}. "
            "Декември 2025 г. няма да се тегли, защото курсовете "
            "за 2025 г. са в BGN, а за 2026 г. трябва да са в EUR."
        )
    else:
        print(
            f"Няма курс за {january_first_text}. "
            f"Ще бъде изтеглен декември {year - 1} г. "
            f"за да се използва предишният публикуван курс като курс "
            f"за {january_first_text}."
        )

        previous_dec_start, previous_dec_end = get_month_start_end_dates(
            year - 1, 12
        )
        previous_dec_rows = download_data(
            previous_dec_start, previous_dec_end, currency
        )
        previous_dec_rates = parse_csv_data(
            previous_dec_rows, currency, year - 1
        )

        # fill_gaps_with_previous_rate() започва от 1 януари и не вижда
        # дати от предходната година. Затова изрично пренасяме последния
        # публикуван курс от декември върху 1 януари.
        if previous_dec_rates:
            last_previous_date = max(
                previous_dec_rates,
                key=lambda value: datetime.strptime(value, "%d.%m.%Y"),
            )
            january_rates[january_first_text] = previous_dec_rates[
                last_previous_date
            ]
            print(
                f"Курсът от {last_previous_date} ще бъде използван "
                f"за {january_first_text}."
            )
        else:
            print(
                f"Предупреждение: няма публикуван курс за {currency} "
                f"през декември {year - 1} г.; {january_first_text} "
                "няма да може да бъде попълнен."
            )

    # 3. Добавяме януари.
    combined_rates.update(january_rates)

    # 4. Теглим февруари – декември на текущата година.
    for month in range(2, 13):
        month_start, month_end = get_month_start_end_dates(year, month)
        month_rows = download_data(month_start, month_end, currency)
        month_rates = parse_csv_data(month_rows, currency, year)
        combined_rates.update(month_rates)

    # 5. Попълваме липсващите дни.
    year_start = datetime(year, 1, 1)
    year_end = datetime(year, 12, 31)

    filled_rates = fill_gaps_with_previous_rate(
        combined_rates, year_start, year_end
    )

    # Резултатът съдържа само датите от заявената година.
    return filled_rates


def save_rates_to_csv(rates, filename):
    """Записва дата и курс в изходен CSV файл."""
    with open(filename, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.writer(file)
        writer.writerow(["Date", "Exchange Rate"])

        for date_text in sorted(
            rates,
            key=lambda value: datetime.strptime(value, "%d.%m.%Y"),
        ):
            # Не премахваме механично крайните нули: те може да са
            # значещи при цели стойности.
            formatted_rate = format(rates[date_text].normalize(), "f")
            writer.writerow([date_text, formatted_rate])


def main():
    parser = argparse.ArgumentParser(
        description="Изтегляне на валутни курсове от БНБ."
    )
    parser.add_argument(
        "currency",
        help="Код на валутата, например USD, JPY, GBP",
    )
    parser.add_argument(
        "year",
        type=int,
        help="Година, например 2025 или 2026",
    )
    parser.add_argument(
        "output_file",
        help="Име на изходния CSV файл",
    )

    args = parser.parse_args()

    if args.year < 1900 or args.year > 9998:
        parser.error("Годината трябва да е между 1900 и 9998.")

    try:
        rates = download_and_process_exchange_rate_data(
            args.year, args.currency
        )

        if not rates:
            print("Не са получени валутни курсове.")
            sys.exit(1)

        save_rates_to_csv(rates, args.output_file)
        print(
            f"Курсовете за {args.currency.upper()} за {args.year} г. "
            f"са записани във файла {args.output_file}."
        )

    except (requests.RequestException, ValueError) as exc:
        print(f"Грешка: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
