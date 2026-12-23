#!/usr/bin/python3

import os
import re
import csv
import sys
import argparse
import warnings
import tempfile

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


# ============================================================
# DATE CONVERSION
# ============================================================

def convert_date(date_str, ambiguous_slash="MDY", row_number=None):
    """
    Converts a date into DD.MM.YYYY format.

    Supported formats:
        DD.MM.YYYY
        DD.MM.YY
        YYYY-MM-DD
        YYYY/MM/DD
        MM/DD/YYYY
        MM/DD/YY
        DD/MM/YYYY
        DD/MM/YY
        YYYYMMDD
        DD-MMM-YY
        DD-MMM-YYYY
        DD MMM YYYY
        MMM DD, YYYY

    Optional time components are ignored.

    Ambiguous slash-separated dates (e.g. 03/04/2025)
    are interpreted as MM/DD/YYYY by default.

    A warning is generated for ambiguous dates.

    Parameters:
        date_str: Input date.
        ambiguous_slash: MDY or DMY.
        row_number: Optional CSV row number for warnings.

    Returns:
        Date in DD.MM.YYYY format.

    Raises:
        ValueError: If the date is invalid or unsupported.
    """

    if ambiguous_slash not in ("MDY", "DMY"):
        raise ValueError(
            "ambiguous_slash must be either 'MDY' or 'DMY'"
        )

    if not isinstance(date_str, str) or not date_str.strip():
        raise ValueError(f"Empty or invalid date: {date_str!r}")

    value = date_str.strip()

    # Extract the date portion, ignoring an optional time component.
    pattern = (
        r"^("
        r"\d{4}-\d{1,2}-\d{1,2}"
        r"|\d{4}/\d{1,2}/\d{1,2}"
        r"|\d{1,2}\.\d{1,2}\.\d{2,4}"
        r"|\d{1,2}/\d{1,2}/\d{2,4}"
        r"|\d{8}"
        r"|\d{1,2}-[A-Za-z]{3}-\d{2,4}"
        r"|\d{1,2} [A-Za-z]{3} \d{4}"
        r"|[A-Za-z]{3} \d{1,2}, \d{4}"
        r")(?=$|[T\s,;])"
    )

    match = re.match(pattern, value)

    if not match:
        raise ValueError(
            f"Unsupported date format: {date_str!r}"
        )

    date_part = match.group(1)

    try:

        # YYYY-MM-DD
        if re.fullmatch(r"\d{4}-\d{1,2}-\d{1,2}", date_part):

            date_obj = datetime.strptime(
                date_part, "%Y-%m-%d"
            )

        # YYYY/MM/DD
        elif re.fullmatch(r"\d{4}/\d{1,2}/\d{1,2}", date_part):

            date_obj = datetime.strptime(
                date_part, "%Y/%m/%d"
            )

        # DD.MM.YYYY or DD.MM.YY
        elif "." in date_part:

            year_format = (
                "%Y" if len(date_part.split(".")[-1]) == 4
                else "%y"
            )

            date_obj = datetime.strptime(
                date_part,
                f"%d.%m.{year_format}"
            )

        # Slash-separated dates
        elif "/" in date_part:

            first, second, third = date_part.split("/")

            # YYYY/MM/DD
            if len(first) == 4:

                date_obj = datetime.strptime(
                    date_part, "%Y/%m/%d"
                )

            else:

                first_num = int(first)
                second_num = int(second)

                year_format = (
                    "%Y" if len(third) == 4
                    else "%y"
                )

                # Unambiguous dates
                if first_num > 12:

                    fmt = f"%d/%m/{year_format}"

                elif second_num > 12:

                    fmt = f"%m/%d/{year_format}"

                # Ambiguous dates
                else:

                    if (
                        1 <= first_num <= 12
                        and 1 <= second_num <= 12
                        and first_num != second_num
                    ):

                        location = (
                            f" (CSV row {row_number})"
                            if row_number is not None
                            else ""
                        )

                        warnings.warn(
                            f"Ambiguous date '{date_str}'{location}. "
                            f"Interpreting as MM/DD/YYYY. "
                            f"If the intended format is DD/MM/YYYY, "
                            f"the resulting date may be incorrect.",
                            UserWarning,
                            stacklevel=2
                        )

                    fmt = (
                        f"%m/%d/{year_format}"
                        if ambiguous_slash == "MDY"
                        else f"%d/%m/{year_format}"
                    )

                date_obj = datetime.strptime(date_part, fmt)

        # YYYYMMDD
        elif re.fullmatch(r"\d{8}", date_part):

            date_obj = datetime.strptime(
                date_part, "%Y%m%d"
            )

        # DD-MMM-YY or DD-MMM-YYYY
        elif re.fullmatch(
            r"\d{1,2}-[A-Za-z]{3}-\d{2,4}", date_part
        ):

            year_format = (
                "%Y" if len(date_part.split("-")[-1]) == 4
                else "%y"
            )

            date_obj = datetime.strptime(
                date_part, f"%d-%b-{year_format}"
            )

        # DD MMM YYYY
        elif re.fullmatch(
            r"\d{1,2} [A-Za-z]{3} \d{4}", date_part
        ):

            date_obj = datetime.strptime(
                date_part, "%d %b %Y"
            )

        # MMM DD, YYYY
        elif re.fullmatch(
            r"[A-Za-z]{3} \d{1,2}, \d{4}", date_part
        ):

            date_obj = datetime.strptime(
                date_part, "%b %d, %Y"
            )

        else:

            raise ValueError("Unrecognized date format")

    except ValueError as e:

        raise ValueError(
            f"Invalid date '{date_str}': {e}"
        ) from e

    return date_obj.strftime("%d.%m.%Y")


# ============================================================
# CURRENCY RATE LOOKUP
# ============================================================

def look_for_currency_rate(code, date_str):
    """
    Looks up the currency exchange rate for a given date.

    date_str MUST be in DD.MM.YYYY format.

    Historical rates (before 2026):
        Rates are converted from BGN to EUR.

    Rates from 2026 onwards:
        Rates are already expressed in EUR.

    Returns:
        Decimal exchange rate.
    """

    # Normalize currency code
    code = str(code).strip().upper()

    if not re.fullmatch(r"[A-Z]{3}", code):
        raise ValueError(
            f"Invalid currency code: {code!r}"
        )

    # Validate date
    try:
        date_obj = datetime.strptime(date_str, "%d.%m.%Y")
    except ValueError as e:
        raise ValueError(
            f"Invalid date '{date_str}'. "
            f"Expected DD.MM.YYYY format."
        ) from e

    year = date_obj.year

    eur_bgn_rate = Decimal("1.95583")

    # Historical rates: until 31.12.2025
    if year < 2026:

        if code == "BGN":
            return Decimal("1") / eur_bgn_rate

        if code == "EUR":
            return Decimal("1")

        convert_rate = True

    # Euro-based rates: from 01.01.2026
    else:

        if code == "BGN":
            raise ValueError(
                f"BGN is not a valid currency for dates "
                f"from 01.01.2026: {date_str}"
            )

        if code == "EUR":
            return Decimal("1")

        convert_rate = False

    filenames = [
        f"{code}_{year}_corrected.csv",
        f"{code}_{year}.csv",
        f"{code}.csv"
    ]

    script_dir = os.path.dirname(os.path.abspath(__file__))

    currency_dir = os.path.join(
        script_dir, "currency_rates"
    )

    paths_to_try = (
        [os.path.join(currency_dir, fn) for fn in filenames]
        + filenames
    )

    for path in paths_to_try:

        if os.path.isfile(path):

            try:

                with open(
                    path,
                    newline="",
                    encoding="utf-8-sig"
                ) as f:

                    reader = csv.reader(f)
                    rows = list(reader)

                    # Skip header if necessary
                    if rows and (
                        not rows[0]
                        or not re.fullmatch(
                            r"\d{2}\.\d{2}\.\d{4}",
                            rows[0][0].strip()
                        )
                    ):
                        rows = rows[1:]

                    for row in rows:

                        if not row:
                            continue

                        if row[0].strip() == date_str:

                            if len(row) < 2:
                                raise ValueError(
                                    f"Missing exchange rate in {path} "
                                    f"for date {date_str}"
                                )

                            try:

                                rate = Decimal(row[1].strip())

                                if not rate.is_finite() or rate <= 0:
                                    raise ValueError(
                                        f"Invalid exchange rate: {rate}"
                                    )

                                if convert_rate:
                                    rate /= eur_bgn_rate

                                return rate

                            except InvalidOperation as e:

                                raise ValueError(
                                    f"Invalid exchange rate value "
                                    f"'{row[1]}' in {path} "
                                    f"for date {date_str}"
                                ) from e

                    raise ValueError(
                        f"Rate not found for {code} on {date_str} "
                        f"in {path}"
                    )

            except Exception as e:

                raise RuntimeError(
                    f"Failed to process currency file "
                    f"'{path}': {e}"
                ) from e

    raise FileNotFoundError(
        f"No currency rate file found for {code} "
        f"among {filenames}"
    )


# ============================================================
# CSV PROCESSING
# ============================================================

def process_csv(input_file, output_file):
    """
    Processes a CSV file containing dates, currency codes
    and optionally amounts.

    Input formats:

        date,currency

        date,currency,amount in currency

    Headers are optional.

    Output for two input columns:

        date,currency,exchange rate

    Output for three input columns:

        date,currency,amount in currency,exchange rate,amount in EUR

    All dates are normalized to DD.MM.YYYY.

    Negative amounts are not allowed.

    The output file is created only after successful processing
    of all input rows.
    """

    input_path = os.path.abspath(input_file)
    output_path = os.path.abspath(output_file)

    if input_path == output_path:
        raise ValueError(
            "Input and output files must be different."
        )

    if not os.path.isfile(input_path):
        raise FileNotFoundError(
            f"Input file not found: {input_path}"
        )

    # --------------------------------------------------------
    # Read input CSV
    # --------------------------------------------------------

    try:

        with open(
            input_path,
            newline="",
            encoding="utf-8-sig"
        ) as f:

            reader = csv.reader(f)
            rows = [
                [cell.strip() for cell in row]
                for row in reader
                if row and any(cell.strip() for cell in row)
            ]

    except Exception as e:

        raise RuntimeError(
            f"Failed to read input file: {e}"
        ) from e

    if not rows:
        raise ValueError("Input CSV file is empty.")

    # --------------------------------------------------------
    # Detect and validate header
    # --------------------------------------------------------

    first_row = rows[0]

    header_2 = ["date", "currency"]

    header_3 = [
        "date",
        "currency",
        "amount in currency"
    ]

    normalized_header = [
        cell.strip().lower()
        for cell in first_row
    ]

    has_header = False

    if normalized_header in (header_2, header_3):

        has_header = True

        input_columns = len(first_row)

        rows = rows[1:]

    else:

        # If the first cell is a valid date, there is no header.
        try:

            convert_date(first_row[0])

            input_columns = len(first_row)

        except ValueError as e:

            raise ValueError(
                f"Invalid CSV header or first date: {first_row}. "
                f"Expected header: "
                f"'date,currency' or "
                f"'date,currency,amount in currency'. "
                f"Details: {e}"
            ) from e

    if input_columns not in (2, 3):
        raise ValueError(
            f"Expected 2 or 3 columns, found {input_columns}."
        )

    # --------------------------------------------------------
    # Prepare output header
    # --------------------------------------------------------

    if input_columns == 2:

        output_header = [
            "date",
            "currency",
            "exchange rate"
        ]

    else:

        output_header = [
            "date",
            "currency",
            "amount in currency",
            "exchange rate",
            "amount in EUR"
        ]

    # --------------------------------------------------------
    # Process rows
    # --------------------------------------------------------

    output_rows = []

    for row_number, row in enumerate(
        rows,
        start=2 if has_header else 1
    ):

        if len(row) != input_columns:

            raise ValueError(
                f"CSV row {row_number}: "
                f"Expected {input_columns} columns, "
                f"found {len(row)}."
            )

        # Normalize date
        try:

            date_str = convert_date(
                row[0],
                ambiguous_slash="MDY",
                row_number=row_number
            )

        except ValueError as e:

            raise ValueError(
                f"CSV row {row_number}: {e}"
            ) from e

        # Normalize currency code
        currency = row[1].strip().upper()

        if not re.fullmatch(r"[A-Z]{3}", currency):

            raise ValueError(
                f"CSV row {row_number}: "
                f"Invalid currency code '{row[1]}'."
            )

        # Look up exchange rate
        try:

            rate = look_for_currency_rate(
                currency,
                date_str
            )

        except Exception as e:

            raise RuntimeError(
                f"CSV row {row_number}: "
                f"Failed to obtain exchange rate: {e}"
            ) from e

        output_row = [
            date_str,
            currency
        ]

        # Process amount if present
        if input_columns == 3:

            try:

                amount = Decimal(row[2].strip())

                if not amount.is_finite():
                    raise ValueError(
                        "Amount must be a finite number."
                    )

                if amount < 0:
                    raise ValueError(
                        "Negative amounts are not allowed."
                    )

            except InvalidOperation as e:

                raise ValueError(
                    f"CSV row {row_number}: "
                    f"Invalid amount '{row[2]}'."
                ) from e

            except ValueError as e:

                raise ValueError(
                    f"CSV row {row_number}: {e}"
                ) from e

            # Calculate EUR amount
            amount_eur = (
                amount * rate
            ).quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP
            )

            output_row.extend([
                format(amount, "f"),
                format(rate, "f"),
                format(amount_eur, "f")
            ])

        else:

            output_row.append(
                format(rate, "f")
            )

        output_rows.append(output_row)

    # --------------------------------------------------------
    # Write output CSV
    # --------------------------------------------------------

    output_dir = os.path.dirname(output_path)

    if not os.path.isdir(output_dir):
        raise FileNotFoundError(
            f"Output directory does not exist: {output_dir}"
        )

    temp_path = None

    try:

        # Write to a temporary file first.
        # The final output is replaced only after successful writing.

        with tempfile.NamedTemporaryFile(
            mode="w",
            newline="",
            encoding="utf-8",
            dir=output_dir,
            suffix=".tmp",
            delete=False
        ) as temp_file:

            temp_path = temp_file.name

            writer = csv.writer(temp_file)

            writer.writerow(output_header)
            writer.writerows(output_rows)

        os.replace(temp_path, output_path)

    except Exception as e:

        if temp_path and os.path.exists(temp_path):
            os.remove(temp_path)

        raise RuntimeError(
            f"Failed to write output file: {e}"
        ) from e

    print(
        f"Successfully processed {len(output_rows)} rows."
    )

    print(
        f"Output file: {output_path}"
    )


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description=(
            "Convert currency amounts to EUR using "
            "historical exchange rates."
        )
    )

    parser.add_argument(
        "input_file",
        help="Input CSV file."
    )

    parser.add_argument(
        "output_file",
        help="Output CSV file."
    )

    args = parser.parse_args()

    try:

        process_csv(
            args.input_file,
            args.output_file
        )

    except Exception as e:

        print(
            f"ERROR: {e}",
            file=sys.stderr
        )

        sys.exit(1)


if __name__ == "__main__":
    main()
