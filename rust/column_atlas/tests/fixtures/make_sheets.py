"""Writes sheets.xlsx, the workbook of tests/files.rs (run: uv run python make_sheets.py)."""
import datetime
from pathlib import Path

import openpyxl

book = openpyxl.Workbook()
sheet = book.active
sheet.title = 'orders'
sheet.append(['order_id', 'amount', 'paid', 'ordered_at', 'note', 'mixed', None, 'order_id'])
sheet.append([1, 9.5, True, datetime.datetime(2026, 1, 2, 3, 4, 5), 'first', 1, 'x', 10])
sheet.append([2, 12, False, datetime.datetime(2026, 1, 3), None, 'two', None, 20])
sheet.append([3, None, True, None, 'third', 3.5, 'z', 30])
book.create_sheet('notes').append(['text'])
book.properties.creator = 'MageML'
book.properties.created = datetime.datetime(2026, 1, 1)
book.properties.modified = datetime.datetime(2026, 1, 1)
book.save(Path(__file__).with_name('sheets.xlsx'))
