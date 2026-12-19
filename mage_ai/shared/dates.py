import datetime
from typing import List, Optional, Tuple

import pytz

from mage_ai.shared.array import find_index


def utc_now() -> datetime.datetime:
    """
    The current UTC time without tzinfo, the value datetime.utcnow() returned.

    datetime.utcnow() is deprecated since Python 3.12. Callers compare the result with
    naive timestamps stored in UTC, so it stays naive.
    """
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def as_utc(value: Optional[datetime.datetime]) -> Optional[datetime.datetime]:
    """
    A time from the database with its UTC zone. SQLite returns the UTC times Mage stores
    without a zone, and timestamp() reads such a time as local time: on a machine that is
    not on UTC, a block or pipeline run looked hours younger and never timed out.
    """
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=datetime.timezone.utc)


def compare(date1, date2) -> Optional[int]:
    if date1 is None or date2 is None:
        return None

    # A time without a zone is a UTC time from the database (as_utc): astimezone read it as
    # the machine's local time, so off UTC every check against a stored time was off by the
    # zone's offset, such as an SLA alert six hours late in Chicago (L-261).
    date1_utc = as_utc(date1).astimezone(pytz.UTC)
    date2_utc = as_utc(date2).astimezone(pytz.UTC)

    if date1_utc < date2_utc:
        return -1
    elif date1_utc > date2_utc:
        return 1
    else:
        return 0


def n_days_ago(n: int) -> str:
    day = datetime.datetime.now() - datetime.timedelta(days=n)
    return day.strftime('%Y-%m-%d')


def str_to_timedelta(period_str: str):
    unit = period_str[-1]
    if unit not in ['d', 'h', 'w']:
        raise Exception('Please provide a valid period unit ("d", "h", or "w")')
    if unit == 'd':
        return datetime.timedelta(days=int(period_str[:-1]))
    elif unit == 'h':
        return datetime.timedelta(hours=int(period_str[:-1]))
    elif unit == 'w':
        return datetime.timedelta(weeks=int(period_str[:-1]))
    return None


def week_of_month(day: datetime.datetime) -> int:
    first_day = day.replace(day=1)
    # e.g. 4 for Friday
    first_day_weekday = first_day.weekday()

    # e.g. 7 - 5 = 2
    first_week_last_day = 7 - ((first_day_weekday + 1) % 7)
    # If the 1st day is Friday, then Saturday is the 2nd, and that is the end of the 1st week
    day_ranges_per_week: List[Tuple[int, int]] = [
        (1, first_week_last_day),
    ]

    for i in range(0, 5):
        # 0: (3, 9)
        # 1: (10, 16)
        # 2: (17, 23)
        # 3: (24, 30)
        # 4: (31, 37)
        day_ranges_per_week.append(
            (
                first_week_last_day + 1 + (7 * i),
                first_week_last_day + (7 * (i + 1)),
            ),
        )

    # If the first day of the month is a Friday, here are the day ranges for each week:
    # Week 1: 1 - 2
    # Week 2: 3 - 9
    # Week 3: 10 - 16
    # Week 4: 17 - 23
    # Week 5: 24 - 30
    # Week 6: 31 - 37

    day_of_month = day.day

    def _compare(tup):
        week_start, week_end = tup
        return day_of_month >= week_start and day_of_month <= week_end

    return find_index(_compare, day_ranges_per_week) + 1
