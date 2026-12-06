from typing import Dict

# Block configuration: how many records of a stream one call of an integration
# pipeline's transformer receives. 1 calls it once per record.
CONFIG_KEY_RECORDS_PER_CALL = 'records_per_call'
# Large enough that the call costs nothing next to the work done on the frame, small
# enough to keep one frame of a batch (50,000 records by default) in memory at a time.
RECORDS_PER_CALL = 10_000


def records_per_call(configuration: Dict) -> int:
    value = (configuration or {}).get(CONFIG_KEY_RECORDS_PER_CALL)
    if value is None or value == '':
        return RECORDS_PER_CALL
    if isinstance(value, bool) or not str(value).strip().isdigit() or int(value) < 1:
        raise ValueError(
            f'{CONFIG_KEY_RECORDS_PER_CALL} must be a positive whole number, not {value!r}.',
        )
    return int(value)
