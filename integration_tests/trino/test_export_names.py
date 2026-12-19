"""
Column names in Trino exports. Names that clean to one (a b, a-b and a.b are all a_b)
failed at the insert with DUPLICATE_COLUMN_NAME, after a replace had already deleted the
table's rows (L-242).
"""
import pandas as pd
import pytest


def test_names_that_become_one_are_refused_before_any_statement(
    mage_trino, trino_catalog, trino_schema, tr,
):
    trino = mage_trino
    trino.export(pd.DataFrame({'id': [1, 2]}), trino_schema, 'kept', index=False)

    merged = pd.DataFrame({'id': [3], 'a b': [1], 'a-b': [2]})
    with pytest.raises(ValueError, match=r"'a_b': \['a b', 'a-b'\]"):
        trino.export(merged, trino_schema, 'kept', if_exists='replace', index=False)
    with pytest.raises(ValueError, match='same name after cleaning'):
        trino.export(merged, trino_schema, 'made_new', index=False)

    assert tr(f'SELECT count(*) FROM {trino_catalog}.{trino_schema}.kept') == [[2]], (
        'the replace deleted the rows before it failed')
    assert tr(f"SHOW TABLES FROM {trino_catalog}.{trino_schema} LIKE 'made_new'") == []
