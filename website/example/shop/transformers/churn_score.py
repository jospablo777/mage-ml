import numpy as np
import polars as pl

from mage_ai.pipeline_services.models import load_artifact

if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import test, transformer

FEATURES = ['recency_days', 'frequency', 'monetary_usd']


@transformer
def churn_score(customers: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    model = load_artifact('models/churn.skops')
    score = model.predict_proba(customers.select(FEATURES))[:, 1]
    risk = np.where(score >= 0.5, 'high', 'low')
    return customers.with_columns(churn_score=pl.Series(score), risk=pl.Series(risk))


@test
def test_scores_are_probabilities(output: pl.DataFrame, *args) -> None:
    assert output['churn_score'].is_between(0, 1).all()
