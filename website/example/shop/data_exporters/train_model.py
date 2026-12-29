from pathlib import Path

import polars as pl
import skops.io
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

FEATURES = ['recency_days', 'frequency', 'monetary_usd']


@data_exporter
def train_model(customers: pl.DataFrame, *args, **kwargs) -> None:
    train, held_out = train_test_split(
        customers, test_size=0.3, random_state=7,
        stratify=customers['left'],
    )
    model = make_pipeline(StandardScaler(), LogisticRegression())
    model.fit(train.select(FEATURES), train['left'])
    scores = model.predict_proba(held_out.select(FEATURES))[:, 1]
    auc = roc_auc_score(held_out['left'], scores)
    if auc < 0.8:
        raise ValueError(f'AUC {auc:.3f}: the model in use stays')
    Path('models').mkdir(exist_ok=True)
    skops.io.dump(model, 'models/churn.skops')
    print(f'AUC {auc:.3f} on {held_out.height} customers it had not seen')
