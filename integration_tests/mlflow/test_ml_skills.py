"""
The ML skills' examples, as written, against the test MLflow: the training block of
mageml-train-model runs in a triggered pipeline, which tags its MLflow run with the MageML
run, registers the model and checks it against the release policy of mageml-evaluate-model,
promoting it; mageml-model-inference's block then scores with the promoted version.
"""
import re
import textwrap
import uuid
from pathlib import Path

import pandas as pd
import requests

from integration_tests.mage_runner import run_pipeline
from integration_tests.postgres.test_sql_block_matrix import build

SKILLS = Path(__file__).resolve().parents[2] / '.agents' / 'skills'

LOAD = '''
import numpy as np
import pandas as pd


@data_loader
def load_customers(**kwargs):
    rng = np.random.default_rng(7)
    n = 4000
    customers = pd.DataFrame({
        'customer_id': np.arange(n),
        'signup_at': pd.Timestamp('2025-01-01', tz='UTC')
        + pd.to_timedelta(rng.integers(0, 365, n), unit='D'),
        'tenure_months': rng.integers(1, 60, n),
        'monthly_spend': rng.gamma(4, 20, n).round(2),
        'support_tickets': rng.poisson(1.5, n),
    })
    logit = (-1.0 - 0.05 * customers['tenure_months'] + 0.6 * customers['support_tickets']
             + 0.004 * customers['monthly_spend'])
    customers['churned'] = rng.random(n) < 1 / (1 + np.exp(-logit))
    return customers
'''


def code(skill, index=0, language='python'):
    text = (SKILLS / skill / 'SKILL.md').read_text()
    return [textwrap.dedent(body) for _, body in
            re.findall(rf'^( *)```{language}\n(.*?)^\1```', text, re.S | re.M)][index]


def test_a_triggered_training_run_registers_checks_and_promotes(
    mage_project, mlflow_url, monkeypatch,
):
    monkeypatch.setenv('MLFLOW_TRACKING_URI', mlflow_url)
    model_name = f'churn_model_{uuid.uuid4().hex[:8]}'
    releases = Path(mage_project) / 'releases'
    releases.mkdir(exist_ok=True)
    policy = code('mageml-evaluate-model', language='yaml')
    (releases / f'{model_name}.yaml').write_text(policy)
    train = code('mageml-train-model').replace("'churn_model'", f"'{model_name}'")
    pipeline = build(mage_project, [
        dict(uuid='load', type='data_loader', code=LOAD),
        dict(uuid='train', type='transformer', code=train, upstream=['load']),
    ])

    run_pipeline(pipeline, cutoff='2025-10-01')

    api = f'{mlflow_url}/api/2.0/mlflow'
    alias = requests.get(f'{api}/registered-models/alias',
                         params={'name': model_name, 'alias': 'champion'}, timeout=30)
    assert alias.status_code == 200, 'the passing version must be promoted to champion'
    version = alias.json()['model_version']
    run = requests.get(f'{api}/runs/get', params={'run_id': version['run_id']},
                       timeout=30).json()['run']
    tags = {t['key']: t['value'] for t in run['data']['tags']}
    assert tags['mage.pipeline_uuid'] == pipeline
    assert 'mage.block_run_id' in tags, 'a triggered run links MLflow to its block run'
    metrics = {m['key'] for m in run['data']['metrics']}
    assert {'auc', 'auc_lower', 'eval_rows', 'baseline_auc'} <= metrics
    # The training data's identity is on the run (mlflow.log_input).
    inputs = run['inputs']['dataset_inputs']
    assert inputs[0]['dataset']['name'] == 'customers-before-2025-10-01'
    assert {t['value'] for t in inputs[0]['tags']} == {'training'}

    namespace = {'transformer': lambda f: f, 'test': lambda f: f}
    exec(code('mageml-model-inference').replace("'churn_model'", f"'{model_name}'")
         .replace('churn_model@champion', f'{model_name}@champion'), namespace)
    customers = pd.DataFrame({'tenure_months': [3, 50], 'monthly_spend': [80.5, 20.0],
                              'support_tickets': [4, 0]})
    scored = namespace['score_customers'](customers)
    assert scored['churn_score'].iloc[0] > scored['churn_score'].iloc[1], (
        'a new customer with tickets is likelier to churn'
    )
    # The version that gave each score is beside it, and the block's own tests pass.
    assert set(scored['model_version']) == {version['version']}
    namespace['test_every_customer_has_a_score'](scored)
    namespace['test_scores_are_probabilities'](scored)
