from mage_ai.api.presenters.BasePresenter import BasePresenter


class DatasetPresenter(BasePresenter):
    default_attributes = [
        'block',
        'block_run_id',
        'checks',
        'columns',
        'column_lineage',
        'column_tags',
        'coverage',
        'data_through',
        'dependencies',
        'description',
        'freshness',
        'id',
        'max_age',
        'name',
        'output',
        'owner',
        'pipeline',
        'pipeline_run_id',
        'published_at',
        'rows',
        'runs',
        'shares',
        'source',
        'tag_definitions',
        'time_column',
    ]
