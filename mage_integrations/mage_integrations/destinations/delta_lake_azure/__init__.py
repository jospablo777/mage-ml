from typing import Dict
from urllib.parse import urlparse

from azure.storage.blob import ContainerClient

from mage_integrations.destinations.delta_lake.base import DeltaLake as BaseDeltaLake
from mage_integrations.destinations.delta_lake.base import main


def container_name(table_uri: str) -> str:
    """
    The container of abfss://container@account.dfs.core.windows.net/path, or of
    abfs://container/path and az://container/path. It was read with //(.*?)@, which the
    forms without an account do not match (I-686).
    """
    return urlparse(table_uri).netloc.split('@')[0]


def delta_log_prefix(table_uri: str) -> str:
    """The blob name prefix of a table's Delta log in its container."""
    path = urlparse(table_uri).path.strip('/')
    return f'{path}/_delta_log/' if path else '_delta_log/'


class DeltaLakeAzure(BaseDeltaLake):
    def build_client(self):
        return ContainerClient(
            f"https://{self.config['account_name']}.blob.core.windows.net",
            container_name(self.config['table_uri']),
            credential={'account_name': self.config['account_name'],
                        'account_key': self.config['access_key']}
        )

    def test_connection(self) -> None:
        client = self.build_client()
        if client.exists() is True:
            return True
        else:
            raise Exception

    def build_storage_options(self) -> Dict:
        return {
            'azure_storage_account_name': self.config['account_name'],
            'azure_storage_access_key': self.config['access_key']
        }

    def build_table_uri(self, stream: str) -> str:
        return self.config['table_uri']

    def check_and_create_delta_log(self, stream: str) -> bool:
        """
        Whether the table has a Delta log. It was looked for at the container's root, so a
        table under a path (abfss://container@account.dfs.core.windows.net/lake/orders)
        never had one.
        """
        client = self.build_client()
        prefix = delta_log_prefix(self.config['table_uri'])
        return next(iter(client.list_blobs(name_starts_with=prefix)), None) is not None


if __name__ == '__main__':
    main(DeltaLakeAzure)
