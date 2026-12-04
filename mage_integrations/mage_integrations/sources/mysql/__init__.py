from typing import List

from mage_integrations.connections.mysql import ConnectionMethod
from mage_integrations.connections.mysql import MySQL as MySQLConnection
from mage_integrations.sources.base import main
from mage_integrations.sources.constants import (
    COLUMN_FORMAT_DATETIME,
    COLUMN_TYPE_BOOLEAN,
    COLUMN_TYPE_INTEGER,
    COLUMN_TYPE_NUMBER,
)
from mage_integrations.sources.sql.base import Source


class MySQL(Source):
    def build_connection(self) -> MySQLConnection:
        return MySQLConnection(
            database=self.config['database'],
            host=self.config['host'],
            password=self.config['password'],
            port=self.config.get('port', 3306),
            username=self.config['username'],
            connection_method=self.config.get('connection_method', ConnectionMethod.DIRECT),
            conn_kwargs=self.config.get('conn_kwargs'),
            ssh_host=self.config.get('ssh_host'),
            ssh_port=self.config.get('ssh_port', 22),
            ssh_username=self.config.get('ssh_username'),
            ssh_password=self.config.get('ssh_password'),
            ssh_pkey=self.config.get('ssh_pkey'),
            verbose=0 if self.discover_mode or self.discover_streams_mode else 1,
        )

    def build_discover_query(self, streams: List[str] = None):
        database = self.config['database']

        query = f"""
SELECT
    TABLE_NAME
    , COLUMN_DEFAULT
    , COLUMN_KEY
    , COLUMN_NAME
    , COLUMN_TYPE
    , IS_NULLABLE
FROM information_schema.columns
WHERE table_schema = '{database}'
        """
        if streams:
            table_names = ', '.join([f"'{n}'" for n in streams])
            query = f'{query}\nAND TABLE_NAME IN ({table_names})'
        return query

    def column_type_mapping(self, column_type: str, column_format: str = None) -> str:
        if COLUMN_FORMAT_DATETIME == column_format:
            return 'DATETIME'
        elif COLUMN_TYPE_INTEGER == column_type:
            # UNSIGNED wrapped negative bookmarks around; DECIMAL(20, 0) holds signed and
            # unsigned 64-bit integers.
            return 'DECIMAL(20, 0)'
        # MySQL's CAST takes none of VARCHAR, BOOL or TEXT, so bookmarks and filters on
        # those columns failed, and DECIMAL alone is DECIMAL(10, 0), which rounded 2.5 to 3
        # (I-656).
        elif COLUMN_TYPE_NUMBER == column_type:
            return 'DECIMAL(65, 30)'
        elif COLUMN_TYPE_BOOLEAN == column_type:
            return 'SIGNED'
        return 'CHAR'

    def _build_comparison_statement(self, col, val, properties, operator='='):
        # A backslash escapes in MySQL's string literals: doubled, it is itself (I-657).
        if isinstance(val, str):
            val = val.replace('\\', '\\\\')
        # MySQL's BOOL is TINYINT(1): True compares as 1, where 'True' cast to a number
        # was 0 and matched every row.
        elif isinstance(val, bool):
            val = int(val)
        return super()._build_comparison_statement(col, val, properties, operator=operator)

    def update_column_names(self, columns: List[str]) -> List[str]:
        return list(map(lambda column: self.wrap_column_in_quotes(column), columns))

    def wrap_column_in_quotes(self, column: str) -> str:
        if "`" not in column:
            return f'`{column}`'

        return column


if __name__ == '__main__':
    main(MySQL)
