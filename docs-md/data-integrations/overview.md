# Overview

*Data integration is the process of synchronizing data between two systems.*

<img src="https://www.radicalcompliance.com/wp-content/uploads/2021/02/data-meme.gif" alt="Data integrations" />

## Requirements

> [!WARNING]
> Data integration pipelines need the `integrations` extra (`uv pip install
> "mage-ml[integrations]"`): the engine and the `mage-integrations` package. The image built
> from the repository's Dockerfile includes every connector's libraries. In a source
> checkout, add `--extra integrations-all` to the `uv sync` command you installed with.

### Connector extras

The PostgreSQL, MySQL, MongoDB, Amazon S3 and Google Cloud Storage sources and destinations,
the API, Azure Blob Storage, ClickHouse, DynamoDB and SFTP sources, SQL Server both ways, and the Amplitude, ClickHouse, Kafka, Delta Lake,
Elasticsearch, OpenSearch and Trino destinations, run on the engine and need nothing else. A Python connector with libraries of
its own has an extra of `mage-integrations`, so an installation holds only the libraries of
the connectors it uses (`mage-integrations[all]`, or `mage-ml[integrations-all]`, installs
them all: about 140 packages and 1 GB). A run whose connector's libraries are missing stops
before it starts and gives the command, such as `uv pip install
"mage-integrations[snowflake]"`. The other connectors need no extra.

| Extra | Connectors |
| --- | --- |
| `airtable` | airtable destination, airtable source |
| `bigquery` | bigquery destination, bigquery source |
| `couchbase` | couchbase source |
| `doris` | doris destination, doris source |
| `facebook-ads` | facebook_ads source |
| `google-ads` | google_ads source |
| `google-analytics` | google_analytics source |
| `google-search-console` | google_search_console source |
| `google-sheets` | google_sheets source |
| `hubspot` | hubspot source |
| `oracledb` | oracledb destination, oracledb source |
| `pipedrive` | pipedrive source |
| `postmark` | postmark source |
| `redshift` | redshift destination, redshift source |
| `salesforce` | salesforce destination, salesforce source |
| `singer-python` | the Python programs of the connectors the engine runs (the fallback below) |
| `snowflake` | snowflake destination, snowflake source |
| `stripe` | stripe source |
| `teradata` | teradata destination, teradata source |
| `twitter-ads` | twitter_ads source |
| `zendesk` | zendesk source |

### The Python fallback

From 0.7.0, each connector the engine runs keeps its earlier Python program as a fallback,
off by default (0.6.0 has the engine only). A run never switches to it by itself: the two differ on purpose in places, which
each connector's page lists. To run a connector on its Python program:

1. Install its libraries: `uv pip install "mage-ml[singer-python]"` (not part of
   `integrations-all`, so images stay small).
2. Set `singer_runtime: python` in the source's or destination's config, or
   `MAGE_SINGER_RUNTIME=python` on the server for every connector. `singer_runtime:
   engine` in a config keeps that connector on the engine.

When a sync, a connection test, a discovery or a sample fails on the engine, the error ends
with these two steps. Please report the engine's error as well. The SQL Server Python
program also needs an ODBC driver, FreeTDS's or Microsoft's, which MageML does not install.

### Settings stay off the command line

MageML hands a connector program its config, catalog and state in files only the server's
user can read (a folder made for the run, removed when the program ends), not as
`--config_json` and the like on its command line. Every user of the machine can read a
process's command line (`ps`), and Linux refuses one argument of 128 KiB or more, which a
catalog of a few hundred tables reaches. The Python destinations still take their catalog
as `--catalog_json`, the only form they read; their config is in a file.

## Use cases

### Syncing external data → internal systems

If you have data in 3rd party systems (e.g other SaaS tools) and you want that
data available in your database, data warehouse, or data lake, you can use MageML
to sync data between those systems.

### Syncing internal data → external systems (reverse)

Your internal database or data warehouse may contain application data generated
by your users or customers. This data can be valuable if used in conjunction
with 3rd party SaaS tools.

You can use MageML to sync data from your internal systems, and have that data
appear in various 3rd party SaaS tools.

---

## How to build a data integration pipeline

[Documentation here](../guides/data-integration-pipeline.md)

---

## Sources

A source is a system that you want to load data from and synchronize it into
another system. A source can be a 3rd party API, SaaS, database, data warehouse,
or a data lake.

Read more about Sources:

- [Technical documentation](sources/overview.md)
- [Add a new source](../contributing/data-integrations/add-new-source.md)

### Available sources

- [Airtable](sources/airtable.md)
- [Amazon S3](sources/amazon_s3.md)
- [Amplitude](sources/amplitude.md)
- [API](sources/api.md)
- [Azure Blob Storage](sources/azure_blob_storage.md)
- [BigQuery](sources/bigquery.md)
- [Chargebee](sources/chargebee.md)
- [Commercetools](sources/commercetools.md)
- [ClickHouse](sources/clickhouse.md)
- [Couchbase](sources/couchbase.md)
- [Datadog](sources/datadog.md)
- [Doris](sources/doris.md)
- [Dremio](sources/dremio.md)
- [DynamoDB](sources/dynamodb.md)
- [Facebook Ads](sources/facebook_ads.md)
- [Freshdesk](sources/freshdesk.md)
- [Front](sources/front.md)
- [GitHub](sources/github.md)
- [Google Ads](sources/google_ads.md)
- [Google Analytics](sources/google_analytics.md)
- [Google Cloud Storage](sources/google_cloud_storage.md)
- [Google Search Console](sources/google_search_console.md)
- [Google Sheets](sources/google_sheets.md)
- [HubSpot](sources/hubspot.md)
- [Intercom](sources/intercom.md)
- [Knowi](sources/knowi.md)
- [LinkedIn Ads](sources/linkedin_ads.md)
- [Microsoft SQL Server](sources/mssql.md)
- [Mode](sources/mode.md)
- [Monday](sources/monday.md)
- [MongoDB](sources/mongodb.md)
- [MySQL](sources/mysql.md)
- [OracleDB](sources/oracledb.md)
- [Outreach](sources/outreach.md)
- [Paystack](sources/paystack.md)
- [Pipedrive](sources/pipedrive.md)
- [PostgreSQL](sources/postgresql.md)
- [Postmark](sources/postmark.md)
- [PowerBI](sources/powerbi.md)
- [Redshift (Amazon Web Services)](sources/redshift.md)
- [Salesforce](sources/salesforce.md)
- [SFTP](sources/sftp.md)
- [Snowflake](sources/snowflake.md)
- [Stripe](sources/stripe.md)
- [Tableau](sources/tableau.md)
- [Teradata](sources/teradata.md)
- [Twitter Ads](sources/twitter_ads.md)
- [Zendesk](sources/zendesk.md)

MageML follows the data engineering standard for data integrations called the
[Singer Spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

Sources (taps) developed by the open-source community can be adapted to MageML. Here is a
[short list of available ones](https://www.singer.io/#taps).

> [!NOTE]
> Don’t see a source you need?
>
> See [Add a new source](../contributing/data-integrations/add-new-source.md), or open an issue on
> GitHub.
>

[Open an issue on GitHub](https://github.com/jospablo777/mage-ml/issues)

---

## Destinations

A destination is a system that you want to export data into. A destination can
be a 3rd party API, SaaS, database, data warehouse, or a data lake.

Read more about destinations:

- [Technical documentation](destinations/overview.md)
- [Add a new destination](../contributing/data-integrations/add-new-destination.md)

### Available destinations

- [Airtable](destinations/airtable.md)
- [Amazon Web Services (AWS) Redshift](destinations/redshift.md)
- [Amazon Web Services (AWS) S3](destinations/amazon_s3.md)
- [BigQuery](destinations/bigquery.md)
- [Clickhouse](destinations/clickhouse.md)
- [Delta Lake (S3)](destinations/delta_lake_s3.md)
- [Delta Lake (Azure)](destinations/delta_lake_azure.md)
- [Doris](destinations/doris.md)
- [Elasticsearch](destinations/elasticsearch.md)
- [Google Cloud Storage](destinations/google_cloud_storage.md)
- [Kafka](destinations/kafka.md)
- [Microsoft SQL Server](destinations/mssql.md)
- [MongoDB](destinations/mongodb.md)
- [MySQL](destinations/mysql.md)
- [Opensearch](destinations/opensearch.md)
- [OracleDB](destinations/oracledb.md)
- [PostgreSQL](destinations/postgresql.md)
- [Salesforce](destinations/salesforce.md)
- [Snowflake](destinations/snowflake.md)
- [Teradata](destinations/teradata.md)
- [Trino](destinations/trino.md)

MageML follows the data engineering standard for data integrations called the
[Singer Spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

Destinations (targets) developed by the open-source community can be adapted to MageML.
Here is a [short list of available ones](https://www.singer.io/#targets).

> Don’t see a destination you need?
>
> Check out the next section on <b>Add a new destination</b> or tell us in
> [GitHub issues](https://github.com/jospablo777/mage-ml/issues) and we can help you build it.

[Open an issue on GitHub](https://github.com/jospablo777/mage-ml/issues)
