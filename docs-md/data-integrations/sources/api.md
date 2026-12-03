# API Source Configuration

*>*

MageML can read from any RESTful or file-based API. It extracts data from JSON, CSV, TSV and XLSX responses and infers the schema.

Sample public APIs for testing: https://apipheny.io/free-api/

## Configuration fields

You must enter the following credentials when configuring this source:

| Key | Description | Required or optional |
| --- | --- | --- |
| `url` | API URL | Required |
| `method` | `GET` or `POST` | Optional: `GET` is default |
| `query` | URL query parameters. | Optional |
| `payload` | When method is `POST`, this payload is used in the request body. | Optional |
| `headers` | Request headers. | Optional |
| `response_parser` | Parse the API response using dot notation (`data.items`, `data.pages[0].rows`). The result is an array of rows, or one object as one row. | Optional |
| `columns` | Names for rows that are not JSON objects (an array of strings, or of arrays). Without them, the columns are `col0`, `col1`, ... | Optional |
|`separator`| The CSV answer's separator, one character (`\t` for TSV). | Optional: ',' is default|
|`has_header`| Whether a CSV or Excel answer's first row names the columns (else `column_1`, ... for CSV, `0`, `1`, ... for Excel). | Optional: False is default|
|`verify_ssl`| `false` accepts any TLS certificate (a server with a self-signed one). | Optional: `true` is default|

The source sends one request per sync. It does not follow pagination.

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It writes the catalog and records that MageML's
Python program wrote, which it replaced.

- One stream, `api`, of the answer's rows. The answer is read as its content shows it:
  gzip (CSV inside), a JSON object or array, an Excel workbook, other text as CSV; Google
  Sheets links by their `output=` format (`csv`, `tsv`, `xlsx`).
- CSV columns are typed from all their values (integers, numbers, booleans, text); Excel's
  first sheet as pandas read it (a column of numbers with a blank becomes decimal numbers,
  dates become ISO 8601 text); JSON rows keep their values, nested ones too. Column types:
  integer, number, boolean, object, array, or text for anything else or a mix.
- The answer downloads to a temporary file in `TMPDIR`. CSV answers are read from it a row
  at a time, so memory does not grow with their size; JSON answers' text and Excel
  workbooks are read whole.
- `query` is added to the URL's own parameters (the config's win). A `payload` is a form,
  or JSON when `headers` has a JSON `Content-Type`.
- Different from the Python program: an answer other than 2xx fails with its status (it
  read the error's body as data); the URL's own parameters are kept (it mangled them);
  certificates are checked unless `verify_ssl` is false (it never checked them); a JSON
  object is one row (it failed); a payload under a JSON `Content-Type` is JSON (it sent a
  form); a headerless workbook's SCHEMA lists its columns (it listed none).

The [API to PostgreSQL tutorial](../../guides/api-json-to-postgres.md) loads a JSON API.

## Example configs

### Example GET API 1

```json
url: https://api.plos.org/search
query:
  q: "title:DNA"
headers:
  Content-Type: application/json
response_parser: response.docs[0].author_display
columns:
  - author_display
```

The response from the above endpoint is:

```json
{
  "response": {
    "numFound": 5669,
    "start": 0,
    "maxScore": 6.7217336,
    "docs": [
      {
        "id": "10.1371/journal.pone.0000290",
        "journal": "PLoS ONE",
        "eissn": "1932-6203",
        "publication_date": "2007-03-14T00:00:00Z",
        "article_type": "Research Article",
        "author_display": [
          "Rayna I. Kraeva",
          "Dragomir B. Krastev",
          "Assen Roguev",
          "Anna Ivanova",
          "Marina N. Nedelcheva-Veleva",
          "Stoyno S. Stoynov"
        ],
        "abstract": [
          "Nucleic acids, due to their structural and chemical properties, can form double-stranded secondary structures that assist the transfer of genetic information and can modulate gene expression. ",
          "However, the nucleotide sequence alone is insufficient in explaining phenomena like intron-exon recognition during RNA processing. This raises the question whether nucleic acids are endowed with other attributes that can contribute to their biological functions. ",
          "In this work, we present a calculation of thermodynamic stability of DNA/DNA and mRNA/DNA duplexes across the genomes of four species in the genus Saccharomyces by nearest-neighbor method. ",
          "The results show that coding regions are more thermodynamically stable than introns, 3′-untranslated regions and intergenic sequences. Furthermore, open reading frames have more stable sense mRNA/DNA duplexes than the potential antisense duplexes, a property that can aid gene discovery. ",
          "The lower stability of the DNA/DNA and mRNA/DNA duplexes of 3′-untranslated regions and the higher stability of genes correlates with increased mRNA level. These results suggest that the thermodynamic stability of DNA/DNA and mRNA/DNA duplexes affects mRNA transcription."
        ],
        "title_display": "Stability of mRNA/DNA and DNA/DNA Duplexes Affects mRNA Transcription",
        "score": 6.7217336
      }
    ]
  }
}
```

However, with the `response_parser` value of `response.docs[0].author_display`,
the data that is extracted from the API’s response is:

```json
[
  "Rayna I. Kraeva",
  "Dragomir B. Krastev",
  "Assen Roguev",
  "Anna Ivanova",
  "Marina N. Nedelcheva-Veleva",
  "Stoyno S. Stoynov"
]
```

Since each item in the final data is not a JSON object, the `columns` configuration value is required.

The final data is converted into a JSON object before being outputted to its destination:

```json
[
  {
    "author_display": "Rayna I. Kraeva"
  },
  {
    "author_display": "Dragomir B. Krastev"
  },
  {
    "author_display": "Assen Roguev"
  },
  {
    "author_display": "Anna Ivanova"
  },
  {
    "author_display": "Marina N. Nedelcheva-Veleva"
  },
  {
    "author_display": "Stoyno S. Stoynov"
  }
]
```

<br />

### Example GET API 2

```json
url: https://api.coingecko.com/api/v3/coins/markets
query:
  vs_currency: usd
```

The response from the above endpoint is:

```json
[
  {
    "id": "bitcoin",
    "symbol": "btc",
    "name": "Bitcoin",
    "image": "https://assets.coingecko.com/coins/images/1/large/bitcoin.png?1547033579",
    "current_price": 17154.23,
    "market_cap": 329331527834,
    "market_cap_rank": 1,
    "fully_diluted_valuation": 359638803581,
    "total_volume": 14339246353,
    "high_24h": 17227.56,
    "low_24h": 17107.75,
    "price_change_24h": 18.57,
    "price_change_percentage_24h": 0.10839,
    "market_cap_change_24h": -425260465.15130615,
    "market_cap_change_percentage_24h": -0.12896,
    "circulating_supply": 19230300.0,
    "total_supply": 21000000.0,
    "max_supply": 21000000.0,
    "ath": 69045,
    "ath_change_percentage": -75.16662,
    "ath_date": "2021-11-10T14:24:11.849Z",
    "atl": 67.81,
    "atl_change_percentage": 25185.95387,
    "atl_date": "2013-07-06T00:00:00.000Z",
    "roi": null,
    "last_updated": "2022-12-11T00:32:01.695Z"
  }
]
```

Because there is no `response_parser`, the final data matches the exact response from the API.

Since each item in the final data is a JSON object, the `columns` configuration value isn’t required.

<br />

### Example POST API

```yaml
url: https://api.something.com/users
method: POST
payload:
  user:
    first_name: Urza
    power: 10
headers:
  "Content-Type": "application/json"
  token: abc123
response_parser: "user"
```

<br />

### Example XLSX or CSV

```yaml
url: https://docs.google.com/spreadsheets/d/e/2PACX-1vTLcLUBAJAWf-8NQSjlbB3E4LR6DWk5QIZC-KtRb1j2CXXcgY6mE6vOJAW8PoJ1BAOgjXYpE4tY1LAD/pub?output=xlsx
method: GET
has_header: True
```
The response from the above endpoint is:

```
teste,first_name,second_name,email
1,Sadella,Tythacott,stythacott0@sina.com.cn
2,Melessa,Flaune,mflaune1@si.edu
3,Caroljean,Filipowicz,cfilipowicz2@guardian.co.uk
4,Doll,Wannan,dwannan3@people.com.cn
5,Nancy,Giraudy,ngiraudy4@pagesperso-orange.fr
6,Dominic,Bimson,dbimson5@vinaora.com
7,Kikelia,Bishopp,kbishopp6@cdc.gov
8,Andrus,Pomfrett,apomfrett7@wikipedia.org
9,Wildon,Fillingham,wfillingham8@google.co.uk
10,Alfonse,Leechman,aleechman9@jalbum.net
11,Phil,Emblem,pemblema@opera.com
12,Eyde,Brewer,ebrewerb@istockphoto.com
....
```
Data can also be checked by clicking the "Load sample data" button.
