# Share a dataset with a partner

*Share a dataset through Delta Sharing, make the partner's profile file, read it with pandas as they would, and revoke it.*

You share the store sales of [Make a daily sales report](daily-sales-report.md)
with a partner, Acme, make their profile file, read the table as Acme would, and revoke
their access. It takes about ten minutes.

## Before you start

The project and dataset of the daily sales report, steps 1 and 2: the project `shop`, its
pipeline `store_sales` run once, and the dataset `store_sales` in `datasets.yaml`. Start
the project:

```bash
mage start shop
```

## 1. Make the share

In `shop`, next to `datasets.yaml`, create `shares.yaml`:

```yaml
shares:
  - name: partners
    tables:
      - dataset: store_sales
        schema: sales
    recipients: [acme]
```

Check it:

```bash
mage shares shop
```

It lists the share, its table `sales.store_sales` with its version (the run that published
it) and `recipient acme: no token`.

## 2. Make Acme's profile file

```bash
mage shares shop token partners acme --output acme.share
```

`acme.share` holds the server's address, Acme's token and its expiry. In a real share you
send it to Acme privately; MageML does not show the token again.

## 3. Read it as Acme

Acme needs only the Delta Sharing client (`pip install delta-sharing`):

```python
import delta_sharing

profile = 'acme.share'
client = delta_sharing.SharingClient(profile)
print([table.name for table in client.list_all_tables()])

sales = delta_sharing.load_as_pandas(f'{profile}#partners.sales.store_sales')
print(sales.groupby('store')['revenue'].sum().sort_values(ascending=False))
```

```bash
python read_sales.py
```

It prints `['store_sales']`, then revenue per store: `south 250.0`, `north 200.0`,
`east 75.5`.

Run the pipeline again and run `read_sales.py` again: Acme reads the new run's data, a new
version of the table.

## 4. Revoke it

```bash
mage shares shop revoke partners acme
```

`read_sales.py` now fails: the token is no longer valid. Removing `acme` from `recipients`
in `shares.yaml` does the same.

## Next

- [Delta Sharing](delta-sharing.md): every setting, what a table serves,
  and other clients.
- [Column tags and masking](column-governance.md): tagged columns are left
  out of shared tables.
