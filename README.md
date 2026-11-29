# PySpark provider for Faker

[![PyPI](https://img.shields.io/pypi/v/faker-pyspark?color=blue)](https://pypi.org/project/faker-pyspark/)
[![Python](https://img.shields.io/pypi/pyversions/faker-pyspark)](https://pypi.org/project/faker-pyspark/)
[![CI](https://github.com/spsoni/faker-pyspark/actions/workflows/python-package.yml/badge.svg)](https://github.com/spsoni/faker-pyspark/actions/workflows/python-package.yml)
[![CodeQL](https://github.com/spsoni/faker-pyspark/actions/workflows/codeql.yml/badge.svg)](https://github.com/spsoni/faker-pyspark/actions/workflows/codeql.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](https://github.com/spsoni/faker-pyspark/blob/main/LICENSE)

Give it a Spark schema, get a DataFrame of realistic, reproducible fake data.

```python
from faker import Faker
from faker_pyspark import PySparkProvider

fake = Faker()
fake.add_provider(PySparkProvider)

df = fake.pyspark_dataframe(
    "id long, first_name string, email string, age int, unit_price decimal(10,2), "
    "signup date, address struct<city:string,postcode:string>, tags array<string>",
    rows=1000,
)
```

The data is fake: it looks real, but it is random. Do not use it as real data.

## Installation

Requires Python 3.11+ and a Java runtime for Spark.

> [!NOTE]
> This README describes 0.10, which is not on PyPI yet. `pip install faker-pyspark`
> currently installs an older release with a different API (see
> [Upgrading from 0.9](#upgrading-from-09)). Until 0.10 is published, install from GitHub:
>
> ```bash
> pip install 'faker-pyspark @ git+https://github.com/spsoni/faker-pyspark'
> pip install 'faker-pyspark[pyspark] @ git+https://github.com/spsoni/faker-pyspark'  # with PySpark
> ```
>
> A build from GitHub reports version 0.9.0 until 0.10 is released, but has the API below.

If your environment already has PySpark (Databricks, EMR, Glue, or your own install), the
plain package is enough:

```bash
pip install faker-pyspark
```

Otherwise pull PySpark in as well:

```bash
pip install 'faker-pyspark[pyspark]'
```

## How columns are filled

For each column, the first of these that applies wins:

1. **An override** you pass for that column.
2. **A `faker` entry in the field's metadata**, so a schema can carry its own instructions.
3. **The column's name.** `email`, `customer_email`, `billing_city`, `fname`, `zip` and
   `uuid` get matching text; `age`, `unit_price`, `latitude`, `rating` and `date_of_birth`
   get plausible ranges. A name matches whole or by its trailing words, so `billing_city`
   finds `city`; generic words such as `name` and `state` match only a whole column name,
   so `product_name` does not get a person's name. The full list is in
   [`_catalog.py`](https://github.com/spsoni/faker-pyspark/blob/main/faker_pyspark/_catalog.py).
4. **The column's type.** Every Spark type is covered: strings (including `varchar(n)` and
   `char(n)`), booleans, all integer sizes, float, double, decimal, date, timestamp,
   timestamp_ntz, binary, day-time intervals, and arrays, maps and structs nested to any
   depth.

A type with no Python value Spark accepts (such as year-month intervals) raises
`UnsupportedTypeError` naming the column, and an override for that column resolves it.

## Overrides

```python
df = fake.pyspark_dataframe(
    "status string, quantity int, sku string, note string, address struct<city:string>",
    rows=500,
    overrides={
        "status": ["new", "paid", "shipped"],              # choose from a list
        "quantity": ("pyint", {"min_value": 1, "max_value": 12}),  # Faker method + arguments
        "sku": "ean13",                                    # Faker method by name
        "note": lambda f: f"ref {f.bothify('??-####')}",   # any function of the Faker
        "address.city": ["Melbourne", "Sydney"],           # nested field, dotted path
    },
)
```

Array elements are addressed with `[]`, as in `"tags[]"` or `"people[].role"`. A misspelt
column name or Faker method is an error, not a silent no-op: it raises
`GeneratorSpecError` naming the column.

The same instructions can live in the schema:

```python
from pyspark.sql.types import StringType, StructField, StructType

schema = StructType([
    StructField("country", StringType(), metadata={"faker": "country_code"}),
    StructField("tier", StringType(), metadata={"faker": {"choices": ["free", "pro"]}}),
    StructField("pin", StringType(), metadata={"faker": {"method": "numerify", "kwargs": {"text": "####"}}}),
])
```

## Reproducible data

All randomness comes from your Faker instance, so seeding it (`fake.seed_instance(n)`, or
`Faker.seed(n)` for every instance) fixes the output:

```python
fake.seed_instance(42)
first = fake.pyspark_dataframe("email string, age int", rows=100)

fake.seed_instance(42)
second = fake.pyspark_dataframe("email string, age int", rows=100)
# first and second hold identical rows
```

Dates and timestamps are drawn from a fixed range (1970 to 2029) rather than from "now", so
a seeded run gives the same values tomorrow as it does today.

## Other options

```python
fake.pyspark_dataframe(
    schema,              # StructType, DDL string, or omit for a random schema
    rows=10,             # default 10
    spark=None,          # default: the active session, or a new one
    null_ratio=0.1,      # share of nulls in nullable columns; default 0.0
    array_size=(1, 3),   # inclusive length range for arrays and maps; default (1, 3)
    locale="ja_JP",      # a locale or list of locales; default: your Faker's locale
)

fake.pyspark_rows(schema, rows=10)          # the same data as a list of dictionaries
fake.pyspark_schema(columns=(3, 8))         # a random schema of realistically named columns
fake.pyspark_schema(columns=5, nested=True)  # ...allowing structs, arrays and maps
```

`pyspark_rows` takes the same options. It needs a Spark session only to parse a DDL
string; given a `StructType` it runs without one, which suits fast unit tests.

Providers you have added to your Faker are available to overrides by method name.

## Errors

Everything this package raises derives from `FakerPySparkError`:

- `GeneratorSpecError` (also a `ValueError`): an override, a `faker` metadata entry or an
  option is not valid.
- `UnsupportedTypeError` (also a `TypeError`): a column's type cannot be generated; give
  that column an override.

## Scale

Rows are currently generated on the driver, at roughly 7,000 rows a second per core for an
eight-column schema, so very large DataFrames are slow. Spark Connect is not supported
yet. Executor-side generation for both is next on the
[roadmap](https://github.com/spsoni/faker-pyspark/blob/main/PLAN.md).

## Command line

Prints a random schema:

```console
$ faker pyspark_schema -i faker_pyspark
StructType([StructField('user_name', StringType(), True), StructField('quantity', IntegerType(), True), ...])
```

## Upgrading from 0.9

Version 0.10 replaced the API. `pyspark_dataframe` and `pyspark_schema` keep their names
with new arguments; `pyspark_update_dataframe`, `pyspark_column_names`, `pyspark_data_dict`
and `pyspark_data_dict_using_schema` are gone, as is the `fake_type` metadata key (use
`faker`). `pyspark_rows` replaces the two `data_dict` methods.

## Contributing

See [CONTRIBUTING.md](https://github.com/spsoni/faker-pyspark/blob/main/CONTRIBUTING.md)
for the development setup, and
[CHANGELOG.md](https://github.com/spsoni/faker-pyspark/blob/main/CHANGELOG.md) for what
changed between releases.
