# clockpipe

![](https://img.shields.io/badge/language-Rust-red) ![](https://img.shields.io/badge/version-0.9.0-brightgreen) [![GitHub license](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/myyrakle/clockpipe/blob/master/LICENSE)

- Data synchronization pipeline tool for self-host clickhouse users.
- Automatically records data from the original source into Clickhouse, implemented through CDC.

## Supported Source

- PostgreSQL (ready)
- MongoDB (ready)
- MySQL (ready)
- CassandraDB (not yet)
- ScyllaDB (not yet)

## Install

Build from source code

```bash
git clone https://github.com/myyrakle/clockpipe
cd clockpipe
cargo install --path .
```

Using Cargo

```bash
cargo install clockpipe
```

Using Docker

```bash
sudo docker run -v $(pwd)/clockpipe-config.json:/app/config.json --network host myyrakle/clockpipe:v0.9.0
```

## Requirements & Limits

- Each source has its own set of prerequisites and limitations.
- Please refer to the respective documentation.

1. [PostgreSQL](./docs/postgres/README.md)
2. [MongoDB](./docs/mongodb/README.md)
3. [MySQL](./docs/mysql/README.md)

## How to Run

- Prepare config file. ([See documentation](./docs/README.md))
- Enter the information about the source table you want to synchronize. (postgres example)

```json
    "tables": [
        {
            "schema_name": "public",
            "table_name": "foo"
        },
        {
            "schema_name": "public",
            "table_name": "user_table"
        }
    ]
```

- Then, Run it

```bash
clockpipe run --config-file ./clockpipe-config.json
```

- Pipe automatically creates and synchronizes tables in Clickhouse by querying table information.

- If you don't want the initial synchronization, use the skip_copy option. (CDC-based synchronization still works.)

```json
    "tables": [
        {
            "schema_name": "public",
            "table_name": "user_table",
            "skip_copy": true
        }
    ]
```

- The initial copy state is stored in the `_clockpipe_copy_state` table in the target ClickHouse database. If the worker stops before a table's copy completes, the next start truncates that ClickHouse table and copies it again. A non-empty table without an unfinished copy is treated as already copied. Copies interrupted before this table existed cannot be detected.
- Deletes use `ALTER TABLE ... DELETE` mutations by default. On large tables, set `target.clickhouse.delete_mode` to `lightweight_delete` or `lightweight_update`. See [Clickhouse options](./docs/clickhouse/README.md#delete-mode).

## ETC

- You can also adjust the log level. You can set values such as error, warn, info, and debug to the "RUST_LOG" environment variable.

```
RUST_LOG=debug clockpipe run --config-file ./clockpipe-config.json
```

### PostgreSQL CDC over a slow link

Set `CLOCKPIPE_COMPRESS_INSERTS=1` to send PostgreSQL INSERT statements of at least
64 KiB to ClickHouse using HTTP Content-Encoding zstd. Place the worker near
PostgreSQL when the link to ClickHouse is slower. The ClickHouse endpoint must
accept compressed requests directly. This path bypasses HTTP proxy environment
variables and rejects redirects. Test with a staging endpoint before rollout.

Each completed CDC batch logs the change count, LSN and elapsed milliseconds for
peek, apply and slot advance. Compressed requests also log the SQL and compressed
body sizes. Compare the confirmed LSN with the current WAL position over time.
To disable compression, remove the environment variable and restart the worker.
