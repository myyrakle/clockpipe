# MySQL Guideline

- CDC in MySQL is implemented by reading the [binary log](https://dev.mysql.com/doc/refman/8.4/en/binary-log.html) as a replica, using [mybin](https://github.com/myyrakle/mybin).
- MySQL 8.0 and later are supported. GTID mode is optional.

## MySQL Setup

The binary log must be enabled in row format with full row images. MySQL 8.0+ uses these values by default except `binlog_row_metadata`.

```
log_bin = ON
binlog_format = ROW
binlog_row_image = FULL
binlog_row_metadata = FULL   # recommended
```

- The pipe refuses to start unless `log_bin`, `binlog_format` and `binlog_row_image` are set as above. With a partial row image, unchanged columns would be overwritten with default values.
- `binlog_row_value_options` must not contain `PARTIAL_JSON`.
- With `binlog_row_metadata = MINIMAL`, column names of binlog rows are filled from the current schema. If binlog written before a DDL is replayed after it, columns can be mismatched. `FULL` avoids this.

Keep binlog files long enough to cover a pipe outage (`binlog_expire_logs_seconds`). If the stored offset points to a purged binlog file, the pipe cannot resume.

### User

```sql
CREATE USER 'clockpipe'@'%' IDENTIFIED BY 'password';
GRANT SELECT, RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'clockpipe'@'%';
```

- `RELOAD` is used by the initial copy to take a consistent snapshot (`FLUSH TABLES WITH READ LOCK` for a moment). Without it the snapshot runs without the lock, and changes made while it starts may be applied twice (harmless, they are idempotent).

## Initial Copy

- Tables to copy are read in one consistent snapshot, and CDC starts from the binlog position of that snapshot.
- If an offset is already stored (for example, a table was added to the config later), CDC keeps the stored offset. Changes between the offset and the copy are applied again, which gives the same result.

## Offset

- After each batch is written to ClickHouse, the binlog position (and GTID set, in GTID mode) of the last applied transaction is stored in `offset_path`.
- On restart, CDC resumes from the stored offset. Keep the file on a persistent volume when running in Docker.
- To start over, delete the file and the ClickHouse tables.

## Column Type Rules

| MySQL                            | ClickHouse                   |
| :------------------------------- | :--------------------------- |
| tinyint / smallint / int / bigint | Int8 / Int16 / Int32 / Int64 (UInt* when unsigned) |
| mediumint                        | Int32 (UInt32 when unsigned) |
| float / double                   | Float32 / Float64            |
| decimal(p, s)                    | Decimal(p, s)                |
| date                             | Date32                       |
| datetime(n)                      | DateTime64(n)                |
| timestamp(n)                     | DateTime64(n, 'UTC')         |
| year                             | UInt16                       |
| bit                              | UInt64                       |
| vector                           | Array(Float32)               |
| char, varchar, text, enum, set, json, time, binary, blob, geometry | String |

- Nullable columns become `Nullable(...)`.
- Binary values are stored as their raw bytes.
- `0000-00-00` dates are stored as `1970-01-01`.

## Etc

- Every table must have a primary key. It becomes the `ORDER BY` key of the ClickHouse table.
- Columns added to a source table are added to ClickHouse when the DDL arrives in the binlog (no restart needed).
- If a column is dropped from the source table, the ClickHouse column stays and receives default values.
- Each instance needs a `server_id` that no other replica of the source server uses.

---

## MySQL Config

```json
    "source_type": "mysql",
    "mysql": {
      "connection": {
        "host": "localhost",
        "port": 3306,
        "username": "clockpipe",
        "password": "password",
        "database": "app",
        "ssl_mode": "verify_ca",
        "ssl_ca": "/path/to/ca.pem"
      },
      "tables": [
        {
          "table_name": "users",
          "mask_columns": ["password"]
        },
        {
          "table_name": "orders",
          "skip_copy": true
        }
      ],
      "server_id": 65535,
      "offset_path": "./mysql_offset.txt"
    }
```

| name                   | description                                                                                 | required | default          |
| :--------------------- | :------------------------------------------------------------------------------------------ | :------- | :--------------- |
| connection.host        | MySQL host                                                                                  | true     |                  |
| connection.port        | MySQL port                                                                                  | false    | 3306             |
| connection.username    | MySQL user                                                                                  | true     |                  |
| connection.password    | MySQL password                                                                              | true     |                  |
| connection.database    | Database that contains the tables                                                           | true     |                  |
| connection.ssl_mode    | `disabled`, `preferred`, `required`, `verify_ca`, `verify_identity` (same as MySQL `--ssl-mode`) | false    | preferred        |
| connection.ssl_ca      | CA certificate (PEM) for `verify_ca` / `verify_identity`. Public roots are used if omitted | false    |                  |
| tables                 | Tables to sync                                                                              | true     |                  |
| tables[].table_name    | Table name                                                                                  | true     |                  |
| tables[].mask_columns  | Masks the values of specific columns to default values                                      | false    |                  |
| tables[].skip_copy     | Skip the initial full copy during first synchronization (CDC only)                          | false    | false            |
| tables[].table_options | Table options. [Details](./../clickhouse/README.md)                                         | false    |                  |
| server_id              | Replica server_id for the binlog connection. Must be unique among replicas of the source     | false    | 65535            |
| offset_path            | File that stores the binlog offset                                                          | false    | mysql_offset.txt |
