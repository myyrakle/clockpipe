## Clickhouse Table Options

These are table-level options applied when creating tables in Clickhouse.

```json
{
  "table_options": {
    "storage_policy": "basic_storage",
    "granularity": 8192
  }
}
```

You can set these options in the global settings (target.clickhouse.table_options) or in the table-specific settings (source.postgres.tables[].table_options) of individual sources. If the table-specific settings are left blank, the global settings are inherited.

| name                           | description                             | required | default |
| :----------------------------- | :-------------------------------------- | :------- | :------ |
| storage_policy                 | storage_policy of table                 | false    | None    |
| granularity                    | index_granularity of table              | false    | 8192    |
| min_age_to_force_merge_seconds | min_age_to_force_merge_seconds of table | false    | 60      |

For more information on how Clickhouse table options work, please see the official [documentation](https://clickhouse.com/docs/operations/settings/merge-tree-settings).

## Delete Mode

How rows deleted in the source are removed from Clickhouse. Set these in the global settings (`target.clickhouse`).

```json
{
  "target": {
    "clickhouse": {
      "delete_mode": "lightweight_update",
      "auto_enable_lightweight_update_settings": true
    }
  }
}
```

| name                                    | description                                                                                     | required | default  |
| :-------------------------------------- | :---------------------------------------------------------------------------------------------- | :------- | :------- |
| delete_mode                             | `mutation`, `lightweight_delete` or `lightweight_update`                                        | false    | mutation |
| auto_enable_lightweight_update_settings | with `lightweight_update`, enable the required table settings on existing tables at startup     | false    | true     |

- `mutation`: `ALTER TABLE ... DELETE`. Rewrites every affected part, so deletes on large tables are slow and memory hungry.
- `lightweight_delete`: `DELETE FROM ... SETTINGS enable_lightweight_delete = 1, lightweight_deletes_sync = 0`. Still a mutation (it counts toward the unfinished mutation limit), but it only writes the `_row_exists` column. Requires Clickhouse 24.4+.
- `lightweight_update`: `DELETE FROM ... SETTINGS enable_lightweight_delete = 1, lightweight_delete_mode = 'lightweight_update'`. Writes a patch part instead of a mutation. Requires Clickhouse 25.8+ (beta in Clickhouse).

At startup clockpipe reads `SELECT version()`. If the server is older than the mode needs, it logs a warning and steps down (`lightweight_update` -> `lightweight_delete` -> `mutation`). If the version cannot be read, it uses `mutation`.

`lightweight_update` needs the table settings `enable_block_number_column = 1` and `enable_block_offset_column = 1`; without them Clickhouse silently runs the delete as a lightweight mutation. Tables created by clockpipe get them. For existing tables, clockpipe checks each table at startup and runs `ALTER TABLE ... MODIFY SETTING` only on tables that lack them. Set `auto_enable_lightweight_update_settings` to `false` to only log those tables instead.

Clickhouse rejects lightweight deletes on tables with projections. With a lightweight mode, clockpipe finds such tables at startup and keeps using `mutation` for them. If the projections cannot be read, every table uses `mutation`.

For more information, see the official documentation on [lightweight delete](https://clickhouse.com/docs/sql-reference/statements/delete) and [lightweight update](https://clickhouse.com/docs/sql-reference/statements/update).
