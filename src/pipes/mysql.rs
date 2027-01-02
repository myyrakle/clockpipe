use std::collections::HashMap;

use mybin::{BinlogOffset, CdcMessage, ChangeEvent, OperationType};

use crate::{
    adapter::{
        self, IntoClickhouse,
        clickhouse::ClickhouseColumn,
        mysql::{MySQLColumn, MySQLRow, MySQLStreamItem, describe_offset, row_image},
    },
    config::Configuraion,
    errors::Errors,
    pipes::{IPipe, WriteCounter},
};

#[derive(Debug, Clone, Default)]
pub struct MySQLPipeContext {
    pub tables_map: HashMap<String, MySQLPipeTableInfo>,
}

#[derive(Debug, Clone)]
pub struct MySQLPipeTableInfo {
    pub mysql_columns: Vec<MySQLColumn>,
    pub clickhouse_columns: Vec<ClickhouseColumn>,
}

#[derive(Clone)]
pub struct MySQLPipe {
    context: MySQLPipeContext,

    config: Configuraion,

    mysql_config: crate::config::MySQLConfig,
    mysql_connection: adapter::mysql::MySQLConnection,

    clickhouse_config: crate::config::ClickHouseConfig,
    clickhouse_connection: adapter::clickhouse::ClickhouseConnection,
}

impl MySQLPipe {
    pub fn new(
        config: Configuraion,
        mysql_config: crate::config::MySQLConfig,
        clickhouse_config: crate::config::ClickHouseConfig,
    ) -> Self {
        let mysql_connection = adapter::mysql::MySQLConnection::new(&mysql_config);

        let clickhouse_connection =
            adapter::clickhouse::ClickhouseConnection::new(&clickhouse_config.connection);

        MySQLPipe {
            context: MySQLPipeContext::default(),
            config,
            mysql_config,
            mysql_connection,
            clickhouse_config,
            clickhouse_connection,
        }
    }

    fn table_names(&self) -> Vec<String> {
        self.mysql_config
            .tables
            .iter()
            .map(|table| table.table_name.clone())
            .collect()
    }
}

#[async_trait::async_trait]
impl IPipe for MySQLPipe {
    async fn ping(&self) -> Result<(), Errors> {
        self.mysql_connection
            .ping()
            .await
            .map_err(|e| Errors::DatabasePingError(format!("MySQL ping failed: {e}")))?;

        self.clickhouse_connection
            .ping()
            .await
            .map_err(|e| Errors::DatabasePingError(format!("ClickHouse ping failed: {e}")))?;

        log::info!("MySQL and ClickHouse connections are healthy.");

        Ok(())
    }

    async fn initialize(&mut self) {
        log::info!("Initializing MySQL Pipe...");

        self.mysql_connection
            .check_server_settings()
            .await
            .expect("MySQL server is not configured for CDC");

        // Decide the delete mode before setup_table: new tables get settings that depend on it.
        self.clickhouse_config.delete_mode = adapter::clickhouse::resolve_effective_delete_mode(
            &self.clickhouse_connection,
            self.clickhouse_config.delete_mode,
        )
        .await;

        self.setup_table()
            .await
            .expect("Failed to setup ClickHouse table");

        let table_names = self.table_names();

        self.clickhouse_config.mutation_fallback_tables =
            adapter::clickhouse::find_mutation_fallback_tables(
                &self.clickhouse_connection,
                &self.clickhouse_config,
                &table_names,
            )
            .await;

        adapter::clickhouse::ensure_lightweight_update_settings(
            &self.clickhouse_connection,
            &self.clickhouse_config,
            &table_names,
        )
        .await;
    }

    async fn first_sync(&self) {
        log::info!("Starting initial sync...");

        let clickhouse_database_name = &self.clickhouse_config.connection.database;

        self.clickhouse_connection
            .ensure_copy_state_table(clickhouse_database_name)
            .await
            .expect("Failed to create copy state table in ClickHouse");

        // 1. Pick the tables to copy. A table left half-copied by a failed run is truncated
        // and copied again.
        let mut tables_to_copy = vec![];

        for table in &self.mysql_config.tables {
            if table.skip_copy {
                log::debug!(
                    "Skipping initial sync for {} as skip_copy is set to true",
                    table.table_name
                );
                continue;
            }

            if !self
                .clickhouse_connection
                .prepare_initial_copy(clickhouse_database_name, &table.table_name)
                .await
                .expect("Failed to check initial copy state")
            {
                log::debug!(
                    "Table {} already exists in ClickHouse, skipping initial sync.",
                    table.table_name
                );
                continue;
            }

            tables_to_copy.push(table.table_name.clone());
        }

        // A stored offset predates any copy made now: replaying from it is idempotent.
        let stored_offset = self
            .mysql_connection
            .load_offset()
            .expect("Failed to load binlog offset");

        if tables_to_copy.is_empty() {
            if stored_offset.is_none() {
                let offset = self
                    .mysql_connection
                    .current_offset()
                    .await
                    .expect("Failed to read current binlog position");

                self.mysql_connection
                    .store_offset(&offset)
                    .expect("Failed to store binlog offset");

                log::info!(
                    "Starting CDC from the current binlog position {}",
                    describe_offset(&offset)
                );
            }

            return;
        }

        // 2. Mark every table before the snapshot: without a stored offset the stream starts at
        // the snapshot, so a crash must make all of them copy again from a new snapshot.
        for table_name in &tables_to_copy {
            self.clickhouse_connection
                .set_copy_in_progress(clickhouse_database_name, table_name, true)
                .await
                .expect("Failed to record initial copy start");
        }

        log::info!("Copying data from MySQL tables {tables_to_copy:?}...");

        // 3. Read all tables in one consistent snapshot and insert in batches
        let (mut snapshot_receiver, snapshot_handle) =
            self.mysql_connection.snapshot_tables(&tables_to_copy);

        let mut buffers: HashMap<String, Vec<MySQLRow>> = HashMap::new();
        let mut copied_counts: HashMap<String, usize> = HashMap::new();

        while let Some(snapshot_row) = snapshot_receiver.recv().await {
            let rows = buffers.entry(snapshot_row.table_name.clone()).or_default();
            rows.push(snapshot_row.row);

            if rows.len() < self.config.copy_batch_size {
                continue;
            }

            let rows = std::mem::take(rows);
            self.insert_copied_rows(&snapshot_row.table_name, &rows, &mut copied_counts)
                .await;
        }

        // Flush remaining rows that didn't reach the batch threshold
        for (table_name, rows) in buffers {
            if !rows.is_empty() {
                self.insert_copied_rows(&table_name, &rows, &mut copied_counts)
                    .await;
            }
        }

        let snapshot_offset = snapshot_handle
            .await
            .expect("MySQL snapshot task panicked")
            .expect("Failed to copy table data from MySQL");

        if stored_offset.is_none() {
            self.mysql_connection
                .store_offset(&snapshot_offset)
                .expect("Failed to store binlog offset");

            log::info!(
                "Starting CDC from the snapshot binlog position {}",
                describe_offset(&snapshot_offset)
            );
        }

        for table_name in &tables_to_copy {
            self.clickhouse_connection
                .set_copy_in_progress(clickhouse_database_name, table_name, false)
                .await
                .expect("Failed to record initial copy completion");

            log::info!(
                "Copy completed for table {table_name} ({} rows)",
                copied_counts.get(table_name).copied().unwrap_or_default()
            );
        }
    }

    async fn sync_loop(&mut self) {
        if !self.clickhouse_config.enable_sync_loop() {
            log::info!("Sync loop disabled. Exiting...");
            return;
        }

        log::info!("Starting sync loop...");

        let table_names = self.table_names();

        'STREAM_LOOP: loop {
            // 1. Start streaming from the last applied transaction
            let start_offset = match self.mysql_connection.load_offset() {
                Ok(Some(offset)) => offset,
                Ok(None) => panic!("No binlog offset stored; the initial sync must store one"),
                Err(error) => {
                    log::error!("{error}");
                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_when_peek_failed,
                    ))
                    .await;
                    continue;
                }
            };

            log::info!("Streaming binlog from {}", describe_offset(&start_offset));

            let mut stream = self
                .mysql_connection
                .start_stream(start_offset, &table_names);

            // Changes of committed transactions, not yet written to ClickHouse
            let mut batch: Vec<ChangeEvent> = vec![];
            // Changes of the transaction in progress
            let mut open_transaction: Vec<ChangeEvent> = vec![];
            // Offset right after the last transaction in `batch`
            let mut pending_offset: Option<BinlogOffset> = None;

            loop {
                let received = tokio::time::timeout(
                    std::time::Duration::from_millis(self.config.peek_changes_timeout_millis),
                    stream.recv(),
                )
                .await;

                match received {
                    Ok(Some(MySQLStreamItem::Message(CdcMessage::Change(change)))) => {
                        open_transaction.push(change);
                    }
                    Ok(Some(MySQLStreamItem::Message(CdcMessage::Commit(offset)))) => {
                        batch.append(&mut open_transaction);
                        pending_offset = Some(offset);

                        if batch.len() as u64 >= self.config.peek_changes_limit {
                            self.flush(&mut batch, &mut pending_offset).await;
                        }
                    }
                    Ok(Some(MySQLStreamItem::Failed(reason))) => {
                        log::error!("Binlog stream stopped: {reason}");
                        self.flush(&mut batch, &mut pending_offset).await;

                        tokio::time::sleep(std::time::Duration::from_millis(
                            self.config.sleep_millis_when_peek_failed,
                        ))
                        .await;

                        continue 'STREAM_LOOP;
                    }
                    Ok(None) => {
                        log::error!("Binlog stream closed unexpectedly");
                        self.flush(&mut batch, &mut pending_offset).await;

                        tokio::time::sleep(std::time::Duration::from_millis(
                            self.config.sleep_millis_when_peek_failed,
                        ))
                        .await;

                        continue 'STREAM_LOOP;
                    }
                    Err(_) => {
                        if pending_offset.is_some() {
                            self.flush(&mut batch, &mut pending_offset).await;
                        } else {
                            log::debug!("No new changes found, waiting for next iteration...");
                        }
                    }
                }
            }
        }
    }
}

impl MySQLPipe {
    async fn insert_copied_rows(
        &self,
        table_name: &str,
        rows: &[MySQLRow],
        copied_counts: &mut HashMap<String, usize>,
    ) {
        let table_info = self
            .context
            .tables_map
            .get(table_name)
            .expect("Table info not found in context");

        let insert_query = self.generate_insert_query(
            &self.clickhouse_config,
            &table_info.clickhouse_columns,
            &table_info.mysql_columns,
            self.mask_columns(table_name),
            table_name,
            rows,
        );

        if !insert_query.is_empty() {
            self.clickhouse_connection
                .execute_insert(insert_query)
                .await
                .expect("Failed to execute insert query in ClickHouse");
        }

        let count = copied_counts.entry(table_name.to_string()).or_default();
        *count += rows.len();

        log::info!("Inserted copied data into ClickHouse table {table_name}... ({count} rows)");
    }

    fn mask_columns(&self, table_name: &str) -> &[String] {
        self.mysql_config
            .tables
            .iter()
            .find(|table| table.table_name == table_name)
            .map_or(&[], |table| table.mask_columns.as_slice())
    }

    /// Writes the committed changes to ClickHouse, then stores the offset. Retries until both
    /// succeed: the stream cannot be rewound, so the batch must not be dropped.
    async fn flush(
        &mut self,
        batch: &mut Vec<ChangeEvent>,
        pending_offset: &mut Option<BinlogOffset>,
    ) {
        let Some(offset) = pending_offset.take() else {
            return;
        };

        let counters = loop {
            match self.apply_changes(batch).await {
                Ok(counters) => break counters,
                Err(error) => {
                    log::error!("Failed to apply binlog changes to ClickHouse: {error}");
                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_when_write_failed,
                    ))
                    .await;
                }
            }
        };

        while let Err(error) = self.mysql_connection.store_offset(&offset) {
            log::error!("{error}");
            tokio::time::sleep(std::time::Duration::from_millis(
                self.config.sleep_millis_when_write_failed,
            ))
            .await;
        }

        batch.clear();

        for (table_name, count) in counters.iter() {
            log::info!(
                "Table [{}]: Inserted: {}, Updated: {}, Deleted: {}",
                table_name,
                count.insert_count,
                count.update_count,
                count.delete_count
            );
        }

        log::debug!("Stored binlog offset {}", describe_offset(&offset));

        tokio::time::sleep(std::time::Duration::from_millis(
            self.config.sleep_millis_after_sync_iteration,
        ))
        .await;
    }

    /// Applies the changes in order. A DDL splits them: rows before it are written first, then
    /// the table schemas are reloaded so new columns exist for the rows after it.
    async fn apply_changes(
        &mut self,
        changes: &[ChangeEvent],
    ) -> Result<HashMap<String, WriteCounter>, Errors> {
        let mut counters = HashMap::new();
        let mut segment: Vec<&ChangeEvent> = vec![];

        for change in changes {
            if change.op == OperationType::Ddl {
                self.apply_rows(&segment, &mut counters).await?;
                segment.clear();

                log::info!(
                    "DDL detected, reloading table schemas: {}",
                    change.query.as_deref().unwrap_or_default()
                );
                self.setup_table().await?;
                continue;
            }

            segment.push(change);
        }

        self.apply_rows(&segment, &mut counters).await?;

        Ok(counters)
    }

    async fn apply_rows(
        &self,
        changes: &[&ChangeEvent],
        counters: &mut HashMap<String, WriteCounter>,
    ) -> Result<(), Errors> {
        if changes.is_empty() {
            return Ok(());
        }

        let primary_keys: HashMap<String, Vec<String>> = self
            .context
            .tables_map
            .iter()
            .map(|(table_name, table_info)| {
                let primary_key = table_info
                    .mysql_columns
                    .iter()
                    .filter(|column| column.is_primary_key)
                    .map(|column| column.column_name.clone())
                    .collect();
                (table_name.clone(), primary_key)
            })
            .collect();

        for change in changes {
            let count = counters.entry(change.table.clone()).or_default();
            match change.op {
                OperationType::Read | OperationType::Insert => count.insert_count += 1,
                OperationType::Update => count.update_count += 1,
                OperationType::Delete => count.delete_count += 1,
                OperationType::Ddl => {}
            }
        }

        let writes = reduce_changes(changes, &primary_keys);

        for (table_name, table_writes) in writes.iter() {
            let Some(table_info) = self.context.tables_map.get(table_name) else {
                log::warn!("Skipping changes of unknown table {table_name}");
                continue;
            };

            // Keys of deletes and upserts are disjoint, so the order only matters for
            // readers in between.
            let delete_queries = self.generate_delete_queries(
                &self.clickhouse_config,
                &table_info.clickhouse_columns,
                &table_info.mysql_columns,
                table_name,
                &table_writes.deletes,
            )?;

            for delete_query in delete_queries.iter() {
                self.clickhouse_connection
                    .execute_query(delete_query)
                    .await?;

                tokio::time::sleep(std::time::Duration::from_millis(
                    self.config.sleep_millis_after_sync_write,
                ))
                .await;
            }

            let insert_query = self.generate_insert_query(
                &self.clickhouse_config,
                &table_info.clickhouse_columns,
                &table_info.mysql_columns,
                self.mask_columns(table_name),
                table_name,
                &table_writes.upserts,
            );

            if !insert_query.is_empty() {
                self.clickhouse_connection
                    .execute_insert(insert_query)
                    .await?;

                tokio::time::sleep(std::time::Duration::from_millis(
                    self.config.sleep_millis_after_sync_write,
                ))
                .await;
            }
        }

        Ok(())
    }

    /// Creates missing ClickHouse tables, adds columns that exist only in MySQL and loads the
    /// schemas of both sides into the context.
    async fn setup_table(&mut self) -> Result<(), Errors> {
        log::info!("Setting up tables in ClickHouse...");

        let database_name = self.clickhouse_config.connection.database.clone();

        for table in self.mysql_config.tables.clone() {
            let mysql_columns = self
                .mysql_connection
                .list_columns_by_tablename(&table.table_name)
                .await?;

            if mysql_columns.is_empty() {
                return Err(Errors::TableNotFoundError(format!(
                    "{}.{} does not exist in MySQL",
                    self.mysql_config.connection.database, table.table_name
                )));
            }

            ensure_primary_key(&table.table_name, &mysql_columns)?;

            let mut clickhouse_columns = self
                .clickhouse_connection
                .list_columns_by_tablename(&database_name, &table.table_name)
                .await?;

            if clickhouse_columns.is_empty() {
                log::info!(
                    "Table {database_name}.{} does not exist in ClickHouse, creating it",
                    table.table_name
                );

                let table_comment = self
                    .mysql_connection
                    .get_comment_from_table(&table.table_name)
                    .await?;

                let mut table_options = table.table_options.clone();
                table_options.inherit_from(&self.clickhouse_config.table_options);

                let create_table_query = self.generate_create_table_query(
                    &self.clickhouse_config,
                    &table_options,
                    &table.table_name,
                    &mysql_columns,
                    &table_comment,
                );

                self.clickhouse_connection
                    .execute_query(&create_table_query)
                    .await?;

                log::info!(
                    "Table {database_name}.{} created in ClickHouse",
                    table.table_name
                );
            } else {
                let mut need_refresh_columns = false;

                for mysql_column in &mysql_columns {
                    if clickhouse_columns
                        .iter()
                        .any(|c| c.column_name == mysql_column.column_name)
                    {
                        continue;
                    }

                    let add_column_query = self.generate_add_column_query(
                        &self.clickhouse_config,
                        &table.table_name,
                        mysql_column,
                    );

                    self.clickhouse_connection
                        .execute_query(&add_column_query)
                        .await?;

                    log::info!(
                        "[{}] Column {} added to ClickHouse",
                        table.table_name,
                        mysql_column.column_name,
                    );

                    need_refresh_columns = true;
                }

                if !need_refresh_columns {
                    self.context.tables_map.insert(
                        table.table_name.clone(),
                        MySQLPipeTableInfo {
                            mysql_columns,
                            clickhouse_columns,
                        },
                    );
                    continue;
                }
            }

            clickhouse_columns = self
                .clickhouse_connection
                .list_columns_by_tablename(&database_name, &table.table_name)
                .await?;

            self.context.tables_map.insert(
                table.table_name.clone(),
                MySQLPipeTableInfo {
                    mysql_columns,
                    clickhouse_columns,
                },
            );
        }

        Ok(())
    }
}

impl IntoClickhouse for MySQLPipe {}

pub async fn run_mysql_pipe(config: Configuraion) {
    let mut pipe = MySQLPipe::new(
        config.clone(),
        config.source.mysql.expect("MySQL config is required"),
        config
            .target
            .clickhouse
            .expect("Clickhouse config is required"),
    );

    if let Err(error) = pipe.ping().await {
        log::error!("Failed to ping MySQL exporter: {error:?}");
        return;
    }

    pipe.run_pipe().await;
}

fn ensure_primary_key(table_name: &str, columns: &[MySQLColumn]) -> Result<(), Errors> {
    if columns.iter().any(|col| col.is_primary_key) {
        return Ok(());
    }

    Err(Errors::PrimaryKeyNotFound(format!(
        "{table_name} has no primary key; updates and deletes cannot be matched in ClickHouse"
    )))
}

/// Writes of one table after reducing a batch.
#[derive(Debug, Default)]
pub struct TableWrites {
    pub upserts: Vec<MySQLRow>,
    pub deletes: Vec<MySQLRow>,
}

enum RowWrite {
    Upsert(MySQLRow),
    Delete(MySQLRow),
}

/// Reduces ordered changes to the final write per primary key: the last change of a key wins.
/// An update that changes the primary key deletes the old key.
pub fn reduce_changes(
    changes: &[&ChangeEvent],
    primary_keys: &HashMap<String, Vec<String>>,
) -> HashMap<String, TableWrites> {
    let mut writes_by_table: HashMap<String, (Vec<RowWrite>, HashMap<String, usize>)> =
        HashMap::new();

    for change in changes {
        let Some(primary_key) = primary_keys.get(&change.table) else {
            continue;
        };

        let (writes, positions) = writes_by_table.entry(change.table.clone()).or_default();

        let mut set = |row: MySQLRow, delete: bool| {
            let key = primary_key_signature(&row, primary_key);
            let write = if delete {
                RowWrite::Delete(row)
            } else {
                RowWrite::Upsert(row)
            };

            match positions.get(&key) {
                Some(&position) => writes[position] = write,
                None => {
                    positions.insert(key, writes.len());
                    writes.push(write);
                }
            }
        };

        match change.op {
            OperationType::Read | OperationType::Insert => {
                if let Some(after) = row_image(change, false) {
                    set(after, false);
                }
            }
            OperationType::Update => {
                let before = row_image(change, true);
                let after = row_image(change, false);

                if let (Some(before), Some(after)) = (&before, &after)
                    && primary_key_signature(before, primary_key)
                        != primary_key_signature(after, primary_key)
                {
                    set(before.clone(), true);
                }

                if let Some(after) = after {
                    set(after, false);
                }
            }
            OperationType::Delete => {
                if let Some(before) = row_image(change, true) {
                    set(before, true);
                }
            }
            OperationType::Ddl => {}
        }
    }

    writes_by_table
        .into_iter()
        .map(|(table_name, (writes, _))| {
            let mut table_writes = TableWrites::default();
            for write in writes {
                match write {
                    RowWrite::Upsert(row) => table_writes.upserts.push(row),
                    RowWrite::Delete(row) => table_writes.deletes.push(row),
                }
            }
            (table_name, table_writes)
        })
        .collect()
}

fn primary_key_signature(row: &MySQLRow, primary_key: &[String]) -> String {
    primary_key
        .iter()
        .map(|column_name| format!("{:?}", row.get(column_name)))
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use mybin::{CellValue, SourceInfo};

    fn change(
        op: OperationType,
        before: Option<(i64, &str)>,
        after: Option<(i64, &str)>,
    ) -> ChangeEvent {
        let row = |(id, name): (i64, &str)| {
            vec![
                ("id".to_string(), CellValue::Int(id)),
                ("name".to_string(), CellValue::String(name.to_string())),
            ]
        };

        ChangeEvent {
            op,
            database: "db".to_string(),
            table: "users".to_string(),
            before: before.map(row),
            after: after.map(row),
            query: None,
            gtid: None,
            timestamp: 0,
            primary_key: vec!["id".to_string()],
            source: SourceInfo::new(1, "mysql-bin.000001".to_string()),
        }
    }

    fn primary_keys() -> HashMap<String, Vec<String>> {
        [("users".to_string(), vec!["id".to_string()])]
            .into_iter()
            .collect()
    }

    fn ids(rows: &[MySQLRow]) -> Vec<(i64, String)> {
        rows.iter()
            .map(|row| {
                let id = row.get("id").and_then(CellValue::as_i64).unwrap();
                let name = row.get("name").and_then(CellValue::as_str).unwrap();
                (id, name.to_string())
            })
            .collect()
    }

    fn reduce(changes: &[ChangeEvent]) -> TableWrites {
        let changes: Vec<&ChangeEvent> = changes.iter().collect();
        reduce_changes(&changes, &primary_keys())
            .remove("users")
            .unwrap_or_default()
    }

    #[test]
    fn last_change_of_a_key_wins() {
        let writes = reduce(&[
            change(OperationType::Insert, None, Some((1, "a"))),
            change(OperationType::Update, Some((1, "a")), Some((1, "b"))),
            change(OperationType::Insert, None, Some((2, "c"))),
            change(OperationType::Delete, Some((2, "c")), None),
        ]);

        assert_eq!(ids(&writes.upserts), vec![(1, "b".to_string())]);
        assert_eq!(ids(&writes.deletes), vec![(2, "c".to_string())]);
    }

    #[test]
    fn reinsert_after_delete_is_an_upsert() {
        let writes = reduce(&[
            change(OperationType::Delete, Some((1, "a")), None),
            change(OperationType::Insert, None, Some((1, "b"))),
        ]);

        assert_eq!(ids(&writes.upserts), vec![(1, "b".to_string())]);
        assert!(writes.deletes.is_empty());
    }

    #[test]
    fn primary_key_update_deletes_the_old_key() {
        let writes = reduce(&[change(
            OperationType::Update,
            Some((1, "a")),
            Some((5, "a")),
        )]);

        assert_eq!(ids(&writes.upserts), vec![(5, "a".to_string())]);
        assert_eq!(ids(&writes.deletes), vec![(1, "a".to_string())]);
    }

    #[test]
    fn ignores_tables_without_primary_key_info() {
        let mut other = change(OperationType::Insert, None, Some((1, "a")));
        other.table = "other".to_string();
        let changes = vec![&other];

        assert!(reduce_changes(&changes, &primary_keys()).is_empty());
    }

    #[test]
    fn ensure_primary_key_rejects_table_without_primary_key() {
        let column = MySQLColumn {
            column_index: 1,
            column_name: "id".to_string(),
            data_type: "int".to_string(),
            column_type: "int".to_string(),
            nullable: false,
            is_primary_key: false,
            comment: String::new(),
        };

        assert!(matches!(
            ensure_primary_key("t", std::slice::from_ref(&column)),
            Err(Errors::PrimaryKeyNotFound(_))
        ));

        let primary = MySQLColumn {
            is_primary_key: true,
            ..column
        };
        assert!(ensure_primary_key("t", &[primary]).is_ok());
    }
}
