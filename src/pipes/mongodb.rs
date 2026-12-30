use std::collections::HashMap;

use itertools::Itertools;
use mongodb::change_stream::event::OperationType;

use crate::{
    adapter::{
        self, IntoClickhouse, IntoClickhouseColumn,
        clickhouse::{ClickhouseColumn, ClickhouseType},
        mongodb::{MongoDBColumn, MongoDBCopyRow},
    },
    config::Configuraion,
    errors::Errors,
    logger::ProgressLogger,
    pipes::{IPipe, WriteCounter},
};

#[derive(Debug, Clone, Default)]
pub struct MongoDBPipeContext {
    pub tables_map: std::collections::HashMap<String, MongoDBPipeTableInfo>,
}

impl MongoDBPipeContext {
    pub fn new() -> Self {
        Self {
            tables_map: std::collections::HashMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MongoDBPipeTableInfo {
    clickhouse_columns: Vec<ClickhouseColumn>,
}

#[derive(Clone)]
pub struct MongoDBPipe {
    context: MongoDBPipeContext,

    #[allow(dead_code)]
    config: Configuraion,

    mongodb_config: crate::config::MongoDBConfig,
    mongodb_connection: adapter::mongodb::MongoDBConnection,

    clickhouse_config: crate::config::ClickHouseConfig,
    clickhouse_connection: adapter::clickhouse::ClickhouseConnection,
}

impl MongoDBPipe {
    pub async fn new(
        config: Configuraion,
        mongodb_config: crate::config::MongoDBConfig,
        clickhouse_config: crate::config::ClickHouseConfig,
    ) -> Self {
        let mongodb_connection = adapter::mongodb::MongoDBConnection::new(&mongodb_config)
            .await
            .expect("Failed to create MongoDB connection");

        let clickhouse_connection =
            adapter::clickhouse::ClickhouseConnection::new(&clickhouse_config.connection);

        MongoDBPipe {
            context: MongoDBPipeContext::default(),
            config,
            mongodb_config,
            clickhouse_config,
            mongodb_connection,
            clickhouse_connection,
        }
    }
}

#[async_trait::async_trait]
impl IPipe for MongoDBPipe {
    async fn ping(&self) -> Result<(), Errors> {
        self.mongodb_connection
            .ping()
            .await
            .map_err(|e| Errors::DatabasePingError(format!("MongoDB ping failed: {e}")))?;

        self.clickhouse_connection
            .ping()
            .await
            .map_err(|e| Errors::DatabasePingError(format!("ClickHouse ping failed: {e}")))?;

        log::info!("MongoDB and ClickHouse connections are healthy.");

        Ok(())
    }

    async fn initialize(&mut self) {
        log::info!("Initializing MongoDB Pipe...");

        // Decide the delete mode before setup_table: new tables get settings that depend on it.
        self.clickhouse_config.delete_mode = adapter::clickhouse::resolve_effective_delete_mode(
            &self.clickhouse_connection,
            self.clickhouse_config.delete_mode,
        )
        .await;

        self.setup_table()
            .await
            .expect("Failed to setup ClickHouse table");

        let table_names: Vec<String> = self
            .mongodb_config
            .collections
            .iter()
            .map(|collection| collection.collection_name.clone())
            .collect();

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

        self.clickhouse_connection
            .ensure_copy_state_table(&self.clickhouse_config.connection.database)
            .await
            .expect("Failed to create copy state table in ClickHouse");

        // 1. For each table in MongoDB config
        for collection in &self.mongodb_config.collections {
            let clickhouse_database_name = &self.clickhouse_config.connection.database;
            let mongodb_database_name = &self.mongodb_config.connection.database;
            let mongodb_collection_name = &collection.collection_name;

            // 2. Check if skip_copy is set
            // If set, skip the initial sync for this table
            if collection.skip_copy {
                log::debug!(
                    "Skipping initial sync for {mongodb_collection_name} as skip_copy is set to true"
                );
                continue;
            }

            // 3. Skip collections already copied. A table left half-copied by a
            // failed run is truncated and copied again.
            if !self
                .clickhouse_connection
                .prepare_initial_copy(clickhouse_database_name, mongodb_collection_name)
                .await
                .expect("Failed to check initial copy state")
            {
                log::debug!(
                    "Collection {mongodb_collection_name} already exists in ClickHouse, skipping initial sync.",
                );
                continue;
            }

            self.clickhouse_connection
                .set_copy_in_progress(clickhouse_database_name, mongodb_collection_name, true)
                .await
                .expect("Failed to record initial copy start");

            // 4. get total row count in MongoDB collection (for progress logging only)
            let total_count =
                self.mongodb_connection
                    .count_documents(mongodb_database_name, mongodb_collection_name)
                    .await
                    .expect("Failed to count documents in MongoDB") as usize;

            // 5. Start copying data from MongoDB to ClickHouse
            log::info!(
                "Copying data from MongoDB collection {mongodb_collection_name}... ({total_count} rows)",
            );

            let mut copy_receiver = self
                .mongodb_connection
                .copy_collection(mongodb_database_name, mongodb_collection_name)
                .await
                .expect("Failed to copy collection data from MongoDB");

            let mut processed_rows = 0_usize;
            let logger = ProgressLogger::new(
                &format!(
                    "Inserting copied data into ClickHouse table {mongodb_database_name}.{mongodb_collection_name}..."
                ),
                total_count,
            );

            // 6. Receive copied rows in batches and insert into ClickHouse
            let mut rows = Vec::new();
            while let Some(row) = copy_receiver.recv().await {
                rows.push(row.expect("Failed to read copied documents from MongoDB"));

                // If buffer size is less than threshold, continue accumulating
                if rows.len() < self.config.copy_batch_size {
                    continue;
                }

                let source_table_info = self
                    .context
                    .tables_map
                    .get(&collection.collection_name)
                    .expect("Table info not found in context");
                let mask_columns = &collection.mask_columns;

                logger.log_progress(processed_rows);

                // 7. Add columns to ClickHouse table if not exists
                self.add_columns_to_table_if_not_exists(&collection.collection_name, &rows)
                    .await
                    .expect("Failed to add columns to ClickHouse table if not exists");

                log::info!(
                    "Inserting copied data into ClickHouse table {mongodb_collection_name}...",
                );

                // 8. Do Insert into ClickHouse
                let insert_query = self.generate_insert_query(
                    &self.clickhouse_config,
                    &source_table_info.clickhouse_columns,
                    &Vec::<MongoDBColumn>::new(), // MongoDB does not have a fixed schema, so we pass an empty slice here
                    mask_columns,
                    &collection.collection_name,
                    &rows,
                );

                if !insert_query.is_empty() {
                    self.clickhouse_connection
                        .execute_query(&insert_query)
                        .await
                        .expect("Failed to execute insert query in ClickHouse");
                }

                processed_rows += rows.len();
                rows.truncate(0); // Clear the buffer (without deallocating)
            }

            // Flush remaining rows that didn't reach the batch threshold
            if !rows.is_empty() {
                let source_table_info = self
                    .context
                    .tables_map
                    .get(&collection.collection_name)
                    .expect("Table info not found in context");
                let mask_columns = &collection.mask_columns;

                self.add_columns_to_table_if_not_exists(&collection.collection_name, &rows)
                    .await
                    .expect("Failed to add columns to ClickHouse table if not exists");

                let insert_query = self.generate_insert_query(
                    &self.clickhouse_config,
                    &source_table_info.clickhouse_columns,
                    &Vec::<MongoDBColumn>::new(),
                    mask_columns,
                    &collection.collection_name,
                    &rows,
                );

                if !insert_query.is_empty() {
                    self.clickhouse_connection
                        .execute_query(&insert_query)
                        .await
                        .expect("Failed to execute insert query in ClickHouse");
                }

                processed_rows += rows.len();
            }

            logger.clean();

            self.clickhouse_connection
                .set_copy_in_progress(clickhouse_database_name, mongodb_collection_name, false)
                .await
                .expect("Failed to record initial copy completion");

            log::info!(
                "Copy completed for collection {mongodb_collection_name} ({processed_rows} rows)"
            );
        }
    }

    async fn sync_loop(&mut self) {
        if !self.clickhouse_config.enable_sync_loop() {
            log::info!("Sync loop disabled. Exiting...");
            return;
        }

        log::info!("Starting sync loop...");

        'SYNC_LOOP: loop {
            // 1. Peek new rows
            let peek_result = self
                .mongodb_connection
                .peek_changes(
                    &self.mongodb_config.connection.database,
                    &self
                        .mongodb_config
                        .collections
                        .iter()
                        .map(|c| c.collection_name.as_str())
                        .collect::<Vec<&str>>(),
                    self.config.peek_changes_limit,
                    self.mongodb_config.peek_timeout_millis,
                )
                .await;

            let peek_result = match peek_result {
                Ok(peek) => peek,
                Err(e) => {
                    // 1.1. Handle peek error. wait and retry
                    log::error!("Error peeking stream changes: {e:?}");
                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_when_peek_failed,
                    ))
                    .await;
                    continue;
                }
            };

            if peek_result.changes.is_empty() {
                log::info!("No new changes found, waiting for next iteration...");
                tokio::time::sleep(std::time::Duration::from_millis(
                    self.config.sleep_millis_when_peek_is_empty,
                ))
                .await;
                continue;
            }

            // 2. Group by collection_name for batch insert
            let chunk_iter = peek_result
                .changes
                .into_iter()
                .chunk_by(|change| change.collection_name.clone());

            let mut changes_by_collection = HashMap::new();
            for (collection_name, group) in &chunk_iter {
                changes_by_collection.insert(collection_name.clone(), group.collect::<Vec<_>>());
            }

            // 2. Group by table and change Clickhouse table schema if needed
            for (collection_name, rows) in &changes_by_collection {
                let copy_rows = rows
                    .iter()
                    .map(|change| change.to_copy_row().unwrap_or_default())
                    .collect::<Vec<_>>();

                // 2.1. Add columns to ClickHouse table if not exists
                if let Err(error) = self
                    .add_columns_to_table_if_not_exists(collection_name, &copy_rows)
                    .await
                {
                    log::error!(
                        "Failed to add columns to ClickHouse table {}: {}",
                        collection_name,
                        error
                    );

                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_when_write_failed,
                    ))
                    .await;

                    continue 'SYNC_LOOP;
                }

                // 2.2. Reload table info after schema change
                if let Err(error) = self.load_table_table_info(collection_name).await {
                    log::error!(
                        "Failed to reload table info for ClickHouse table {}: {}",
                        collection_name,
                        error
                    );

                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_when_write_failed,
                    ))
                    .await;

                    continue 'SYNC_LOOP;
                }
            }

            let mut table_log_map = HashMap::new();

            let mut batch_insert_queue = HashMap::new();
            let mut batch_delete_queue: HashMap<String, BatchWriteEntry<'_>> = HashMap::new();

            // 3. Group by table and prepare for insert/update/delete
            for (collection_name, rows) in changes_by_collection {
                for row in rows {
                    let copy_row = row.to_copy_row().unwrap_or_default();

                    match row.operation_type {
                        OperationType::Insert | OperationType::Update => {
                            let table_info = self
                                .context
                                .tables_map
                                .get(&collection_name)
                                .expect("Table info not found in context");

                            let mask_columns = self
                                .mongodb_config
                                .collections
                                .iter()
                                .find(|t| t.collection_name == collection_name.as_str())
                                .map_or_else(Vec::new, |t| t.mask_columns.clone());

                            batch_insert_queue
                                .entry(collection_name.clone())
                                .or_insert_with(|| BatchWriteEntry {
                                    table_info,
                                    mask_columns,
                                    rows: Vec::new(),
                                })
                                .push(copy_row);

                            let count: &mut WriteCounter = table_log_map
                                .entry(collection_name.clone())
                                .or_insert(WriteCounter::default());

                            if row.operation_type == OperationType::Insert {
                                count.insert_count += 1;
                            } else {
                                count.update_count += 1;
                            }
                        }
                        OperationType::Delete => {
                            let source_table_info = self
                                .context
                                .tables_map
                                .get(&collection_name)
                                .expect("Table info not found in context");

                            batch_delete_queue
                                .entry(collection_name.clone())
                                .or_insert_with(|| BatchWriteEntry {
                                    table_info: source_table_info,
                                    mask_columns: Vec::new(),
                                    rows: Vec::new(),
                                })
                                .push(copy_row);

                            let count = table_log_map
                                .entry(collection_name.clone())
                                .or_insert(WriteCounter::default());

                            count.delete_count += 1;
                        }
                        _ => {}
                    }
                }
            }

            // 4. Insert/Update rows in ClickHouse
            for (table_name, batch) in batch_insert_queue.iter() {
                let insert_query = self.generate_insert_query(
                    &self.clickhouse_config,
                    &batch.table_info.clickhouse_columns,
                    &Vec::<MongoDBColumn>::new(), // MongoDB does not have a fixed schema, so we pass an empty slice here
                    &batch.mask_columns,
                    table_name,
                    &batch.deduplicated_rows(),
                );

                if !insert_query.is_empty() {
                    if let Err(error) = self
                        .clickhouse_connection
                        .execute_query(&insert_query)
                        .await
                    {
                        log::error!("Failed to execute insert query for {table_name}: {error}");
                        tokio::time::sleep(std::time::Duration::from_millis(
                            self.config.sleep_millis_when_write_failed,
                        ))
                        .await;

                        continue 'SYNC_LOOP;
                    }

                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_after_sync_write,
                    ))
                    .await;
                }
            }

            // 5. Delete rows in ClickHouse
            for (table_name, batch) in batch_delete_queue.iter() {
                let delete_queries = match self.generate_delete_queries(
                    &self.clickhouse_config,
                    &batch.table_info.clickhouse_columns,
                    &Vec::<MongoDBColumn>::new(), // MongoDB does not have a fixed schema, so we pass an empty slice here
                    table_name,
                    &batch.rows,
                ) {
                    Ok(delete_queries) => delete_queries,
                    Err(error) => {
                        log::error!("Failed to generate delete queries for {table_name}: {error}");
                        tokio::time::sleep(std::time::Duration::from_millis(
                            self.config.sleep_millis_when_write_failed,
                        ))
                        .await;

                        continue 'SYNC_LOOP;
                    }
                };

                for delete_query in delete_queries.iter() {
                    if let Err(error) = self.clickhouse_connection.execute_query(delete_query).await
                    {
                        log::error!("Failed to execute delete query for {table_name}: {error}");
                        tokio::time::sleep(std::time::Duration::from_millis(
                            self.config.sleep_millis_when_write_failed,
                        ))
                        .await;

                        continue 'SYNC_LOOP;
                    }

                    tokio::time::sleep(std::time::Duration::from_millis(
                        self.config.sleep_millis_after_sync_write,
                    ))
                    .await;
                }
            }

            // 6. Move cursor for next peek
            if let Err(error) = self
                .mongodb_connection
                .store_resume_token(&peek_result.resume_token)
            {
                log::error!("Failed to store resume token: {error}");
                tokio::time::sleep(std::time::Duration::from_millis(
                    self.config.sleep_millis_when_write_failed,
                ))
                .await;

                continue 'SYNC_LOOP;
            }

            // 7. Log the changes
            for (table_name, count) in table_log_map.iter() {
                log::info!(
                    "Table [{}]: Inserted: {}, Updated: {}, Deleted: {}",
                    table_name,
                    count.insert_count,
                    count.update_count,
                    count.delete_count
                );
            }

            tokio::time::sleep(std::time::Duration::from_millis(
                self.config.sleep_millis_after_sync_iteration,
            ))
            .await;
        }
    }
}

impl MongoDBPipe {
    async fn setup_table(&mut self) -> Result<(), Errors> {
        log::info!("Setting up tables in ClickHouse...");

        let collections = self.mongodb_config.collections.clone();

        for collection in &collections {
            let clickhouse_table_not_exists = self
                .clickhouse_connection
                .list_columns_by_tablename(
                    &self.clickhouse_config.connection.database,
                    &collection.collection_name,
                )
                .await?
                .is_empty();

            if clickhouse_table_not_exists {
                log::info!(
                    "Table {}.{} does not exist in ClickHouse, creating it",
                    &self.clickhouse_config.connection.database,
                    collection.collection_name
                );

                let mut table_options = collection.table_options.clone();
                table_options.inherit_from(&self.clickhouse_config.table_options);

                let create_table_query = self.generate_create_table_query(
                    &self.clickhouse_config,
                    &table_options,
                    &collection.collection_name,
                    &[MongoDBColumn {
                        column_name: "_id".to_string(),
                        bson_value: mongodb::bson::Bson::ObjectId(
                            mongodb::bson::oid::ObjectId::new(),
                        ),
                    }],
                    "",
                );

                self.clickhouse_connection
                    .execute_query(&create_table_query)
                    .await?;

                log::info!(
                    "Table {}.{} created in ClickHouse",
                    &self.clickhouse_config.connection.database,
                    collection.collection_name,
                );
            }

            self.load_table_table_info(&collection.collection_name)
                .await?;
        }

        Ok(())
    }

    async fn load_table_table_info(&mut self, table_name: &str) -> Result<(), Errors> {
        let clickhouse_columns = self
            .clickhouse_connection
            .list_columns_by_tablename(&self.clickhouse_config.connection.database, table_name)
            .await?;

        self.context.tables_map.insert(
            table_name.to_string(),
            MongoDBPipeTableInfo { clickhouse_columns },
        );

        Ok(())
    }

    async fn add_columns_to_table_if_not_exists(
        &self,
        collection_name: &str,
        rows: &[MongoDBCopyRow],
    ) -> Result<(), Errors> {
        let mut columns_to_add = vec![];
        let clickhouse_columns: &MongoDBPipeTableInfo = self
            .context
            .tables_map
            .get(collection_name)
            .expect("Table info not found in context");

        for row in rows {
            for column in &row.columns {
                if !clickhouse_columns
                    .clickhouse_columns
                    .iter()
                    .any(|c| c.column_name == column.column_name)
                    && !columns_to_add
                        .iter()
                        .any(|c: &MongoDBColumn| c.column_name == column.column_name)
                {
                    columns_to_add.push(column.clone());
                }
            }
        }

        for column_to_add in columns_to_add {
            match column_to_add.to_clickhouse_type() {
                ClickhouseType::Unknown => {
                    continue;
                }
                ClickhouseType::Nullable(inner) => {
                    if let ClickhouseType::Unknown = *inner {
                        continue;
                    }

                    continue;
                }
                _ => {}
            }

            let add_column_query = self.generate_add_column_query(
                &self.clickhouse_config,
                collection_name,
                &column_to_add,
            );

            self.clickhouse_connection
                .execute_query(&add_column_query)
                .await?;

            log::info!(
                "Added column {} to ClickHouse table {}",
                column_to_add.column_name,
                collection_name
            );
        }

        Ok(())
    }
}

impl IntoClickhouse for MongoDBPipe {}

pub async fn run_mongodb_pipe(config: Configuraion) {
    let mut pipe = MongoDBPipe::new(
        config.clone(),
        config.source.mongodb.expect("MongoDB config is required"),
        config
            .target
            .clickhouse
            .expect("Clickhouse config is required"),
    )
    .await;

    if let Err(error) = pipe.ping().await {
        log::error!("Failed to ping MongoDB exporter: {error:?}");
        return;
    }

    tokio::select! {
        _ = pipe.run_pipe() => {
            log::info!("MongoDB pipe running...");
        }
    }
}

pub struct BatchWriteEntry<'a> {
    pub table_info: &'a MongoDBPipeTableInfo,
    pub mask_columns: Vec<String>,
    pub rows: Vec<MongoDBCopyRow>,
}

impl BatchWriteEntry<'_> {
    pub fn push(&mut self, row: MongoDBCopyRow) {
        self.rows.push(row);
    }

    pub fn deduplicated_rows(&self) -> Vec<MongoDBCopyRow> {
        adapter::deduplicate_rows_keeping_last(self.rows.clone(), extract_mongodb_primary_key)
    }
}

fn extract_mongodb_primary_key(row: &MongoDBCopyRow) -> String {
    row.columns
        .iter()
        .find(|col| col.column_name == "_id")
        .map(|col| format!("{:?}", col.bson_value))
        .unwrap_or_default()
}
