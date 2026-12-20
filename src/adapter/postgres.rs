use sqlx::postgres::PgConnectOptions;
pub mod pgoutput;

use crate::{
    adapter::{
        IntoClickhouseColumn, IntoClickhouseRow, IntoClickhouseValue, clickhouse::ClickhouseType,
        postgres::pgoutput::PgOutputValue,
    },
    config::PostgresConnectionConfig,
    errors,
};

#[derive(Debug, Clone)]
pub struct PostgresConnection {
    pool: sqlx::Pool<sqlx::Postgres>,
    config: PostgresConnectionConfig,
}

impl PostgresConnection {
    pub async fn new(config: &PostgresConnectionConfig) -> errors::Result<Self> {
        let mut options = PgConnectOptions::new()
            .host(&config.host)
            .port(config.port)
            .username(&config.username)
            .database(&config.database);

        if !config.password.is_empty() {
            options = options.password(&config.password);
        }

        // Apply SSL configuration
        options = match &config.ssl_mode {
            crate::config::PostgresSslMode::Disable => {
                options.ssl_mode(sqlx::postgres::PgSslMode::Disable)
            }
            crate::config::PostgresSslMode::Prefer => {
                options.ssl_mode(sqlx::postgres::PgSslMode::Prefer)
            }
            crate::config::PostgresSslMode::Require => {
                options.ssl_mode(sqlx::postgres::PgSslMode::Require)
            }
            crate::config::PostgresSslMode::VerifyCa => {
                options.ssl_mode(sqlx::postgres::PgSslMode::VerifyCa)
            }
            crate::config::PostgresSslMode::VerifyFull => {
                options.ssl_mode(sqlx::postgres::PgSslMode::VerifyFull)
            }
        };

        // Apply SSL root certificate if provided
        if let Some(ssl_root_cert) = &config.ssl_root_cert {
            options = options.ssl_root_cert(ssl_root_cert);
        }

        let result = sqlx::postgres::PgPoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await;

        match result {
            Ok(pool) => {
                log::info!("Successfully connected to Postgres database");

                Ok(PostgresConnection {
                    pool,
                    config: config.clone(),
                })
            }
            Err(e) => Err(errors::Errors::DatabaseConnectionError(format!(
                "Failed to connect to Postgres database: {e}"
            ))),
        }
    }

    pub async fn ping(&self) -> errors::Result<()> {
        let result = sqlx::query("SELECT 1").execute(&self.pool).await;

        match result {
            Ok(_) => Ok(()),
            Err(e) => Err(errors::Errors::DatabasePingError(format!(
                "Failed to ping Postgres database: {e}"
            ))),
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PostgreColumn {
    pub name: String,
    pub data_type: String,
    pub not_null: bool,
    pub position: i32,
    pub has_default: bool,
}

#[derive(Debug, Clone, sqlx::FromRow, Default)]
pub struct ReplicationSlot {
    pub slot_name: String,
    pub wal_status: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PeekWalChangeResult {
    pub lsn: String,
    pub xid: String,
    pub data: Vec<u8>,
}

impl PostgresConnection {
    pub async fn get_table_name_by_relation_id(&self, relation_id: i64) -> errors::Result<String> {
        let mut result: Vec<(String,)> =
            sqlx::query_as("SELECT relname FROM pg_catalog.pg_class WHERE oid = $1")
                .bind(relation_id)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| {
                    errors::Errors::TableNotFoundError(format!(
                        "Failed to get table name by relation ID: {e}"
                    ))
                })?;

        if result.is_empty() {
            return Err(errors::Errors::TableNotFoundError(format!(
                "No table found for relation ID: {relation_id}"
            )));
        }

        Ok(std::mem::take(&mut result[0].0))
    }

    pub async fn table_exists(&self, schema_name: &str, table_name: &str) -> errors::Result<bool> {
        let (exists,): (bool,) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = $1 AND n.nspname = $2)"
        )
        .bind(table_name)
        .bind(schema_name)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::TableNotFoundError(format!(
                "Failed to check existence of table {schema_name}.{table_name}: {e}"
            ))
        })?;

        Ok(exists)
    }

    pub async fn get_relation_id_by_table_name(
        &self,
        schema_name: &str,
        table_name: &str,
    ) -> errors::Result<u32> {
        let result: Vec<(i32,)> = sqlx::query_as(
            "SELECT c.oid::INTEGER FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = $1 AND n.nspname = $2"
        )
        .bind(table_name)
        .bind(schema_name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::TableNotFoundError(format!(
                "Failed to get relation ID for table {schema_name}.{table_name}: {e}"
            ))
        })?;

        if result.is_empty() {
            return Err(errors::Errors::TableNotFoundError(format!(
                "No table found for {schema_name}.{table_name}"
            )));
        }

        Ok(result[0].0 as u32)
    }

    pub async fn get_columns_by_relation_id(
        &self,
        relation_id: i64,
    ) -> errors::Result<Vec<PostgreColumn>> {
        let result: Vec<PostgreColumn> = sqlx::query_as(
            r#"
                SELECT
                    a.attname AS column_name,
                    pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                    a.attnotnull AS not_null,
                    a.attnum AS position,
                    a.atthasdef AS has_default
                FROM pg_catalog.pg_attribute a
                WHERE a.attrelid = $1
                AND a.attnum > 0
                AND NOT a.attisdropped
                ORDER BY a.attnum
            "#,
        )
        .bind(relation_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::GetTableNameFailed(format!(
                "Failed to get columns for relation ID: {e}"
            ))
        })?;

        Ok(result)
    }
}

#[derive(Debug, Clone, sqlx::FromRow, Default)]
pub struct Publication {
    pub name: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PublicationTable {
    pub schema_name: String,
    pub table_name: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PostgresColumn {
    pub column_index: i32,
    pub column_name: String,
    pub data_type: String,
    pub length: i32,
    pub nullable: bool,
    pub is_primary_key: bool,
    pub comment: String,
}

impl IntoClickhouseColumn for PostgresColumn {
    fn to_clickhouse_type(&self) -> ClickhouseType {
        match self.data_type.as_str() {
            "int2" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Int16)
                } else {
                    ClickhouseType::Int16
                }
            }
            "_int2" => ClickhouseType::array(ClickhouseType::Int16),
            "int4" | "int" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Int32)
                } else {
                    ClickhouseType::Int32
                }
            }
            "_int4" => ClickhouseType::array(ClickhouseType::Int32),
            "int8" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Int64)
                } else {
                    ClickhouseType::Int64
                }
            }
            "_int8" => ClickhouseType::array(ClickhouseType::Int64),
            "float4" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Float32)
                } else {
                    ClickhouseType::Float32
                }
            }
            "_float4" => ClickhouseType::array(ClickhouseType::Float32),
            "float8" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Float64)
                } else {
                    ClickhouseType::Float64
                }
            }
            "_float8" => ClickhouseType::array(ClickhouseType::Float64),
            "numeric" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Decimal)
                } else {
                    ClickhouseType::Decimal
                }
            }
            "_numeric" => ClickhouseType::array(ClickhouseType::Decimal),
            // varchar
            "varchar" | "text" | "json" | "jsonb" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::String)
                } else {
                    ClickhouseType::String
                }
            }
            "_varchar" => ClickhouseType::array(ClickhouseType::String),
            "_text" => ClickhouseType::array(ClickhouseType::String),
            // Boolean
            "bool" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Bool)
                } else {
                    ClickhouseType::Bool
                }
            }
            "_bool" => ClickhouseType::array(ClickhouseType::Bool),
            // time
            "timestamp" | "timestamptz" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::DateTime(Default::default()))
                } else {
                    ClickhouseType::DateTime(Default::default())
                }
            }
            "date" => {
                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::Date)
                } else {
                    ClickhouseType::Date
                }
            }
            _ => {
                log::warn!(
                    "Unsupported Postgres data type: {}. Defaulting to String.",
                    &self.data_type
                );

                if self.nullable {
                    ClickhouseType::nullable(ClickhouseType::String)
                } else {
                    ClickhouseType::String
                }
            }
        }
    }

    fn get_column_name(&self) -> &str {
        &self.column_name
    }

    fn get_column_index(&self) -> usize {
        self.column_index as usize
    }

    fn get_comment(&self) -> &str {
        &self.comment
    }

    fn is_in_primary_key(&self) -> bool {
        self.is_primary_key
    }
}

#[derive(Debug, Clone, Default)]
pub struct PostgresCopyRow {
    pub columns: Vec<PgOutputValue>,
}

impl IntoClickhouseRow for PostgresCopyRow {
    fn find_value_by_column_name(
        &self,
        source_columns: &[impl IntoClickhouseColumn],
        column_name: &str,
    ) -> Option<impl IntoClickhouseValue + Default> {
        let Some(source_column) = source_columns
            .iter()
            .find(|col| col.get_column_name() == column_name)
        else {
            return Some(PgOutputValue::Null);
        };

        let index = source_column.get_column_index() - 1; // Convert to 0-based index

        let postgres_raw_column_value = self.columns.get(index);

        postgres_raw_column_value.map(ToOwned::to_owned)
    }

    fn debug_all(&self) {
        for (index, column_value) in self.columns.iter().enumerate() {
            println!("Column index: {}, Value: {:?}", index + 1, column_value);
        }
    }
}

impl PostgresConnection {
    fn finalize_copy_field(current_word: &mut Vec<u8>) -> PgOutputValue {
        if current_word.as_slice() == b"\\N" {
            current_word.clear();
            return PgOutputValue::Null;
        }

        let raw = std::mem::take(current_word);

        PgOutputValue::Text(Self::decode_copy_text_field(&raw))
    }

    fn decode_copy_text_field(input: &[u8]) -> String {
        let mut decoded = Vec::with_capacity(input.len());
        let mut index = 0;

        while index < input.len() {
            if input[index] != b'\\' {
                decoded.push(input[index]);
                index += 1;
                continue;
            }

            index += 1;

            if index >= input.len() {
                decoded.push(b'\\');
                break;
            }

            match input[index] {
                b'b' => {
                    decoded.push(0x08);
                    index += 1;
                }
                b'f' => {
                    decoded.push(0x0C);
                    index += 1;
                }
                b'n' => {
                    decoded.push(b'\n');
                    index += 1;
                }
                b'r' => {
                    decoded.push(b'\r');
                    index += 1;
                }
                b't' => {
                    decoded.push(b'\t');
                    index += 1;
                }
                b'v' => {
                    decoded.push(0x0B);
                    index += 1;
                }
                b'\\' => {
                    decoded.push(b'\\');
                    index += 1;
                }
                b'x' => {
                    let end = usize::min(index + 3, input.len());
                    let hex_end = input[index + 1..end]
                        .iter()
                        .take_while(|c| c.is_ascii_hexdigit())
                        .count()
                        + index
                        + 1;

                    if hex_end > index + 1 {
                        if let Ok(hex) = std::str::from_utf8(&input[index + 1..hex_end]) {
                            if let Ok(value) = u8::from_str_radix(hex, 16) {
                                decoded.push(value);
                                index = hex_end;
                                continue;
                            }
                        }
                    }

                    decoded.push(b'x');
                    index += 1;
                }
                b'0'..=b'7' => {
                    let start = index;
                    let end = usize::min(index + 3, input.len());
                    let octal_end = input[start..end]
                        .iter()
                        .take_while(|c| matches!(c, b'0'..=b'7'))
                        .count()
                        + start;

                    if let Ok(octal) = std::str::from_utf8(&input[start..octal_end]) {
                        if let Ok(value) = u8::from_str_radix(octal, 8) {
                            decoded.push(value);
                            index = octal_end;
                            continue;
                        }
                    }

                    decoded.push(input[index]);
                    index += 1;
                }
                other => {
                    decoded.push(other);
                    index += 1;
                }
            }
        }

        String::from_utf8(decoded)
            .unwrap_or_else(|error| String::from_utf8_lossy(&error.into_bytes()).into_owned())
    }

    fn parse_copy_bytes_chunks_with_state(
        chunks: &[&[u8]],
        current_row: &mut PostgresCopyRow,
        current_word: &mut Vec<u8>,
        previous_was_escape: &mut bool,
    ) -> Vec<PostgresCopyRow> {
        let mut rows = Vec::new();

        for chunk in chunks {
            for &byte in *chunk {
                if *previous_was_escape {
                    current_word.push(byte);
                    *previous_was_escape = false;
                    continue;
                }

                if byte == b'\\' {
                    current_word.push(byte);
                    *previous_was_escape = true;
                    continue;
                }

                if byte == b'\t' {
                    current_row
                        .columns
                        .push(Self::finalize_copy_field(current_word));
                    continue;
                }

                if byte == b'\n' {
                    current_row
                        .columns
                        .push(Self::finalize_copy_field(current_word));
                    rows.push(std::mem::take(current_row));
                    continue;
                }

                current_word.push(byte);
            }
        }

        rows
    }

    #[cfg(test)]
    fn parse_copy_chunks(chunks: &[&[u8]]) -> Vec<PostgresCopyRow> {
        let mut current_row = PostgresCopyRow {
            columns: Vec::new(),
        };
        let mut current_word = Vec::new();
        let mut previous_was_escape = false;

        Self::parse_copy_bytes_chunks_with_state(
            chunks,
            &mut current_row,
            &mut current_word,
            &mut previous_was_escape,
        )
    }

    pub async fn find_publication_by_name(
        &self,
        publication_name: &str,
    ) -> errors::Result<Option<Publication>> {
        let mut result: Vec<Publication> =
            sqlx::query_as("SELECT pubname as name FROM pg_publication WHERE pubname = $1")
                .bind(publication_name)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| {
                    errors::Errors::PublicationFindFailed(format!(
                        "Failed to find publication by name: {e}"
                    ))
                })?;

        if result.is_empty() {
            Ok(None)
        } else {
            Ok(Some(std::mem::take(&mut result[0])))
        }
    }

    pub async fn get_publication_tables(
        &self,
        publication_name: &str,
    ) -> errors::Result<Vec<PublicationTable>> {
        let result: Vec<PublicationTable> = sqlx::query_as(
            "SELECT schemaname as schema_name, tablename as table_name FROM pg_publication_tables WHERE pubname = $1",
        )
        .bind(publication_name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::PublicationFindFailed(format!(
                "Failed to get publication tables: {e}"
            ))
        })?;

        Ok(result)
    }

    pub async fn create_publication(
        &self,
        publication_name: &str,
        table_names: &[String],
    ) -> errors::Result<()> {
        log::debug!("Creating publication {publication_name} for tables: {table_names:?}");

        let query = format!(
            "CREATE PUBLICATION {} FOR TABLE {}",
            publication_name,
            table_names.join(", ")
        );

        sqlx::query(&query).execute(&self.pool).await.map_err(|e| {
            errors::Errors::PublicationCreateFailed(format!("Failed to create publication: {e}"))
        })?;

        log::info!("Successfully created publication {publication_name}");

        Ok(())
    }

    pub async fn add_table_to_publication(
        &self,
        publication_name: &str,
        table_names: &[&str],
    ) -> errors::Result<()> {
        let query = format!(
            "ALTER PUBLICATION {} ADD TABLE {}",
            publication_name,
            table_names.join(", ")
        );

        sqlx::query(&query).execute(&self.pool).await.map_err(|e| {
            errors::Errors::PublicationAddFailed(format!("Failed to add table to publication: {e}"))
        })?;

        Ok(())
    }

    pub async fn create_replication_slot(&self, slot_name: &str) -> errors::Result<()> {
        log::debug!("Creating replication slot: {slot_name}");

        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                errors::Errors::ReplicationCreateFailed(format!(
                    "Failed to read PostgreSQL version: {e}"
                ))
            })?;

        // PostgreSQL 17 added the failover argument for standby slot synchronization.
        let create_slot = if version >= 170000 {
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', failover => true)"
        } else {
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput')"
        };
        sqlx::query(create_slot)
            .bind(slot_name)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                errors::Errors::ReplicationCreateFailed(format!(
                    "Failed to create replication slot: {e}"
                ))
            })?;

        log::info!("Successfully created replication slot {slot_name}");

        Ok(())
    }

    pub async fn find_replication_slot_by_name(
        &self,
        slot_name: &str,
    ) -> errors::Result<Option<ReplicationSlot>> {
        let mut rows: Vec<ReplicationSlot> = sqlx::query_as(
            "select slot_name, wal_status from pg_replication_slots where slot_name = $1;",
        )
        .bind(slot_name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::ReplicationCreateFailed(format!(
                "Failed to create replication slot: {e}"
            ))
        })?;

        if rows.is_empty() {
            return Ok(None);
        }

        let row = std::mem::take(&mut rows[0]);

        Ok(Some(row))
    }

    pub async fn get_comment_from_table(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> errors::Result<String> {
        let result: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT
                pd.description as comment
            FROM
                pg_catalog.pg_description pd
            JOIN
                pg_catalog.pg_class pc
            ON
                pd.objoid = pc.oid
            JOIN
                pg_catalog.pg_namespace pn
            ON
                pc.relnamespace = pn.oid
            WHERE
                pc.relname = $1
                AND pn.nspname = $2
            "#,
        )
        .bind(table_name)
        .bind(database_name)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::GetTableNameFailed(format!("Failed to get table comment: {e}"))
        })?;

        if result.is_empty() {
            return Ok(String::new());
        }

        Ok(result[0].0.clone())
    }

    pub async fn list_columns_by_tablename(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> errors::Result<Vec<PostgresColumn>> {
        let query = r#"
             SELECT
                c.ordinal_position as column_index,
                c.column_name as column_name,
                c.udt_name as data_type,
                coalesce(c.character_maximum_length, 0) as length,
                c.is_nullable = 'YES' as nullable,
                -- information_schema.table_constraints only lists tables the current role owns or holds a
                -- non-SELECT privilege on, so a SELECT-only replication role would see no primary key.
                -- pg_catalog.pg_index is readable by every role. Only the first indnkeyatts entries of indkey are
                -- key columns; the rest are INCLUDE columns.
                EXISTS(
                    SELECT 1
                    FROM
                        pg_catalog.pg_index i
                    JOIN
                        pg_catalog.pg_class t ON t.oid = i.indrelid
                    JOIN
                        pg_catalog.pg_namespace n ON n.oid = t.relnamespace
                    JOIN
                        pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY((string_to_array(i.indkey::text, ' ')::int2[])[1:i.indnkeyatts])
                    WHERE 1=1
                        AND i.indisprimary
                        AND n.nspname = c.table_schema
                        AND t.relname = c.table_name
                        AND a.attname = c.column_name
                ) as is_primary_key,
                coalesce(pgd.description, '') as comment
            FROM
                information_schema.columns c
            LEFT JOIN
                pg_catalog.pg_description pgd
            ON pgd.objsubid = c.ordinal_position
            AND
                pgd.objoid = (
                    SELECT pc.oid
                    FROM pg_catalog.pg_class pc
                    JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace
                    WHERE pc.relname = c.table_name
                        AND pn.nspname = c.table_schema
                )
            WHERE c.table_name = $1 AND c.table_schema = $2
            ORDER BY c.ordinal_position ASC
        "#
        .to_string();

        let rows: Vec<PostgresColumn> = sqlx::query_as(&query)
            .bind(table_name)
            .bind(database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| {
                errors::Errors::ListTableColumnsFailed(format!("Failed to get columns: {e}"))
            })?;

        let rows = rows
            .into_iter()
            .enumerate()
            .map(|(usize, mut row)| {
                row.column_index = usize as i32 + 1; // Ensure column_index starts from 1
                row
            })
            .collect::<Vec<_>>();

        Ok(rows)
    }

    pub async fn count_table_rows(
        &self,
        schema_name: &str,
        table_name: &str,
    ) -> errors::Result<i64> {
        let query = format!(
            r#"
            SELECT c.reltuples::bigint AS estimate
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = '{table_name}'
            AND n.nspname = '{schema_name}';
            "#,
        );

        let result: (i64,) = sqlx::query_as(&query)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| {
                errors::Errors::CountTableRowsFailed(format!(
                    "Failed to count rows in table {schema_name}.{table_name}: {e}"
                ))
            })?;

        Ok(result.0)
    }

    pub async fn peek_wal_changes(
        &self,
        publication_name: &str,
        replication_slot_name: &str,
        limit: u64, // recommendation: 65536
    ) -> errors::Result<Vec<PeekWalChangeResult>> {
        log::debug!(
            "Peeking WAL changes for publication: {publication_name}, slot: {replication_slot_name}, limit: {limit}"
        );

        let rows: Vec<PeekWalChangeResult> = sqlx::query_as(
            format!(r#"
                SELECT lsn::text as lsn, xid::text, data
		        FROM pg_logical_slot_peek_binary_changes('{replication_slot_name}', NULL, {limit}, 'proto_version', '1', 'publication_names', '{publication_name}')
            "#,
        )
        .as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            errors::Errors::PeekChangesFailed(format!("Failed to peek WAL changes: {e}"))
        })?;

        Ok(rows)
    }

    pub async fn advance_replication_slot(
        &self,
        replication_slot_name: &str,
        lsn: &str,
    ) -> errors::Result<()> {
        let query =
            format!("SELECT pg_replication_slot_advance('{replication_slot_name}', '{lsn}');");

        sqlx::query(&query).execute(&self.pool).await.map_err(|e| {
            errors::Errors::ReplicationSlotAdvanceFailed(format!(
                "Failed to advance replication slot: {e}"
            ))
        })?;

        Ok(())
    }

    /// COPY TO STDOUT을 사용하여 테이블 데이터를 바이트로 다운로드
    pub async fn copy_table_to_stdout(
        &self,
        schema_name: &str,
        table_name: &str,
    ) -> errors::Result<tokio::sync::mpsc::Receiver<errors::Result<Vec<PostgresCopyRow>>>> {
        let query = format!("COPY (SELECT * FROM {schema_name}.{table_name}) TO STDOUT");

        log::debug!("Executing COPY TO STDOUT query: {query}");

        let connection_string = self.config.connection_string();

        // tokio-postgres를 사용하여 COPY TO STDOUT 실행 (ssl_mode에 맞춰 TLS 적용)
        let client = connect_copy_client(&connection_string, &self.config).await?;

        // COPY TO STDOUT 실행
        let copy_sink = client.copy_out(&query).await.map_err(|e| {
            errors::Errors::CopyTableFailed(format!(
                "Failed to start COPY TO STDOUT for table {table_name}: {e}"
            ))
        })?;

        let (sender, receiver) = tokio::sync::mpsc::channel(10000);

        let table_name = table_name.to_string();

        tokio::spawn(async move {
            // 스트림에서 직접 파싱하여 메모리 사용량 최적화
            use futures::StreamExt;

            let mut current_row = PostgresCopyRow {
                columns: Vec::new(),
            };
            let mut current_word = Vec::new();
            let mut previous_was_escape = false;

            let mut stream: std::pin::Pin<Box<tokio_postgres::CopyOutStream>> = Box::pin(copy_sink);
            while let Some(chunk) = stream.next().await {
                let bytes = match chunk {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        // Report the failure so the caller does not treat a partial
                        // copy as complete.
                        let _ = sender
                            .send(Err(errors::Errors::CopyTableFailed(format!(
                                "Error reading COPY data for table {table_name}: {error}"
                            ))))
                            .await;
                        return;
                    }
                };

                let rows = Self::parse_copy_bytes_chunks_with_state(
                    &[bytes.as_ref()],
                    &mut current_row,
                    &mut current_word,
                    &mut previous_was_escape,
                );

                sender
                    .send(Ok(rows))
                    .await
                    .map_err(|e| {
                        errors::Errors::CopyTableFailed(format!(
                            "Failed to send copied rows for table {table_name}: {e}"
                        ))
                    })
                    .unwrap();
            }
        });

        Ok(receiver)
    }
}

async fn connect_copy_client(
    connection_string: &str,
    config: &PostgresConnectionConfig,
) -> errors::Result<tokio_postgres::Client> {
    use crate::config::PostgresSslMode;

    // sslmode 파라미터가 문자열에 없으면 tokio-postgres 기본값이 Prefer가 되어
    // Require/VerifyCa/VerifyFull 설정에서도 TLS 실패 시 평문으로 폴백할 수 있다.
    // Config에서 명시적으로 지정한다.
    let mut pg_config: tokio_postgres::Config = connection_string.parse().map_err(|e| {
        errors::Errors::CopyTableFailed(format!(
            "Failed to parse Postgres connection string: {e}"
        ))
    })?;

    match config.ssl_mode {
        PostgresSslMode::Disable => {
            pg_config.ssl_mode(tokio_postgres::config::SslMode::Disable);
            let (client, connection) =
                pg_config.connect(tokio_postgres::NoTls).await.map_err(|e| {
                    errors::Errors::CopyTableFailed(format!(
                        "Failed to connect to PostgreSQL for COPY: {e}"
                    ))
                })?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    log::error!("Connection error: {e}");
                }
            });
            Ok(client)
        }
        PostgresSslMode::Prefer => {
            pg_config.ssl_mode(tokio_postgres::config::SslMode::Prefer);
            let tls = build_rustls_connector(config)?;
            let (client, connection) = pg_config.connect(tls).await.map_err(|e| {
                errors::Errors::CopyTableFailed(format!(
                    "Failed to connect to PostgreSQL for COPY: {e}"
                ))
            })?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    log::error!("Connection error: {e}");
                }
            });
            Ok(client)
        }
        PostgresSslMode::Require | PostgresSslMode::VerifyCa | PostgresSslMode::VerifyFull => {
            // TLS 실패 시 평문 폴백을 차단한다.
            pg_config.ssl_mode(tokio_postgres::config::SslMode::Require);
            let tls = build_rustls_connector(config)?;
            let (client, connection) = pg_config.connect(tls).await.map_err(|e| {
                errors::Errors::CopyTableFailed(format!(
                    "Failed to connect to PostgreSQL for COPY: {e}"
                ))
            })?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    log::error!("Connection error: {e}");
                }
            });
            Ok(client)
        }
    }
}

fn build_rustls_connector(
    config: &PostgresConnectionConfig,
) -> errors::Result<tokio_postgres_rustls::MakeRustlsConnect> {
    use crate::config::PostgresSslMode;
    use std::sync::Arc;

    // 여러 crate가 rustls를 끌어와 프로바이더 자동 선택이 실패하므로 명시적으로 설치한다.
    static PROVIDER_INIT: std::sync::Once = std::sync::Once::new();
    PROVIDER_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });

    let rustls_config = match config.ssl_mode {
        PostgresSslMode::Prefer | PostgresSslMode::Require => {
            // sqlx의 Prefer/Require와 동일하게 서버 인증서 검증을 건너뛴다
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoCertVerification::new()))
                .with_no_client_auth()
        }
        PostgresSslMode::VerifyCa => {
            // libpq의 verify-ca와 동일하게 체인만 검증하고 호스트 이름은 검사하지 않는다.
            let root_store = load_root_store(config)?;
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(ChainOnlyVerification::new(root_store)))
                .with_no_client_auth()
        }
        PostgresSslMode::VerifyFull => {
            // 체인 + 호스트 이름 모두 검증 (rustls 기본 WebPkiServerVerifier)
            let root_store = load_root_store(config)?;
            rustls::ClientConfig::builder()
                .with_root_certificates(root_store)
                .with_no_client_auth()
        }
        PostgresSslMode::Disable => unreachable!("Disable는 상위에서 처리"),
    };

    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(rustls_config))
}

fn load_root_store(config: &PostgresConnectionConfig) -> errors::Result<rustls::RootCertStore> {
    let mut root_store = rustls::RootCertStore::empty();
    if let Some(ca_path) = &config.ssl_root_cert {
        let pem = std::fs::read(ca_path).map_err(|e| {
            errors::Errors::CopyTableFailed(format!(
                "Failed to read ssl_root_cert {ca_path}: {e}"
            ))
        })?;
        for cert in rustls_pemfile::certs(&mut pem.as_slice()) {
            let cert = cert.map_err(|e| {
                errors::Errors::CopyTableFailed(format!(
                    "Failed to parse ssl_root_cert PEM: {e}"
                ))
            })?;
            root_store.add(cert).map_err(|e| {
                errors::Errors::CopyTableFailed(format!(
                    "Failed to add ssl_root_cert to trust store: {e}"
                ))
            })?;
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(root_store)
}

#[derive(Debug)]
struct NoCertVerification {
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl NoCertVerification {
    fn new() -> Self {
        Self {
            supported: rustls::crypto::ring::default_provider().signature_verification_algorithms,
        }
    }
}

impl rustls::client::danger::ServerCertVerifier for NoCertVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.supported.supported_schemes()
    }
}

/// libpq의 verify-ca에 대응: 신뢰 저장소로 체인만 검증하고 호스트 이름은 검사하지 않는다.
#[derive(Debug)]
struct ChainOnlyVerification {
    roots: std::sync::Arc<rustls::RootCertStore>,
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl ChainOnlyVerification {
    fn new(roots: rustls::RootCertStore) -> Self {
        Self {
            roots: std::sync::Arc::new(roots),
            supported: rustls::crypto::ring::default_provider().signature_verification_algorithms,
        }
    }
}

impl rustls::client::danger::ServerCertVerifier for ChainOnlyVerification {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        let cert = rustls::server::ParsedCertificate::try_from(end_entity)?;
        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.supported.all,
        )?;
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.supported.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::PostgresConnection;
    use crate::adapter::postgres::pgoutput::PgOutputValue;

    fn decode_copy_text_field_before_fix(input: &str) -> String {
        input.to_string()
    }

    fn decode_copy_text_field_before_utf8_byte_fix(input: &str) -> String {
        let mut decoded = String::with_capacity(input.len());
        let chars: Vec<char> = input.chars().collect();
        let mut index = 0;

        while index < chars.len() {
            if chars[index] != '\\' {
                decoded.push(chars[index]);
                index += 1;
                continue;
            }

            index += 1;

            if index >= chars.len() {
                decoded.push('\\');
                break;
            }

            match chars[index] {
                'x' => {
                    let end = usize::min(index + 3, chars.len());
                    let hex_end = chars[index + 1..end]
                        .iter()
                        .take_while(|c| c.is_ascii_hexdigit())
                        .count()
                        + index
                        + 1;

                    if hex_end > index + 1 {
                        let hex: String = chars[index + 1..hex_end].iter().collect();
                        if let Ok(value) = u8::from_str_radix(&hex, 16) {
                            decoded.push(value as char);
                            index = hex_end;
                            continue;
                        }
                    }

                    decoded.push('x');
                    index += 1;
                }
                '0'..='7' => {
                    let start = index;
                    let end = usize::min(index + 3, chars.len());
                    let octal_end = chars[start..end]
                        .iter()
                        .take_while(|c| matches!(c, '0'..='7'))
                        .count()
                        + start;

                    let octal: String = chars[start..octal_end].iter().collect();

                    if let Ok(value) = u8::from_str_radix(&octal, 8) {
                        decoded.push(value as char);
                        index = octal_end;
                    } else {
                        decoded.push(chars[index]);
                        index += 1;
                    }
                }
                other => {
                    decoded.push(other);
                    index += 1;
                }
            }
        }

        decoded
    }

    #[test]
    fn decode_copy_text_field_before_and_after_json_escape_sequences() {
        let raw = r#"{"style_summary":"типа \\\"треугольник\\\""}"#;
        let before = decode_copy_text_field_before_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, r#"{"style_summary":"типа \\\"треугольник\\\""}"#);
        assert_eq!(after, r#"{"style_summary":"типа \"треугольник\""}"#);
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_before_and_after_control_characters() {
        let raw = r#"line1\nline2\tvalue\\path"#;
        let before = decode_copy_text_field_before_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, r#"line1\nline2\tvalue\\path"#);
        assert_eq!(after, "line1\nline2\tvalue\\path");
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_before_and_after_single_digit_hex_escape() {
        let raw = r#"prefix\xAsuffix"#;
        let before = decode_copy_text_field_before_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, r#"prefix\xAsuffix"#);
        assert_eq!(after, "prefix\nsuffix");
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_before_and_after_double_digit_hex_escape() {
        let raw = r#"prefix\x41suffix"#;
        let before = decode_copy_text_field_before_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, r#"prefix\x41suffix"#);
        assert_eq!(after, "prefixAsuffix");
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_restores_utf8_multibyte_hex_escape() {
        let raw = r#"\xC3\xA9"#;
        let before = decode_copy_text_field_before_utf8_byte_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, "Ã©");
        assert_eq!(after, "é");
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_restores_utf8_multibyte_octal_escape() {
        let raw = r#"\303\251"#;
        let before = decode_copy_text_field_before_utf8_byte_fix(raw);
        let after = PostgresConnection::decode_copy_text_field(raw.as_bytes());

        assert_eq!(before, "Ã©");
        assert_eq!(after, "é");
        assert_ne!(before, after);
    }

    #[test]
    fn decode_copy_text_field_keeps_null_sentinel_handling_separate() {
        let mut raw = r#"\N"#.as_bytes().to_vec();
        let finalized = PostgresConnection::finalize_copy_field(&mut raw);

        assert!(matches!(finalized, PgOutputValue::Null));
        assert!(raw.is_empty());
    }

    #[test]
    fn parse_copy_chunks_preserves_escape_state_across_chunk_boundaries() {
        let rows = PostgresConnection::parse_copy_chunks(&[br#"prefix\"#, b"\"suffix\t1\n"]);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].columns.len(), 2);
        assert!(matches!(
            &rows[0].columns[0],
            PgOutputValue::Text(value) if value == "prefix\"suffix"
        ));
        assert!(matches!(
            &rows[0].columns[1],
            PgOutputValue::Text(value) if value == "1"
        ));
    }

    #[test]
    fn parse_copy_chunks_preserves_utf8_across_chunk_boundaries() {
        let rows = PostgresConnection::parse_copy_chunks(&[b"caf\xC3", b"\xA9\t1\n"]);

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].columns.len(), 2);
        assert!(matches!(
            &rows[0].columns[0],
            PgOutputValue::Text(value) if value == "café"
        ));
        assert!(matches!(
            &rows[0].columns[1],
            PgOutputValue::Text(value) if value == "1"
        ));
    }
}
