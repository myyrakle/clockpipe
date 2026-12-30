use serde::{Deserialize, Serialize};

use crate::{adapter::IntoClickhouseValue, config::ClickHouseDeleteMode, errors};

#[derive(Clone)]
pub struct ClickhouseConnection {
    client: clickhouse::Client,
    compressed: Option<(reqwest::Client, crate::config::ClickHouseConnectionConfig)>,
}

#[derive(Debug, Clone, Serialize, Deserialize, clickhouse::Row)]
pub struct ClickhouseColumn {
    pub column_index: u64,
    pub column_name: String,
    pub data_type: String,
    pub is_in_primary_key: bool,
}

// https://clickhouse.com/docs/sql-reference/data-types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClickhouseType {
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    Int256,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    UInt256,
    Float32,
    Float64,
    Bool,
    String,
    FixedString(u64),
    Decimal,
    Date,
    Date32,
    Time,
    Time64(u8),
    DateTime(DateTime),
    DateTime64(DateTime64),
    UUID,
    Array(Box<ClickhouseType>),
    Nullable(Box<ClickhouseType>),
    Unknown,
}

impl ClickhouseType {
    pub fn nullable(self) -> Self {
        ClickhouseType::Nullable(Box::new(self))
    }

    pub fn array(self) -> Self {
        ClickhouseType::Array(Box::new(self))
    }

    pub fn to_type_text(&self) -> String {
        match self {
            ClickhouseType::Int8 => "Int8".to_string(),
            ClickhouseType::Int16 => "Int16".to_string(),
            ClickhouseType::Int32 => "Int32".to_string(),
            ClickhouseType::Int64 => "Int64".to_string(),
            ClickhouseType::Int128 => "Int128".to_string(),
            ClickhouseType::Int256 => "Int256".to_string(),
            ClickhouseType::UInt8 => "UInt8".to_string(),
            ClickhouseType::UInt16 => "UInt16".to_string(),
            ClickhouseType::UInt32 => "UInt32".to_string(),
            ClickhouseType::UInt64 => "UInt64".to_string(),
            ClickhouseType::UInt128 => "UInt128".to_string(),
            ClickhouseType::UInt256 => "UInt256".to_string(),
            ClickhouseType::Float32 => "Float32".to_string(),
            ClickhouseType::Float64 => "Float64".to_string(),
            ClickhouseType::Bool => "Bool".to_string(),
            ClickhouseType::String => "String".to_string(),
            ClickhouseType::FixedString(size) => format!("FixedString({size})"),
            ClickhouseType::Decimal => "Decimal".to_string(),
            ClickhouseType::Date => "Date".to_string(),
            ClickhouseType::Date32 => "Date32".to_string(),
            ClickhouseType::Time => "Time".to_string(),
            ClickhouseType::Time64(precision) => format!("Time64({precision})"),
            ClickhouseType::DateTime(datetime) => datetime.to_type_text(),
            ClickhouseType::DateTime64(datetime64) => datetime64.to_type_text(),
            ClickhouseType::UUID => "UUID".to_string(),
            ClickhouseType::Array(inner_type) => format!("Array({})", inner_type.to_type_text()),
            ClickhouseType::Nullable(inner_type) => {
                format!("Nullable({})", inner_type.to_type_text())
            }
            ClickhouseType::Unknown => "Unknown".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DateTime {
    pub timezone: Option<String>,
}

impl DateTime {
    pub fn to_type_text(&self) -> String {
        match &self.timezone {
            Some(tz) => format!("DateTime('{tz}')"),
            None => "DateTime".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DateTime64 {
    pub precision: u8,
    pub timezone: Option<String>,
}

impl DateTime64 {
    pub fn to_type_text(&self) -> String {
        match &self.timezone {
            Some(tz) => format!("DateTime64({}, '{}')", self.precision, tz),
            None => format!("DateTime64({})", self.precision),
        }
    }
}

impl ClickhouseColumn {
    pub fn to_clickhouse_value(&self, value: impl IntoClickhouseValue) -> String {
        if value.is_null() & self.data_type.starts_with("Nullable") {
            return "NULL".to_string();
        }

        match self.data_type.as_str() {
            "Int8" | "Int16" | "Int32" | "Int64" | "Nullable(Int8)" | "Nullable(Int16)"
            | "Nullable(Int32)" | "Nullable(Int64)" => value.to_integer(),
            "Float32" | "Float64" | "Nullable(Float32)" | "Nullable(Float64)" => value.to_real(),
            "Bool" | "Nullable(Bool)" => value.to_bool(),
            "String" | "Nullable(String)" => value.to_string(),
            "Date" | "Date32" | "Nullable(Date)" | "Nullable(Date32)" => value.to_date(),
            "DateTime" | "DateTime64" | "Nullable(DateTime)" | "Nullable(DateTime64)" => {
                value.to_datetime()
            }
            "Time" | "Time64" | "Nullable(Time)" | "Nullable(Time64)" => value.to_time(),
            "Array(String)" => value.to_string_array(),
            "Decimal" | "Nullable(Decimal)" => value.to_real(),
            _ => {
                if self.data_type.starts_with("Array") {
                    value.to_array()
                } else if self.data_type.contains("DateTime") {
                    value.to_datetime()
                } else if self.data_type.contains("Time") {
                    value.to_time()
                } else if self.data_type.contains("String") {
                    value.to_string()
                } else {
                    value.unknown_value()
                }
            }
        }
    }
}

fn unescape_tsv_cell(cell: &str) -> Option<String> {
    if cell == "\\N" {
        return None;
    }
    let mut out = String::with_capacity(cell.len());
    let mut chars = cell.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('0') => out.push('\0'),
            Some('b') => out.push('\u{0008}'),
            Some('f') => out.push('\u{000C}'),
            Some('a') => out.push('\u{0007}'),
            Some('v') => out.push('\u{000B}'),
            Some('\\') => out.push('\\'),
            Some('\'') => out.push('\''),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    Some(out)
}

/// ClickHouse server version, `major.minor` only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClickhouseVersion {
    pub major: u32,
    pub minor: u32,
}

impl ClickhouseVersion {
    /// Parses the leading `major.minor` of a `version()` string such as `26.5.4.21`.
    pub fn parse(version: &str) -> Option<ClickhouseVersion> {
        let mut parts = version.trim().split('.');
        let mut next_number = || -> Option<u32> {
            let part = parts.next()?;
            let digits: String = part.chars().take_while(|c| c.is_ascii_digit()).collect();
            digits.parse().ok()
        };

        Some(ClickhouseVersion {
            major: next_number()?,
            minor: next_number()?,
        })
    }
}

impl std::fmt::Display for ClickhouseVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// Oldest server version that supports the delete mode.
/// `lightweight_update` needs 25.8: in 25.7 lightweight updates were experimental and gated
/// behind `allow_experimental_lightweight_update`.
pub fn minimum_version(mode: ClickHouseDeleteMode) -> Option<ClickhouseVersion> {
    match mode {
        ClickHouseDeleteMode::Mutation => None,
        ClickHouseDeleteMode::LightweightDelete => Some(ClickhouseVersion {
            major: 23,
            minor: 3,
        }),
        ClickHouseDeleteMode::LightweightUpdate => Some(ClickhouseVersion {
            major: 25,
            minor: 8,
        }),
    }
}

/// Picks the delete mode to actually use: the requested one if the server supports it,
/// otherwise the next weaker one (`lightweight_update` -> `lightweight_delete` -> `mutation`).
/// An unknown version falls back to `mutation`.
pub fn resolve_delete_mode(
    requested: ClickHouseDeleteMode,
    version: Option<ClickhouseVersion>,
) -> ClickHouseDeleteMode {
    use ClickHouseDeleteMode::*;

    let candidates: &[ClickHouseDeleteMode] = match requested {
        LightweightUpdate => &[LightweightUpdate, LightweightDelete, Mutation],
        LightweightDelete => &[LightweightDelete, Mutation],
        Mutation => &[Mutation],
    };

    candidates
        .iter()
        .copied()
        .find(|mode| match (minimum_version(*mode), version) {
            (None, _) => true,
            (Some(minimum), Some(version)) => version >= minimum,
            (Some(_), None) => false,
        })
        .unwrap_or(Mutation)
}

impl ClickhouseConnection {
    pub fn new(config: &crate::config::ClickHouseConnectionConfig) -> Self {
        let scheme = if config.secure { "https" } else { "http" };
        let client = clickhouse::Client::default()
            .with_url(format!("{}://{}:{}", scheme, config.host, config.port))
            .with_user(config.username.as_str())
            .with_password(config.password.as_str())
            .with_database(config.database.as_str());

        log::info!(
            "Created ClickHouse connection to {}://{}:{}",
            scheme,
            config.host,
            config.port
        );

        let compressed =
            (std::env::var("CLOCKPIPE_COMPRESS_INSERTS").as_deref() == Ok("1")).then(|| {
                let http = reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .no_proxy()
                    // No request timeout, matching the default client: a long INSERT
                    // must not fail on this path when it would succeed on the other.
                    .connect_timeout(std::time::Duration::from_secs(10))
                    .build()
                    .expect("ClickHouse HTTP client");
                (http, config.clone())
            });
        ClickhouseConnection { client, compressed }
    }

    pub async fn ping(&self) -> errors::Result<()> {
        self.client
            .query("SELECT 1")
            .fetch_one::<u8>()
            .await
            .map_err(|e| {
                crate::errors::Errors::DatabasePingError(format!("Failed to ping ClickHouse: {e}"))
            })?;

        // Fail at startup, before the initial copy writes anything, if the endpoint
        // rejects compressed requests, redirects or needs a proxy.
        if let Some((http, config)) = &self.compressed {
            let body = zstd::stream::encode_all("SELECT 1".as_bytes(), 1)
                .map_err(|e| errors::Errors::DatabasePingError(format!("Compression: {e}")))?;
            let result = Self::send_compressed(http, config, body)
                .await
                .map_err(|e| {
                    errors::Errors::DatabasePingError(format!(
                        "Compressed ClickHouse request failed: {e}"
                    ))
                })?;
            if result != b"1\n" {
                return Err(errors::Errors::DatabasePingError(
                    "Compressed ClickHouse request returned an unexpected response".into(),
                ));
            }
        }

        Ok(())
    }

    pub async fn server_version(&self) -> errors::Result<String> {
        self.client
            .query("SELECT version()")
            .fetch_one::<String>()
            .await
            .map_err(|e| {
                crate::errors::Errors::DatabaseQueryError(format!(
                    "Failed to read ClickHouse version: {e}"
                ))
            })
    }

    pub async fn list_columns_by_tablename(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> errors::Result<Vec<ClickhouseColumn>> {
        let result: Vec<ClickhouseColumn> = self
            .client
            .query(
                r#"
                SELECT 
                    position as column_index,
                    name as column_name,
                    type as data_type,
                    is_in_primary_key as is_primary_key
                FROM system.columns 
                WHERE table = ? AND database = ?
                ORDER BY position
            "#,
            )
            .bind(table_name)
            .bind(database_name)
            .fetch_all()
            .await
            .map_err(|e| {
                crate::errors::Errors::ListTableColumnsFailed(format!(
                    "Failed to list columns for table {table_name}: {e}"
                ))
            })?;

        Ok(result)
    }

    /// Send the original SQL bytes, before escaping placeholders for the query builder.
    pub async fn execute_insert(&self, sql: String) -> errors::Result<()> {
        let Some((http, config)) = &self.compressed else {
            return self.execute_query(&sql).await;
        };
        if sql.len() < 64 * 1024 {
            return self.execute_query(&sql).await;
        }

        let raw_bytes = sql.len();
        let body = tokio::task::spawn_blocking(move || zstd::stream::encode_all(sql.as_bytes(), 1))
            .await
            .map_err(|e| errors::Errors::DatabaseQueryError(format!("Compression task: {e}")))?
            .map_err(|e| errors::Errors::DatabaseQueryError(format!("Compression: {e}")))?;
        let wire_bytes = body.len();
        let result = Self::send_compressed(http, config, body).await?;
        // INSERT without RETURNING must produce no data. A late server error can
        // arrive in the body after the HTTP status has already been sent.
        if !result.is_empty() {
            return Err(errors::Errors::DatabaseQueryError(format!(
                "ClickHouse INSERT failed ({} response bytes)",
                result.len()
            )));
        }
        log::info!("ClickHouse INSERT raw_bytes={raw_bytes} wire_bytes={wire_bytes}");
        Ok(())
    }

    /// POST a zstd-compressed SQL body and return the response body.
    async fn send_compressed(
        http: &reqwest::Client,
        config: &crate::config::ClickHouseConnectionConfig,
        body: Vec<u8>,
    ) -> errors::Result<Vec<u8>> {
        let scheme = if config.secure { "https" } else { "http" };
        let response = http
            .post(format!("{scheme}://{}:{}/", config.host, config.port))
            .query(&[
                ("database", config.database.as_str()),
                ("wait_end_of_query", "1"),
            ])
            .basic_auth(&config.username, Some(&config.password))
            .header("Content-Encoding", "zstd")
            .body(body)
            .send()
            .await
            .map_err(|e| errors::Errors::DatabaseQueryError(format!("Request transport: {e}")))?;
        let status = response.status();
        let exception = response
            .headers()
            .contains_key("x-clickhouse-exception-code");
        let result = response
            .bytes()
            .await
            .map_err(|e| errors::Errors::DatabaseQueryError(format!("Request response: {e}")))?;
        if !status.is_success() || exception {
            return Err(errors::Errors::DatabaseQueryError(format!(
                "ClickHouse request failed ({status}, {} response bytes)",
                result.len()
            )));
        }
        Ok(result.to_vec())
    }

    pub async fn execute_query(&self, query: &str) -> errors::Result<()> {
        let query = query.replace("?", "??");

        self.client.query(&query).execute().await.map_err(|e| {
            crate::errors::Errors::DatabaseQueryError(format!(
                "Failed to execute query: {e}, query: {query}"
            ))
        })?;

        Ok(())
    }

    pub async fn table_is_not_empty(
        &self,
        schema_name: &str,
        table_name: &str,
    ) -> errors::Result<bool> {
        let query = format!("select exists(select 1 from {schema_name}.{table_name}) as exists");

        let exists: bool = self
            .client
            .query(query.as_str())
            .fetch_one()
            .await
            .map_err(|e| {
                crate::errors::Errors::TableNotFoundError(format!(
                    "Failed to check if table exists: {e}"
                ))
            })?;

        Ok(exists)
    }

    /// Runs an arbitrary SELECT and returns rows as `Vec<Vec<Option<String>>>`.
    /// The query must emit `TabSeparated`-compatible columns (typically wrapped
    /// with `toString(...)`); `\N` is decoded as NULL, TSV escapes are unescaped.
    pub async fn fetch_string_rows(&self, query: &str) -> errors::Result<Vec<Vec<Option<String>>>> {
        let mut cursor = self
            .client
            .query(query)
            .fetch_bytes("TabSeparated")
            .map_err(|e| {
                crate::errors::Errors::DatabaseQueryError(format!(
                    "Failed to start fetch_bytes: {e}, query: {query}"
                ))
            })?;

        let mut buffer: Vec<u8> = Vec::new();
        while let Some(chunk) = cursor.next().await.map_err(|e| {
            crate::errors::Errors::DatabaseQueryError(format!(
                "Failed to read chunk: {e}, query: {query}"
            ))
        })? {
            buffer.extend_from_slice(&chunk);
        }

        let text = String::from_utf8(buffer).map_err(|e| {
            crate::errors::Errors::DatabaseQueryError(format!(
                "TSV response is not valid UTF-8: {e}, query: {query}"
            ))
        })?;

        let mut rows = Vec::new();
        for line in text.split('\n') {
            if line.is_empty() {
                continue;
            }
            let cells: Vec<Option<String>> = line.split('\t').map(unescape_tsv_cell).collect();
            rows.push(cells);
        }

        Ok(rows)
    }

    pub async fn truncate_table(&self, schema_name: &str, table_name: &str) -> errors::Result<()> {
        let query = format!("TRUNCATE TABLE {schema_name}.{table_name}");

        self.execute_query(&query).await.map_err(|e| {
            crate::errors::Errors::DatabaseQueryError(format!(
                "Failed to truncate table {schema_name}.{table_name}: {e}"
            ))
        })?;

        Ok(())
    }

    pub async fn ensure_copy_state_table(&self, database_name: &str) -> errors::Result<()> {
        let query = format!(
            "CREATE TABLE IF NOT EXISTS {database_name}.{COPY_STATE_TABLE} (
                table_name String,
                in_progress UInt8,
                updated_at DateTime64(6) DEFAULT now64(6)
            ) ENGINE = ReplacingMergeTree(updated_at)
            ORDER BY table_name
            COMMENT 'clockpipe initial copy state'"
        );

        self.execute_query(&query).await
    }

    /// Whether an initial copy into this table started and never completed.
    pub async fn copy_in_progress(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> errors::Result<bool> {
        let in_progress: u8 = self
            .client
            .query(&format!(
                "SELECT argMax(in_progress, updated_at) FROM {database_name}.{COPY_STATE_TABLE} WHERE table_name = ?"
            ))
            .bind(table_name)
            .fetch_one()
            .await
            .map_err(|e| {
                crate::errors::Errors::DatabaseQueryError(format!(
                    "Failed to read copy state for {database_name}.{table_name}: {e}"
                ))
            })?;

        Ok(in_progress == 1)
    }

    pub async fn set_copy_in_progress(
        &self,
        database_name: &str,
        table_name: &str,
        in_progress: bool,
    ) -> errors::Result<()> {
        self.client
            .query(&format!(
                "INSERT INTO {database_name}.{COPY_STATE_TABLE} (table_name, in_progress) VALUES (?, ?)"
            ))
            .bind(table_name)
            .bind(in_progress as u8)
            .execute()
            .await
            .map_err(|e| {
                crate::errors::Errors::DatabaseQueryError(format!(
                    "Failed to write copy state for {database_name}.{table_name}: {e}"
                ))
            })
    }

    /// Returns whether the initial copy must run for this table.
    /// A table whose previous copy did not complete is truncated so the copy
    /// restarts from scratch. A non-empty table with no unfinished copy is
    /// treated as already copied.
    pub async fn prepare_initial_copy(
        &self,
        database_name: &str,
        table_name: &str,
    ) -> errors::Result<bool> {
        if self.copy_in_progress(database_name, table_name).await? {
            log::warn!(
                "Previous initial copy into {database_name}.{table_name} did not complete. Truncating and copying again."
            );
            self.truncate_table(database_name, table_name).await?;
            return Ok(true);
        }

        Ok(!self.table_is_not_empty(database_name, table_name).await?)
    }
}

const COPY_STATE_TABLE: &str = "_clockpipe_copy_state";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_parse_reads_major_minor() {
        assert_eq!(
            ClickhouseVersion::parse("26.5.4.21"),
            Some(ClickhouseVersion { major: 26, minor: 5 })
        );
        assert_eq!(
            ClickhouseVersion::parse("25.8"),
            Some(ClickhouseVersion { major: 25, minor: 8 })
        );
        assert_eq!(
            ClickhouseVersion::parse("24.3.1.2-lts"),
            Some(ClickhouseVersion { major: 24, minor: 3 })
        );
        assert_eq!(ClickhouseVersion::parse("abc"), None);
        assert_eq!(ClickhouseVersion::parse("26"), None);
    }

    #[test]
    fn resolve_delete_mode_steps_down_by_version() {
        use ClickHouseDeleteMode::*;
        let v = |major, minor| Some(ClickhouseVersion { major, minor });
        assert_eq!(resolve_delete_mode(LightweightUpdate, v(26, 5)), LightweightUpdate);
        assert_eq!(resolve_delete_mode(LightweightUpdate, v(25, 8)), LightweightUpdate);
        assert_eq!(resolve_delete_mode(LightweightUpdate, v(25, 7)), LightweightDelete);
        assert_eq!(resolve_delete_mode(LightweightUpdate, v(23, 2)), Mutation);
        assert_eq!(resolve_delete_mode(LightweightDelete, v(23, 3)), LightweightDelete);
        assert_eq!(resolve_delete_mode(LightweightDelete, v(22, 8)), Mutation);
        assert_eq!(resolve_delete_mode(LightweightUpdate, None), Mutation);
        assert_eq!(resolve_delete_mode(Mutation, v(26, 5)), Mutation);
    }

    #[test]
    fn unescape_tsv_cell_decodes_null_sentinel() {
        assert_eq!(unescape_tsv_cell("\\N"), None);
    }

    #[test]
    fn unescape_tsv_cell_passes_plain_text() {
        assert_eq!(unescape_tsv_cell("hello"), Some("hello".to_string()));
        assert_eq!(unescape_tsv_cell(""), Some(String::new()));
    }

    #[test]
    fn unescape_tsv_cell_decodes_standard_escapes() {
        assert_eq!(
            unescape_tsv_cell("line1\\nline2"),
            Some("line1\nline2".to_string())
        );
        assert_eq!(unescape_tsv_cell("col\\tval"), Some("col\tval".to_string()));
        assert_eq!(unescape_tsv_cell("a\\\\b"), Some("a\\b".to_string()));
        assert_eq!(unescape_tsv_cell("a\\'b"), Some("a'b".to_string()));
    }

    #[test]
    fn unescape_tsv_cell_decodes_control_escapes() {
        assert_eq!(unescape_tsv_cell("x\\by"), Some("x\u{0008}y".to_string()));
        assert_eq!(unescape_tsv_cell("x\\fy"), Some("x\u{000C}y".to_string()));
        assert_eq!(unescape_tsv_cell("x\\ay"), Some("x\u{0007}y".to_string()));
        assert_eq!(unescape_tsv_cell("x\\vy"), Some("x\u{000B}y".to_string()));
    }

    #[test]
    fn unescape_tsv_cell_preserves_unknown_backslash_pairs() {
        assert_eq!(unescape_tsv_cell("x\\zy"), Some("x\\zy".to_string()));
    }

    #[test]
    fn unescape_tsv_cell_handles_trailing_backslash() {
        assert_eq!(unescape_tsv_cell("x\\"), Some("x\\".to_string()));
    }
}

#[cfg(test)]
mod compressed_insert_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires local ClickHouse with cp_test(s String)"]
    async fn compressed_insert_roundtrip() {
        let config = crate::config::ClickHouseConnectionConfig {
            host: "127.0.0.1".into(),
            port: 18192,
            secure: false,
            database: "default".into(),
            username: "default".into(),
            password: std::env::var("TEST_CLICKHOUSE_PASSWORD").unwrap(),
        };
        let ch = ClickhouseConnection::new(&config);
        assert!(ch.compressed.is_some());
        ch.ping().await.unwrap();
        let value = "한글?🥇".repeat(12000);
        ch.execute_insert(format!("INSERT INTO cp_test VALUES ('{value}')"))
            .await
            .unwrap();
        let actual = ch
            .client
            .query("SELECT s FROM cp_test LIMIT 1")
            .fetch_one::<String>()
            .await
            .unwrap();
        assert_eq!(actual, value);
        assert!(
            ch.execute_insert(format!(
                "INSERT INTO cp_test (unknown_column) VALUES ('{value}')"
            ))
            .await
            .is_err()
        );
    }
}
