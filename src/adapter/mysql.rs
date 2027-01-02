use std::path::PathBuf;

use mybin::{
    BinlogOffset, CdcConfig, CdcEngine, CdcError, CdcMessage, CellValue, ChangeEvent,
    ConnectOptions, Connection, SnapshotMode,
    cdc::RowData,
    protocol::{SslMode, SslOptions, conn::quote_string},
};

use crate::{
    adapter::{
        IntoClickhouseColumn, IntoClickhouseRow, IntoClickhouseValue,
        clickhouse::{ClickhouseType, DateTime64},
    },
    config::{MySQLConfig, MySQLSslMode},
    errors,
};

/// Capacity of the channels between the blocking binlog/snapshot threads and the pipe.
const CHANNEL_CAPACITY: usize = 10000;

#[derive(Debug, Clone)]
pub struct MySQLConnection {
    connect_options: ConnectOptions,
    database: String,
    server_id: u32,
    offset_path: PathBuf,
}

/// Message from the binlog thread.
#[derive(Debug)]
pub enum MySQLStreamItem {
    Message(CdcMessage),
    /// The binlog thread stopped. Messages received so far are still valid.
    Failed(String),
}

/// A row read by the initial snapshot.
#[derive(Debug)]
pub struct MySQLSnapshotRow {
    pub table_name: String,
    pub row: MySQLRow,
}

impl MySQLConnection {
    pub fn new(config: &MySQLConfig) -> Self {
        let connection = &config.connection;

        let ssl = SslOptions {
            mode: match connection.ssl_mode {
                MySQLSslMode::Disabled => SslMode::Disabled,
                MySQLSslMode::Preferred => SslMode::Preferred,
                MySQLSslMode::Required => SslMode::Required,
                MySQLSslMode::VerifyCa => SslMode::VerifyCa,
                MySQLSslMode::VerifyIdentity => SslMode::VerifyIdentity,
            },
            ca: connection.ssl_ca.as_ref().map(PathBuf::from),
            ..Default::default()
        };

        let connect_options = ConnectOptions {
            host: connection.host.clone(),
            port: connection.port,
            user: connection.username.clone(),
            password: connection.password.clone(),
            ssl,
            ..Default::default()
        };

        Self {
            connect_options,
            database: connection.database.clone(),
            server_id: config.server_id,
            offset_path: PathBuf::from(&config.offset_path),
        }
    }

    /// Runs `f` on a fresh connection in a blocking thread.
    async fn with_connection<T, F>(&self, f: F) -> errors::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> errors::Result<T> + Send + 'static,
    {
        let connect_options = self.connect_options.clone();

        tokio::task::spawn_blocking(move || {
            let mut connection = Connection::connect(&connect_options).map_err(|e| {
                errors::Errors::DatabaseConnectionError(format!("Failed to connect to MySQL: {e}"))
            })?;

            let result = f(&mut connection);
            connection.close();
            result
        })
        .await
        .map_err(|e| errors::Errors::DatabaseConnectionError(format!("MySQL task failed: {e}")))?
    }

    pub async fn ping(&self) -> errors::Result<()> {
        self.with_connection(|connection| {
            connection.ping().map_err(|e| {
                errors::Errors::DatabasePingError(format!("Failed to ping MySQL database: {e}"))
            })
        })
        .await
    }

    /// Fails unless the server writes full row images to a row based binlog: with a partial
    /// image the missing columns would overwrite ClickHouse rows with defaults.
    pub async fn check_server_settings(&self) -> errors::Result<()> {
        let variables = self
            .with_connection(|connection| {
                let mut read = |name: &str| -> Option<String> {
                    connection
                        .query_first(&format!("SELECT @@global.{name}"))
                        .ok()
                        .flatten()
                };

                Ok([
                    read("log_bin"),
                    read("binlog_format"),
                    read("binlog_row_image"),
                    read("binlog_row_value_options"),
                    read("binlog_row_metadata"),
                ])
            })
            .await?;

        let [
            log_bin,
            binlog_format,
            binlog_row_image,
            binlog_row_value_options,
            binlog_row_metadata,
        ] = variables;

        validate_server_settings(
            log_bin.as_deref(),
            binlog_format.as_deref(),
            binlog_row_image.as_deref(),
            binlog_row_value_options.as_deref(),
        )?;

        if !binlog_row_metadata
            .as_deref()
            .is_some_and(|v| v.eq_ignore_ascii_case("FULL"))
        {
            log::warn!(
                "binlog_row_metadata is not FULL. Column names of binlog rows are filled from the current schema, so replaying binlog written before a DDL can mismatch columns."
            );
        }

        Ok(())
    }

    pub async fn list_columns_by_tablename(
        &self,
        table_name: &str,
    ) -> errors::Result<Vec<MySQLColumn>> {
        let query = format!(
            "SELECT ORDINAL_POSITION, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, COLUMN_COMMENT \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} \
             ORDER BY ORDINAL_POSITION",
            quote_string(&self.database),
            quote_string(table_name)
        );
        let table_name = table_name.to_string();

        self.with_connection(move |connection| {
            let result = connection.query(&query).map_err(|e| {
                errors::Errors::ListTableColumnsFailed(format!(
                    "Failed to list columns for table {table_name}: {e}"
                ))
            })?;

            let columns = (0..result.rows.len())
                .map(|row| {
                    let get = |column: usize| result.get_str(row, column).unwrap_or_default();

                    MySQLColumn {
                        column_index: get(0).parse().unwrap_or_default(),
                        column_name: get(1),
                        data_type: get(2).to_ascii_lowercase(),
                        column_type: get(3).to_ascii_lowercase(),
                        nullable: get(4) == "YES",
                        is_primary_key: get(5) == "PRI",
                        comment: get(6),
                    }
                })
                .collect();

            Ok(columns)
        })
        .await
    }

    pub async fn get_comment_from_table(&self, table_name: &str) -> errors::Result<String> {
        let query = format!(
            "SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
            quote_string(&self.database),
            quote_string(table_name)
        );
        let table_name = table_name.to_string();

        self.with_connection(move |connection| {
            connection
                .query_first(&query)
                .map(Option::unwrap_or_default)
                .map_err(|e| {
                    errors::Errors::GetTableCommentFailed(format!(
                        "Failed to get comment of table {table_name}: {e}"
                    ))
                })
        })
        .await
    }

    /// Current binlog position and executed GTID set of the server.
    pub async fn current_offset(&self) -> errors::Result<BinlogOffset> {
        let connect_options = self.connect_options.clone();

        tokio::task::spawn_blocking(move || mybin::cdc::server_position(&connect_options))
            .await
            .map_err(|e| errors::Errors::DatabaseQueryError(format!("MySQL task failed: {e}")))?
            .map(|(position, gtid_set)| BinlogOffset::new(position, gtid_set))
            .map_err(|e| {
                errors::Errors::DatabaseQueryError(format!("Failed to read binlog position: {e}"))
            })
    }

    fn cdc_config(&self, table_names: &[String]) -> CdcConfig {
        CdcConfig {
            connect: self.connect_options.clone(),
            server_id: self.server_id,
            databases: vec![self.database.clone()],
            tables: Some(table_names.to_vec()),
            ..Default::default()
        }
    }

    /// Reads the tables in one consistent snapshot. Rows arrive on the returned receiver; the
    /// handle resolves to the binlog offset of the snapshot once every row was sent.
    pub fn snapshot_tables(
        &self,
        table_names: &[String],
    ) -> (
        tokio::sync::mpsc::Receiver<MySQLSnapshotRow>,
        tokio::task::JoinHandle<errors::Result<BinlogOffset>>,
    ) {
        let config = CdcConfig {
            snapshot_mode: SnapshotMode::InitialOnly,
            ..self.cdc_config(table_names)
        };

        let (sender, receiver) = tokio::sync::mpsc::channel(CHANNEL_CAPACITY);

        let handle = tokio::task::spawn_blocking(move || {
            let mut engine = CdcEngine::new(config);

            let result = engine.start().and_then(|()| {
                engine.snapshot(|event| {
                    let Some(after) = event.after else {
                        return Ok(());
                    };

                    sender
                        .blocking_send(MySQLSnapshotRow {
                            table_name: event.table,
                            row: MySQLRow { columns: after },
                        })
                        .map_err(|_| CdcError::ChannelClosed)
                })
            });

            for warning in engine.warnings() {
                log::warn!("MySQL snapshot: {warning}");
            }

            engine.stop();

            result.map_err(|e| {
                errors::Errors::CopyTableFailed(format!("Failed to snapshot MySQL tables: {e}"))
            })
        });

        (receiver, handle)
    }

    /// Streams binlog changes of the tables from `start_offset` in a blocking thread.
    /// The thread stops when it fails (reported as `Failed`) or the receiver is dropped and the
    /// next message cannot be delivered.
    pub fn start_stream(
        &self,
        start_offset: BinlogOffset,
        table_names: &[String],
    ) -> tokio::sync::mpsc::Receiver<MySQLStreamItem> {
        let config = CdcConfig {
            snapshot_mode: SnapshotMode::Never,
            include_ddl: true,
            start_offset: Some(start_offset),
            ..self.cdc_config(table_names)
        };

        let (sender, receiver) = tokio::sync::mpsc::channel(CHANNEL_CAPACITY);

        tokio::task::spawn_blocking(move || {
            let mut engine = CdcEngine::new(config);

            let result = engine.run(|message| {
                sender
                    .blocking_send(MySQLStreamItem::Message(message))
                    .map_err(|_| CdcError::ChannelClosed)
            });

            engine.stop();

            let reason = match result {
                Ok(()) => "binlog stream ended".to_string(),
                Err(CdcError::ChannelClosed) => return,
                Err(error) => error.to_string(),
            };

            let _ = sender.blocking_send(MySQLStreamItem::Failed(reason));
        });

        receiver
    }

    pub fn load_offset(&self) -> errors::Result<Option<BinlogOffset>> {
        BinlogOffset::load(&self.offset_path).map_err(|e| {
            errors::Errors::OffsetStoreFailed(format!(
                "Failed to load binlog offset from {}: {e}",
                self.offset_path.display()
            ))
        })
    }

    pub fn store_offset(&self, offset: &BinlogOffset) -> errors::Result<()> {
        offset.save(&self.offset_path).map_err(|e| {
            errors::Errors::OffsetStoreFailed(format!(
                "Failed to store binlog offset to {}: {e}",
                self.offset_path.display()
            ))
        })
    }
}

/// `file:position` and the GTID set, for logs.
pub fn describe_offset(offset: &BinlogOffset) -> String {
    if offset.gtid_set.is_empty() {
        offset.binlog_position.to_string()
    } else {
        format!("{} (gtid {})", offset.binlog_position, offset.gtid_set)
    }
}

fn validate_server_settings(
    log_bin: Option<&str>,
    binlog_format: Option<&str>,
    binlog_row_image: Option<&str>,
    binlog_row_value_options: Option<&str>,
) -> errors::Result<()> {
    let is = |value: Option<&str>, expected: &[&str]| {
        value.is_some_and(|v| expected.iter().any(|e| v.eq_ignore_ascii_case(e)))
    };

    if !is(log_bin, &["1", "ON"]) {
        return Err(errors::Errors::DatabaseQueryError(
            "MySQL binary logging is disabled (log_bin must be ON)".to_string(),
        ));
    }

    if !is(binlog_format, &["ROW"]) {
        return Err(errors::Errors::DatabaseQueryError(format!(
            "binlog_format must be ROW (current: {})",
            binlog_format.unwrap_or("unknown")
        )));
    }

    if !is(binlog_row_image, &["FULL"]) {
        return Err(errors::Errors::DatabaseQueryError(format!(
            "binlog_row_image must be FULL (current: {})",
            binlog_row_image.unwrap_or("unknown")
        )));
    }

    if binlog_row_value_options.is_some_and(|v| v.to_ascii_uppercase().contains("PARTIAL_JSON")) {
        return Err(errors::Errors::DatabaseQueryError(
            "binlog_row_value_options must not contain PARTIAL_JSON: partial JSON updates do not carry the full value".to_string(),
        ));
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub struct MySQLColumn {
    /// 1-based ordinal position
    pub column_index: usize,
    pub column_name: String,
    /// `DATA_TYPE`, e.g. "int", "varchar"
    pub data_type: String,
    /// `COLUMN_TYPE`, e.g. "int unsigned", "decimal(10,2)", "datetime(6)"
    pub column_type: String,
    pub nullable: bool,
    pub is_primary_key: bool,
    pub comment: String,
}

impl MySQLColumn {
    fn is_unsigned(&self) -> bool {
        self.column_type.contains("unsigned")
    }

    /// Numbers inside the parentheses of `COLUMN_TYPE`, e.g. "decimal(10,2)" -> [10, 2].
    fn type_arguments(&self) -> Vec<u8> {
        let (Some(start), Some(end)) = (self.column_type.find('('), self.column_type.find(')'))
        else {
            return vec![];
        };

        if end <= start {
            return vec![];
        }

        self.column_type[start + 1..end]
            .split(',')
            .filter_map(|argument| argument.trim().parse().ok())
            .collect()
    }

    /// Fractional seconds precision of TIME/DATETIME/TIMESTAMP.
    fn fsp(&self) -> u8 {
        self.type_arguments().first().copied().unwrap_or(0).min(6)
    }
}

impl IntoClickhouseColumn for MySQLColumn {
    fn to_clickhouse_type(&self) -> ClickhouseType {
        let unsigned = self.is_unsigned();

        let clickhouse_type = match self.data_type.as_str() {
            "tinyint" if unsigned => ClickhouseType::UInt8,
            "tinyint" => ClickhouseType::Int8,
            "smallint" if unsigned => ClickhouseType::UInt16,
            "smallint" => ClickhouseType::Int16,
            "mediumint" | "int" | "integer" if unsigned => ClickhouseType::UInt32,
            "mediumint" | "int" | "integer" => ClickhouseType::Int32,
            "bigint" if unsigned => ClickhouseType::UInt64,
            "bigint" => ClickhouseType::Int64,
            "float" => ClickhouseType::Float32,
            "double" | "real" => ClickhouseType::Float64,
            "decimal" | "numeric" => match self.type_arguments().as_slice() {
                [precision, scale, ..] => ClickhouseType::DecimalScaled(*precision, *scale),
                [precision] => ClickhouseType::DecimalScaled(*precision, 0),
                [] => ClickhouseType::DecimalScaled(10, 0),
            },
            "year" => ClickhouseType::UInt16,
            "bit" => ClickhouseType::UInt64,
            // MySQL dates reach year 1000; Date32/DateTime64 cover 1900-2299 instead of 1970-2149.
            "date" => ClickhouseType::Date32,
            "datetime" => ClickhouseType::DateTime64(DateTime64 {
                precision: self.fsp(),
                timezone: None,
            }),
            // TIMESTAMP is stored as UTC epoch in MySQL and arrives as UTC.
            "timestamp" => ClickhouseType::DateTime64(DateTime64 {
                precision: self.fsp(),
                timezone: Some("UTC".to_string()),
            }),
            // Arrays cannot be Nullable in ClickHouse.
            "vector" => return ClickhouseType::array(ClickhouseType::Float32),
            // char, varchar, text, enum, set, json, binary, blob, time, geometry, ...
            _ => ClickhouseType::String,
        };

        if self.nullable {
            clickhouse_type.nullable()
        } else {
            clickhouse_type
        }
    }

    fn get_column_name(&self) -> &str {
        &self.column_name
    }

    fn get_column_index(&self) -> usize {
        self.column_index
    }

    fn get_comment(&self) -> &str {
        &self.comment
    }

    fn is_in_primary_key(&self) -> bool {
        self.is_primary_key
    }
}

/// A MySQL column value, rendered as a ClickHouse literal.
#[derive(Debug, Clone, PartialEq)]
pub struct MySQLValue(pub CellValue);

impl Default for MySQLValue {
    fn default() -> Self {
        MySQLValue(CellValue::Null)
    }
}

const EPOCH_DATE: &str = "1970-01-01";
const EPOCH_DATETIME: &str = "1970-01-01 00:00:00";

impl MySQLValue {
    fn integer_literal(&self) -> Option<String> {
        match &self.0 {
            CellValue::Int(v) => Some(v.to_string()),
            CellValue::UInt(v) => Some(v.to_string()),
            CellValue::Year(v) => Some(v.to_string()),
            CellValue::Bit { value, .. } => Some(value.to_string()),
            CellValue::Enum { index, .. } => Some(index.to_string()),
            _ => None,
        }
    }

    fn real_literal(&self) -> Option<String> {
        match &self.0 {
            CellValue::Float(v) if v.is_finite() => Some(v.to_string()),
            CellValue::Double(v) if v.is_finite() => Some(v.to_string()),
            CellValue::Decimal(v) if is_decimal_text(v) => Some(v.clone()),
            _ => self.integer_literal(),
        }
    }

    /// Text or bytes of the value as stored in a String column.
    fn text_bytes(&self) -> Vec<u8> {
        match &self.0 {
            CellValue::Null => vec![],
            CellValue::String(v) | CellValue::Decimal(v) => v.as_bytes().to_vec(),
            CellValue::Bytes(v) | CellValue::Geometry(v) => v.clone(),
            CellValue::Bit { value, .. } => value.to_string().into_bytes(),
            CellValue::Date { .. } | CellValue::DateTime { .. } | CellValue::Timestamp { .. } => {
                self.datetime_text().into_bytes()
            }
            other => other.to_string().into_bytes(),
        }
    }

    /// `YYYY-MM-DD[ hh:mm:ss[.f]]`; MySQL zero dates become the epoch.
    fn datetime_text(&self) -> String {
        match &self.0 {
            CellValue::Date { year: 0, .. } => EPOCH_DATE.to_string(),
            CellValue::DateTime { year: 0, .. } => EPOCH_DATETIME.to_string(),
            CellValue::Timestamp { seconds: 0, .. } => EPOCH_DATETIME.to_string(),
            value @ (CellValue::Date { .. }
            | CellValue::DateTime { .. }
            | CellValue::Timestamp { .. }) => value.to_string(),
            _ => EPOCH_DATETIME.to_string(),
        }
    }
}

fn is_decimal_text(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_digit() || c == '.' || c == '-')
}

/// ClickHouse string literal. Invalid UTF-8 and control bytes are written as `\xHH`, so binary
/// values keep their exact bytes.
pub fn quote_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() + 2);
    out.push('\'');

    let push_char = |out: &mut String, c: char| match c {
        '\'' => out.push_str("''"),
        '\\' => out.push_str("\\\\"),
        c if (c as u32) < 0x20 || c as u32 == 0x7f => {
            out.push_str(&format!("\\x{:02X}", c as u32));
        }
        c => out.push(c),
    };

    match std::str::from_utf8(bytes) {
        Ok(text) => text.chars().for_each(|c| push_char(&mut out, c)),
        Err(_) => {
            for &byte in bytes {
                if byte.is_ascii() {
                    push_char(&mut out, byte as char);
                } else {
                    out.push_str(&format!("\\x{byte:02X}"));
                }
            }
        }
    }

    out.push('\'');
    out
}

impl IntoClickhouseValue for MySQLValue {
    fn to_integer(self) -> String {
        self.integer_literal().unwrap_or_else(|| "0".to_string())
    }

    fn to_real(self) -> String {
        self.real_literal().unwrap_or_else(|| "0".to_string())
    }

    fn to_bool(self) -> String {
        match self.integer_literal().as_deref() {
            None | Some("0") => "FALSE".to_string(),
            Some(_) => "TRUE".to_string(),
        }
    }

    fn to_string(self) -> String {
        quote_bytes(&self.text_bytes())
    }

    fn to_date(self) -> String {
        let text = self.datetime_text();
        let date = text.split(' ').next().unwrap_or(EPOCH_DATE);
        quote_bytes(date.as_bytes())
    }

    fn to_datetime(self) -> String {
        quote_bytes(self.datetime_text().as_bytes())
    }

    fn to_time(self) -> String {
        quote_bytes(&self.text_bytes())
    }

    fn to_array(self) -> String {
        match &self.0 {
            CellValue::Vector(values) => {
                let values = values
                    .iter()
                    .map(|v| {
                        if v.is_finite() {
                            v.to_string()
                        } else {
                            "0".to_string()
                        }
                    })
                    .collect::<Vec<_>>();
                format!("[{}]", values.join(", "))
            }
            _ => "[]".to_string(),
        }
    }

    fn to_string_array(self) -> String {
        match &self.0 {
            CellValue::Set {
                values: Some(values),
                ..
            } => {
                let values = values
                    .iter()
                    .map(|v| quote_bytes(v.as_bytes()))
                    .collect::<Vec<_>>();
                format!("[{}]", values.join(", "))
            }
            _ => "[]".to_string(),
        }
    }

    /// Columns the generic dispatch does not know (UInt*, Decimal(p, s), ...). The value picks
    /// its own literal; NULL becomes the column default in a non-Nullable column.
    fn unknown_value(self) -> String {
        match &self.0 {
            CellValue::Null => "NULL".to_string(),
            CellValue::Int(_)
            | CellValue::UInt(_)
            | CellValue::Year(_)
            | CellValue::Bit { .. }
            | CellValue::Float(_)
            | CellValue::Double(_)
            | CellValue::Decimal(_) => self.real_literal().unwrap_or_else(|| "0".to_string()),
            CellValue::Vector(_) => self.to_array(),
            CellValue::Date { .. } => self.to_date(),
            CellValue::DateTime { .. } | CellValue::Timestamp { .. } => self.to_datetime(),
            _ => self.to_string(),
        }
    }

    fn is_null(&self) -> bool {
        self.0.is_null()
    }

    fn into_null(self) -> Self {
        MySQLValue(CellValue::Null)
    }
}

#[derive(Debug, Clone, Default)]
pub struct MySQLRow {
    pub columns: RowData,
}

impl MySQLRow {
    pub fn get(&self, column_name: &str) -> Option<&CellValue> {
        self.columns
            .iter()
            .find(|(name, _)| name == column_name)
            .map(|(_, value)| value)
    }
}

impl IntoClickhouseRow for MySQLRow {
    fn find_value_by_column_name(
        &self,
        _: &[impl IntoClickhouseColumn],
        column_name: &str,
    ) -> Option<impl IntoClickhouseValue + Default> {
        self.get(column_name).cloned().map(MySQLValue)
    }

    fn debug_all(&self) {
        for (name, value) in &self.columns {
            println!("Column: {name}, Value: {value:?}");
        }
    }
}

/// Row image of a change: `after` for inserts and updates, `before` for deletes.
pub fn row_image(event: &ChangeEvent, use_before: bool) -> Option<MySQLRow> {
    let image = if use_before {
        event.before.as_ref()
    } else {
        event.after.as_ref()
    };

    image.map(|columns| MySQLRow {
        columns: columns.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(data_type: &str, column_type: &str, nullable: bool) -> MySQLColumn {
        MySQLColumn {
            column_index: 1,
            column_name: "c".to_string(),
            data_type: data_type.to_string(),
            column_type: column_type.to_string(),
            nullable,
            is_primary_key: false,
            comment: String::new(),
        }
    }

    fn type_text(data_type: &str, column_type: &str, nullable: bool) -> String {
        column(data_type, column_type, nullable)
            .to_clickhouse_type()
            .to_type_text()
    }

    #[test]
    fn maps_mysql_types_to_clickhouse_types() {
        assert_eq!(type_text("tinyint", "tinyint", false), "Int8");
        assert_eq!(type_text("tinyint", "tinyint unsigned", false), "UInt8");
        assert_eq!(type_text("int", "int unsigned", true), "Nullable(UInt32)");
        assert_eq!(type_text("bigint", "bigint", false), "Int64");
        assert_eq!(type_text("bigint", "bigint unsigned", false), "UInt64");
        assert_eq!(type_text("double", "double", true), "Nullable(Float64)");
        assert_eq!(
            type_text("decimal", "decimal(12,4) unsigned", false),
            "Decimal(12, 4)"
        );
        assert_eq!(type_text("date", "date", false), "Date32");
        assert_eq!(type_text("datetime", "datetime", false), "DateTime64(0)");
        assert_eq!(
            type_text("datetime", "datetime(6)", true),
            "Nullable(DateTime64(6))"
        );
        assert_eq!(
            type_text("timestamp", "timestamp(3)", false),
            "DateTime64(3, 'UTC')"
        );
        assert_eq!(
            type_text("varchar", "varchar(255)", true),
            "Nullable(String)"
        );
        assert_eq!(type_text("enum", "enum('a','b')", false), "String");
        assert_eq!(type_text("json", "json", true), "Nullable(String)");
        assert_eq!(type_text("vector", "vector(3)", true), "Array(Float32)");
    }

    #[test]
    fn renders_values_as_clickhouse_literals() {
        let value = |cell: CellValue| MySQLValue(cell);

        assert_eq!(value(CellValue::Int(-3)).to_integer(), "-3");
        assert_eq!(
            value(CellValue::UInt(u64::MAX)).unknown_value(),
            u64::MAX.to_string()
        );
        assert_eq!(
            value(CellValue::Decimal("-12.3400".to_string())).unknown_value(),
            "-12.3400"
        );
        assert_eq!(value(CellValue::Null).unknown_value(), "NULL");
        assert_eq!(
            value(CellValue::String("it's a \\ test".to_string())).to_string(),
            r"'it''s a \\ test'"
        );
        assert_eq!(
            value(CellValue::Bytes(vec![0x00, b'a', 0xff])).to_string(),
            r"'\x00a\xFF'"
        );
        assert_eq!(
            value(CellValue::Enum {
                index: 2,
                value: Some("b".to_string())
            })
            .to_string(),
            "'b'"
        );
        assert_eq!(
            value(CellValue::DateTime {
                year: 2024,
                month: 2,
                day: 29,
                hour: 13,
                minute: 4,
                second: 5,
                micros: 120_000,
                fsp: 3,
            })
            .to_datetime(),
            "'2024-02-29 13:04:05.120'"
        );
        assert_eq!(
            value(CellValue::Timestamp {
                seconds: 1_700_000_000,
                micros: 0,
                fsp: 0
            })
            .to_datetime(),
            "'2023-11-14 22:13:20'"
        );
        assert_eq!(
            value(CellValue::Date {
                year: 0,
                month: 0,
                day: 0
            })
            .to_date(),
            "'1970-01-01'"
        );
        assert_eq!(
            value(CellValue::Vector(vec![1.5, -2.0])).to_array(),
            "[1.5, -2]"
        );
        assert_eq!(value(CellValue::Null).to_string(), "''");
        assert_eq!(value(CellValue::Null).to_integer(), "0");
    }

    #[test]
    fn server_settings_require_full_row_based_binlog() {
        assert!(validate_server_settings(Some("1"), Some("ROW"), Some("FULL"), Some("")).is_ok());
        assert!(validate_server_settings(Some("ON"), Some("row"), Some("full"), None).is_ok());
        assert!(validate_server_settings(Some("0"), Some("ROW"), Some("FULL"), None).is_err());
        assert!(validate_server_settings(Some("1"), Some("MIXED"), Some("FULL"), None).is_err());
        assert!(validate_server_settings(Some("1"), Some("ROW"), Some("MINIMAL"), None).is_err());
        assert!(
            validate_server_settings(Some("1"), Some("ROW"), Some("FULL"), Some("PARTIAL_JSON"))
                .is_err()
        );
    }
}
