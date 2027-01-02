use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Configuraion {
    pub source: Source,
    pub target: Target,

    #[serde(default = "default::sleep_millis_when_peek_failed")]
    pub sleep_millis_when_peek_failed: u64,
    #[serde(default = "default::sleep_millis_when_peek_is_empty")]
    pub sleep_millis_when_peek_is_empty: u64,
    #[serde(default = "default::sleep_millis_when_write_failed")]
    pub sleep_millis_when_write_failed: u64,
    #[serde(default = "default::sleep_millis_after_sync_iteration")]
    pub sleep_millis_after_sync_iteration: u64,
    #[serde(default = "default::sleep_millis_after_sync_write")]
    pub sleep_millis_after_sync_write: u64,
    #[serde(default = "default::peek_changes_limit")]
    pub peek_changes_limit: u64,
    #[serde(default = "default::peek_changes_timeout_millis")]
    pub peek_changes_timeout_millis: u64,
    #[serde(default = "default::copy_batch_size")]
    pub copy_batch_size: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Source {
    pub source_type: SourceType,
    pub postgres: Option<PostgresConfig>,
    pub mongodb: Option<MongoDBConfig>,
    pub mysql: Option<MySQLConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Target {
    pub target_type: TargetType,
    pub clickhouse: Option<ClickHouseConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum SourceType {
    #[serde(rename = "postgres")]
    Postgres,
    #[serde(rename = "mongodb")]
    MongoDB,
    #[serde(rename = "mysql")]
    MySQL,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresConfig {
    pub connection: PostgresConnectionConfig,
    pub tables: Vec<PostgresSource>,
    #[serde(default = "default::postgres::publication_name")]
    pub publication_name: String,
    #[serde(default = "default::postgres::replication_slot_name")]
    pub replication_slot_name: String,
    #[serde(default)]
    pub toast_fallback: Option<ToastFallback>,
    /// If true, tables that do not exist in Postgres are skipped with a warning
    /// instead of aborting the pipe. Tables are checked only at startup, so a skipped
    /// table created later is not synced until the pipe is restarted.
    #[serde(default)]
    pub skip_missing_tables: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub enum ToastFallback {
    #[serde(rename = "lookup")]
    Lookup,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MongoDBConfig {
    pub connection: MongoDBConnectionConfig,
    pub collections: Vec<MongoDBSource>,
    #[serde(default = "default::mongodb::resume_token_file_path")]
    pub resume_token_path: String,
    #[serde(default = "ResumeTokenStorageType::default")]
    pub resume_token_storage: ResumeTokenStorageType,
    #[serde(default = "default::mongodb::copy_batch_size")]
    pub copy_batch_size: u32,
    #[serde(default = "default::mongodb::peek_timeout_millis")]
    pub peek_timeout_millis: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub enum ResumeTokenStorageType {
    #[serde(rename = "file")]
    #[default]
    File,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MongoDBConnectionConfig {
    pub host: String,
    pub username: String,
    pub password: String,
    pub database: String,
    #[serde(default = "default::mongodb::app_name")]
    pub app_name: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MongoDBSource {
    pub collection_name: String,
    #[serde(default)]
    pub skip_copy: bool,
    #[serde(default)]
    pub mask_columns: Vec<String>,
    #[serde(default)]
    pub table_options: ClickHouseTableOptions,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MySQLConfig {
    pub connection: MySQLConnectionConfig,
    pub tables: Vec<MySQLSource>,
    /// Replica server_id used for the binlog connection. Must differ from every other replica
    /// of the source server.
    #[serde(default = "default::mysql::server_id")]
    pub server_id: u32,
    /// File that stores the binlog offset (file/position and GTID set) of the last applied
    /// transaction.
    #[serde(default = "default::mysql::offset_path")]
    pub offset_path: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MySQLConnectionConfig {
    pub host: String,
    #[serde(default = "default::mysql::port")]
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
    #[serde(default)]
    pub ssl_mode: MySQLSslMode,
    #[serde(default)]
    pub ssl_ca: Option<String>,
}

/// Same meaning as MySQL `--ssl-mode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MySQLSslMode {
    Disabled,
    #[default]
    Preferred,
    Required,
    VerifyCa,
    VerifyIdentity,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MySQLSource {
    pub table_name: String,
    #[serde(default)]
    pub skip_copy: bool,
    #[serde(default)]
    pub mask_columns: Vec<String>,
    #[serde(default)]
    pub table_options: ClickHouseTableOptions,
}

pub mod default {
    pub mod postgres {
        pub const PUBLICATION_NAME: &str = "clockpipe_publication";
        pub fn publication_name() -> String {
            PUBLICATION_NAME.to_string()
        }

        pub const REPLICATION_SLOT_NAME: &str = "clockpipe_replication_slot";
        pub fn replication_slot_name() -> String {
            REPLICATION_SLOT_NAME.to_string()
        }
    }

    pub mod mysql {
        pub const PORT: u16 = 3306;
        pub fn port() -> u16 {
            PORT
        }

        pub const SERVER_ID: u32 = 65535;
        pub fn server_id() -> u32 {
            SERVER_ID
        }

        pub const OFFSET_PATH: &str = "mysql_offset.txt";
        pub fn offset_path() -> String {
            OFFSET_PATH.to_string()
        }
    }

    pub mod clickhouse {
        pub const MIN_AGE_TO_FORCE_MERGE_SECONDS: u64 = 60;
        pub fn min_age_to_force_merge_seconds() -> u64 {
            MIN_AGE_TO_FORCE_MERGE_SECONDS
        }

        pub const INDEX_GRANULARITY: u64 = 8192;
        pub fn index_granularity() -> u64 {
            INDEX_GRANULARITY
        }

        /// Maximum number of rows deleted by a single delete query.
        pub const DELETE_BATCH_SIZE: usize = 10_000;

        pub const AUTO_ENABLE_LIGHTWEIGHT_UPDATE_SETTINGS: bool = true;
        pub fn auto_enable_lightweight_update_settings() -> bool {
            AUTO_ENABLE_LIGHTWEIGHT_UPDATE_SETTINGS
        }
    }

    pub mod mongodb {
        pub const RESUME_TOKEN_FILE_PATH: &str = "resume_token.json";
        pub fn resume_token_file_path() -> String {
            RESUME_TOKEN_FILE_PATH.to_string()
        }

        pub const COPY_BATCH_SIZE: u32 = 1000;
        pub fn copy_batch_size() -> u32 {
            COPY_BATCH_SIZE
        }

        pub const PEEK_TIMEOUT_MILLIS: u64 = 5000;
        pub fn peek_timeout_millis() -> u64 {
            PEEK_TIMEOUT_MILLIS
        }

        pub const APP_NAME: &str = "clockpipe";
        pub fn app_name() -> String {
            APP_NAME.to_string()
        }
    }

    pub const PEEK_CHANGES_LIMIT: u64 = 65536;
    pub fn peek_changes_limit() -> u64 {
        PEEK_CHANGES_LIMIT
    }

    pub const PEEK_CHANGES_TIMEOUT_MILLIS: u64 = 5000;
    pub fn peek_changes_timeout_millis() -> u64 {
        PEEK_CHANGES_TIMEOUT_MILLIS
    }

    pub const SLEEP_MILLIS_WHEN_PEEK_FAILED: u64 = 5000;
    pub fn sleep_millis_when_peek_failed() -> u64 {
        SLEEP_MILLIS_WHEN_PEEK_FAILED
    }

    pub const SLEEP_MILLIS_WHEN_PEEK_IS_EMPTY: u64 = 5000;
    pub fn sleep_millis_when_peek_is_empty() -> u64 {
        SLEEP_MILLIS_WHEN_PEEK_IS_EMPTY
    }

    pub const SLEEP_MILLIS_WHEN_WRITE_FAILED: u64 = 5000;
    pub fn sleep_millis_when_write_failed() -> u64 {
        SLEEP_MILLIS_WHEN_WRITE_FAILED
    }

    pub const SLEEP_MILLIS_AFTER_SYNC_ITERATION: u64 = 100;
    pub fn sleep_millis_after_sync_iteration() -> u64 {
        SLEEP_MILLIS_AFTER_SYNC_ITERATION
    }

    pub const SLEEP_MILLIS_AFTER_SYNC_WRITE: u64 = 100;
    pub fn sleep_millis_after_sync_write() -> u64 {
        SLEEP_MILLIS_AFTER_SYNC_WRITE
    }

    pub const COPY_BATCH_SIZE: usize = 100000;
    pub fn copy_batch_size() -> usize {
        COPY_BATCH_SIZE
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresConnectionConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
    #[serde(default)]
    pub ssl_mode: PostgresSslMode,
    #[serde(default)]
    pub ssl_root_cert: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub enum PostgresSslMode {
    #[serde(rename = "disable")]
    #[default]
    Disable,
    #[serde(rename = "prefer")]
    Prefer,
    #[serde(rename = "require")]
    Require,
    #[serde(rename = "verify-ca")]
    VerifyCa,
    #[serde(rename = "verify-full")]
    VerifyFull,
}

impl PostgresConnectionConfig {
    pub fn connection_string(&self) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}",
            self.username, self.password, self.host, self.port, self.database
        )
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresSource {
    pub schema_name: String,
    pub table_name: String,
    #[serde(default)]
    pub skip_copy: bool,
    #[serde(default)]
    pub mask_columns: Vec<String>,
    #[serde(default)]
    pub table_options: ClickHouseTableOptions,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub enum TargetType {
    #[serde(rename = "clickhouse")]
    ClickHouse,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClickHouseTableOptions {
    pub storage_policy: Option<String>,
    pub granularity: Option<u64>,
    pub min_age_to_force_merge_seconds: Option<u64>,
}

impl Default for ClickHouseTableOptions {
    fn default() -> Self {
        ClickHouseTableOptions {
            storage_policy: None,
            granularity: None,
            min_age_to_force_merge_seconds: None,
        }
    }
}

impl ClickHouseTableOptions {
    pub fn inherit_from(&mut self, parent: &ClickHouseTableOptions) {
        if self.storage_policy.is_none() {
            self.storage_policy = parent.storage_policy.clone();
        }

        if self.granularity.is_none() {
            self.granularity = parent.granularity;
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClickHouseConfig {
    pub connection: ClickHouseConnectionConfig,
    #[serde(default)]
    pub disable_sync_loop: bool,
    #[serde(default)]
    pub table_options: ClickHouseTableOptions,
    /// How deleted source rows are removed from ClickHouse.
    #[serde(default)]
    pub delete_mode: ClickHouseDeleteMode,
    /// With `delete_mode = lightweight_update`, enable the block number/offset columns on
    /// existing tables that lack them at startup. Without them ClickHouse silently runs the
    /// delete as a lightweight mutation.
    #[serde(default = "default::clickhouse::auto_enable_lightweight_update_settings")]
    pub auto_enable_lightweight_update_settings: bool,
    /// Tables that keep using `ALTER TABLE ... DELETE` even when `delete_mode` is lightweight.
    /// Filled at startup with tables that have projections: ClickHouse rejects lightweight
    /// deletes on them (`lightweight_mutation_projection_mode = throw`).
    #[serde(skip)]
    pub mutation_fallback_tables: std::collections::HashSet<String>,
}

/// How deletes are applied to ClickHouse tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseDeleteMode {
    /// `ALTER TABLE ... DELETE` mutation that rewrites the affected parts.
    #[default]
    Mutation,
    /// `DELETE FROM` that masks rows through the `_row_exists` column (ClickHouse 24.4+).
    LightweightDelete,
    /// `DELETE FROM` written as a patch part instead of a mutation (ClickHouse 25.8+).
    LightweightUpdate,
}

impl ClickHouseConfig {
    pub fn enable_sync_loop(&self) -> bool {
        !self.disable_sync_loop
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClickHouseConnectionConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub database: String,
    #[serde(default)]
    pub secure: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clickhouse_config_defaults_to_mutation_and_auto_enable() {
        let config: ClickHouseConfig = serde_json::from_str(
            r#"{"connection":{"host":"h","port":8123,"username":"u","password":"p","database":"d"}}"#,
        )
        .unwrap();
        assert_eq!(config.delete_mode, ClickHouseDeleteMode::Mutation);
        assert!(config.auto_enable_lightweight_update_settings);
    }

    #[test]
    fn clickhouse_config_parses_delete_mode_and_flag() {
        let config: ClickHouseConfig = serde_json::from_str(
            r#"{"connection":{"host":"h","port":8123,"username":"u","password":"p","database":"d"},
                "delete_mode":"lightweight_update","auto_enable_lightweight_update_settings":false}"#,
        )
        .unwrap();
        assert_eq!(config.delete_mode, ClickHouseDeleteMode::LightweightUpdate);
        assert!(!config.auto_enable_lightweight_update_settings);

        let lightweight_delete: ClickHouseDeleteMode =
            serde_json::from_str(r#""lightweight_delete""#).unwrap();
        assert_eq!(lightweight_delete, ClickHouseDeleteMode::LightweightDelete);
    }

    #[test]
    fn mysql_config_defaults() {
        let config: MySQLConfig = serde_json::from_str(
            r#"{"connection":{"host":"h","username":"u","password":"p","database":"d"},
                "tables":[{"table_name":"users"}]}"#,
        )
        .unwrap();
        assert_eq!(config.connection.port, 3306);
        assert_eq!(config.connection.ssl_mode, MySQLSslMode::Preferred);
        assert_eq!(config.server_id, 65535);
        assert_eq!(config.offset_path, "mysql_offset.txt");
        assert!(!config.tables[0].skip_copy);

        let mode: MySQLSslMode = serde_json::from_str(r#""verify_identity""#).unwrap();
        assert_eq!(mode, MySQLSslMode::VerifyIdentity);
    }
}
