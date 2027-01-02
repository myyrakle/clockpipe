use std::env;

use clap::Parser;

pub mod adapter;
mod command;
pub mod config;
pub mod errors;
pub mod logger;
pub mod pipes;

fn setup_logging() {
    unsafe {
        if env::var("RUST_LOG").is_err() {
            env::set_var("RUST_LOG", "info");
        }
    }
    env_logger::init();
}

#[tokio::main]
async fn main() {
    setup_logging();

    let args = command::Command::parse();

    match args.action {
        command::SubCommand::Run(command) => {
            log::info!("config-file: {}", command.value.config_file);

            let config = command
                .value
                .read_config_from_file()
                .expect("Failed to read configuration");

            log::debug!("Configuration: {:#?}", config);

            match config.source.source_type {
                config::SourceType::Postgres => {
                    log::info!("Start Postgres pipe");

                    pipes::postgres::run_postgres_pipe(config).await;
                }
                config::SourceType::MongoDB => {
                    log::info!("Start MongoDB pipe");

                    pipes::mongodb::run_mongodb_pipe(config).await;
                }
                config::SourceType::MySQL => {
                    log::info!("Start MySQL pipe");

                    pipes::mysql::run_mysql_pipe(config).await;
                }
            }
        }
    }
}
