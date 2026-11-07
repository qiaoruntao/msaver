use msaver::mongodb_saver::MongodbSaver;
use otel_log_wrapper::LoggerConfig;
use shadow_rs::shadow;
use std::env;
use tracing::info;

shadow!(build);

#[tokio::main]
async fn main() {
    LoggerConfig::builder("msaver")
        .commit_short(build::SHORT_COMMIT)
        .build_time(build::BUILD_TIME)
        .log_directives("off,msaver=info")
        .init()
        .expect("failed to initialize OpenTelemetry logger");
    let db_str = env::var("MongoDbSaverStr").expect("need task db str");
    let saver = MongodbSaver::init(&db_str).await;
    let handler = saver.clean_local().unwrap();
    let result = handler.await;
    info!("{:?}", result);
}
