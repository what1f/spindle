use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "spindle", about = "Bridge coding agents to IM threads")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the resident Spindle gateway daemon (IM WebSocket + MCP + HTTP/SSE API).
    Daemon {
        #[arg(long, default_value = "127.0.0.1:7841")]
        listen: String,
    },
    /// Show daemon status.
    Status {
        #[arg(long, default_value = "http://127.0.0.1:7841")]
        endpoint: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "spindle=info".into()),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Daemon { listen } => {
            tracing::info!(%listen, "spindle daemon skeleton initialized");
        }
        Commands::Status { endpoint } => {
            println!("status endpoint: {endpoint}");
        }
    }
    Ok(())
}
