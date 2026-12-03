use std::net::SocketAddr;
use std::num::NonZeroUsize;

use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "KV-cache aware simulated LLM server")]
pub struct Config {
    #[arg(
        long,
        default_value = "127.0.0.1:3000",
        help = "Address and port to listen on"
    )]
    pub bind: SocketAddr,

    #[arg(long, default_value = "2", help = "Maximum number of active requests")]
    pub max_active: NonZeroUsize,

    #[arg(
        long,
        default_value = "100",
        help = "Total KV-cache budget in token slots"
    )]
    pub cache_capacity: NonZeroUsize,
}

#[cfg(test)]
mod tests {
    use super::Config;
    use clap::Parser;

    #[test]
    fn custom_limits_override_defaults() {
        let config = Config::try_parse_from([
            "rust-kv-serve",
            "--bind",
            "127.0.0.1:4000",
            "--max-active",
            "4",
            "--cache-capacity",
            "200",
        ])
        .unwrap();

        assert_eq!(config.bind.port(), 4000);
        assert_eq!(config.max_active.get(), 4);
        assert_eq!(config.cache_capacity.get(), 200);
    }

    #[test]
    fn zero_limits_are_rejected() {
        for flag in ["--max-active", "--cache-capacity"] {
            assert!(Config::try_parse_from(["rust-kv-serve", flag, "0"]).is_err());
        }
    }
}
