//! A one-shot provider check for the Setup page: connect to one NNTP server
//! and authenticate, then hang up. Blocking; callers run it off the async
//! runtime under their own deadline.

use std::io::ErrorKind;

use atlas::config::UsenetServer;
use atlas::nntp::{BlockingPool, NntpError};

/// Why a check failed. The text is fixed wording: it never carries the
/// server's reply text, the user name or the password.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderCheckError {
    /// The server refused the user name or password.
    Auth,
    /// The host did not resolve or the connection was refused or reset.
    Connect,
    /// The server answered something that is not NNTP, or the TLS handshake failed.
    Protocol,
    /// The server was too slow.
    Timeout,
}

impl ProviderCheckError {
    pub fn message(self) -> &'static str {
        match self {
            ProviderCheckError::Auth => "the server refused the user name or password",
            ProviderCheckError::Connect => "could not connect to the server",
            ProviderCheckError::Protocol => "the server did not answer as an NNTP server",
            ProviderCheckError::Timeout => "the server did not answer in time",
        }
    }
}

fn classify(error: &NntpError) -> ProviderCheckError {
    match error {
        NntpError::Reply {
            code: 481 | 482 | 502,
            ..
        } => ProviderCheckError::Auth,
        NntpError::Io(io) if matches!(io.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {
            ProviderCheckError::Timeout
        }
        NntpError::Io(io) if io.kind() == ErrorKind::InvalidData => ProviderCheckError::Protocol,
        NntpError::Io(_) => ProviderCheckError::Connect,
        _ => ProviderCheckError::Protocol,
    }
}

/// Connect and log in. `ssl` of `None` guesses from the port.
pub fn check_provider(
    host: &str,
    port: u16,
    username: &str,
    password: &str,
    ssl: Option<bool>,
) -> Result<(), ProviderCheckError> {
    let mut server = UsenetServer::new(host, username, password, port);
    server.ssl = ssl;
    BlockingPool::check_server(&server).map_err(|error| classify(&error))
}
