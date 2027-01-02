pub mod runtime {
    #[allow(clippy::all, missing_docs)]
    pub mod v1 {
        tonic::include_proto!("runtime.v1");
    }
}

pub mod ownership {
    #[allow(clippy::all, missing_docs)]
    pub mod v1 {
        tonic::include_proto!("vessi.ownership.v1");
    }
}

use chrono::{DateTime, SecondsFormat, Utc};

/// Log stream name in CRI log format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CriLogStream {
    Stdout,
    Stderr,
}

impl CriLogStream {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

/// Formats a single line in the Kubernetes CRI log format:
/// `<RFC3339Nano> <stdout|stderr> <F|P> <line>\n`
pub fn format_cri_log_line(
    timestamp: DateTime<Utc>,
    stream: CriLogStream,
    is_full: bool,
    line: &str,
) -> String {
    let ts = timestamp.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let tag = if is_full { 'F' } else { 'P' };
    format!("{ts} {} {tag} {line}\n", stream.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn formats_full_stdout_line() {
        let ts = Utc
            .with_ymd_and_hms(2026, 12, 27, 12, 34, 56)
            .single()
            .expect("valid timestamp");
        let got = format_cri_log_line(ts, CriLogStream::Stdout, true, "hello world");
        assert_eq!(got, "2026-12-27T12:34:56.000000000Z stdout F hello world\n");
    }

    #[test]
    fn formats_partial_stderr_line() {
        let ts = Utc
            .with_ymd_and_hms(2026, 12, 27, 0, 0, 1)
            .single()
            .expect("valid timestamp");
        let got = format_cri_log_line(ts, CriLogStream::Stderr, false, "chunk");
        assert_eq!(got, "2026-12-27T00:00:01.000000000Z stderr P chunk\n");
    }
}
