use anyhow::Error;
use aws_sdk_s3::error::SdkError;
use std::{fmt, io};

#[derive(Debug)]
pub struct HttpFailure {
    pub status: u16,
    pub message: String,
}

impl fmt::Display for HttpFailure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.message)
    }
}

impl std::error::Error for HttpFailure {}

#[derive(Debug)]
struct Transient;

impl fmt::Display for Transient {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("transient S3 error")
    }
}

fn retry_status(status: u16) -> bool {
    matches!(status, 408 | 429 | 500 | 502 | 503 | 504)
}

pub fn sdk<E: std::error::Error + Send + Sync + 'static>(error: SdkError<E>) -> Error {
    let retryable = error
        .raw_response()
        .is_some_and(|r| retry_status(r.status().as_u16()))
        || matches!(&error, SdkError::TimeoutError(_))
        || matches!(&error, SdkError::DispatchFailure(failure) if failure.is_timeout());
    let error = Error::new(error);
    if retryable {
        error.context(Transient)
    } else {
        error
    }
}

pub fn eligible(error: &Error) -> bool {
    error.is::<Transient>()
        || error.chain().any(|cause| {
            cause
                .downcast_ref::<HttpFailure>()
                .is_some_and(|failure| retry_status(failure.status))
                || cause.downcast_ref::<hyper::Error>().is_some_and(|error| {
                    error.is_incomplete_message()
                        || error.is_closed()
                        || error.is_timeout()
                        || error.is_canceled()
                })
                || cause.downcast_ref::<io::Error>().is_some_and(|error| {
                    matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::BrokenPipe
                            | io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::TimedOut
                    )
                })
        })
}
