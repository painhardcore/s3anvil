use serde::{Deserialize, Deserializer};

const REDACTED: &str = "[sensitive diagnostic redacted]";

pub fn sensitive(message: &str) -> bool {
    if message.is_empty() {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    let sensitive = [
        "authorization:",
        "authorization =",
        "authorization :",
        "authorization%3a",
        "aws4-hmac-sha256 ",
        "secret-key=",
        "secretkey=",
        "access-key=",
        "accesskey=",
        "session-token=",
        "x-amz-server-side-encryption-customer-key",
        "authorization=",
        "authorization\"",
        "bearer ",
        "credential=",
        "x-amz-signature",
        "x-amz-credential",
        "x-amz-security-token",
        "awsaccesskeyid=",
        "aws_secret_access_key",
        "secretaccesskey",
        "sessiontoken",
        "session_token",
        "access_token",
        "client_secret",
        "password=",
        "signature=",
        "security-token=",
    ]
    .iter()
    .any(|key| lower.contains(key));
    let credentials = lower.split("://").skip(1).any(|url| {
        url.split(['/', '?', '#', ' ', '\n'])
            .next()
            .is_some_and(|host| host.contains('@'))
    });
    let configured = [
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_SECURITY_TOKEN",
        "S3ANVIL_SSE_CUSTOMER_KEY",
        "ICEBERG_TOKEN",
        "ICEBERG_CLIENT_SECRET",
        "INFLUX_TOKEN",
    ]
    .iter()
    .any(|key| std::env::var(key).is_ok_and(|value| !value.is_empty() && message.contains(&value)));
    sensitive || credentials || configured || crate::wire::options::contains_value(message)
}

pub fn clean(message: String) -> String {
    if sensitive(&message) {
        REDACTED.into()
    } else {
        message
    }
}

pub fn read<'de, D: Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(input).map(|value| value.map(clean))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_preserve_diagnostics_without_credentials() {
        for message in [
            "GET https://example/key?X-Amz-Signature=private",
            "https://user:private@example/bucket",
            "Authorization: AWS4-HMAC-SHA256 Credential=private",
            "auth failed Bearer private",
            "Authorization = private",
            "cli --secret-key=private",
            "x-amz-security-token: private",
            "X-Amz-Server-Side-Encryption-Customer-Key: private",
            "https://example/key?AWSAccessKeyId=private&Signature=private",
        ] {
            assert_eq!(clean(message.into()), REDACTED);
        }
        let safe = "object at https://localhost:9000: AccessDenied request id 3";
        assert_eq!(clean(safe.into()), safe);
    }
}
