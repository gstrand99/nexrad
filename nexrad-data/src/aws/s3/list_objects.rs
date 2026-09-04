use crate::aws::client::client;
use crate::aws::s3::bucket_list_result::BucketListResult;
use crate::aws::s3::bucket_object::BucketObject;
use crate::aws::s3::bucket_object_field::BucketObjectField;
use crate::result::aws::AWSError;
use crate::result::aws::AWSError::S3ListObjects;
use chrono::{DateTime, Utc};
use log::{debug, trace, warn};
use xml::reader::XmlEvent;
use xml::EventReader;

/// Lists objects from a S3 bucket with the specified prefix. A maximum number of keys can be
/// specified to limit the number of objects returned, otherwise it will use AWS's default (1000).
pub async fn list_objects(
    bucket: &str,
    prefix: &str,
    max_keys: Option<usize>,
) -> crate::result::Result<BucketListResult> {
    let mut path = format!("https://{bucket}.s3.amazonaws.com?list-type=2&prefix={prefix}");
    if let Some(max_keys) = max_keys {
        path.push_str(&format!("&max-keys={max_keys}"));
    }
    debug!("Listing objects in bucket \"{bucket}\" with prefix \"{prefix}\"");

    let response = client().get(&path).send().await.map_err(S3ListObjects)?;
    trace!("  List objects response status: {}", response.status());

    parse_response(response).await
}

async fn parse_response(response: reqwest::Response) -> crate::result::Result<BucketListResult> {
    let response = response.error_for_status().map_err(S3ListObjects)?;

    let body = response.text().await.map_err(S3ListObjects)?;
    trace!("  List objects response body length: {}", body.len());

    parse_list_xml(&body)
}

fn parse_list_xml(body: &str) -> crate::result::Result<BucketListResult> {
    let parser = EventReader::new(body.as_bytes());

    let mut objects = Vec::new();
    let mut truncated = false;
    let mut object: Option<BucketObject> = None;

    let mut field: Option<BucketObjectField> = None;
    let mut root_seen = false;
    for event in parser {
        if let Ok(XmlEvent::StartElement { name, .. }) = &event {
            if !root_seen {
                if name.local_name != "ListBucketResult" {
                    return Err(AWSError::S3ListObjectsDecoding.into());
                }
                root_seen = true;
            }
        }
        match event {
            Err(err) => {
                warn!("Error parsing S3 list objects XML: {err}");
                return Err(AWSError::S3ListObjectsDecoding.into());
            }
            Ok(XmlEvent::StartElement { name, .. }) => match name.local_name.as_ref() {
                "IsTruncated" => field = Some(BucketObjectField::IsTruncated),
                "Contents" => {
                    object = Some(BucketObject {
                        key: String::new(),
                        last_modified: None,
                        size: 0,
                    });
                }
                "Key" => field = Some(BucketObjectField::Key),
                "LastModified" => field = Some(BucketObjectField::LastModified),
                "Size" => field = Some(BucketObjectField::Size),
                _ => field = None,
            },
            Ok(XmlEvent::Characters(chars)) => {
                if let Some(field) = field.as_ref() {
                    if field == &BucketObjectField::IsTruncated {
                        truncated = chars == "true";
                        if truncated {
                            trace!("  List objects truncated: {truncated}");
                        }
                        continue;
                    }

                    let item = object.as_mut().ok_or_else(|| {
                        warn!("Expected item for object field: {field:?}");
                        AWSError::S3ListObjectsDecoding
                    })?;
                    match field {
                        BucketObjectField::Key => item.key.push_str(&chars),
                        BucketObjectField::LastModified => {
                            item.last_modified = DateTime::parse_from_rfc3339(&chars)
                                .ok()
                                .map(|date_time| date_time.with_timezone(&Utc));
                        }
                        BucketObjectField::Size => {
                            item.size = chars.parse().map_err(|_| {
                                warn!("Error parsing object size: {chars}");
                                AWSError::S3ListObjectsDecoding
                            })?;
                        }
                        _ => {}
                    }
                }
            }
            Ok(XmlEvent::EndElement { name }) if name.local_name.as_str() == "Contents" => {
                if let Some(item) = object.take() {
                    objects.push(item);
                }
            }
            _ => {}
        }
    }

    trace!("  List objects found: {}", objects.len());

    Ok(BucketListResult { truncated, objects })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_xml_never_returns_a_partial_listing() {
        for body in [
            "",
            "<ListBucketResult>",
            "<ListBucketResult><Contents><Key>scan</Key><Size>1</Size></Contents>",
            "<ListBucketResult></WrongRoot>",
            "<Error><Code>AccessDenied</Code></Error>",
        ] {
            assert!(
                matches!(
                    parse_list_xml(body),
                    Err(crate::result::Error::AWS(AWSError::S3ListObjectsDecoding))
                ),
                "accepted malformed listing: {body}"
            );
        }
    }

    #[test]
    fn valid_empty_and_populated_listings_are_preserved() {
        let empty = parse_list_xml(
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>false</IsTruncated></ListBucketResult>",
        ).unwrap();
        assert!(!empty.truncated);
        assert!(empty.objects.is_empty());

        let result = parse_list_xml(
            "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>scan&amp;one</Key><LastModified>2026-09-04T00:00:00Z</LastModified><Size>123</Size></Contents></ListBucketResult>",
        ).unwrap();
        assert!(result.truncated);
        assert_eq!(result.objects.len(), 1);
        assert_eq!(result.objects[0].key, "scan&one");
        assert_eq!(result.objects[0].size, 123);
        assert!(result.objects[0].last_modified.is_some());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn http_errors_are_not_successful_empty_listings() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for status in [403, 500, 503] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = [0; 4096];
                stream.read(&mut buffer).await.unwrap();
                // Even a syntactically valid listing must not hide an HTTP failure.
                let body = "<ListBucketResult/>";
                let response = format!(
                    "HTTP/1.1 {status} Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            });
            let response = reqwest::Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_secs(5))
                .build()
                .unwrap()
                .get(format!("http://{address}"))
                .send()
                .await
                .unwrap();
            match parse_response(response).await {
                Err(crate::result::Error::AWS(AWSError::S3ListObjects(error))) => {
                    assert_eq!(error.status().unwrap().as_u16(), status);
                }
                other => panic!("expected HTTP {status} error, got {other:?}"),
            }
            server.await.unwrap();
        }
    }
}
