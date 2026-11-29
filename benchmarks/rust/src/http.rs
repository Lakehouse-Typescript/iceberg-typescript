use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile,
    OutputFile, Storage, StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use reqwest::{Client, Method, Response};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
struct HttpStorage {
    origin: String,
    delay: u64,
    #[serde(skip)]
    client: Client,
}

#[derive(Debug, Deserialize, Serialize)]
struct HttpStorageFactory {
    origin: String,
    delay: u64,
}

#[typetag::serde]
impl StorageFactory for HttpStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(HttpStorage {
            origin: self.origin.clone(),
            delay: self.delay,
            client: Client::builder()
                .no_proxy()
                .build()
                .map_err(request_error)?,
        }))
    }
}

pub fn file_io(origin: String, delay: u64) -> FileIO {
    FileIOBuilder::new(Arc::new(HttpStorageFactory { origin, delay })).build()
}

fn request_error(source: reqwest::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "HTTP fixture request failed")
        .with_source(source)
}

fn unsupported() -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        "Fixture storage is read-only",
    )
}

#[async_trait]
#[typetag::serde]
impl Storage for HttpStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let response = self
            .request(Method::HEAD, path)
            .send()
            .await
            .map_err(request_error)?;
        Ok(response.status().is_success())
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let response = self.fetch(Method::HEAD, path).await?;
        let size = response
            .headers()
            .get("content-length")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "Missing fixture size")
            })?;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.fetch(Method::GET, path)
            .await?
            .bytes()
            .await
            .map_err(request_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(HttpReader {
            storage: self.clone(),
            path: path.to_owned(),
        }))
    }

    async fn write(&self, _path: &str, _bytes: Bytes) -> Result<()> {
        Err(unsupported())
    }

    async fn writer(&self, _path: &str) -> Result<Box<dyn FileWrite>> {
        Err(unsupported())
    }

    async fn delete(&self, _path: &str) -> Result<()> {
        Err(unsupported())
    }

    async fn delete_prefix(&self, _path: &str) -> Result<()> {
        Err(unsupported())
    }

    async fn delete_stream(
        &self,
        _paths: BoxStream<'static, String>,
    ) -> Result<()> {
        Err(unsupported())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, _path: &str) -> Result<OutputFile> {
        Err(unsupported())
    }
}

impl HttpStorage {
    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let mut url =
            url::Url::parse(&self.origin).expect("valid loopback origin");
        url.query_pairs_mut()
            .append_pair("path", path)
            .append_pair("delay", &self.delay.to_string());
        self.client.request(method, url)
    }

    async fn fetch(&self, method: Method, path: &str) -> Result<Response> {
        self.request(method, path)
            .send()
            .await
            .and_then(Response::error_for_status)
            .map_err(request_error)
    }
}

struct HttpReader {
    storage: HttpStorage,
    path: String,
}

#[async_trait]
impl FileRead for HttpReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let length = range.end - range.start;
        let response = self
            .storage
            .request(Method::GET, &self.path)
            .header("range", format!("bytes={}-{}", range.start, range.end - 1))
            .send()
            .await
            .map_err(request_error)?;
        if response.status() != 206 {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Expected a fixture byte range",
            ));
        }
        let bytes = response.bytes().await.map_err(request_error)?;
        if bytes.len() as u64 != length {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Unexpected fixture range length",
            ));
        }
        Ok(bytes)
    }
}
