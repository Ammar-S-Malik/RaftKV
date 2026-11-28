//! A small blocking client, used by the CLI, the tests and (later) the benchmark.

use crate::protocol::{Request, Response};
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    pub fn connect(addr: &str) -> io::Result<Client> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let writer = stream.try_clone()?;
        Ok(Client { reader: BufReader::new(stream), writer })
    }

    /// Send one request and wait for its response.
    pub fn call(&mut self, req: &Request) -> io::Result<Response> {
        let mut line = serde_json::to_string(req)?;
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        let mut resp = String::new();
        if self.reader.read_line(&mut resp)? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection"));
        }
        serde_json::from_str(&resp).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    pub fn get(&mut self, key: &str) -> io::Result<Response> {
        self.call(&Request::Get { key: key.into() })
    }

    pub fn put(&mut self, key: &str, value: &str) -> io::Result<Response> {
        self.call(&Request::Put { key: key.into(), value: value.into() })
    }

    pub fn delete(&mut self, key: &str) -> io::Result<Response> {
        self.call(&Request::Delete { key: key.into() })
    }
}
