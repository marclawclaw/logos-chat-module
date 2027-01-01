//! As much of an HTTP server as the directory needs: one request a connection,
//! each on a thread of its own, and a limit on the time it may take.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// How long a client has to send the head of its request. Short, since anyone
/// can connect.
const HEAD_TIME: Duration = Duration::from_secs(5);
/// How long it has to send the body, and then to take the answer. The chat app
/// gives up after ten seconds.
const BODY_TIME: Duration = Duration::from_secs(15);
const CLOSE_TIME: Duration = Duration::from_secs(2);

const MAX_HEAD_BYTES: u64 = 8 * 1024;
/// How many connections are served at once. More are told to come back.
const MAX_CONNECTIONS: usize = 256;

pub struct Response {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

impl Response {
    pub fn bytes(body: Vec<u8>) -> Self {
        Self::new(200, "application/octet-stream", body)
    }

    pub fn json(body: Vec<u8>) -> Self {
        Self::new(200, "application/json", body)
    }

    pub fn text(status: u16, text: &str) -> Self {
        Self::new(status, "text/plain", text.into())
    }

    fn new(status: u16, content_type: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            content_type,
            body,
        }
    }

    fn write_to(&self, to: &mut impl Write) -> io::Result<()> {
        let Self {
            status,
            content_type,
            body,
        } = self;
        let length = body.len();
        let head = format!(
            "HTTP/1.1 {status} \r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\n\
             Cache-Control: no-store\r\nConnection: close\r\n\r\n"
        );
        to.write_all(&[head.as_bytes(), body].concat())
    }
}

pub struct Request {
    pub method: String,
    pub path: String,
    length: Option<usize>,
    from: BufReader<Timed>,
}

impl Request {
    fn read(stream: TcpStream) -> io::Result<Self> {
        let mut from = BufReader::new(Timed::new(stream, HEAD_TIME));
        let mut head = (&mut from).take(MAX_HEAD_BYTES);
        let first = line(&mut head)?;
        let mut words = first.split_ascii_whitespace();
        let (Some(method), Some(path)) = (words.next(), words.next()) else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let mut length = None;
        loop {
            let header = line(&mut head)?;
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().ok();
            }
        }
        Ok(Self {
            method: method.to_owned(),
            path: path.to_owned(),
            length,
            from,
        })
    }

    /// The body, or what to answer if there is none of at most `limit` bytes.
    pub fn body(&mut self, limit: usize) -> Result<Vec<u8>, Response> {
        let length = self
            .length
            .ok_or_else(|| Response::text(411, "the request has no Content-Length"))?;
        if length > limit {
            return Err(Response::text(413, "the request is too large"));
        }
        self.from.get_mut().give(BODY_TIME);
        let mut body = vec![0; length];
        self.from
            .read_exact(&mut body)
            .map_err(|_| Response::text(408, "the request did not arrive in time"))?;
        Ok(body)
    }
}

/// The next line, without its end. A head that stops or is too long has none.
fn line(head: &mut impl BufRead) -> io::Result<String> {
    let mut line = String::new();
    head.read_line(&mut line)?;
    match line.strip_suffix('\n') {
        Some(line) => Ok(line.trim_end_matches('\r').to_owned()),
        None => Err(io::ErrorKind::UnexpectedEof.into()),
    }
}

/// Listens on `port`, at every address of this machine.
pub fn listen(port: u16) -> io::Result<TcpListener> {
    // The IPv6 address takes IPv4 connections too. A machine without IPv6 has none.
    TcpListener::bind((Ipv6Addr::UNSPECIFIED, port))
        .or_else(|_| TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)))
}

/// Answers every request that arrives at `listener`, for as long as the process runs.
pub fn serve(
    listener: TcpListener,
    answer: impl Fn(&mut Request) -> Response + Send + Sync + 'static,
) {
    let answer = Arc::new(answer);
    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            // Such as having too many files open, which passes.
            thread::sleep(Duration::from_millis(100));
            continue;
        };
        // Each connection's thread holds one, and this loop another.
        if Arc::strong_count(&answer) > MAX_CONNECTIONS {
            let _ = Response::text(503, "").write_to(&mut Timed::new(stream, CLOSE_TIME));
            continue;
        }
        let answer = Arc::clone(&answer);
        // A connection that breaks concerns nobody but its client.
        let _ = thread::Builder::new().spawn(move || {
            let _ = converse(stream, &*answer);
        });
    }
}

fn converse(stream: TcpStream, answer: &impl Fn(&mut Request) -> Response) -> io::Result<()> {
    let mut request = Request::read(stream)?;
    let response = answer(&mut request);
    let mut connection = request.from.into_inner();
    connection.give(BODY_TIME);
    response.write_to(&mut connection)?;
    // Closing while part of the request is unread would reset the connection,
    // and the client could lose the answer.
    connection.stream.shutdown(Shutdown::Write)?;
    connection.give(CLOSE_TIME);
    io::copy(&mut connection, &mut io::sink())?;
    Ok(())
}

/// A connection that fails at its deadline, however many bytes still trickle in.
struct Timed {
    stream: TcpStream,
    deadline: Instant,
}

impl Timed {
    fn new(stream: TcpStream, time: Duration) -> Self {
        Self {
            stream,
            deadline: Instant::now() + time,
        }
    }

    fn give(&mut self, time: Duration) {
        self.deadline = Instant::now() + time;
    }

    /// Never zero, which would mean no limit to the socket.
    fn left(&self) -> io::Result<Option<Duration>> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(Some(left))
    }
}

impl Read for Timed {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(self.left()?)?;
        self.stream.read(buf)
    }
}

impl Write for Timed {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(self.left()?)?;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}
