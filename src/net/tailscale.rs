use std::collections::HashMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf, unix::AsyncFd};

const AUTH_URL_PREFIX: &str = "https://login.tailscale.com";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

mod ffi {
    use std::ffi::{c_char, c_int};

    pub type TailscaleHandle = c_int;
    pub type TailscaleConn = c_int;
    pub type TailscaleListener = c_int;

    unsafe extern "C" {
        pub fn tailscale_new() -> TailscaleHandle;
        pub fn tailscale_start(sd: TailscaleHandle) -> c_int;
        pub fn tailscale_close(sd: TailscaleHandle) -> c_int;
        pub fn tailscale_set_dir(sd: TailscaleHandle, dir: *const c_char) -> c_int;
        pub fn tailscale_set_hostname(sd: TailscaleHandle, hostname: *const c_char) -> c_int;
        pub fn tailscale_set_authkey(sd: TailscaleHandle, authkey: *const c_char) -> c_int;
        pub fn tailscale_set_control_url(sd: TailscaleHandle, control_url: *const c_char) -> c_int;
        pub fn tailscale_set_ephemeral(sd: TailscaleHandle, ephemeral: c_int) -> c_int;
        pub fn tailscale_set_logfd(sd: TailscaleHandle, fd: c_int) -> c_int;
        pub fn tailscale_getips(sd: TailscaleHandle, buf: *mut c_char, buflen: usize) -> c_int;
        pub fn tailscale_dial(
            sd: TailscaleHandle,
            network: *const c_char,
            addr: *const c_char,
            conn_out: *mut TailscaleConn,
        ) -> c_int;
        pub fn tailscale_listen(
            sd: TailscaleHandle,
            network: *const c_char,
            addr: *const c_char,
            listener_out: *mut TailscaleListener,
        ) -> c_int;
        pub fn tailscale_getremoteaddr(
            l: TailscaleListener,
            conn: TailscaleConn,
            buf: *mut c_char,
            buflen: usize,
        ) -> c_int;
        pub fn tailscale_accept(
            listener: TailscaleListener,
            conn_out: *mut TailscaleConn,
        ) -> c_int;
        pub fn tailscale_status_json(sd: TailscaleHandle, json_out: *mut *mut c_char) -> c_int;
        pub fn tailscale_errmsg(sd: TailscaleHandle, buf: *mut c_char, buflen: usize) -> c_int;
    }
}

#[derive(Debug, Error)]
pub enum TailscaleError {
    #[error("tailscale error: {0}")]
    Ffi(&'static str),
    #[error("tailscale node is not connected")]
    NotConnected,
    #[error("invalid network address")]
    InvalidAddress,
    #[error("string contains interior NUL byte")]
    InvalidString,
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    #[error("json parse error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Deserialize)]
pub struct PeerStatus {
    #[serde(rename = "NodeKey", default)]
    pub node_key: String,
    #[serde(rename = "TailscaleIPs", default)]
    pub tailscale_ips: Option<Vec<String>>,
    #[serde(rename = "Online", default)]
    pub online: bool,
}

fn deserialize_peers<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, PeerStatus>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mut map: Option<HashMap<String, PeerStatus>> = Option::deserialize(deserializer)?;
    if let Some(peers) = &mut map {
        for (key, peer) in peers.iter_mut() {
            if peer.node_key.is_empty() {
                peer.node_key = key.clone();
            }
        }
    }
    Ok(map)
}

/// JSON-mapped subset of `tailscale_status_json`.
#[derive(Debug, Clone, Deserialize)]
pub struct Status {
    #[serde(rename = "BackendState")]
    pub backend_state: String,
    #[serde(rename = "TailscaleIPs", default)]
    pub tailscale_ips: Option<Vec<String>>,
    #[serde(rename = "Peer", default, deserialize_with = "deserialize_peers")]
    pub peer: Option<HashMap<String, PeerStatus>>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub hostname: String,
    pub state_dir: Option<PathBuf>,
    pub control_url: Option<String>,
    pub auth_key: Option<String>,
    pub ephemeral: bool,
    pub log_to_stderr: bool,
}

impl Config {
    pub fn new(hostname: impl Into<String>) -> Self {
        Self {
            hostname: hostname.into(),
            state_dir: None,
            control_url: None,
            auth_key: None,
            ephemeral: true,
            log_to_stderr: false,
        }
    }
}

fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Async bidirectional stream backed by a POSIX fd
/// (either a libtailscale socketpair or OS TCP socket)
#[derive(Debug)]
pub struct Conn {
    fd: AsyncFd<OwnedFd>,
}

impl Conn {
    /// # Safety
    /// `fd` must be an open, valid file descriptor whose ownership is transferred to `Conn`.
    /// Must be called from within a Tokio runtime.
    pub unsafe fn from_raw_fd(fd: RawFd) -> io::Result<Self> {
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        set_nonblocking(owned.as_raw_fd())?;
        Ok(Self {
            // SAFETY: `owned` is owned by `AsyncFd`, so the fd stays open until `AsyncFd` drops.
            fd: unsafe { AsyncFd::register(owned)? },
        })
    }

    /// Wraps a connected `TcpStream` in a non-blocking `Conn`.
    /// Must be called from within a Tokio runtime.
    pub fn from_tcp_stream(stream: TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            // SAFETY: `OwnedFd` is owned by `AsyncFd`, so the fd stays open until `AsyncFd` drops.
            fd: unsafe { AsyncFd::register(OwnedFd::from(stream))? },
        })
    }
}

impl AsRawFd for Conn {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.get_ref().as_raw_fd()
    }
}

fn retry_eintr(mut op: impl FnMut() -> isize) -> io::Result<usize> {
    loop {
        let rc = op();
        if rc >= 0 {
            return Ok(rc as usize);
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            let mut guard = ready!(self.fd.poll_read_ready(cx))?;
            let unfilled = buf.initialize_unfilled();
            match guard.try_io(|inner| {
                let fd = inner.get_ref().as_raw_fd();
                retry_eintr(|| unsafe {
                    libc::read(fd, unfilled.as_mut_ptr().cast::<c_void>(), unfilled.len())
                })
            }) {
                Ok(Ok(n)) => {
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(e)) => return Poll::Ready(Err(e)),
                Err(_would_block) => continue,
            }
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut guard = ready!(self.fd.poll_write_ready(cx))?;
            match guard.try_io(|inner| {
                let fd = inner.get_ref().as_raw_fd();
                retry_eintr(|| unsafe {
                    libc::write(fd, buf.as_ptr().cast::<c_void>(), buf.len())
                })
            }) {
                Ok(res) => return Poll::Ready(res),
                Err(_would_block) => continue,
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let rc = unsafe { libc::shutdown(self.as_raw_fd(), libc::SHUT_WR) };
        if rc < 0 {
            Poll::Ready(Err(io::Error::last_os_error()))
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

/// A listening socket on the tailnet backed by a libtailscale listener fd.
#[derive(Debug)]
pub struct TailscaleListener {
    fd: ffi::TailscaleListener,
    // Keep the owning Node alive as long as the listener is open.
    _node: Arc<Node>,
}

impl TailscaleListener {
    fn accept(&self) -> Result<Conn, TailscaleError> {
        let mut conn_fd: ffi::TailscaleConn = -1;
        if unsafe { ffi::tailscale_accept(self.fd, &mut conn_fd) } != 0 || conn_fd < 0 {
            return Err(TailscaleError::Ffi("accept failed"));
        }
        Ok(unsafe { Conn::from_raw_fd(conn_fd)? })
    }

    fn get_remote_addr(&self, conn: &Conn) -> Result<String, TailscaleError> {
        let mut buf = [0u8; 256];
        let rc = unsafe {
            ffi::tailscale_getremoteaddr(
                self.fd,
                conn.as_raw_fd(),
                buf.as_mut_ptr().cast::<c_char>(),
                buf.len(),
            )
        };
        if rc != 0 {
            return Err(TailscaleError::Ffi("getremoteaddr failed"));
        }
        let cstr = CStr::from_bytes_until_nul(&buf)
            .map_err(|_| TailscaleError::Ffi("getremoteaddr failed"))?;
        Ok(cstr.to_string_lossy().into_owned())
    }

    fn close(&mut self) {
        if self.fd >= 0 {
            // Wake any thread blocked in tailscale_accept (recvmsg) on this socketpair.
            unsafe {
                libc::shutdown(self.fd, libc::SHUT_RDWR);
                libc::close(self.fd);
            }
            self.fd = -1;
        }
    }
}

impl Drop for TailscaleListener {
    fn drop(&mut self) {
        self.close();
    }
}

fn tcp_peer_addr(fd: RawFd) -> Result<SocketAddr, TailscaleError> {
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    if unsafe { libc::getpeername(fd, (&mut storage as *mut libc::sockaddr_storage).cast(), &mut len) }
        != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    match i32::from(storage.ss_family) {
        libc::AF_INET => {
            let addr: libc::sockaddr_in = unsafe { std::ptr::read((&raw const storage).cast()) };
            let ip = Ipv4Addr::from(u32::from_be(addr.sin_addr.s_addr));
            let port = u16::from_be(addr.sin_port);
            Ok(SocketAddr::V4(SocketAddrV4::new(ip, port)))
        }
        libc::AF_INET6 => {
            let addr: libc::sockaddr_in6 = unsafe { std::ptr::read((&raw const storage).cast()) };
            let ip = Ipv6Addr::from(addr.sin6_addr.s6_addr);
            let port = u16::from_be(addr.sin6_port);
            Ok(SocketAddr::V6(SocketAddrV6::new(
                ip,
                port,
                addr.sin6_flowinfo,
                addr.sin6_scope_id,
            )))
        }
        _ => Err(TailscaleError::InvalidAddress),
    }
}

/// Inbound stream listener: embedded `Node` (`tailscale_listen`) or OS TCP sockets.
#[derive(Debug)]
pub enum Listener {
    Tailscale(TailscaleListener),
    Tcp(Option<TcpListener>),
}

impl Listener {
    pub fn bind_tcp(addr: &str) -> Result<Self, TailscaleError> {
        Ok(Listener::Tcp(Some(TcpListener::bind(addr)?)))
    }

    pub fn accept(&self) -> Result<Conn, TailscaleError> {
        match self {
            Listener::Tailscale(l) => l.accept(),
            Listener::Tcp(Some(l)) => {
                let (stream, _) = l.accept()?;
                Ok(Conn::from_tcp_stream(stream)?)
            }
            Listener::Tcp(None) => Err(TailscaleError::Ffi("listener closed")),
        }
    }

    pub fn get_remote_addr(&self, conn: &Conn) -> Result<String, TailscaleError> {
        match self {
            Listener::Tailscale(l) => l.get_remote_addr(conn),
            Listener::Tcp(_) => Ok(tcp_peer_addr(conn.as_raw_fd())?.to_string()),
        }
    }

    pub fn close(&mut self) {
        match self {
            Listener::Tailscale(l) => l.close(),
            Listener::Tcp(slot) => {
                if let Some(l) = slot.take() {
                    unsafe {
                        libc::shutdown(l.as_raw_fd(), libc::SHUT_RDWR);
                    }
                }
            }
        }
    }
}

/// Outbound stream transport: embedded `Node` (`tailscale_dial`) or OS TCP sockets.
#[derive(Clone)]
pub enum Transport {
    Tailscale(Arc<Node>),
    Tcp,
}

impl Transport {
    pub fn dial(&self, host: &str, port: u16) -> Result<Conn, TailscaleError> {
        match self {
            Transport::Tailscale(node) => {
                let addr = if host.contains(':') && !host.starts_with('[') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                if addr.len() >= 256 {
                    return Err(TailscaleError::InvalidAddress);
                }
                if node.sd < 0 {
                    return Err(TailscaleError::Ffi("dial failed"));
                }
                let (c_net, c_addr) = (to_cstring("tcp")?, to_cstring(&addr)?);
                let mut conn_fd: ffi::TailscaleConn = -1;
                if unsafe {
                    ffi::tailscale_dial(node.sd, c_net.as_ptr(), c_addr.as_ptr(), &mut conn_fd)
                } != 0
                    || conn_fd < 0
                {
                    return Err(TailscaleError::Ffi("dial failed"));
                }
                Ok(unsafe { Conn::from_raw_fd(conn_fd)? })
            }
            Transport::Tcp => Ok(Conn::from_tcp_stream(TcpStream::connect((host, port))?)?),
        }
    }
}

/// RAII guard for a `malloc`-allocated C string returned by `tailscale_status_json`.
struct MallocCStr(*mut c_char);

impl Drop for MallocCStr {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libc::free(self.0.cast::<c_void>()) };
        }
    }
}

fn to_cstring(s: &str) -> Result<CString, TailscaleError> {
    CString::new(s).map_err(|_| TailscaleError::InvalidString)
}

fn set_cstr_opt(
    sd: ffi::TailscaleHandle,
    val: &str,
    setter: unsafe extern "C" fn(ffi::TailscaleHandle, *const c_char) -> c_int,
) -> Result<(), TailscaleError> {
    let c_val = to_cstring(val)?;
    if unsafe { setter(sd, c_val.as_ptr()) } != 0 {
        return Err(TailscaleError::Ffi("set config failed"));
    }
    Ok(())
}

fn extract_auth_url(line: &str) -> Option<&str> {
    let start = line.find(AUTH_URL_PREFIX)?;
    let rest = &line[start + AUTH_URL_PREFIX.len()..];
    let suffix_len = match rest.as_bytes().first() {
        Some(b'/' | b'?' | b'#') => rest
            .find([' ', '\t', '\r', '\n', '"', '\'', '<', '>'])
            .unwrap_or(rest.len()),
        _ => 0,
    };
    Some(&line[start..start + AUTH_URL_PREFIX.len() + suffix_len])
}

fn read_auth_url(fd: RawFd) -> Result<String, TailscaleError> {
    let mut read_buf = [0u8; 4096];
    let mut line_buf = Vec::new();
    let start = Instant::now();

    while start.elapsed() <= CONNECT_TIMEOUT {
        let n = retry_eintr(|| unsafe {
            libc::read(fd, read_buf.as_mut_ptr().cast::<c_void>(), read_buf.len())
        })?;
        if n == 0 {
            return Err(TailscaleError::NotConnected);
        }

        let mut chunk = &read_buf[..n];
        while let Some(nl_pos) = chunk.iter().position(|&b| b == b'\n') {
            line_buf.extend_from_slice(&chunk[..nl_pos]);
            if let Some(url) = extract_auth_url(&String::from_utf8_lossy(&line_buf)) {
                return Ok(url.to_owned());
            }
            line_buf.clear();
            chunk = &chunk[nl_pos + 1..];
        }
        line_buf.extend_from_slice(chunk);
    }

    Err(TailscaleError::NotConnected)
}

#[derive(Debug)]
pub struct Node {
    sd: ffi::TailscaleHandle,
    // Read end of the pipe for Tailscale logs; Go's os.NewFile finalizer owns/closes the write end.
    log_read_fd: Option<OwnedFd>,
}

impl Node {
    pub fn init(config: &Config) -> Result<Self, TailscaleError> {
        let sd = unsafe { ffi::tailscale_new() };
        if sd < 0 {
            return Err(TailscaleError::Ffi("tailscale_new failed"));
        }
        let mut node = Self {
            sd,
            log_read_fd: None,
        };

        if let Some(dir) = &config.state_dir {
            let dir_str = dir.to_str().ok_or(TailscaleError::InvalidString)?;
            set_cstr_opt(node.sd, dir_str, ffi::tailscale_set_dir)?;
        }
        set_cstr_opt(node.sd, &config.hostname, ffi::tailscale_set_hostname)?;
        if let Some(url) = &config.control_url {
            set_cstr_opt(node.sd, url, ffi::tailscale_set_control_url)?;
        }
        if let Some(auth_key) = &config.auth_key {
            set_cstr_opt(node.sd, auth_key, ffi::tailscale_set_authkey)?;
        }
        if unsafe { ffi::tailscale_set_ephemeral(node.sd, c_int::from(config.ephemeral)) } != 0 {
            return Err(TailscaleError::Ffi("set ephemeral failed"));
        }

        let non_interactive = config.control_url.is_some() || config.auth_key.is_some();
        if config.log_to_stderr {
            // Dup STDERR_FILENO so Go's os.NewFile finalizer never closes process stderr.
            let dup_fd = unsafe { libc::dup(libc::STDERR_FILENO) };
            if dup_fd < 0 || unsafe { ffi::tailscale_set_logfd(node.sd, dup_fd) } != 0 {
                if dup_fd >= 0 {
                    unsafe { libc::close(dup_fd) };
                }
                return Err(TailscaleError::Ffi("set logfd failed"));
            }
        } else if non_interactive {
            if unsafe { ffi::tailscale_set_logfd(node.sd, -1) } != 0 {
                return Err(TailscaleError::Ffi("set logfd failed"));
            }
        } else {
            let mut fds: [c_int; 2] = [-1, -1];
            if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
                return Err(TailscaleError::Ffi("pipe failed"));
            }
            if unsafe { ffi::tailscale_set_logfd(node.sd, fds[1]) } != 0 {
                unsafe {
                    libc::close(fds[0]);
                    libc::close(fds[1]);
                }
                return Err(TailscaleError::Ffi("set logfd failed"));
            }
            node.log_read_fd = Some(unsafe { OwnedFd::from_raw_fd(fds[0]) });
        }

        Ok(node)
    }

    fn poll_until_running(&self, require_ip: bool) -> Result<(), TailscaleError> {
        let start = Instant::now();
        while start.elapsed() <= CONNECT_TIMEOUT {
            if let Ok(st) = self.get_status()
                && st.backend_state == "Running"
                && (!require_ip || !st.tailscale_ips.as_deref().unwrap_or(&[]).is_empty())
            {
                return Ok(());
            }
            thread::sleep(POLL_INTERVAL);
        }
        Err(TailscaleError::NotConnected)
    }

    pub fn connect(&self) -> Result<Option<String>, TailscaleError> {
        if unsafe { ffi::tailscale_start(self.sd) } != 0 {
            return Err(TailscaleError::NotConnected);
        }

        let start = Instant::now();
        while start.elapsed() <= CONNECT_TIMEOUT {
            if let Ok(status) = self.get_status() {
                if status.backend_state == "Running"
                    && !status.tailscale_ips.as_deref().unwrap_or(&[]).is_empty()
                {
                    return Ok(None);
                }
                if status.backend_state == "NeedsLogin"
                    && let Some(read_fd) = self.log_read_fd.as_ref()
                {
                    let url = read_auth_url(read_fd.as_raw_fd())?;
                    eprintln!("{url}");
                    self.poll_until_running(false)?;
                    return Ok(None);
                }
            }
            thread::sleep(POLL_INTERVAL);
        }

        Err(TailscaleError::NotConnected)
    }

    pub fn transport(self: &Arc<Self>) -> Transport {
        Transport::Tailscale(Arc::clone(self))
    }

    pub fn listen(
        self: &Arc<Self>,
        network: &str,
        addr: &str,
    ) -> Result<Listener, TailscaleError> {
        let (c_net, c_addr) = (to_cstring(network)?, to_cstring(addr)?);
        let mut ln_fd: ffi::TailscaleListener = -1;
        if unsafe { ffi::tailscale_listen(self.sd, c_net.as_ptr(), c_addr.as_ptr(), &mut ln_fd) }
            != 0
            || ln_fd < 0
        {
            return Err(TailscaleError::Ffi("listen failed"));
        }
        Ok(Listener::Tailscale(TailscaleListener {
            fd: ln_fd,
            _node: Arc::clone(self),
        }))
    }

    /// Returns the node's tailnet IPv4 address.
    pub fn get_ip(&self) -> Result<String, TailscaleError> {
        let mut buf = [0u8; 128];
        if unsafe { ffi::tailscale_getips(self.sd, buf.as_mut_ptr().cast::<c_char>(), buf.len()) }
            != 0
        {
            return Err(TailscaleError::Ffi("getips failed"));
        }
        let cstr =
            CStr::from_bytes_until_nul(&buf).map_err(|_| TailscaleError::Ffi("getips failed"))?;
        Ok(cstr
            .to_string_lossy()
            .split(',')
            .next()
            .unwrap_or("")
            .to_owned())
    }

    /// Returns NodeID -> IPv4 address for all currently online peers on the tailnet.
    pub fn find_peers(&self) -> Result<Vec<String, String>, TailscaleError> {
        let peers = self.get_status()?.peer.unwrap_or_default();
        Ok(peers
            .into_values()
            // TODO Swap to using ID string and not NodeKey
            .filter_map(|p| Some((p.node_key, p.tailscale_ips?.into_iter().next()?)))
            .collect())
    }

    /// Fetches the current status of the Tailscale node.
    pub fn get_status(&self) -> Result<Status, TailscaleError> {
        let mut raw_json = MallocCStr(std::ptr::null_mut());
        if unsafe { ffi::tailscale_status_json(self.sd, &mut raw_json.0) } != 0
            || raw_json.0.is_null()
        {
            return Err(TailscaleError::Ffi("status unavailable"));
        }
        let json_str = unsafe { CStr::from_ptr(raw_json.0) }.to_string_lossy();
        Ok(serde_json::from_str(&json_str)?)
    }

    pub fn get_err_msg(&self) -> String {
        let mut buf = [0u8; 512];
        if unsafe {
            ffi::tailscale_errmsg(self.sd, buf.as_mut_ptr().cast::<c_char>(), buf.len())
        } != 0
        {
            return "unknown tailscale error".to_owned();
        }
        CStr::from_bytes_until_nul(&buf)
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|_| "unknown tailscale error".to_owned())
    }

    /// Disconnects the Tailscale node and closes its log pipe. Safe to call multiple times.
    pub fn disconnect(&mut self) -> Result<(), TailscaleError> {
        if self.sd < 0 {
            return Ok(());
        }
        let rc = unsafe { ffi::tailscale_close(self.sd) };
        self.sd = -1;
        self.log_read_fd = None;
        if rc != 0 {
            return Err(TailscaleError::Ffi("close failed"));
        }
        Ok(())
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.disconnect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_json_parsing_handles_online_offline_and_empty_ip_peers() {
        let sample_json = r#"{
          "Version": "1.76.0",
          "TUN": false,
          "BackendState": "Running",
          "TailscaleIPs": ["100.64.0.1"],
          "Peer": {
            "nodekey:aaa": { "TailscaleIPs": ["100.64.0.2", "fd7a::2"], "Online": true },
            "nodekey:bbb": { "TailscaleIPs": ["100.64.0.3"], "Online": false },
            "nodekey:ccc": { "TailscaleIPs": [], "Online": true }
          }
        }"#;

        let parsed: Status = serde_json::from_str(sample_json).expect("valid status JSON");
        assert_eq!(parsed.backend_state, "Running");

        let peers = parsed.peer.expect("peers map");
        assert_eq!(peers["nodekey:aaa"].node_key, "nodekey:aaa");
        assert!(peers["nodekey:aaa"].online);
        assert_eq!(
            peers["nodekey:aaa"].tailscale_ips.as_deref().unwrap()[0],
            "100.64.0.2"
        );
        assert!(!peers["nodekey:bbb"].online);
        assert!(peers["nodekey:ccc"].tailscale_ips.as_deref().unwrap().is_empty());
    }

    #[test]
    fn extract_auth_url_matches_login_urls() {
        assert_eq!(
            extract_auth_url("To authenticate, visit: https://login.tailscale.com/a/12345abc\n"),
            Some("https://login.tailscale.com/a/12345abc")
        );
        assert_eq!(
            extract_auth_url("visit \"https://login.tailscale.com?foo=bar\" now"),
            Some("https://login.tailscale.com?foo=bar")
        );
        assert_eq!(
            extract_auth_url("https://login.tailscale.com"),
            Some("https://login.tailscale.com")
        );
        assert_eq!(extract_auth_url("no url here"), None);
    }

    #[test]
    fn node_init_accepts_control_url_and_auth_key_without_leaking() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut cfg = Config::new("tailstore-test");
        cfg.state_dir = Some(tmp.path().to_path_buf());
        cfg.control_url = Some("http://127.0.0.1:1".to_owned());
        cfg.auth_key = Some("tskey-auth-dummy".to_owned());
        cfg.ephemeral = false;

        let mut node = Node::init(&cfg).expect("Node::init");
        assert!(node.log_read_fd.is_none());

        match node.find_peers() {
            Ok(peers) => assert!(peers.is_empty()),
            Err(TailscaleError::Ffi(_)) => {}
            Err(e) => panic!("unexpected error from find_peers: {e}"),
        }

        let _ = node.disconnect();
    }

    #[test]
    fn node_disconnect_closes_handle_and_fds_idempotently() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut cfg = Config::new("tailstore-disconnect-test");
        cfg.state_dir = Some(tmp.path().to_path_buf());

        let mut node = Node::init(&cfg).expect("Node::init");
        assert!(node.sd >= 0);
        assert!(node.log_read_fd.is_some());

        node.disconnect().expect("first disconnect");
        assert_eq!(node.sd, -1);
        assert!(node.log_read_fd.is_none());

        node.disconnect().expect("second disconnect");
        assert!(matches!(node.get_status(), Err(TailscaleError::Ffi(_))));
        assert!(matches!(node.get_ip(), Err(TailscaleError::Ffi(_))));
    }

    #[tokio::test]
    async fn transport_tcp_dial_and_conn_read_write() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = Listener::bind_tcp("127.0.0.1:0").expect("bind");
        let port = match &listener {
            Listener::Tcp(Some(l)) => l.local_addr().unwrap().port(),
            _ => unreachable!(),
        };

        let server = tokio::task::spawn_blocking(move || {
            let conn = listener.accept().expect("accept");
            let remote = listener.get_remote_addr(&conn).expect("remote addr");
            assert!(remote.starts_with("127.0.0.1:"));
            conn
        });

        let mut conn = Transport::Tcp.dial("127.0.0.1", port).expect("dial");
        conn.write_all(b"ping").await.expect("client write");

        let mut server_conn = server.await.expect("server accept");
        let mut buf = [0u8; 4];
        server_conn.read_exact(&mut buf).await.expect("server read");
        assert_eq!(&buf, b"ping");
        server_conn.write_all(b"pong").await.expect("server write");

        let mut resp = [0u8; 4];
        conn.read_exact(&mut resp).await.expect("client read");
        assert_eq!(&resp, b"pong");
    }
}
