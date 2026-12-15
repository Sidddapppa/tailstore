# `libtailscale` C API Reference (`tailscale.h`)

`libtailscale` embeds Tailscale (`tsnet.Server`) directly into a C/C++ program (or any language with a C FFI such as Zig via `translate-c`), giving your application an entirely userspace IP address on a tailnet without requiring a system-wide `tailscaled` daemon.

Source: [`tailscale/libtailscale/tailscale.h`](https://github.com/tailscale/libtailscale/blob/main/tailscale.h)

All declarations live in `tailscale.h` inside an `extern "C"` guard and depend on `<stddef.h>` (`size_t`).

---

## Handle Types

| Type | Underlying Type | Description |
| :--- | :--- | :--- |
| `tailscale` | `int` | Handle to an embedded Tailscale server instance (`tsnet.Server`). Created by `tailscale_new()` and destroyed by `tailscale_close()`. |
| `tailscale_conn` | `int` | File descriptor representing a connection over the tailnet (backed by a `socketpair(2)` in `tailscale.go`, documented in `tailscale.h` for use like a `pipe(2)`). Supports standard POSIX `read(2)`, `write(2)`, `shutdown(2)`, and `close(2)`. |
| `tailscale_listener` | `int` | File descriptor representing a listening socket on the tailnet, backed by one end of a `socketpair(2)`. Can be polled with `epoll(7)` / `select(2)` / `poll(2)` for readiness before calling `tailscale_accept()`, and closed with `close(2)`. |

---

## Return Codes & Error Handling

Most functions follow one of two return-value patterns:

- **`0` on success, `-1` on error** (or **`EBADF`** if the handle is invalid): Call `tailscale_errmsg()` with the `tailscale` handle to retrieve the human-readable error message.
- **`0` on success, `EBADF` on invalid handle, `ERANGE` on insufficient buffer**: Used by buffer-filling functions (`tailscale_getips`, `tailscale_getremoteaddr`, `tailscale_errmsg`, and `tailscale_loopback` for `addr_out`).

> **Important:** Buffer-accepting functions (`tailscale_getips`, `tailscale_getremoteaddr`, `tailscale_errmsg`, `tailscale_loopback`) expect non-`NULL` pointers and `buflen > 0`; passing `NULL` or `0` triggers a Go panic in the underlying implementation.

---

## 1. Server Lifecycle

### `tailscale tailscale_new(void)`
Creates and registers a new Tailscale server object (`tsnet.Server`) and returns its `tailscale` handle.
- **Behavior:** No network connection is initiated until `tailscale_start()`, `tailscale_up()`, `tailscale_dial()`, or `tailscale_listen()` is called.
- **Returns:** A positive `tailscale` handle.

### `int tailscale_start(tailscale sd)`
Connects the server `sd` to the tailnet asynchronously (starts the underlying `tsnet.Server`).
- **Behavior:** Calling this is optional; the first call to `tailscale_listen()` or `tailscale_dial()` automatically starts the server if it has not been started yet. Unlike `tailscale_up()`, `tailscale_start()` does not wait for the node to become fully usable on the tailnet.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid, or `-1` on error (check `tailscale_errmsg()`).

### `int tailscale_up(tailscale sd)`
Connects the server `sd` to the tailnet and blocks until the server is ready/usable.
- **Behavior:** Calls `tsnet.Server.Up()` with a background context. To cancel an in-progress `tailscale_up()`, call `tailscale_close(sd)`.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid, or `-1` on error (check `tailscale_errmsg()`).

### `int tailscale_close(tailscale sd)`
Shuts down and deregisters the Tailscale server `sd`.
- **Behavior:** Removes `sd` from the active server table and closes the underlying `tsnet.Server` if it was started (if it was never started, returns `0` immediately).
- **Returns:**
  - `0` on success
  - `EBADF` if `sd` is not a valid `tailscale` handle
  - `-1` on other errors (details are written to the `tsnet` logger rather than `tailscale_errmsg()`, since the handle is removed)

---

## 2. Server Configuration

Configure all options **before** any explicit (`tailscale_start` / `tailscale_up`) or implicit (`tailscale_dial` / `tailscale_listen`) start of the server. Each corresponds to fields on Go's `tsnet.Server`. All strings must be NUL-terminated.

### `int tailscale_set_dir(tailscale sd, const char* dir)`
Sets the directory where `tsnet` stores persistent node state (keys, config, etc.).
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

### `int tailscale_set_hostname(tailscale sd, const char* hostname)`
Sets the node's hostname on the tailnet (used for MagicDNS and the admin console).
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

### `int tailscale_set_authkey(tailscale sd, const char* authkey)`
Sets a Tailscale auth key (e.g., `tskey-auth-...`) for non-interactive node authentication.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

### `int tailscale_set_control_url(tailscale sd, const char* control_url)`
Overrides the coordination server URL (useful for self-hosted control planes like Headscale).
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

### `int tailscale_set_ephemeral(tailscale sd, int ephemeral)`
Configures whether the node registers as an ephemeral node.
- **Parameters:** `ephemeral == 0` disables ephemeral mode; any non-zero value enables it.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

### `int tailscale_set_logfd(tailscale sd, int fd)`
Directs `tsnet` log output to the open file descriptor `fd`.
- **Parameters:** Pass `-1` to discard all logging (`logger.Discard`). Any other descriptor receives newline-terminated log lines.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid.

---

## 3. Networking: Dialing, Listening, Accepting & Addressing

### `int tailscale_dial(tailscale sd, const char* network, const char* addr, tailscale_conn* conn_out)`
Opens an outbound connection to an address on the tailnet and writes the resulting file descriptor to `*conn_out`.
- **Parameters:**
  - `network`: NUL-terminated network type (e.g., `"tcp"`, `"udp"`).
  - `addr`: NUL-terminated destination IP or MagicDNS name with port (e.g., `"myhost:8080"` or `"100.64.0.1:443"`).
  - `conn_out`: Pointer to receive the new `tailscale_conn` fd.
- **Behavior:** Starts the server implicitly if it is not yet started. Data is proxied bidirectionally between the Go `net.Conn` and the returned fd; close the fd with `close(2)` when finished.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid, or `-1` on error (check `tailscale_errmsg()`).

### `int tailscale_listen(tailscale sd, const char* network, const char* addr, tailscale_listener* listener_out)`
Binds and listens for incoming connections on the tailnet (analogous to `socket(2)` + `listen(2)`).
- **Parameters:**
  - `network`: NUL-terminated network type (e.g., `"tcp"`).
  - `addr`: NUL-terminated listen address (e.g., `":8080"`).
  - `listener_out`: Pointer to receive the new `tailscale_listener` fd.
- **Behavior:** Starts the server implicitly if it has not been started yet. Because `tailscale_listener` is one end of a `socketpair(2)` fed by an internal accept loop, you can monitor it with `epoll`/`poll`/`select` for readability before calling `tailscale_accept()`. Close the listener with `close(2)` to tear it down.
- **Returns:** `0` on success, `EBADF` if `sd` is invalid, or `-1` on error (check `tailscale_errmsg()`).

### `int tailscale_accept(tailscale_listener listener, tailscale_conn* conn_out)`
Accepts the next incoming connection from `listener` (analogous to `accept(2)`) and writes the new connection fd to `*conn_out`.
- **Behavior:** Receives the connection fd (via `SCM_RIGHTS`) and records its remote IP for `tailscale_getremoteaddr()`. Returned fds are marked close-on-exec.
- **Returns:**
  - `0` on success
  - `EBADF` if `listener` is not a valid `tailscale_listener`
  - `-1` on error (check `tailscale_errmsg()` on the server associated with `listener`)

### `int tailscale_getremoteaddr(tailscale_listener l, tailscale_conn conn, char* buf, size_t buflen)`
Retrieves the remote IP address (IPv4 or IPv6, without port) of an accepted connection `conn` that came from listener `l`, writing a NUL-terminated string into `buf`.
- **Returns:**
  - `0` on success
  - `EBADF` if `l` is not a valid listener, or `conn` has no recorded remote address on `l` (`buf[0]` is set to `'\0'`)
  - `ERANGE` if `buflen` is too small (`buf` is truncated and NUL-terminated at `buf[buflen - 1]`)

### `int tailscale_getips(tailscale sd, char* buf, size_t buflen)`
Writes the Tailscale IP addresses assigned to `sd` into `buf` as a NUL-terminated, comma-separated string (typically `<ipv4>,<ipv6>`).
- **Behavior:** The output may be empty or contain one or more well-formed IP strings; the caller is responsible for parsing the comma-separated list.
- **Returns:**
  - `0` on success
  - `EBADF` if `sd` is not a valid `tailscale` handle (`buf[0]` is set to `'\0'`)
  - `ERANGE` if `buflen` is insufficient (`buf` is truncated and NUL-terminated at `buf[buflen - 1]`)

---

## 4. Loopback Proxy, Status & Funnel

### `int tailscale_loopback(tailscale sd, char* addr_out, size_t addrlen, char* proxy_cred_out, char* local_api_cred_out)`
Starts a local loopback server bound to localhost that acts as both a **SOCKS5 proxy** onto the tailnet and an **HTTP LocalAPI server** (mounted at `/localapi`).
- **Parameters:**
  - `addr_out` / `addrlen`: Buffer to receive the NUL-terminated `host:port` listen address of the loopback server.
  - `proxy_cred_out`: Must be non-`NULL` and point to at least **33 bytes** (32-byte credential + NUL terminator). Used as the SOCKS5 password with username `"tsnet"`.
  - `local_api_cred_out`: Must be non-`NULL` and point to at least **33 bytes** (32-byte credential + NUL terminator). Requests to `/localapi` must include both HTTP Basic Auth with password `local_api_cred_out` **and** the HTTP header `Sec-Tailscale: localapi`.
- **Behavior:** Guarantees all three output buffers are NUL-terminated on return (initialized to empty strings on error).
- **Returns:** `0` on success, `EBADF` if `sd` is invalid, `ERANGE` if `addrlen` is too small for the address, or `-1` on error (check `tailscale_errmsg()`).

### `int tailscale_status_json(tailscale sd, char** json_out)`
Fetches the backend status (`ipnstate.Status`, matching LocalAPI's `/localapi/v0/status`) and writes a newly `malloc`'d, NUL-terminated JSON string into `*json_out`.
- **Ownership:** **The caller owns `*json_out` and must free it with `free()`.** On error, `*json_out` is set to `NULL`.
- **Behavior:** Queries `tsnet`'s in-memory LocalAPI listener (with a 10-second timeout) rather than the TCP loopback listener, so it continues working even on platforms (e.g., iOS) where suspended processes can have loopback TCP sockets reclaimed by the OS.
- **Returns:**
  - `0` on success (`*json_out` is non-`NULL`)
  - `EBADF` if `sd` is not a valid `tailscale` handle
  - `-1` on error (`*json_out` is `NULL`; check `tailscale_errmsg()`)

### `int tailscale_enable_funnel_to_localhost_plaintext_http1(tailscale sd, int localhostPort)`
Configures Tailscale Funnel on `sd` to expose a local plaintext HTTP/1 server to the public internet over HTTPS (port 443).
- **Behavior:**
  - Uses the node's first `CertDomains` entry (requires HTTPS/MagicDNS certs to be enabled on the tailnet; fails otherwise).
  - Terminates TLS on port `443` (automatically provisioning Let's Encrypt certificates as needed) and forwards unauthenticated public HTTPS traffic over plaintext HTTP to `127.0.0.1:<localhostPort>`.
  - A plaintext HTTP/1 server must be listening on `127.0.0.1:<localhostPort>`, or `tsnet` will respond with HTTP `502`.
  - Because Funnel exposes the port publicly and certificates appear in public Certificate Transparency logs, expect automated internet scanner traffic.
- **Returns:**
  - `0` on success
  - `EBADF` if `sd` is not a valid `tailscale` handle
  - `-1` on error (check `tailscale_errmsg()`)

---

## 5. Diagnostics

### `int tailscale_errmsg(tailscale sd, char* buf, size_t buflen)`
Copies the error message from the last failed operation on `sd` into `buf`.
- **Behavior:** `buf` is always NUL-terminated on return (as long as `buf != NULL` and `buflen > 0`).
- **Returns:**
  - `0` on success
  - `EBADF` if `sd` is not a valid `tailscale` handle (`buf[0]` is set to `'\0'`)
  - `ERANGE` if `buflen` is too small to fit the message (`buf` is truncated and NUL-terminated at `buf[buflen - 1]`)

---

## Minimal Usage Example

```c
#include "tailscale.h"
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(void) {
    tailscale ts = tailscale_new();
    tailscale_set_hostname(ts, "my-c-service");
    tailscale_set_dir(ts, "./tsnet-state");
    tailscale_set_logfd(ts, STDERR_FILENO);

    if (tailscale_up(ts) != 0) {
        char err[256];
        tailscale_errmsg(ts, err, sizeof(err));
        fprintf(stderr, "tailscale_up failed: %s\n", err);
        tailscale_close(ts);
        return 1;
    }

    char ips[128];
    if (tailscale_getips(ts, ips, sizeof(ips)) == 0) {
        printf("Tailscale IPs: %s\n", ips);
    }

    char *status = NULL;
    if (tailscale_status_json(ts, &status) == 0) {
        printf("Status JSON: %s\n", status);
        free(status);
    }

    tailscale_listener ln;
    if (tailscale_listen(ts, "tcp", ":8080", &ln) == 0) {
        tailscale_conn conn;
        if (tailscale_accept(ln, &conn) == 0) {
            char remote[64];
            if (tailscale_getremoteaddr(ln, conn, remote, sizeof(remote)) == 0) {
                printf("Accepted connection from %s\n", remote);
            }
            write(conn, "hello tailnet\n", 14);
            close(conn);
        }
        close(ln);
    }

    tailscale_close(ts);
    return 0;
}
```
