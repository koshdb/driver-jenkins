# Jenkins driver for Kosh

Browse [Jenkins](https://www.jenkins.io/doc/book/using/remote-access-api/) from [Kosh](https://github.com/koshdb/kosh) using a read-only Rust worker.

## Connect

Enter the server host, then its context path if needed. For a server at `https://ci.example.org/jenkins`, set the host to `ci.example.org` and the context to `/jenkins`. Enter your username and an API token in the password field. The default HTTPS port is 443. Use a certificate trusted by your system. The driver rejects redirects and allows unencrypted HTTP only on loopback with TLS explicitly disabled.

Open a resource in the explorer to page through results, or run a console command.

| Command | Result |
| --- | --- |
| `LIST jobs` | Top-level jobs with color and last build number and result when available |
| `LIST queue` | Queue item ID, task, blocked and stuck status |

Connecting checks the server mode. Job and queue requests select specific fields and a range, with one extra entry to detect the next page. The worker never starts builds, retrieves console logs or requests build parameters.

The profile shares a single HTTP client across tabs. Reads run one at a time. Each response is limited to 2 MiB and each page to 500 rows. Reduce the page size if a response is too large. After two minutes of inactivity the default settings release the client. Change `browser_idle_secs` in the connection options to adjust that interval.

## Develop

Use stable Rust and the checked-in lockfile. The [resource adapter](src/service_driver/resources/jenkins.rs) is the source shared with [Kosh drivers](https://github.com/koshdb/drivers). The executable speaks the Kosh driver protocol over standard input and output.

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
```

Tests run the worker with a private loopback server, temporary ports and synthetic responses. They need no Jenkins account. The driver is licensed under [Apache 2.0](LICENSE).
