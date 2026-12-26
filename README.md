# druse-driver

A Crystal client driver for [Druse](https://github.com/minor-mn/druse) and Redis-compatible servers.

## Features

- TCP (`redis://`) and UNIX domain socket (`unix://`) connections
- Connection pooling (`Channel`-based, fiber-safe) with connect/read/write timeouts, checkout timeout (`checkout_timeout`), waiter limit (`max_waiters`), and pool utilization / wait-time metrics (`pool_stats`, `on_checkout`)
- Automatic single retry on stale pooled connections (`IO::Error`)
- `AUTH` (password or ACL username/password) and `SELECT` database support
- Key-prefix routing across multiple Druse / Redis endpoints (`prefix_urls`), including cross-endpoint `MGET` / `DEL` fanning out and `ping_all!` / `ping_all?`
- Typed helpers for String, Hash, Set, Sorted Set, Key, and `SCAN` commands

## Installation

Add the dependency to your `shard.yml`:

```yaml
dependencies:
  druse-driver:
    github: minor-mn/druse-driver
```

## Usage

```crystal
require "druse-driver"

client = DruseDriver::Client.new(
  "unix:///var/run/druse.sock",
  pool_size: 8,
  timeout: 5.seconds,
  checkout_timeout: 1.second,
  max_waiters: 32, # defaults to pool_size * 4; pass nil for unlimited
  prefix_urls: {
    "vuln:" => "unix:///var/run/druse-vuln.sock",
  },
  on_checkout: ->(event : DruseDriver::CheckoutEvent) {
    # observe event.wait_time, event.in_use, event.waiters, event.exhausted_reason
  },
)

client.ping_all!
client.set("greeting", "hello")
puts client.get("greeting") # => "hello"
puts client.pool_stats      # => Array(DruseDriver::PoolStats)
client.close
```

When a pool is exhausted (either `checkout_timeout` elapses or `max_waiters` is reached), `DruseDriver::PoolExhaustedError` is raised so callers (e.g. HTTP servers) can map it directly to `503 Service Unavailable`.

Percent-encode special characters in URL credentials. In particular, write `+` as `%2B`, because a bare `+` is decoded as a space.

## Development

```bash
crystal spec
```
