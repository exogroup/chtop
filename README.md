## Overview

chtop is a top-like utility for real-time ClickHouse queries monitoring. It
aims to resemble [innotop](https://github.com/innotop/innotop).

It only needs Python 3.10 or later, without any other dependency. Contributions
are more than welcome!

## Usage

Run `chtop` on the ClickHouse server to display the currently running queries,
longest running first, updated every 2 seconds. It connects to the HTTP
interface on `127.0.0.1:8123` as the default user; see `chtop --help` to change
that. The password, if any, is read from the `CLICKHOUSE_PASSWORD` environment
variable.

The `PUser` and `RAddress` columns are the user and the client address reported
by [chproxy](https://github.com/ContentSquare/chproxy), if used.

The following keys are supported:

* `q` - exit the program
* `e` - export everything known about the listed queries as JSON, in `/tmp`
* `p` - pause or resume updates
* `s` - select a query; the list is not updated meanwhile:
  * up/down arrows - move the selection
  * `r` - update the list
  * `e` - export the full text of the selected query, in `/tmp`
  * `k` - kill the selected query, after confirmation
  * `x` - go back

## Development

Run the tests with `python3 -m unittest discover tests`.
