#!/usr/bin/env python3
"""Simple top-like utility for ClickHouse."""

#
# Copyright 2020 EXADS
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
#

import argparse
import base64
import contextlib
import curses
import http.client
import json
import os
import re
import sys
import tempfile
import time
import unicodedata
import uuid
from urllib.parse import urlencode

QUERY_TIMEOUT = 10  # seconds
MISSING = "N/A"

# (title, width, key in the dict returned by to_row); the last column takes the remaining space
COLUMNS = (
    ("ID", 36, "query_id"),
    ("User", 13, "user"),
    ("PUser", 10, "proxy_user"),
    ("Initial?", 8, "is_initial_query"),
    ("Host", 25, "address"),
    ("RAddress", 21, "remote_address"),
    ("Time", 9, "elapsed"),
    ("Query", None, "query"),
)

MAIN_HELP = "[q]: quit; [e]: export report; [p]: (un)pause updates; [s]: select a query; [?]: display this message"
SELECT_HELP = "[up/down arrows]: navigate; [r]: manual refresh; [e]: export selected; [k]: kill; [x]: return; [q]: quit"


class ChtopError(Exception):
    """An expected failure, reported in the status line instead of ending the program."""


class ClickHouse:
    """Minimal client for the ClickHouse HTTP interface."""

    def __init__(self, host="127.0.0.1", port=8123, user=None, password=None):
        self.host = host
        self.port = port
        self.headers = {"User-Agent": "chtop"}
        if user or password:
            credentials = f"{user or 'default'}:{password or ''}".encode()
            self.headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode()

    def query(self, sql, query_id=None):
        """Run a query and return its decoded JSON result."""

        path = "/?" + urlencode({"query_id": query_id or uuid.uuid4(), "default_format": "JSON"})
        connection = http.client.HTTPConnection(self.host, self.port, timeout=QUERY_TIMEOUT)
        try:
            connection.request("POST", path, body=sql.encode(), headers=self.headers)
            response = connection.getresponse()
            body = response.read().decode(errors="replace")
        except (OSError, http.client.HTTPException) as e:
            raise ChtopError(f"Cannot query {self.host}:{self.port}: {e}") from e
        finally:
            connection.close()

        if response.status != 200:
            raise ChtopError(f"ClickHouse error: {body.strip() or response.reason}")
        try:
            return json.loads(body)
        except ValueError as e:
            raise ChtopError(f"Unexpected response from {self.host}:{self.port}: {e}") from e

    def processes(self):
        """Return the running queries, longest running first, without the one used to list them."""

        query_id = str(uuid.uuid4())
        return self.query(
            f"SELECT * FROM system.processes WHERE query_id != {quote(query_id)} ORDER BY elapsed DESC",
            query_id,
        )

    def kill(self, query_id):
        """Ask ClickHouse to kill a query; return False if it was no longer running."""

        return bool(self.query(f"KILL QUERY WHERE query_id = {quote(query_id)}")["data"])


def quote(value):
    """Quote a string as a ClickHouse literal."""

    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def parse_user_agent(user_agent):
    """Extract the "Key: value" pairs that chproxy prepends to the user agent."""

    values = {}
    for part in user_agent.split(";"):
        key, separator, value = part.partition(":")
        if separator:
            # The client's own user agent comes last, so it must not override what chproxy set
            values.setdefault(key.strip(), value.strip())
    return values


def printable(value):
    """Make a value safe to display on a single terminal line."""

    return "".join(c if c.isprintable() else "?" for c in " ".join(str(value).split()))


def cut(text, width):
    """Cut a text to the given number of terminal cells, and return it with the cells left."""

    for i, char in enumerate(text):
        cells = 0 if unicodedata.combining(char) else 2 if unicodedata.east_asian_width(char) in "FW" else 1
        if cells > width:
            return text[:i], width
        width -= cells
    return text, width


def to_row(process):
    """Convert an entry of system.processes to the values displayed."""

    proxy = parse_user_agent(process["http_user_agent"])
    return {
        **process,
        "proxy_user": proxy.get("CHProxy-User", MISSING),
        "remote_address": proxy.get("RemoteAddr", MISSING),
        "address": re.sub("^::ffff:", "", process["address"]),
        "elapsed": f"{process['elapsed']:.1f}",
    }


def format_row(row):
    """Lay out a row; values too long for their column are cut so that the others stay aligned."""

    cells = []
    for _, width, key in COLUMNS:
        cell = printable(row[key])
        if width is not None:
            cell, left = cut(cell, width)
            cell += " " * left
        cells.append(cell)
    return "  ".join(cells)


def export(content, suffix):
    """Write content to a new file only readable by the current user, and return its name."""

    prefix = time.strftime("chtop_export_%Y%m%d-%H%M%S_")
    try:
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", prefix=prefix, suffix=suffix, dir="/tmp", delete=False
        ) as f:
            f.write(content)
    except OSError as e:
        raise ChtopError(f"Export failed: {e}") from e
    return f.name


class App:
    """The user interface: a list of queries and a status line."""

    def __init__(self, screen, server, interval):
        self.screen = screen
        self.server = server
        self.interval = interval

        self.result = {"data": []}  # latest response, as received
        self.next_refresh = 0.0
        self.error = None  # set while refreshing fails
        self.message = None  # outcome of the last action, until the next key press

        self.running = True
        self.paused = False
        self.selecting = False
        self.selected = 0

    @property
    def processes(self):
        """Queries currently listed."""

        return self.result["data"]

    def refresh(self):
        """Fetch the running queries, keeping the same one selected if it is still there."""

        current = self.processes[self.selected]["query_id"] if self.processes else None
        try:
            self.result = self.server.processes()
            self.error = None
        except ChtopError as e:
            self.error = str(e)
        self.next_refresh = time.monotonic() + self.interval

        ids = [p["query_id"] for p in self.processes]
        if current in ids:
            self.selected = ids.index(current)
        else:
            self.selected = max(0, min(self.selected, len(ids) - 1))

    def status(self):
        """Text of the status line."""

        if self.message or self.error:
            return self.message or self.error
        if self.selecting:
            return SELECT_HELP
        return ("PAUSED  " if self.paused else "") + MAIN_HELP

    def draw(self):
        """Draw the whole screen."""

        rows, _ = self.screen.getmaxyx()
        highlight = curses.A_REVERSE | curses.A_BOLD
        height = max(0, rows - 2)
        offset = 0
        if self.selecting:  # keep the selected query in the middle, unless near either end
            offset = max(0, min(self.selected - height // 2, len(self.processes) - height))

        self.screen.erase()
        header = format_row({key: title for title, _, key in COLUMNS})
        self.put(0, header, 0 if self.selecting else highlight)
        for line, process in enumerate(self.processes[offset : offset + height]):
            is_selected = self.selecting and offset + line == self.selected
            self.put(line + 1, format_row(to_row(process)), highlight if is_selected else 0)

        status = self.status()
        if len(self.processes) > height:
            status = f"{offset + 1}-{offset + height} of {len(self.processes)}  {status}"
        if rows > 1:
            self.put(rows - 1, printable(status))
        self.screen.refresh()

    def put(self, line, text, attributes=0):
        """Write a line; unlike addstr, insstr does not fail when it reaches the last cell."""

        text, _ = cut(text, self.screen.getmaxyx()[1])
        self.screen.insstr(line, 0, text, attributes)

    def confirm(self, question):
        """Ask for confirmation in the status line."""

        self.message = f"{question} [Type upper case Y to confirm, any other key to cancel]"
        self.screen.timeout(-1)
        key = curses.KEY_RESIZE
        while key == curses.KEY_RESIZE:
            self.draw()
            key = self.screen.getch()
        return key == ord("Y")

    def kill_selected(self):
        """Kill the selected query, after confirmation."""

        query_id = self.processes[self.selected]["query_id"]
        if not self.confirm(f"Kill {query_id}?"):
            self.message = "Cancelled."
            return
        if self.server.kill(query_id):
            self.message = f"Asked ClickHouse to kill {query_id}"
        else:
            self.message = f"{query_id} is not running anymore"
        self.refresh()

    def handle_key(self, key):
        """React to a key press."""

        self.message = None
        if key == ord("q"):
            self.running = False
        elif self.selecting:
            self.handle_select_key(key)
        elif key == ord("e"):
            self.message = "Exported to: " + export(json.dumps(self.result, indent=8), ".json")
        elif key == ord("p"):
            self.paused = not self.paused
            self.message = "Updates paused" if self.paused else "Updates resumed"
        elif key == ord("s"):
            self.selecting = True
            self.selected = 0

    def handle_select_key(self, key):
        """React to a key press while selecting a query."""

        if key == ord("x"):
            self.selecting = False
        elif key == ord("r"):
            self.refresh()
        elif not self.processes:
            return
        elif key == curses.KEY_UP:
            self.selected = max(0, self.selected - 1)
        elif key == curses.KEY_DOWN:
            self.selected = min(len(self.processes) - 1, self.selected + 1)
        elif key == ord("e"):
            self.message = "Exported to: " + export(self.processes[self.selected]["query"], ".sql")
        elif key == ord("k"):
            self.kill_selected()

    def run(self):
        """Refresh and react to keys until the user quits."""

        while self.running:
            # The list doesn't move while selecting, so that the wrong query can't be killed
            live = not self.paused and not self.selecting
            if live and time.monotonic() >= self.next_refresh:
                self.refresh()
            self.draw()

            wait = max(0, self.next_refresh - time.monotonic())
            self.screen.timeout(int(wait * 1000) + 1 if live else -1)
            key = self.screen.getch()
            if key in (-1, curses.KEY_RESIZE):
                continue
            try:
                self.handle_key(key)
            except ChtopError as e:
                self.message = str(e)


def parse_args(argv=None):
    """Parse the command line."""

    def positive(value):
        number = float(value)
        if not 0 < number <= 3600:
            raise ValueError
        return number

    parser = argparse.ArgumentParser(
        prog="chtop",
        description=__doc__,
        epilog="The password, if any, is read from the CLICKHOUSE_PASSWORD environment variable.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="ClickHouse server (default: %(default)s)")
    parser.add_argument("--port", type=int, default=8123, help="HTTP port (default: %(default)s)")
    parser.add_argument("--user", help="ClickHouse user (default: the server's default user)")
    parser.add_argument("--interval", type=positive, default=2, help="seconds between updates (default: %(default)s)")
    return parser.parse_args(argv)


def main():
    """Program entry point."""

    args = parse_args()
    server = ClickHouse(args.host, args.port, args.user, os.environ.get("CLICKHOUSE_PASSWORD"))

    def start(screen):
        with contextlib.suppress(curses.error):  # not supported by every terminal
            curses.use_default_colors()
        with contextlib.suppress(curses.error):
            curses.curs_set(0)
        App(screen, server, args.interval).run()

    try:
        curses.wrapper(start)
    except KeyboardInterrupt:
        pass
    except curses.error as e:
        sys.exit(f"chtop: cannot use this terminal: {e}")


if __name__ == "__main__":
    main()
