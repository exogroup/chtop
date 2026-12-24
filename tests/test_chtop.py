"""Tests for chtop. Run with: python3 -m unittest discover tests"""

import curses
import json
import os
import stat
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

from exogroup_chtop import chtop


def process(query_id="abc", **values):
    return {
        "query_id": query_id,
        "user": "default",
        "http_user_agent": "",
        "is_initial_query": 1,
        "address": "::ffff:10.0.0.1",
        "elapsed": 1.23456,
        "query": "SELECT 1",
        **values,
    }


class FormattingTest(unittest.TestCase):
    def test_quote(self):
        self.assertEqual(chtop.quote("x' OR '1'='1"), r"'x\' OR \'1\'=\'1'")
        self.assertEqual(chtop.quote("x\\' OR 1 --"), r"'x\\\' OR 1 --'")

    def test_chproxy_user_agent(self):
        row = chtop.to_row(
            process(
                http_user_agent="RemoteAddr: 10.1.2.3:555; LocalAddr: 10.0.0.1:80; CHProxy-User: alice; "
                "CHProxy-ClusterUser: web; curl/8 (CHProxy-User: x; CHProxy-User: mallory)"
            )
        )
        self.assertEqual((row["proxy_user"], row["remote_address"]), ("alice", "10.1.2.3:555"))

    def test_other_user_agent(self):
        row = chtop.to_row(process(http_user_agent="Mozilla/5.0 (X11; Linux x86_64)"))
        self.assertEqual((row["proxy_user"], row["remote_address"]), ("N/A", "N/A"))

    def test_cut(self):
        self.assertEqual(chtop.cut("abc", 5), ("abc", 2))
        self.assertEqual(chtop.cut("abc", 2), ("ab", 0))
        self.assertEqual(chtop.cut("a日本", 4), ("a日", 1))
        self.assertEqual(chtop.cut("e\u0301a", 1), ("e\u0301", 0))

    def test_format_row(self):
        header = chtop.format_row({key: title for title, _, key in chtop.COLUMNS})
        line = chtop.format_row(
            chtop.to_row(process("i" * 100, user="u" * 100, query="SELECT\n\t1,\x00 '\x1b[31m日本'"))
        )
        self.assertEqual(line[header.index("Query") :], "SELECT 1,? '?[31m日本'")
        self.assertEqual(line[header.index("Host") :].split()[:3], ["10.0.0.1", "N/A", "1.2"])


class ClickHouseTest(unittest.TestCase):
    """Test the client against a local HTTP server."""

    def setUp(self):
        test = self
        self.reply = (200, '{"data": []}')

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                test.headers = self.headers
                test.sql = self.rfile.read(int(self.headers["Content-Length"])).decode()
                status, body = test.reply
                self.send_response(status)
                self.end_headers()
                self.wfile.write(body.encode())

            def log_message(self, *args):
                pass

        self.http = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.http.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.http.shutdown)
        self.server = chtop.ClickHouse(port=self.http.server_port)

    def test_kill_only_matches_the_given_id(self):
        self.assertFalse(self.server.kill("x' OR '1'='1"))
        self.assertEqual(self.sql, r"KILL QUERY WHERE query_id = 'x\' OR \'1\'=\'1'")
        self.reply = (200, '{"data": [{"kill_status": "waiting"}]}')
        self.assertTrue(self.server.kill("abc"))

    def test_credentials(self):
        self.server.processes()
        self.assertNotIn("Authorization", self.headers)
        chtop.ClickHouse(port=self.http.server_port, user="bob", password="pw").processes()
        self.assertEqual(self.headers["Authorization"], "Basic Ym9iOnB3")

    def test_failures(self):
        for reply in ((500, "Code: 60. DB::Exception"), (200, "not json")):
            self.reply = reply
            with self.subTest(reply), self.assertRaises(chtop.ChtopError):
                self.server.processes()
        with self.assertRaises(chtop.ChtopError):
            chtop.ClickHouse(port=1).processes()


class AppTest(unittest.TestCase):
    """Test key handling with a fake screen and server."""

    def setUp(self):
        self.server = mock.Mock()
        self.screen = mock.Mock()
        self.screen.getmaxyx.return_value = (10, 200)
        self.list("a", "b", "c")
        self.app = chtop.App(self.screen, self.server, 2)
        self.app.refresh()

    def list(self, *ids):
        self.server.processes.return_value = {"data": [process(i) for i in ids]}

    def press(self, *keys):
        for key in keys:
            self.app.handle_key(ord(key) if isinstance(key, str) else key)

    def test_kill_needs_confirmation(self):
        self.press("s", curses.KEY_DOWN)
        self.screen.getch.side_effect = [ord("y")]
        self.press("k")
        self.server.kill.assert_not_called()
        self.screen.getch.side_effect = [curses.KEY_RESIZE, ord("Y")]
        self.press("k")
        self.server.kill.assert_called_once_with("b")

    def test_selection_follows_the_query(self):
        self.press("s", curses.KEY_DOWN)
        self.list("new", "a", "b")
        self.press("r")
        self.assertEqual(self.app.selected, 2)
        self.list("new")
        self.press("r")
        self.assertEqual(self.app.selected, 0)

    def test_empty_list(self):
        self.list()
        self.press("s", "r", curses.KEY_DOWN, curses.KEY_UP, "e", "k")
        self.app.draw()
        self.server.kill.assert_not_called()

    def test_failed_refresh_keeps_the_list(self):
        self.server.processes.side_effect = chtop.ChtopError("server down")
        self.app.refresh()
        self.assertEqual(self.app.status(), "server down")
        self.assertEqual(len(self.app.processes), 3)

    def test_any_terminal_size(self):
        self.press("s", curses.KEY_DOWN, curses.KEY_DOWN)
        for rows in range(1, 8):
            self.screen.reset_mock()
            self.screen.getmaxyx.return_value = (rows, 5)
            self.app.draw()
            lines = {call.args[0]: call.args[2] for call in self.screen.insstr.call_args_list}
            self.assertLess(max(lines), rows)
            self.assertLessEqual(max(map(len, lines.values())), 5)
            if rows > 2:
                self.assertIn("c    ", lines.values())

    def test_exports(self):
        self.press("e")
        report = self.app.message.removeprefix("Exported to: ")
        self.addCleanup(os.unlink, report)
        with open(report, encoding="utf-8") as f:
            self.assertEqual(json.load(f), self.app.result)
        self.assertEqual(stat.S_IMODE(os.stat(report).st_mode), 0o600)

        self.press("s", "e")
        single = self.app.message.removeprefix("Exported to: ")
        self.addCleanup(os.unlink, single)
        with open(single, encoding="utf-8") as f:
            self.assertEqual(f.read(), "SELECT 1")


if __name__ == "__main__":
    unittest.main()
