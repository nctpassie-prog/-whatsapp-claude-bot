"""Fixes from the 15 Dec 2026 audit of 1-15 Dec customer chats.
Run: python -m unittest discover -s tests"""
import os
import sys
import tempfile
import time
import unittest
from contextlib import closing
from datetime import timedelta

_TMP = tempfile.mkdtemp()
os.environ["DB_PATH"] = os.path.join(_TMP, "test.db")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import app  # noqa: E402


def _say(user, role, text, ago):
    with closing(app.db()) as c:
        c.execute("INSERT INTO messages (wa_user, role, content, ts) VALUES (?,?,?,?)",
                  (user, role, text, time.time() - ago))
        c.commit()


def _weekday_ahead(wd):
    d = app.now_local().date() + timedelta(days=2)
    while d.weekday() != wd:
        d += timedelta(days=1)
    return d


def _ord(n):
    return f"{n}{'th' if 11 <= n % 100 <= 13 else {1: 'st', 2: 'nd', 3: 'rd'}.get(n % 10, 'th')}"


class ElectricCarIsNotAnElectricalFault(unittest.TestCase):
    def test_electric_car(self):
        # John 202D24357: worn ball joint on an electric Nissan Leaf was sent to 5 January
        self.assertFalse(app.is_hard_job("It is an electric nissan leaf, failed NCT on a worn ball joint"))
        self.assertFalse(app.is_hard_job("service on my electric car"))

    def test_real_electrical_work_stays_hard(self):
        self.assertTrue(app.is_hard_job("electrical fault, airbag light on"))
        self.assertTrue(app.is_hard_job("electric windows not working"))
        self.assertTrue(app.is_hard_job("electrics keep cutting out"))


class StaffAgreedDay(unittest.TestCase):
    def test_short_yes_to_customers_day(self):
        # Skoda 211D5850: "can I book a repair for Monday 14th December?" - "Hi" - "Sure we can do"
        user = "353800000001"
        mon = _weekday_ahead(0)
        _say(user, "user", f"Hello, can I book a repair for Monday {_ord(mon.day)} {mon:%B}?", 600)
        _say(user, "staff", "Hi", 560)
        _say(user, "staff", "Sure we can do", 550)
        _say(user, "user", "Thank you", 500)
        self.assertTrue(app._staff_agreed_day(user, mon.isoformat()))
        self.assertFalse(app._staff_agreed_day(user, (mon + timedelta(days=1)).isoformat()))

    def test_colleague_names_the_day(self):
        user = "353800000002"
        wed = _weekday_ahead(2)
        _say(user, "user", "Any chance this week?", 900)
        _say(user, "staff", f"Can do {_ord(wed.day)}", 800)
        self.assertTrue(app._staff_agreed_day(user, wed.isoformat()))

    def test_no_colleague_no_agreement(self):
        user = "353800000003"
        mon = _weekday_ahead(0)
        _say(user, "user", f"Can I come Monday {_ord(mon.day)} {mon:%B}?", 600)
        _say(user, "assistant", "Sure, Monday works", 590)
        self.assertFalse(app._staff_agreed_day(user, mon.isoformat()))

    def test_switch_off(self):
        user = "353800000004"
        wed = _weekday_ahead(2)
        _say(user, "staff", f"Can do {_ord(wed.day)}", 800)
        old = app.STAFF_AGREED_DAY
        app.STAFF_AGREED_DAY = False
        try:
            self.assertFalse(app._staff_agreed_day(user, wed.isoformat()))
        finally:
            app.STAFF_AGREED_DAY = old


class NoSameRefusalTwice(unittest.TestCase):
    def test_bot_just_said(self):
        user = "353800000005"
        line = "Sorry — for this kind of work, the nearest free day I have is Monday 21 December. 🙏 Would that suit?"
        _say(user, "assistant", line, 100)
        _say(user, "user", "No 17", 50)
        self.assertTrue(app._bot_just_said(user, line.replace(" ", "  ")))
        self.assertFalse(app._bot_just_said(user, "Something else"))


class GuardEndToEnd(unittest.TestCase):
    """guard_day_proposal with the diary stubbed as 'hard-full' everywhere."""

    def setUp(self):
        self._saved = (app.day_full_reason, app.next_day_for_job, app.alert_owner, app.before_open_date)
        app.day_full_reason = lambda d, need="": "hard"
        app.next_day_for_job = lambda need="", **k: "Monday 21 December"
        app.before_open_date = lambda d: False
        self.alerts = []
        app.alert_owner = lambda *a, **k: self.alerts.append(a)

    def tearDown(self):
        app.day_full_reason, app.next_day_for_job, app.alert_owner, app.before_open_date = self._saved

    def _offer(self, d):
        return f"The earliest I can book you in is {d:%A} {d.day} {d:%B} — shall I book that?"

    def test_first_refusal_then_handover(self):
        user = "353800000006"
        thu = _weekday_ahead(3)
        _say(user, "user", "check turbo pipes for leaks", 300)
        first = app.guard_day_proposal(user, self._offer(thu))
        self.assertIn("nearest free day", first)
        self.assertEqual(self.alerts, [])
        _say(user, "assistant", first, 200)
        _say(user, "user", f"No {thu.day}", 100)
        second = app.guard_day_proposal(user, self._offer(thu))
        self.assertNotIn("nearest free day", second)
        self.assertIn("asked the team", second)
        self.assertEqual(len(self.alerts), 1)

    def test_colleague_agreed_day_is_not_refused(self):
        user = "353800000007"
        thu = _weekday_ahead(3)
        _say(user, "user", "check turbo pipes for leaks", 300)
        _say(user, "staff", f"Can do {_ord(thu.day)}", 250)
        _say(user, "user", "great", 200)
        offer = self._offer(thu)
        self.assertEqual(app.guard_day_proposal(user, offer), offer)

    def test_urgent_hard_job_asks_the_team(self):
        user = "353800000008"
        thu = _weekday_ahead(3)
        _say(user, "user", "turbo making noise, need it asap please", 100)
        out = app.guard_day_proposal(user, self._offer(thu))
        self.assertIn("nearest free day", out)
        self.assertIn("asked the team", out)
        self.assertEqual(len(self.alerts), 1)


if __name__ == "__main__":
    unittest.main()
