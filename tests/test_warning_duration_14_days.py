"""Only GDE.WTF's external !варн payload requests 14-day warnings."""
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "iris.py").read_text(encoding="utf-8")
SCHEMA = (ROOT / "schema.sql").read_text(encoding="utf-8")
RELIABILITY = (ROOT / "gdewtf_reliability.py").read_text(encoding="utf-8")

class ExternalWarnDurationTests(unittest.TestCase):
    def test_external_warn_payload_requests_14_days(self):
        start = SOURCE.index('api_reason = reason or "Выдал варн"')
        end = SOURCE.index('if not data.get("ok")', start)
        body = SOURCE[start:end]
        self.assertIn('"/warn"', body)
        self.assertIn('"expires_in_days": 14', body)
        self.assertIn('await _gdewtf_write(', body)

    def test_uncertain_warn_blocks_cross_message_duplicates(self):
        block = RELIABILITY[
            RELIABILITY.index("def begin_gdewtf_operation"):
            RELIABILITY.index("def finish_gdewtf_operation")
        ]
        self.assertIn("pg_advisory_xact_lock", block)
        self.assertIn("status IN ('started', 'uncertain')", block)
        self.assertIn("interval '30 minutes'", block)
        self.assertIn("return False", block)

    def test_warn_does_not_chain_profile_read_after_post_timeout(self):
        start = SOURCE.index('api_reason = reason or "Выдал варн"')
        end = SOURCE.index('elif action in {"снятьварн"', start)
        body = SOURCE[start:end]
        self.assertIn('"/warn"', body)
        self.assertIn('"expires_in_days": 14', body)
        self.assertIn('total=7.0', body)
        self.assertNotIn('"GET", "/mod"', body)
        self.assertNotIn("confirmed_by_read_after_timeout", body)

    def test_local_telegram_warns_not_changed(self):
        # The user requested GDE.WTF API warnings, NOT local Telegram warnings.
        self.assertIn('cutoff = datetime.now(timezone.utc) - timedelta(days=7)', SOURCE)
        self.assertIn("v_cutoff timestamptz := now() - interval '7 days'", SCHEMA)

if __name__ == "__main__":
    unittest.main()
