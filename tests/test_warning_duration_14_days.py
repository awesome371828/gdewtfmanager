"""Only GDE.WTF's external !варн payload requests 14-day warnings."""
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "iris.py").read_text(encoding="utf-8")
SCHEMA = (ROOT / "schema.sql").read_text(encoding="utf-8")

class ExternalWarnDurationTests(unittest.TestCase):
    def test_external_warn_payload_requests_14_days(self):
        start = SOURCE.index('api_reason = reason or "Выдал варн"')
        end = SOURCE.index('if not data.get("ok")', start)
        body = SOURCE[start:end]
        self.assertIn('"/warn"', body)
        self.assertIn('"expires_in_days": 14', body)
        self.assertIn('await _gdewtf_write(', body)

    def test_local_telegram_warns_not_changed(self):
        # The user requested GDE.WTF API warnings, NOT local Telegram warnings.
        self.assertIn('cutoff = datetime.now(timezone.utc) - timedelta(days=7)', SOURCE)
        self.assertIn("v_cutoff timestamptz := now() - interval '7 days'", SCHEMA)

if __name__ == "__main__":
    unittest.main()
