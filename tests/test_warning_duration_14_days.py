"""Regression checks for 14-day warnings and preservation of old warnings."""
import ast
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "iris.py").read_text(encoding="utf-8")
SCHEMA = (ROOT / "schema.sql").read_text(encoding="utf-8")


class WarningDurationTests(unittest.TestCase):
    def test_warning_rpc_explicitly_sets_14_days(self):
        func = SCHEMA.split("create or replace function public.pear_issue_warning(", 1)[1].split("$$;", 1)[0]
        self.assertIn("expires_in_days=14", func)
        self.assertIn("'duration_days', 14", func)
        self.assertIn("created_at >= v_cutoff", func)
        self.assertIn("now() - interval '14 days'", func)
        self.assertIn("else 7", func)

    def test_legacy_warns_keep_original_duration(self):
        source = SOURCE[SOURCE.index("def _warn_expiration_days"):SOURCE.index("def _clean_warning_reason")]
        self.assertIn('return 14 if re.search', source)
        self.assertIn('else 7', source)
        self.assertIn('timedelta(days=_warn_expiration_days(details))', SOURCE)

    def test_new_warning_is_not_issued_before_schema_migration(self):
        body = SOURCE[SOURCE.index("async def warn_cmd"):SOURCE.index('@router.message(Command("unwarn")')]
        self.assertLess(body.index('if not _WARN_DURATION_SCHEMA_READY:'), body.index('db.rpc("pear_issue_warning"'))
        self.assertIn('result.get("duration_days") != _WARN_DURATION_DAYS', body)
        self.assertIn('Варн действует 14 дней', body)

    def test_external_warn_payload_requests_fourteen_days(self):
        start = SOURCE.index('api_reason = reason or "Выдал варн"')
        end = SOURCE.index('if not data.get("ok")', start)
        self.assertIn('"expires_in_days": 14', SOURCE[start:end])

    def test_sql_migration_is_scoped_to_warning_function(self):
        source = SOURCE[SOURCE.index("def _ensure_warn_duration_schema"):SOURCE.index("def _warn_expiration_days")]
        self.assertIn("cur.execute(match.group(0))", source)
        self.assertIn("pg_get_functiondef", source)
        self.assertNotIn("cur.execute(schema_source)", source)


if __name__ == "__main__":
    unittest.main()
