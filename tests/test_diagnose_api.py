"""Do not leak secrets or modify remote state in API health diagnostics."""
import importlib.util
import pathlib
import socket
import unittest
from unittest.mock import patch

PATH = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "diagnose_api.py"
spec = importlib.util.spec_from_file_location("diagnose_api", PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class DiagnoseApiTests(unittest.TestCase):
    def test_bad_url_rejected(self):
        with self.assertRaises(ValueError):
            module.probe("http://localhost/api/ext", "sensitive-key")

    def test_dns_failure_does_not_disclose_key(self):
        with patch.object(socket, "getaddrinfo", side_effect=OSError("sensitive-key in error")):
            result = module.probe("https://map.gde.wtf/api/ext", "sensitive-key")
        self.assertFalse(result["checks"]["dns"]["ok"])
        self.assertNotIn("sensitive-key", str(result))

    def test_health_probe_uses_get_without_leaking_key(self):
        class Response:
            status = 200
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def read(self, n): return b'{"ok":true}'

        with patch.object(socket, "getaddrinfo", return_value=[(1,2,3,4,5)]), \
             patch.object(module, "urlopen", return_value=Response()) as urlopen:
            result = module.probe("https://map.gde.wtf/api/ext", "sensitive-key")
        self.assertTrue(result["checks"]["ping"]["ok"])
        self.assertEqual(urlopen.call_args.args[0].get_method(), "GET")
        self.assertNotIn("sensitive-key", str(result))


if __name__ == "__main__":
    unittest.main()
