"""Ensure every test/runtime file required by the image is copied into it."""
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class DockerBuildInputsTests(unittest.TestCase):
    def test_dockerfile_copies_diagnostic_scripts(self):
        dockerfile = (ROOT / "Dockerfile").read_text()
        self.assertIn("COPY scripts ./scripts", dockerfile)
        self.assertIn("scripts/diagnose_api.py", dockerfile)
        self.assertTrue((ROOT / "scripts" / "diagnose_api.py").is_file())

    def test_dockerignore_does_not_exclude_scripts(self):
        rules = [line.strip() for line in (ROOT / ".dockerignore").read_text().splitlines()]
        self.assertNotIn("scripts", rules)
        self.assertNotIn("scripts/", rules)


if __name__ == "__main__":
    unittest.main()
