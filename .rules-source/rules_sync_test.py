# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import importlib.util
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


RULES_SOURCE_DIR = Path(__file__).resolve().parent
if str(RULES_SOURCE_DIR) not in sys.path:
    sys.path.insert(0, str(RULES_SOURCE_DIR))

import rules_generator


def _load_generate_rules_module():
    spec = importlib.util.spec_from_file_location("generate_rules", RULES_SOURCE_DIR / "generate-rules.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generate_rules = _load_generate_rules_module()


DEFAULT_ROOT = """
---
description: root
---
# Root
"""


class RulesSyncTestCase(unittest.TestCase):
    def setUp(self):
        self.generator = rules_generator

    def git(self, repo_root: Path, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=True,
        )

    def commit_all(self, repo_root: Path, message: str):
        self.git(repo_root, "add", "-A")
        self.git(repo_root, "commit", "-qm", message)

    def make_repo(self, source_files):
        temp_dir = tempfile.TemporaryDirectory()
        repo_root = Path(temp_dir.name)
        source_dir = repo_root / ".rules-source"
        source_dir.mkdir(parents=True)
        for name, content in {"root.md": DEFAULT_ROOT, **source_files}.items():
            (source_dir / name).write_text(textwrap.dedent(content).strip() + "\n", encoding="utf-8")
        self.git(repo_root, "init", "-q")
        self.git(repo_root, "config", "user.name", "Rules Test")
        self.git(repo_root, "config", "user.email", "rules@example.com")
        return temp_dir, repo_root


class GenerateRulesSyncTest(RulesSyncTestCase):
    def test_check_fails_on_missing_generated_output(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            (repo_root / ".cursor" / "rules" / "sample-rule.mdc").unlink()

            with self.assertRaisesRegex(ValueError, "missing generated output: .cursor/rules/sample-rule.mdc"):
                self.generator.check_all(repo_root)
        finally:
            temp_dir.cleanup()

    def test_check_fails_on_out_of_sync_generated_output(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule

                    Use {{TOOL}} for navigation.
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            (repo_root / ".claude" / "rules" / "sample-rule.md").write_text("broken\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "out-of-sync generated output: .claude/rules/sample-rule.md"):
                self.generator.check_all(repo_root)
        finally:
            temp_dir.cleanup()

    def test_check_fails_on_untracked_generated_output(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            self.git(repo_root, "rm", "--cached", ".cursor/rules/sample-rule.mdc")

            with self.assertRaisesRegex(ValueError, "untracked generated output: .cursor/rules/sample-rule.mdc"):
                self.generator.check_all(repo_root)
        finally:
            temp_dir.cleanup()

    def test_check_fails_on_stale_generated_output(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            stale_cursor = repo_root / ".cursor" / "rules" / "stale-rule.mdc"
            stale_cursor.write_text("stale\n", encoding="utf-8")
            stale_claude = repo_root / ".claude" / "rules" / "stale-rule.md"
            stale_claude.write_text("stale\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "stale generated output: .cursor/rules/stale-rule.mdc"):
                self.generator.check_all(repo_root)
        finally:
            temp_dir.cleanup()

    def test_generate_all_removes_stale_outputs_after_source_rename(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)

            source_dir = repo_root / ".rules-source"
            (source_dir / "sample-rule.md").rename(source_dir / "renamed-rule.md")

            self.generator.generate_all(repo_root)

            self.assertFalse((repo_root / ".cursor" / "rules" / "sample-rule.mdc").exists())
            self.assertFalse((repo_root / ".claude" / "rules" / "sample-rule.md").exists())
            self.assertTrue((repo_root / ".cursor" / "rules" / "renamed-rule.mdc").exists())
            self.assertTrue((repo_root / ".claude" / "rules" / "renamed-rule.md").exists())
        finally:
            temp_dir.cleanup()

    def test_generate_all_repairs_stale_outputs_so_check_passes(self):
        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule
                """,
            }
        )
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            stale_cursor = repo_root / ".cursor" / "rules" / "stale-rule.mdc"
            stale_cursor.write_text("stale\n", encoding="utf-8")
            stale_claude = repo_root / ".claude" / "rules" / "stale-rule.md"
            stale_claude.write_text("stale\n", encoding="utf-8")

            self.generator.generate_all(repo_root)
            self.generator.check_all(repo_root)
        finally:
            temp_dir.cleanup()

    def test_check_allow_staged_and_symlinks(self):
        with self.assertRaises(SystemExit):
            generate_rules.parse_args(["--allow-staged"])

        parsed = generate_rules.parse_args(["--check", "--allow-staged"])
        self.assertTrue(parsed.check)
        self.assertTrue(parsed.allow_staged)

        temp_dir, repo_root = self.make_repo(
            {
                "sample-rule.md": """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule v1
                """,
            }
        )
        outside_dir = tempfile.TemporaryDirectory()
        try:
            self.generator.generate_all(repo_root)
            self.commit_all(repo_root, "baseline")

            # 1. Modified & cleanly staged generated outputs (M ): strict --check fails, --allow-staged passes.
            (repo_root / ".rules-source" / "sample-rule.md").write_text(
                textwrap.dedent(
                    """
                    ---
                    description: sample rule
                    patterns:
                      - sdk/**/*.go
                    ---
                    # Sample Rule v2
                    """
                ).strip()
                + "\n",
                encoding="utf-8",
            )
            self.generator.generate_all(repo_root)
            self.git(repo_root, "add", "-A")

            with self.assertRaisesRegex(ValueError, "modified generated output"):
                self.generator.check_all(repo_root)
            self.generator.check_all(repo_root, allow_staged=True)

            # 2. Newly generated untracked outputs fail --allow-staged without deleting anything, then pass once staged (A ).
            (repo_root / ".rules-source" / "extra-rule.md").write_text(
                textwrap.dedent(
                    """
                    ---
                    description: extra rule
                    patterns:
                      - modules/**/*.go
                    ---
                    # Extra Rule
                    """
                ).strip()
                + "\n",
                encoding="utf-8",
            )
            self.generator.generate_all(repo_root)
            extra_cursor = repo_root / ".cursor" / "rules" / "extra-rule.mdc"
            with self.assertRaisesRegex(ValueError, "untracked generated output: .cursor/rules/extra-rule.mdc"):
                self.generator.check_all(repo_root, allow_staged=True)
            self.assertTrue(extra_cursor.exists())

            self.git(repo_root, "add", "-A")
            self.generator.check_all(repo_root, allow_staged=True)

            # 2b. Staged rename of generated output (R ) passes --allow-staged.
            self.commit_all(repo_root, "with extra rule")
            (repo_root / ".rules-source" / "extra-rule.md").rename(repo_root / ".rules-source" / "renamed-rule.md")
            self.generator.generate_all(repo_root)
            self.git(repo_root, "add", "-A")
            self.generator.check_all(repo_root, allow_staged=True)
            self.commit_all(repo_root, "with renamed rule")

            # 3. Staged old content with matching worktree content (MM) fails --allow-staged.
            cursor_rule = repo_root / ".cursor" / "rules" / "sample-rule.mdc"
            expected_content = cursor_rule.read_text(encoding="utf-8")
            cursor_rule.write_text(expected_content + "\n# stale staged\n", encoding="utf-8")
            self.git(repo_root, "add", ".cursor/rules/sample-rule.mdc")
            cursor_rule.write_text(expected_content, encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "modified generated output: .cursor/rules/sample-rule.mdc"):
                self.generator.check_all(repo_root, allow_staged=True)
            self.git(repo_root, "reset", "-q", "HEAD", "--", ".cursor/rules/sample-rule.mdc")
            self.git(repo_root, "checkout", "-q", "--", ".cursor/rules/sample-rule.mdc")

            # 4. Stale untracked file in rules directory fails --allow-staged without unlinking it.
            wip_file = repo_root / ".cursor" / "rules" / "my-wip.mdc"
            wip_file.write_text("my uncommitted draft\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "stale generated output: .cursor/rules/my-wip.mdc"):
                self.generator.check_all(repo_root, allow_staged=True)
            self.assertTrue(wip_file.exists())
            wip_file.unlink()

            # 5. Symlinked generated output fails even when its target has identical content, leaving target untouched.
            outside_target = Path(outside_dir.name) / "external.mdc"
            outside_target.write_text(expected_content, encoding="utf-8")
            cursor_rule.unlink()
            cursor_rule.symlink_to(outside_target)
            self.git(repo_root, "add", ".cursor/rules/sample-rule.mdc")

            with self.assertRaisesRegex(ValueError, "symlinked generated output: .cursor/rules/sample-rule.mdc"):
                self.generator.check_all(repo_root)
            with self.assertRaisesRegex(ValueError, "symlinked generated output: .cursor/rules/sample-rule.mdc"):
                self.generator.check_all(repo_root, allow_staged=True)
            self.assertEqual(outside_target.read_text(encoding="utf-8"), expected_content)
        finally:
            outside_dir.cleanup()
            temp_dir.cleanup()


if __name__ == "__main__":
    unittest.main()
