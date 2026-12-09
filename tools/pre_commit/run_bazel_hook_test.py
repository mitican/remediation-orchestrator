#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests for tools/pre_commit/run_bazel_hook.py and .pre-commit-config.yaml."""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml

import run_bazel_hook


def _committed_pre_commit_config() -> Path:
    try:
        from python.runfiles import runfiles

        path = runfiles.Create().Rlocation("_main/.pre-commit-config.yaml")
    except ImportError:
        path = None
    return Path(path or Path(__file__).resolve().parents[2] / ".pre-commit-config.yaml")


def _clean_git_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.pop("PRE_COMMIT_FROM_REF", None)
    env.pop("PRE_COMMIT_TO_REF", None)
    if extra:
        env.update(extra)
    return env


class PreCommitConfigTest(unittest.TestCase):
    def test_pre_commit_config_matches_hook_specs(self) -> None:
        config_path = _committed_pre_commit_config()
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

        repos = config["repos"]
        self.assertEqual(len(repos), 1)
        self.assertEqual(repos[0]["repo"], "local")

        hooks = repos[0]["hooks"]
        hook_ids = [hook["id"] for hook in hooks]
        expected_order = [
            "guardwords",
            "go-mod-tidy",
            "bazel-mod-tidy",
            "gazelle",
            "format",
            "rules-generator",
        ]
        self.assertEqual(hook_ids, expected_order)

        by_id = {hook["id"]: hook for hook in hooks}

        guardwords = by_id["guardwords"]
        self.assertEqual(
            guardwords["entry"],
            "python3 -I .github/guardwords/guardwords_scan.py --staged --public-tree --skip-if-policy-unavailable",
        )
        self.assertEqual(guardwords["language"], "system")
        self.assertIs(guardwords["pass_filenames"], False)
        self.assertIs(guardwords["always_run"], True)
        self.assertIs(guardwords["verbose"], True)

        bazel_hooks = ["go-mod-tidy", "bazel-mod-tidy", "gazelle", "format", "rules-generator"]
        self.assertEqual(set(run_bazel_hook.HOOK_SPECS.keys()), set(bazel_hooks))

        for hook_id in bazel_hooks:
            hook = by_id[hook_id]
            spec = run_bazel_hook.HOOK_SPECS[hook_id]
            self.assertEqual(hook["language"], "system", hook_id)

            if hook_id == "gazelle":
                self.assertEqual(
                    hook["entry"],
                    "python3 -I tools/pre_commit/run_bazel_hook.py gazelle",
                )
                self.assertIs(hook["pass_filenames"], False)
                self.assertIs(hook["always_run"], True)
                self.assertNotIn("files", hook)
            else:
                self.assertEqual(
                    hook["entry"],
                    f"python3 -I tools/pre_commit/run_bazel_hook.py {hook_id} --",
                )
                self.assertIs(hook.get("pass_filenames", True), True, hook_id)
                self.assertIs(hook["require_serial"], True, hook_id)

                if hook_id == "format":
                    self.assertIs(hook.get("always_run", False), False)
                    self.assertNotIn("files", hook)
                else:
                    self.assertIs(hook["always_run"], True, hook_id)
                    self.assertEqual(hook["files"], spec.files_regex, hook_id)

        rules_regex = by_id["rules-generator"]["files"]
        self.assertEqual(rules_regex, r"^\.rules-source/")
        for matching_path in (
            ".rules-source/rules_generator.py",
            ".rules-source/BUILD.bazel",
            ".rules-source/requirements_lock.txt",
            ".rules-source/base.md",
            ".rules-source/skills/example/SKILL.md",
        ):
            self.assertIsNotNone(re.search(rules_regex, matching_path), matching_path)


class RunBazelHookTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self.log_file = self.root / "bazel_invocations.jsonl"
        self.git_env = _clean_git_env()

        self._git("init", "-q", "-b", "main")
        self._git("config", "user.name", "Test User")
        self._git("config", "user.email", "test@example.org")
        self._git("config", "commit.gpgsign", "false")

    def _git(self, *args: str) -> str:
        result = subprocess.run(
            ["git", "-C", str(self.repo), *args],
            env=self.git_env,
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout

    def _write_repo_file(self, rel_path: str, content: str = "content\n") -> Path:
        target = self.repo / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        return target

    def _install_fake_executable(
        self,
        name: str,
        *,
        exit_code: int = 0,
        create_files: list[str] | None = None,
        bin_dir: Path | None = None,
    ) -> Path:
        target_dir = bin_dir or self.bin_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        py_script = target_dir / f".{name}_impl.py"
        create_list = create_files or []
        py_script.write_text(
            textwrap.dedent(
                f"""\
                import json
                import os
                import sys
                from pathlib import Path

                log_path = Path({str(self.log_file)!r})
                with log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps({{"exe": {name!r}, "argv": sys.argv[1:], "cwd": os.getcwd()}}) + "\\n")

                for rel in {create_list!r}:
                    dest = Path(rel)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_text("# generated\\n", encoding="utf-8")

                sys.exit({exit_code})
                """
            ),
            encoding="utf-8",
        )
        script = target_dir / name
        script.write_text(
            f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(py_script))} "$@"\n',
            encoding="utf-8",
        )
        script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        return script

    def _invocations(self) -> list[dict[str, object]]:
        if not self.log_file.exists():
            return []
        return [json.loads(line) for line in self.log_file.read_text(encoding="utf-8").splitlines() if line]

    def _clear_invocations(self) -> None:
        if self.log_file.exists():
            self.log_file.unlink()

    def _run_main(
        self,
        argv: list[str],
        *,
        bin_dir: Path | None = None,
        extra_env: dict[str, str] | None = None,
        repo_root: Path | None = None,
    ) -> tuple[int, str, str]:
        path_dir = bin_dir if bin_dir is not None else self.bin_dir
        env = _clean_git_env(
            {
                "PATH": f"{path_dir}{os.pathsep}{os.environ.get('PATH', '')}" if str(path_dir) else "",
                **(extra_env or {}),
            }
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            rc = run_bazel_hook.main(argv, repo_root=repo_root or self.repo, env=env)
        return rc, stdout.getvalue(), stderr.getvalue()

    def test_format_forwards_filenames_after_double_dash(self) -> None:
        self._install_fake_executable("bazelisk")

        rc, _out, err = self._run_main(["format", "--", "a.go", "-leading-dash.go", "--double-dash.py"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(
            self._invocations(),
            [
                {
                    "exe": "bazelisk",
                    "argv": ["run", "//tools/format", "--", "a.go", "-leading-dash.go", "--double-dash.py"],
                    "cwd": str(self.repo.resolve()),
                }
            ],
        )

        self._clear_invocations()
        rc_empty, _out, err_empty = self._run_main(["format", "--"])
        self.assertEqual(rc_empty, 0, err_empty)
        self.assertEqual(self._invocations(), [])

    def test_bazel_executable_resolution_and_exit_propagation(self) -> None:
        # Both bazelisk and bazel present: bazelisk wins.
        both_dir = self.root / "bin_both"
        self._install_fake_executable("bazelisk", bin_dir=both_dir)
        self._install_fake_executable("bazel", bin_dir=both_dir)
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=both_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual([call["exe"] for call in self._invocations()], ["bazelisk"])

        # Only bazel present: falls back to bazel.
        self._clear_invocations()
        bazel_only_dir = self.root / "bin_bazel_only"
        self._install_fake_executable("bazel", bin_dir=bazel_only_dir)
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=bazel_only_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual([call["exe"] for call in self._invocations()], ["bazel"])

        # Neither present: fails non-zero with install hint.
        self._clear_invocations()
        empty_dir = self.root / "bin_empty"
        empty_dir.mkdir()
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=empty_dir, extra_env={"PATH": str(empty_dir)})
        self.assertNotEqual(rc, 0)
        self.assertIn("bazelisk", err)
        self.assertIn("bazel", err)
        self.assertEqual(self._invocations(), [])

        # Non-zero exit code from Bazel is propagated without masking (even on untracked-checked hooks).
        self._clear_invocations()
        failing_dir = self.root / "bin_fail"
        self._install_fake_executable("bazelisk", exit_code=42, bin_dir=failing_dir)
        rc, _out, _err = self._run_main(["gazelle"], bin_dir=failing_dir)
        self.assertEqual(rc, 42)

    def test_gazelle_untracked_detection_first_and_retry(self) -> None:
        # Commit an initial file whose name starts with "?? " so a staged rename exercises -z pair parsing.
        self._write_repo_file("?? rename-source.txt", "original\n")
        self._write_repo_file("go.mod", "module example.com/test\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")

        # Stage a rename of the "?? "-prefixed file and a new Go file in pkg/newpkg/.
        self._git("mv", "?? rename-source.txt", "renamed.txt")
        self._write_repo_file("pkg/newpkg/foo.go", "package newpkg\n")
        self._git("add", "pkg/newpkg/foo.go")

        # Pre-existing unrelated untracked files (including BUILD.bazel in an untracked-only directory).
        self._write_repo_file("scratch.txt", "notes\n")
        self._write_repo_file("untracked_dir/BUILD.bazel", "# unrelated\n")

        # First attempt: fake bazelisk creates pkg/newpkg/BUILD.bazel and exits 0.
        self._install_fake_executable("bazelisk", create_files=["pkg/newpkg/BUILD.bazel"])
        rc1, _out1, err1 = self._run_main(["gazelle"])
        self.assertEqual(rc1, 1)
        self.assertIn("pkg/newpkg/BUILD.bazel", err1)
        self.assertIn("git add", err1)
        self.assertNotIn("scratch.txt", err1)
        self.assertNotIn("untracked_dir/BUILD.bazel", err1)
        self.assertNotIn("rename-source.txt", err1)

        # Retry attempt without staging pkg/newpkg/BUILD.bazel: bazelisk makes no new files,
        # yet owned-output retry detection still fails because pkg/newpkg/ has a staged file.
        self._install_fake_executable("bazelisk", create_files=[])
        rc2, _out2, err2 = self._run_main(["gazelle"])
        self.assertEqual(rc2, 1)
        self.assertIn("pkg/newpkg/BUILD.bazel", err2)
        self.assertIn("git add", err2)
        self.assertNotIn("scratch.txt", err2)
        self.assertNotIn("untracked_dir/BUILD.bazel", err2)
        self.assertNotIn("rename-source.txt", err2)

        # Stage pkg/newpkg/BUILD.bazel: hook now passes while ignoring unrelated untracked files.
        self._git("add", "pkg/newpkg/BUILD.bazel")
        rc3, _out3, err3 = self._run_main(["gazelle"])
        self.assertEqual(rc3, 0, err3)

    def test_rules_generator_untracked_detection_first_and_retry(self) -> None:
        self._write_repo_file("README.md", "hello\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")

        # Pre-existing unrelated untracked files, including non-owned files in rules directories.
        self._write_repo_file("notes.tmp", "scratch\n")
        self._write_repo_file(".cursor/rules/not-a-rule.txt", "scratch\n")
        self._write_repo_file(".claude/rules/not-a-rule.txt", "scratch\n")

        self._write_repo_file(".rules-source/new_rule.md", "# Rule\n")
        self._git("add", ".rules-source/new_rule.md")

        owned_outputs = [
            "AGENTS.md",
            ".cursor/rules/new_rule.mdc",
            ".claude/rules/new_rule.md",
            ".claude/skills/my-skill/SKILL.md",
            ".agents/skills/my-skill/SKILL.md",
        ]

        # First attempt creates all five owned outputs.
        self._install_fake_executable("bazelisk", create_files=owned_outputs)
        rc1, _out1, err1 = self._run_main(["rules-generator", "--", ".rules-source/new_rule.md"])
        self.assertEqual(rc1, 1)
        self.assertIn("git add", err1)
        for path in owned_outputs:
            self.assertIn(path, err1)
        self.assertNotIn("notes.tmp", err1)
        self.assertNotIn("not-a-rule.txt", err1)

        # Retry attempt without staging generated outputs still fails.
        self._install_fake_executable("bazelisk", create_files=[])
        rc2, _out2, err2 = self._run_main(["rules-generator", "--", ".rules-source/new_rule.md"])
        self.assertEqual(rc2, 1)
        self.assertIn("git add", err2)
        for path in owned_outputs:
            self.assertIn(path, err2)
        self.assertNotIn("notes.tmp", err2)
        self.assertNotIn("not-a-rule.txt", err2)

        # Stage all generated outputs: hook passes while ignoring unrelated untracked files.
        self._git("add", *owned_outputs)
        rc3, _out3, err3 = self._run_main(["rules-generator", "--", ".rules-source/new_rule.md"])
        self.assertEqual(rc3, 0, err3)

    def test_deletion_only_triggering_staged_and_ref_range(self) -> None:
        self._install_fake_executable("bazelisk")

        self._write_repo_file("README.md", "readme\n")
        self._write_repo_file("go.mod", "module example.com/test\n")
        self._write_repo_file("MODULE.bazel", 'module(name = "test")\n')
        self._write_repo_file("pkg/deleted.go", "package pkg\n")
        self._write_repo_file(".rules-source/old.md", "# old\n")
        self._write_repo_file(".rules-source/moved.md", "# moved\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")
        base_sha = self._git("rev-parse", "HEAD").strip()

        # 1. Passing filenames runs Bazel immediately without forwarding filenames.
        for hook_id, filename, expected_args in (
            ("go-mod-tidy", "pkg/deleted.go", ["run", "@rules_go//go", "--", "mod", "tidy"]),
            ("bazel-mod-tidy", "MODULE.bazel", ["mod", "tidy"]),
            ("rules-generator", ".rules-source/old.md", ["run", "//.rules-source:generate-rules"]),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--", filename])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual([call["argv"] for call in self._invocations()], [expected_args], hook_id)

        # 2. Zero filenames with staged deletion of unrelated file: none of the filtered hooks run.
        self._git("rm", "-q", "README.md")
        for hook_id in ("go-mod-tidy", "bazel-mod-tidy", "rules-generator"):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(self._invocations(), [], hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 3. Zero filenames with staged deletion of a .go file: go-mod-tidy and bazel-mod-tidy run, rules-generator skips.
        self._git("rm", "-q", "pkg/deleted.go")
        for hook_id, should_run in (("go-mod-tidy", True), ("bazel-mod-tidy", True), ("rules-generator", False)):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 4. Zero filenames with staged deletion of MODULE.bazel: only bazel-mod-tidy runs.
        self._git("rm", "-q", "MODULE.bazel")
        for hook_id, should_run in (("go-mod-tidy", False), ("bazel-mod-tidy", True), ("rules-generator", False)):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 5. Zero filenames with staged deletion of .rules-source/old.md: only rules-generator runs.
        self._git("rm", "-q", ".rules-source/old.md")
        for hook_id, should_run in (("go-mod-tidy", False), ("bazel-mod-tidy", False), ("rules-generator", True)):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 6. Staged move OUT of .rules-source/ (rename detection must not mask the deletion).
        self._git("mv", ".rules-source/moved.md", "docs-moved.md")
        self._clear_invocations()
        rc, _out, err = self._run_main(["rules-generator", "--"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(self._invocations()), 1)
        self._git("reset", "-q", "--hard", "HEAD")

        # 7. Ref-range deletions via PRE_COMMIT_FROM_REF / PRE_COMMIT_TO_REF (normal merge-base "...").
        self._git("rm", "-q", ".rules-source/old.md")
        self._git("commit", "-qm", "delete rule")
        del_rule_sha = self._git("rev-parse", "HEAD").strip()

        self._clear_invocations()
        rc, _out, err = self._run_main(
            ["rules-generator", "--"],
            extra_env={"PRE_COMMIT_FROM_REF": base_sha, "PRE_COMMIT_TO_REF": del_rule_sha},
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(self._invocations()), 1)

        self._clear_invocations()
        rc, _out, err = self._run_main(
            ["go-mod-tidy", "--"],
            extra_env={"PRE_COMMIT_FROM_REF": base_sha, "PRE_COMMIT_TO_REF": del_rule_sha},
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._invocations(), [])

        # 8. Ref-range deletions with NO merge base (orphan branch triggers ".." fallback).
        self._git("checkout", "-q", "--orphan", "orphan-branch")
        self._git("rm", "-rf", "-q", ".")
        self._write_repo_file("README.md", "orphan\n")
        self._git("add", "README.md")
        self._git("commit", "-qm", "orphan commit")
        orphan_sha = self._git("rev-parse", "HEAD").strip()

        self._clear_invocations()
        rc, _out, err = self._run_main(
            ["rules-generator", "--"],
            extra_env={"PRE_COMMIT_FROM_REF": base_sha, "PRE_COMMIT_TO_REF": orphan_sha},
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(self._invocations()), 1)

        # 9. Fail closed if git exits non-zero (invalid ref range or non-git directory).
        self._clear_invocations()
        rc, _out, err = self._run_main(
            ["rules-generator", "--"],
            extra_env={"PRE_COMMIT_FROM_REF": "nonexistent-ref-a", "PRE_COMMIT_TO_REF": "nonexistent-ref-b"},
        )
        self.assertNotEqual(rc, 0)
        self.assertEqual(self._invocations(), [])

        non_git_dir = self.root / "not_a_repo"
        non_git_dir.mkdir()
        self._clear_invocations()
        rc, _out, err = self._run_main(["rules-generator", "--"], repo_root=non_git_dir)
        self.assertNotEqual(rc, 0)
        self.assertEqual(self._invocations(), [])


if __name__ == "__main__":
    unittest.main()
