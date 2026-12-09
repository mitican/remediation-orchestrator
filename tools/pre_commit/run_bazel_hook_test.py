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
import shutil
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
    rloc = os.environ.get("PRE_COMMIT_CONFIG")
    if rloc:
        try:
            from python.runfiles import runfiles

            created = runfiles.Create()
            if created is not None:
                resolved = created.Rlocation(rloc)
                if resolved:
                    return Path(resolved)
        except ImportError:
            pass
    return Path(__file__).resolve().parents[2] / ".pre-commit-config.yaml"


def _clean_git_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env.pop("PRE_COMMIT_FROM_REF", None)
    env.pop("PRE_COMMIT_TO_REF", None)
    env.pop("BAZEL", None)
    if extra:
        env.update(extra)
    return env


class PreCommitConfigTest(unittest.TestCase):
    def test_pre_commit_config_matches_hook_specs(self) -> None:
        config_path = _committed_pre_commit_config()
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))

        self.assertEqual(config.get("default_stages"), ["pre-commit"])

        local_hooks: list[dict[str, object]] = []
        for repo in config["repos"]:
            if repo.get("repo") == "local":
                local_hooks.extend(repo.get("hooks", []))

        hook_ids = [hook["id"] for hook in local_hooks]
        expected_order = [
            "guardwords",
            "go-mod-tidy",
            "bazel-mod-tidy",
            "moduleaudit",
            "moduleforms",
            "gazelle",
            "format",
            "rules-generator",
        ]
        for hook_id in expected_order:
            self.assertIn(hook_id, hook_ids, f"missing hook {hook_id}")
        positions = [hook_ids.index(hook_id) for hook_id in expected_order]
        self.assertEqual(positions, sorted(positions), f"unexpected hook order: {hook_ids}")

        by_id = {hook["id"]: hook for hook in local_hooks}

        guardwords = by_id["guardwords"]
        self.assertEqual(
            guardwords["entry"],
            "python3 -I .github/guardwords/guardwords_scan.py --staged --public-tree --skip-if-policy-unavailable",
        )
        self.assertEqual(guardwords["language"], "system")
        self.assertIs(guardwords["pass_filenames"], False)
        self.assertIs(guardwords["always_run"], True)
        self.assertIs(guardwords["verbose"], True)

        bazel_hooks = [
            "go-mod-tidy",
            "bazel-mod-tidy",
            "moduleaudit",
            "moduleforms",
            "gazelle",
            "format",
            "rules-generator",
        ]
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
                self.assertTrue(spec.check_untracked, hook_id)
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
                    self.assertFalse(spec.check_untracked)
                else:
                    self.assertIs(hook["always_run"], True, hook_id)
                    self.assertEqual(hook["files"], spec.files_regex, hook_id)
                    self.assertEqual(hook.get("types"), [], hook_id)
                    self.assertEqual(hook.get("types_or"), ["file", "symlink"], hook_id)
                    if hook_id == "rules-generator":
                        self.assertEqual(
                            spec.bazel_args,
                            ("run", "//.rules-source:generate-rules", "--", "--check", "--allow-staged"),
                        )
                        self.assertFalse(spec.check_untracked)
                    else:
                        self.assertTrue(spec.check_untracked, hook_id)

        # Sample path assertions for every filtered hook regex.
        sample_matches = {
            "go-mod-tidy": (
                ["go.mod", "go.sum", "tools/sub/go.mod", "tools/sub/go.sum", "pkg/a.go"],
                ["README.md", "MODULE.bazel", "go.mod.bak"],
            ),
            "bazel-mod-tidy": (
                [
                    "go.mod",
                    "go.sum",
                    "tools/sub/go.mod",
                    "pkg/a.go",
                    "MODULE.bazel",
                    "MODULE.bazel.lock",
                    "helm/MODULE.bazel",
                    "helm/bazel/tools.lock.json",
                    "helm/bazel/upstream_charts.bzl",
                    "helm/helmfile/locks/upstream.lock.json",
                    "package.json",
                    "pnpm-lock.yaml",
                    ".npmrc",
                    ".nvmrc",
                    ".bazelignore",
                    ".rules-source/requirements_lock.txt",
                    "third_party/java/maven_install.json",
                    "rules/playwright/extensions.bzl",
                    "third_party/embedded_postgres/extensions.bzl",
                    "docs/helm_docs.bzl",
                    "docs/helm_docs.json",
                    "validation/images/debian_curl/apt/debian.yaml",
                    "rules/playwright/apt/ubuntu.yaml",
                    "integration/sim/sshdockersim/ssh_server/apt/noble.yaml",
                    "bazel/patches/foo.patch",
                    "third_party/rules_go/go_1_27_cgo.patch",
                ],
                ["README.md", "docs/docs/index.md", "CONTRIBUTING.md"],
            ),
            "moduleaudit": (
                ["modules/foo/foo.go", "cmd/maestro/main.go", "tools/moduleaudit/lists.go"],
                ["README.md", "modules/foo/BUILD.bazel"],
            ),
            "moduleforms": (
                ["modules/foo/foo.go", "modules/a/b/form.go", "tools/moduleforms/main.go"],
                ["cmd/maestro/main.go", "sdk/scriptrt/rt.go", "modules/foo/BUILD.bazel"],
            ),
            "rules-generator": (
                [
                    ".rules-source/generate-rules.py",
                    ".rules-source/rules_generator.py",
                    ".rules-source/BUILD.bazel",
                    ".rules-source/requirements_lock.txt",
                    ".rules-source/base.md",
                    ".rules-source/skills/example/SKILL.md",
                    "AGENTS.md",
                    "subdir/AGENTS.md",
                    ".cursor/rules/maestro-go.mdc",
                    ".claude/rules/maestro-go.md",
                    ".claude/skills/upgrade-nve/SKILL.md",
                    ".agents/skills/upgrade-nve/SKILL.md",
                ],
                ["README.md", ".cursor/rules/notes.txt", ".claude/rules/notes.txt"],
            ),
        }
        for hook_id, (matches, non_matches) in sample_matches.items():
            regex = str(by_id[hook_id]["files"])
            for path in matches:
                self.assertIsNotNone(re.search(regex, path), f"{hook_id} should match {path}")
            for path in non_matches:
                self.assertIsNone(re.search(regex, path), f"{hook_id} should not match {path}")


class RunBazelHookTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self.git_bin_dir = self.root / "git_bin"
        self.git_bin_dir.mkdir()
        real_git = shutil.which("git")
        self.assertIsNotNone(real_git, "git must be available on PATH for tests")
        (self.git_bin_dir / "git").symlink_to(real_git)
        self.log_file = self.root / "bazel_invocations.jsonl"
        self.git_env = _clean_git_env({"PATH": str(self.git_bin_dir)})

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
                    fh.write(json.dumps({{
                        "exe": {name!r},
                        "argv": sys.argv[1:],
                        "cwd": os.getcwd(),
                        "env_bazel": os.environ.get("BAZEL"),
                    }}) + "\\n")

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
        include_git: bool = True,
    ) -> tuple[int, str, str]:
        path_dir = bin_dir if bin_dir is not None else self.bin_dir
        path_parts = [str(path_dir)]
        if include_git:
            path_parts.append(str(self.git_bin_dir))
        env = _clean_git_env(
            {
                "PATH": os.pathsep.join(path_parts),
                **(extra_env or {}),
            }
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            rc = run_bazel_hook.main(argv, repo_root=repo_root or self.repo, env=env)
        return rc, stdout.getvalue(), stderr.getvalue()

    def test_format_forwards_filenames_after_double_dash(self) -> None:
        exe = self._install_fake_executable("bazelisk")

        rc, _out, err = self._run_main(["format", "--", "a.go", "-leading-dash.go", "--double-dash.py"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(
            self._invocations(),
            [
                {
                    "exe": "bazelisk",
                    "argv": ["run", "//tools/format", "--", "./a.go", "./-leading-dash.go", "./--double-dash.py"],
                    "cwd": str(self.repo.resolve()),
                    "env_bazel": str(exe),
                }
            ],
        )

        self._clear_invocations()
        rc_empty, _out, err_empty = self._run_main(["format", "--"])
        self.assertEqual(rc_empty, 0, err_empty)
        self.assertEqual(self._invocations(), [])

    def test_format_prefixes_relative_paths_with_dot_slash(self) -> None:
        self._install_fake_executable("bazelisk")

        rc, _out, err = self._run_main(
            ["format", "--", "-delete", "@file", "a.go", "./b.go", "/abs.go"],
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(
            [call["argv"] for call in self._invocations()],
            [["run", "//tools/format", "--", "./-delete", "./@file", "./a.go", "./b.go", "/abs.go"]],
        )

    def test_bazel_executable_resolution_and_exit_propagation(self) -> None:
        # Both bazelisk and bazel present: bazelisk wins.
        both_dir = self.root / "bin_both"
        self._install_fake_executable("bazelisk", bin_dir=both_dir)
        self._install_fake_executable("bazel", bin_dir=both_dir)
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=both_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual([call["exe"] for call in self._invocations()], ["bazelisk"])

        # Only bazel present: falls back to bazel (never leaking host bazelisk).
        self._clear_invocations()
        bazel_only_dir = self.root / "bin_bazel_only"
        self._install_fake_executable("bazel", bin_dir=bazel_only_dir)
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=bazel_only_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual([call["exe"] for call in self._invocations()], ["bazel"])

        # Neither present: fails non-zero with install hint naming both 'bazelisk' and 'bazel'.
        self._clear_invocations()
        empty_dir = self.root / "bin_empty"
        empty_dir.mkdir()
        rc, _out, err = self._run_main(["format", "--", "a.go"], bin_dir=empty_dir)
        self.assertNotEqual(rc, 0)
        self.assertIn("'bazelisk'", err)
        self.assertIn("'bazel'", err)
        self.assertEqual(self._invocations(), [])

        # Non-zero exit code from Bazel is propagated without masking (even on untracked-checked hooks).
        self._clear_invocations()
        failing_dir = self.root / "bin_fail"
        self._install_fake_executable("bazelisk", exit_code=42, bin_dir=failing_dir)
        rc, _out, _err = self._run_main(["gazelle"], bin_dir=failing_dir)
        self.assertEqual(rc, 42)

    def test_child_env_sets_bazel_and_git_paths_are_repo_relative(self) -> None:
        # 1. BAZEL env var points to resolved bazelisk or bazel binary.
        both_dir = self.root / "bin_env_both"
        bazelisk_path = self._install_fake_executable("bazelisk", bin_dir=both_dir)
        self._install_fake_executable("bazel", bin_dir=both_dir)
        rc, _out, err = self._run_main(["go-mod-tidy", "--", "go.mod"], bin_dir=both_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._invocations()[0]["env_bazel"], str(bazelisk_path))

        self._clear_invocations()
        bazel_only_dir = self.root / "bin_env_bazel"
        bazel_path = self._install_fake_executable("bazel", bin_dir=bazel_only_dir)
        rc, _out, err = self._run_main(["go-mod-tidy", "--", "go.mod"], bin_dir=bazel_only_dir)
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._invocations()[0]["env_bazel"], str(bazel_path))

        # 2. Subdirectory cwd + diff.relative=true still resolves repo-relative paths for diff & ls-files.
        self._write_repo_file("sub/keep.txt", "keep\n")
        self._write_repo_file("pkg/deleted.go", "package pkg\n")
        self._write_repo_file("pkg/newpkg/foo.go", "package newpkg\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")
        self._git("config", "diff.relative", "true")

        subdir = self.repo / "sub"
        self._git("rm", "-q", "pkg/deleted.go")
        self._clear_invocations()
        rc_del, _out, err_del = self._run_main(["go-mod-tidy", "--"], bin_dir=both_dir, repo_root=subdir)
        self.assertEqual(rc_del, 0, err_del)
        self.assertEqual(len(self._invocations()), 1)
        self._git("reset", "-q", "--hard", "HEAD")

        self._write_repo_file("pkg/newpkg/BUILD.bazel", "# untracked\n")
        self._clear_invocations()
        rc_ls, _out, err_ls = self._run_main(["gazelle"], bin_dir=both_dir, repo_root=subdir)
        self.assertEqual(rc_ls, 1)
        self.assertIn("pkg/newpkg/BUILD.bazel", err_ls)

    def test_gazelle_untracked_detection_first_and_retry(self) -> None:
        # Commit an initial file whose name starts with "?? " so a staged rename never confuses untracked listing.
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

        # rules-generator delegates sync/untracked checks to --check --allow-staged without helper-side scanning.
        self._write_repo_file("notes.tmp", "scratch\n")
        self._install_fake_executable("bazelisk", exit_code=1)
        rc_fail, _out, _err = self._run_main(["rules-generator", "--", ".rules-source/new_rule.md"])
        self.assertEqual(rc_fail, 1)
        self.assertEqual(
            [call["argv"] for call in self._invocations()],
            [["run", "//.rules-source:generate-rules", "--", "--check", "--allow-staged"]],
        )

        self._clear_invocations()
        self._install_fake_executable("bazelisk", exit_code=0)
        rc_ok, _out, err_ok = self._run_main(["rules-generator", "--", "AGENTS.md"])
        self.assertEqual(rc_ok, 0, err_ok)
        self.assertEqual(
            [call["argv"] for call in self._invocations()],
            [["run", "//.rules-source:generate-rules", "--", "--check", "--allow-staged"]],
        )

    def test_scoped_untracked_outputs_and_build_precedence(self) -> None:
        self._write_repo_file("go.mod", "module example.com/test\n")
        self._write_repo_file("MODULE.bazel", 'module(name = "test")\n')
        self._write_repo_file("pkg/with_bazel/a.go", "package with_bazel\n")
        self._write_repo_file("pkg/with_bazel/BUILD.bazel", "# tracked\n")
        self._write_repo_file("pkg/no_bazel/a.go", "package no_bazel\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")

        # 1. Concurrent unrelated untracked file created during hook run must not false-fail.
        self._install_fake_executable("bazelisk", create_files=["concurrent_notes.txt"])
        rc_concurrent, _out, err_concurrent = self._run_main(["gazelle"])
        self.assertEqual(rc_concurrent, 0, err_concurrent)
        (self.repo / "concurrent_notes.txt").unlink()

        # 2. Untracked BUILD next to an already-tracked BUILD.bazel is ignored; untracked BUILD without BUILD.bazel fails.
        self._write_repo_file("pkg/with_bazel/BUILD", "# unrelated BUILD\n")
        self._install_fake_executable("bazelisk", create_files=[])
        rc_with_bazel, _out, err_with_bazel = self._run_main(["gazelle"])
        self.assertEqual(rc_with_bazel, 0, err_with_bazel)

        self._write_repo_file("pkg/no_bazel/BUILD", "# generated BUILD\n")
        rc_no_bazel, _out, err_no_bazel = self._run_main(["gazelle"])
        self.assertEqual(rc_no_bazel, 1)
        self.assertIn("pkg/no_bazel/BUILD", err_no_bazel)
        self.assertNotIn("pkg/with_bazel/BUILD", err_with_bazel)
        (self.repo / "pkg/no_bazel/BUILD").unlink()

        # 3. Scoped untracked generated outputs for go-mod-tidy, bazel-mod-tidy, moduleaudit, and moduleforms.
        cases = [
            ("go-mod-tidy", "go.mod", "go.sum"),
            ("bazel-mod-tidy", "MODULE.bazel", "MODULE.bazel.lock"),
            ("moduleaudit", "modules/foo/foo.go", "modules/all/modules_generated.go"),
            ("moduleforms", "modules/foo/foo.go", "modules/foo/form_generated.go"),
        ]
        for hook_id, trigger_file, generated_output in cases:
            # First attempt creates the generated output -> fails.
            self._install_fake_executable("bazelisk", create_files=[generated_output, "editor_tmp.txt"])
            rc1, _out1, err1 = self._run_main([hook_id, "--", trigger_file])
            self.assertEqual(rc1, 1, hook_id)
            self.assertIn(generated_output, err1, hook_id)
            self.assertNotIn("editor_tmp.txt", err1, hook_id)

            # Retry without staging still fails.
            self._install_fake_executable("bazelisk", create_files=[])
            rc2, _out2, err2 = self._run_main([hook_id, "--", trigger_file])
            self.assertEqual(rc2, 1, hook_id)
            self.assertIn(generated_output, err2, hook_id)

            # Staging the generated output makes the hook pass.
            self._git("add", generated_output)
            rc3, _out3, err3 = self._run_main([hook_id, "--", trigger_file])
            self.assertEqual(rc3, 0, f"{hook_id}: {err3}")
            (self.repo / "editor_tmp.txt").unlink()

    def test_deletion_only_triggering_staged_and_ref_range(self) -> None:
        self._install_fake_executable("bazelisk")

        self._write_repo_file("README.md", "readme\n")
        self._write_repo_file("go.mod", "module example.com/test\n")
        self._write_repo_file("MODULE.bazel", 'module(name = "test")\n')
        self._write_repo_file("pkg/deleted.go", "package pkg\n")
        self._write_repo_file("modules/demo/demo.go", "package demo\n")
        self._write_repo_file(".rules-source/old.md", "# old\n")
        self._write_repo_file(".rules-source/moved.md", "# moved\n")
        self._write_repo_file(".cursor/rules/old.mdc", "# generated\n")
        self._git("add", ".")
        self._git("commit", "-qm", "initial")
        base_sha = self._git("rev-parse", "HEAD").strip()

        all_filtered = ("go-mod-tidy", "bazel-mod-tidy", "moduleaudit", "moduleforms", "rules-generator")

        # 1. Passing filenames runs Bazel immediately without forwarding filenames.
        for hook_id, filename, expected_args in (
            ("go-mod-tidy", "pkg/deleted.go", ["run", "@rules_go//go", "--", "mod", "tidy"]),
            ("bazel-mod-tidy", "MODULE.bazel", ["mod", "tidy"]),
            ("moduleaudit", "pkg/deleted.go", ["run", "//tools/moduleaudit"]),
            ("moduleforms", "modules/demo/demo.go", ["run", "//tools/moduleforms"]),
            (
                "rules-generator",
                ".rules-source/old.md",
                ["run", "//.rules-source:generate-rules", "--", "--check", "--allow-staged"],
            ),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--", filename])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual([call["argv"] for call in self._invocations()], [expected_args], hook_id)

        # 2. Zero filenames with staged deletion of unrelated file: none of the filtered hooks run.
        self._git("rm", "-q", "README.md")
        for hook_id in all_filtered:
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(self._invocations(), [], hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 3. Zero filenames with staged deletion of pkg/deleted.go: go-mod-tidy, bazel-mod-tidy, moduleaudit run.
        self._git("rm", "-q", "pkg/deleted.go")
        for hook_id, should_run in (
            ("go-mod-tidy", True),
            ("bazel-mod-tidy", True),
            ("moduleaudit", True),
            ("moduleforms", False),
            ("rules-generator", False),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 4. Zero filenames with staged deletion of modules/demo/demo.go: moduleforms runs too.
        self._git("rm", "-q", "modules/demo/demo.go")
        for hook_id, should_run in (
            ("go-mod-tidy", True),
            ("bazel-mod-tidy", True),
            ("moduleaudit", True),
            ("moduleforms", True),
            ("rules-generator", False),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 5. Zero filenames with staged deletion of MODULE.bazel: only bazel-mod-tidy runs.
        self._git("rm", "-q", "MODULE.bazel")
        for hook_id, should_run in (
            ("go-mod-tidy", False),
            ("bazel-mod-tidy", True),
            ("moduleaudit", False),
            ("moduleforms", False),
            ("rules-generator", False),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 6. Zero filenames with staged deletion of .cursor/rules/old.mdc: only rules-generator runs.
        self._git("rm", "-q", ".cursor/rules/old.mdc")
        for hook_id, should_run in (
            ("go-mod-tidy", False),
            ("bazel-mod-tidy", False),
            ("moduleaudit", False),
            ("moduleforms", False),
            ("rules-generator", True),
        ):
            self._clear_invocations()
            rc, _out, err = self._run_main([hook_id, "--"])
            self.assertEqual(rc, 0, f"{hook_id}: {err}")
            self.assertEqual(bool(self._invocations()), should_run, hook_id)
        self._git("reset", "-q", "--hard", "HEAD")

        # 7. Staged move OUT of .rules-source/ (rename detection must not mask the deletion).
        self._git("mv", ".rules-source/moved.md", "docs-moved.md")
        self._clear_invocations()
        rc, _out, err = self._run_main(["rules-generator", "--"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(self._invocations()), 1)
        self._git("reset", "-q", "--hard", "HEAD")

        # 8. Ref-range deletions via PRE_COMMIT_FROM_REF / PRE_COMMIT_TO_REF (normal merge-base "...").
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

        # 9. Ref-range deletions with NO merge base (orphan branch triggers ".." fallback).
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

        # 10. Fail closed if git exits non-zero (invalid ref range or non-git directory).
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

    def test_error_paths_git_ls_files_and_bazel_oserror(self) -> None:
        # 1. git ls-files failure fails closed on untracked-checked hooks.
        bad_git_dir = self.root / "bin_bad_git"
        bad_git_dir.mkdir()
        self._install_fake_executable("bazelisk", bin_dir=bad_git_dir)
        fake_git = bad_git_dir / "git"
        fake_git.write_text("#!/bin/sh\necho 'simulated ls-files error' >&2\nexit 128\n", encoding="utf-8")
        fake_git.chmod(fake_git.stat().st_mode | stat.S_IXUSR)

        rc_git, _out, err_git = self._run_main(["gazelle"], bin_dir=bad_git_dir, include_git=False)
        self.assertEqual(rc_git, 1)
        self.assertIn("git ls-files failed", err_git)

        # 2. OSError launching Bazel fails closed with an error message.
        bad_bazel_dir = self.root / "bin_bad_bazel"
        bad_bazel_dir.mkdir()
        broken_bazelisk = bad_bazel_dir / "bazelisk"
        broken_bazelisk.write_text("#!/nonexistent/interpreter/for/test\n", encoding="utf-8")
        broken_bazelisk.chmod(broken_bazelisk.stat().st_mode | stat.S_IXUSR)

        rc_os, _out, err_os = self._run_main(["format", "--", "a.go"], bin_dir=bad_bazel_dir)
        self.assertEqual(rc_os, 1)
        self.assertIn("failed to execute", err_os)


if __name__ == "__main__":
    unittest.main()
