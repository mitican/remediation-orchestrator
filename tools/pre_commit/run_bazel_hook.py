#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Run Bazel-backed pre-commit hooks, preferring bazelisk with bazel fallback."""

from __future__ import annotations

import argparse
import os
import posixpath
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Sequence


@dataclass(frozen=True)
class HookSpec:
    bazel_args: tuple[str, ...]
    forward_filenames: bool = False
    files_regex: str | None = None
    check_untracked: bool = False


BAZEL_MOD_TIDY_FILES_REGEX = (
    r"^("
    r"(.*/)?go\.(mod|sum)"
    r"|.*\.go"
    r"|MODULE\.bazel(\.lock)?"
    r"|helm/MODULE\.bazel"
    r"|helm/bazel/tools\.lock\.json"
    r"|helm/bazel/upstream_charts\.bzl"
    r"|helm/helmfile/locks/upstream\.lock\.json"
    r"|package\.json"
    r"|pnpm-lock\.yaml"
    r"|\.npmrc"
    r"|\.nvmrc"
    r"|\.bazelignore"
    r"|\.rules-source/requirements_lock\.txt"
    r"|third_party/java/maven_install\.json"
    r"|(rules/playwright|third_party/embedded_postgres)/.*\.bzl"
    r"|docs/helm_docs\.(bzl|json)"
    r"|(validation/images/debian_curl|rules/playwright|integration/sim/sshdockersim/ssh_server)/apt/.*"
    r"|(bazel/patches|third_party)/.*\.patch"
    r")$"
)

RULES_GENERATOR_FILES_REGEX = (
    r"^(\.rules-source/|(.*/)?AGENTS\.md$|\.cursor/rules/.*\.mdc$|\.claude/rules/.*\.md$|\.(claude|agents)/skills/)"
)

HOOK_SPECS: dict[str, HookSpec] = {
    "go-mod-tidy": HookSpec(
        bazel_args=("run", "@rules_go//go", "--", "mod", "tidy"),
        files_regex=r"^((.*/)?go\.(mod|sum)|.*\.go)$",
        check_untracked=True,
    ),
    "bazel-mod-tidy": HookSpec(
        bazel_args=("mod", "tidy"),
        files_regex=BAZEL_MOD_TIDY_FILES_REGEX,
        check_untracked=True,
    ),
    "moduleaudit": HookSpec(
        bazel_args=("run", "//tools/moduleaudit"),
        files_regex=r"^.*\.go$",
        check_untracked=True,
    ),
    "moduleforms": HookSpec(
        bazel_args=("run", "//tools/moduleforms"),
        files_regex=r"^(modules|tools/moduleforms)/.*\.go$",
        check_untracked=True,
    ),
    "gazelle": HookSpec(
        bazel_args=("run", "//tools/gazelle"),
        check_untracked=True,
    ),
    "format": HookSpec(
        bazel_args=("run", "//tools/format", "--"),
        forward_filenames=True,
    ),
    "rules-generator": HookSpec(
        bazel_args=("run", "//.rules-source:generate-rules", "--", "--check", "--allow-staged"),
        files_regex=RULES_GENERATOR_FILES_REGEX,
    ),
}


class GitCommandError(RuntimeError):
    """Raised when a Git command required by the hook fails."""


def resolve_bazel_executable(env: Mapping[str, str]) -> str | None:
    """Resolve `bazelisk` first, falling back to `bazel`."""
    path = env.get("PATH", "")
    if not path:
        return None
    return shutil.which("bazelisk", path=path) or shutil.which("bazel", path=path)


def _normalize_format_path(path: str) -> str:
    """Prefix relative filenames with `./` so leading `-` and `@` paths cannot be parsed as flags or argfiles."""
    if path.startswith(("./", "/")):
        return path
    return f"./{path}"


def _run_git(
    args: Sequence[str],
    *,
    repo_root: Path,
    env: Mapping[str, str],
) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(
            ["git", "--no-optional-locks", *args],
            cwd=repo_root,
            env=env,
            capture_output=True,
            check=False,
        )
    except OSError as exc:
        raise GitCommandError(f"failed to invoke git: {exc}") from exc


def _list_deleted_paths(repo_root: Path, env: Mapping[str, str]) -> list[str]:
    base_args = [
        "diff",
        "--no-relative",
        "--no-ext-diff",
        "--no-textconv",
        "--no-renames",
        "--diff-filter=D",
        "--name-only",
        "-z",
    ]
    from_ref = env.get("PRE_COMMIT_FROM_REF")
    to_ref = env.get("PRE_COMMIT_TO_REF")
    if from_ref and to_ref:
        result = _run_git([*base_args, f"{from_ref}...{to_ref}", "--"], repo_root=repo_root, env=env)
        if result.returncode != 0:
            result = _run_git([*base_args, f"{from_ref}..{to_ref}", "--"], repo_root=repo_root, env=env)
    else:
        result = _run_git([*base_args, "--cached", "--"], repo_root=repo_root, env=env)

    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise GitCommandError(f"git diff failed (exit {result.returncode}): {detail}")

    return [os.fsdecode(part) for part in result.stdout.split(b"\0") if part]


def _list_untracked_files(repo_root: Path, env: Mapping[str, str]) -> set[str]:
    result = _run_git(
        ["ls-files", "--others", "--exclude-standard", "--full-name", "-z", "--", ":/"],
        repo_root=repo_root,
        env=env,
    )
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise GitCommandError(f"git ls-files failed (exit {result.returncode}): {detail}")
    return {os.fsdecode(part) for part in result.stdout.split(b"\0") if part}


def _list_tracked_files(repo_root: Path, env: Mapping[str, str]) -> set[str]:
    result = _run_git(["ls-files", "--full-name", "-z", "--", ":/"], repo_root=repo_root, env=env)
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise GitCommandError(f"git ls-files failed (exit {result.returncode}): {detail}")
    return {os.fsdecode(part) for part in result.stdout.split(b"\0") if part}


def _is_hook_generated_output(hook_id: str, path: str) -> bool:
    basename = posixpath.basename(path)
    if hook_id == "go-mod-tidy":
        return basename in {"go.mod", "go.sum"}
    if hook_id == "bazel-mod-tidy":
        return path in {"MODULE.bazel", "MODULE.bazel.lock"}
    if hook_id == "moduleaudit":
        return path == "modules/all/modules_generated.go"
    if hook_id == "moduleforms":
        return path.startswith("modules/") and basename == "form_generated.go"
    if hook_id == "gazelle":
        return basename in {"BUILD.bazel", "BUILD"}
    return False


def _problematic_untracked_files(
    hook_id: str,
    untracked_before: set[str],
    untracked_after: set[str],
    *,
    repo_root: Path,
    env: Mapping[str, str],
) -> list[str]:
    candidates = {path for path in untracked_after if _is_hook_generated_output(hook_id, path)}
    if not candidates:
        return []

    if hook_id != "gazelle":
        return sorted(candidates)

    tracked_files = _list_tracked_files(repo_root, env)
    tracked_dirs = {posixpath.dirname(path) for path in tracked_files}
    dirs_with_build_bazel = {
        posixpath.dirname(path) for path in tracked_files if posixpath.basename(path) == "BUILD.bazel"
    }

    newly_created = candidates - untracked_before
    owned = {path for path in candidates if posixpath.dirname(path) in tracked_dirs}
    flagged = newly_created | owned
    return sorted(
        path
        for path in flagged
        if not (posixpath.basename(path) == "BUILD" and posixpath.dirname(path) in dirs_with_build_bazel)
    )


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hook_id", choices=tuple(HOOK_SPECS))
    parser.add_argument("filenames", nargs="*")
    return parser.parse_args(argv)


def main(
    argv: Sequence[str] | None = None,
    *,
    repo_root: Path | None = None,
    env: Mapping[str, str] | None = None,
) -> int:
    args = _parse_args(argv)
    hook_id = args.hook_id
    spec = HOOK_SPECS[hook_id]
    resolved_root = Path.cwd() if repo_root is None else repo_root
    resolved_env: Mapping[str, str] = os.environ if env is None else env

    if spec.forward_filenames and not args.filenames:
        return 0

    if spec.files_regex is not None and not args.filenames:
        try:
            deleted_paths = _list_deleted_paths(resolved_root, resolved_env)
        except GitCommandError as exc:
            print(f"{hook_id}: {exc}", file=sys.stderr)
            return 1
        pattern = re.compile(spec.files_regex)
        if not any(pattern.search(path) for path in deleted_paths):
            return 0

    bazel_exe = resolve_bazel_executable(resolved_env)
    if bazel_exe is None:
        print(
            f"{hook_id}: neither 'bazelisk' nor 'bazel' was found on PATH. "
            "Install Bazelisk (see CONTRIBUTING.md) and ensure it is on PATH.",
            file=sys.stderr,
        )
        return 1

    untracked_before: set[str] = set()
    if spec.check_untracked:
        try:
            untracked_before = _list_untracked_files(resolved_root, resolved_env)
        except GitCommandError as exc:
            print(f"{hook_id}: {exc}", file=sys.stderr)
            return 1

    cmd = [bazel_exe, *spec.bazel_args]
    if spec.forward_filenames:
        cmd.extend(_normalize_format_path(path) for path in args.filenames)

    child_env = dict(resolved_env)
    child_env["BAZEL"] = bazel_exe

    try:
        result = subprocess.run(cmd, cwd=resolved_root, env=child_env, check=False)
    except OSError as exc:
        print(f"{hook_id}: failed to execute {bazel_exe}: {exc}", file=sys.stderr)
        return 1

    if result.returncode != 0:
        return result.returncode

    if spec.check_untracked:
        try:
            untracked_after = _list_untracked_files(resolved_root, resolved_env)
            problematic = _problematic_untracked_files(
                hook_id,
                untracked_before,
                untracked_after,
                repo_root=resolved_root,
                env=resolved_env,
            )
        except GitCommandError as exc:
            print(f"{hook_id}: {exc}", file=sys.stderr)
            return 1

        if problematic:
            print(f"{hook_id}: untracked generated file(s) detected:", file=sys.stderr)
            for path in problematic:
                print(f"  {path}", file=sys.stderr)
            print(
                "Stage them with `git add` (or remove them if unintended) and re-run the commit.",
                file=sys.stderr,
            )
            return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
