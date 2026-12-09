#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Run Bazel-backed pre-commit hooks with Bazelisk fallback, deletion detection, and untracked checks."""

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
    hook_id: str
    bazel_args: tuple[str, ...]
    forward_filenames: bool = False
    files_regex: str | None = None
    check_untracked: bool = False


HOOK_SPECS: dict[str, HookSpec] = {
    "go-mod-tidy": HookSpec(
        hook_id="go-mod-tidy",
        bazel_args=("run", "@rules_go//go", "--", "mod", "tidy"),
        files_regex=r"^(go\.mod|go\.sum|.*\.go)$",
    ),
    "bazel-mod-tidy": HookSpec(
        hook_id="bazel-mod-tidy",
        bazel_args=("mod", "tidy"),
        files_regex=r"^(go\.mod|go\.sum|.*\.go|MODULE\.bazel)$",
    ),
    "gazelle": HookSpec(
        hook_id="gazelle",
        bazel_args=("run", "//tools/gazelle"),
        check_untracked=True,
    ),
    "format": HookSpec(
        hook_id="format",
        bazel_args=("run", "//tools/format", "--"),
        forward_filenames=True,
    ),
    "rules-generator": HookSpec(
        hook_id="rules-generator",
        bazel_args=("run", "//.rules-source:generate-rules"),
        files_regex=r"^\.rules-source/",
        check_untracked=True,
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


def parse_porcelain_v1_z_untracked(output: bytes) -> set[str]:
    """Extract untracked paths from `git status --porcelain=v1 -z --untracked-files=all`."""
    tokens = output.split(b"\0")
    untracked: set[str] = set()
    index = 0
    while index < len(tokens):
        entry = tokens[index]
        index += 1
        if len(entry) < 4:
            continue
        xy = entry[:2]
        path = os.fsdecode(entry[3:])
        if xy == b"??":
            untracked.add(path)
        elif b"R" in xy or b"C" in xy:
            # Porcelain -z emits a paired source path after rename/copy entries.
            index += 1
    return untracked


def _list_untracked_files(repo_root: Path, env: Mapping[str, str]) -> set[str]:
    result = _run_git(
        ["status", "--porcelain=v1", "-z", "--untracked-files=all"],
        repo_root=repo_root,
        env=env,
    )
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise GitCommandError(f"git status failed (exit {result.returncode}): {detail}")
    return parse_porcelain_v1_z_untracked(result.stdout)


def _list_tracked_dirs(repo_root: Path, env: Mapping[str, str]) -> set[str]:
    result = _run_git(["ls-files", "-z"], repo_root=repo_root, env=env)
    if result.returncode != 0:
        detail = result.stderr.decode("utf-8", errors="replace").strip()
        raise GitCommandError(f"git ls-files failed (exit {result.returncode}): {detail}")
    return {posixpath.dirname(os.fsdecode(part)) for part in result.stdout.split(b"\0") if part}


def _is_rules_generator_owned(path: str) -> bool:
    if path == "AGENTS.md":
        return True
    if path.startswith(".claude/skills/") or path.startswith(".agents/skills/"):
        return True
    parts = path.split("/")
    if len(parts) == 3 and parts[0] == ".cursor" and parts[1] == "rules" and parts[2].endswith(".mdc"):
        return True
    if len(parts) == 3 and parts[0] == ".claude" and parts[1] == "rules" and parts[2].endswith(".md"):
        return True
    return False


def _owned_untracked_files(
    hook_id: str,
    untracked_after: set[str],
    *,
    repo_root: Path,
    env: Mapping[str, str],
) -> set[str]:
    if hook_id == "rules-generator":
        return {path for path in untracked_after if _is_rules_generator_owned(path)}
    if hook_id == "gazelle":
        candidates = {path for path in untracked_after if posixpath.basename(path) in {"BUILD.bazel", "BUILD"}}
        if not candidates:
            return set()
        tracked_dirs = _list_tracked_dirs(repo_root, env)
        return {path for path in candidates if posixpath.dirname(path) in tracked_dirs}
    return set()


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
    spec = HOOK_SPECS[args.hook_id]
    resolved_root = Path.cwd() if repo_root is None else repo_root
    resolved_env: Mapping[str, str] = os.environ if env is None else env

    if spec.forward_filenames and not args.filenames:
        return 0

    if spec.files_regex is not None and not args.filenames:
        try:
            deleted_paths = _list_deleted_paths(resolved_root, resolved_env)
        except GitCommandError as exc:
            print(f"{spec.hook_id}: {exc}", file=sys.stderr)
            return 1
        pattern = re.compile(spec.files_regex)
        if not any(pattern.search(path) for path in deleted_paths):
            return 0

    bazel_exe = resolve_bazel_executable(resolved_env)
    if bazel_exe is None:
        print(
            f"{spec.hook_id}: neither 'bazelisk' nor 'bazel' was found on PATH. "
            "Install Bazelisk (see CONTRIBUTING.md) and ensure it is on PATH.",
            file=sys.stderr,
        )
        return 1

    untracked_before: set[str] = set()
    if spec.check_untracked:
        try:
            untracked_before = _list_untracked_files(resolved_root, resolved_env)
        except GitCommandError as exc:
            print(f"{spec.hook_id}: {exc}", file=sys.stderr)
            return 1

    cmd = [bazel_exe, *spec.bazel_args]
    if spec.forward_filenames:
        cmd.extend(args.filenames)

    try:
        result = subprocess.run(cmd, cwd=resolved_root, env=resolved_env, check=False)
    except OSError as exc:
        print(f"{spec.hook_id}: failed to execute {bazel_exe}: {exc}", file=sys.stderr)
        return 1

    if result.returncode != 0:
        return result.returncode

    if spec.check_untracked:
        try:
            untracked_after = _list_untracked_files(resolved_root, resolved_env)
            owned_untracked = _owned_untracked_files(
                spec.hook_id,
                untracked_after,
                repo_root=resolved_root,
                env=resolved_env,
            )
        except GitCommandError as exc:
            print(f"{spec.hook_id}: {exc}", file=sys.stderr)
            return 1

        problematic = sorted((untracked_after - untracked_before) | owned_untracked)
        if problematic:
            print(f"{spec.hook_id}: untracked generated file(s) detected:", file=sys.stderr)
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
