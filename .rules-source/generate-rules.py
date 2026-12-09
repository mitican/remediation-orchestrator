#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Generate tool-specific rules files from unified source files.

Reads markdown files from .rules-source/ and writes tool-specific versions.
"""

import os
from pathlib import Path
import sys
import argparse


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from rules_generator import check_all, generate_all  # noqa: E402


def parse_args(argv):
    """Parse CLI flags."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail if generated outputs are missing, out of sync, untracked, or stale",
    )
    parser.add_argument(
        "--allow-staged",
        action="store_true",
        help="with --check, allow cleanly staged generated outputs whose content matches",
    )
    args = parser.parse_args(argv)
    if args.allow_staged and not args.check:
        parser.error("--allow-staged requires --check")
    return args


def resolve_repo_root(script_dir: Path) -> Path:
    """Resolve the repository root for direct and Bazel execution."""
    workspace_dir = os.environ.get("BUILD_WORKSPACE_DIRECTORY")
    if workspace_dir:
        return Path(workspace_dir)
    return script_dir.parent


def main(argv=None):
    """Process source files and generate or validate tool-specific versions."""
    try:
        args = parse_args(sys.argv[1:] if argv is None else argv)
        repo_root = resolve_repo_root(SCRIPT_DIR)
        if args.check:
            check_all(repo_root, allow_staged=args.allow_staged)
        else:
            generate_all(repo_root)
    except ValueError as err:
        print(f"Error: {err}")
        sys.exit(1)


if __name__ == "__main__":
    main()
