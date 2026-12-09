# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Models and orchestration for rules generation."""

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, Dict, List, Sequence, Tuple

try:
    import yaml
except ImportError:
    print("Error: PyYAML is required. Install it with: pip install pyyaml")
    exit(1)


ROOT_SOURCE = "root.md"
README_SOURCE = "README.md"
GENERATED_CODEX_SOURCE = "AGENTS.md"
CODEX_MAX_PROJECT_BYTES = 32 * 1024
CODEX_SKILLS_DIR = Path(".agents") / "skills"
CLAUDE_SKILLS_DIR = Path(".claude") / "skills"
SKILLS_SOURCE = "skills"
SKILL_FILE = "SKILL.md"
CODEX_ONLY_SKILL_DIR = "agents"
GENERATED_FILE_PREFIX = "<!-- Generated file: "


@dataclass(frozen=True)
class ToolSpec:
    name: str
    tool_dir: str
    extension: str


@dataclass(frozen=True)
class SourceRule:
    source_path: Path
    frontmatter: Dict[str, Any]
    body: str

    @property
    def source_name(self) -> str:
        return self.source_path.name


@dataclass(frozen=True)
class SourceSkill:
    source_dir: Path
    frontmatter: Dict[str, Any]
    body: str
    supporting_files: Tuple[Path, ...]

    @property
    def name(self) -> str:
        return self.source_dir.name


@dataclass(frozen=True)
class GeneratedOutput:
    path: Path
    relative_path: str
    content: str
    ownership: str
    executable: bool = False


CURSOR_SPEC = ToolSpec(name="Cursor", tool_dir=".cursor", extension=".mdc")
CLAUDE_SPEC = ToolSpec(name="claude", tool_dir=".claude", extension=".md")
CODEX_SPEC = ToolSpec(name="Codex", tool_dir=".agents/skills", extension="")
RULE_TOOL_OUTPUT_DIRS = (
    (CURSOR_SPEC, Path(".cursor") / "rules"),
    (CLAUDE_SPEC, Path(".claude") / "rules"),
)


def parse_frontmatter(content: str) -> Tuple[Dict[str, Any], str]:
    """Extract YAML frontmatter and body from markdown."""
    pattern = r"^---\s*\n(.*?)\n---\s*\n(.*)$"
    match = re.match(pattern, content, re.DOTALL)
    if not match:
        return {}, content

    frontmatter_str = match.group(1)
    body = match.group(2)

    try:
        frontmatter = yaml.safe_load(frontmatter_str) or {}
    except yaml.YAMLError as err:
        print(f"Warning: Failed to parse YAML frontmatter: {err}")
        frontmatter = {}

    return frontmatter, body


def normalize_string_list(value: Any) -> List[str]:
    """Normalize a frontmatter string/list field into a list of unique strings."""
    if value is None:
        return []

    items = value if isinstance(value, list) else [value]
    normalized: List[str] = []
    for item in items:
        if not isinstance(item, str):
            continue
        cleaned = item.strip()
        if cleaned and cleaned not in normalized:
            normalized.append(cleaned)
    return normalized


def is_root_template(rule: SourceRule) -> bool:
    return rule.source_name == ROOT_SOURCE


def source_rule_sort_key(rule: SourceRule) -> str:
    return rule.source_name


def make_generated_output(
    repo_root: Path, output_path: Path, content: str, ownership: str, executable: bool = False
) -> GeneratedOutput:
    return GeneratedOutput(
        path=output_path,
        relative_path=output_path.relative_to(repo_root).as_posix(),
        content=content,
        ownership=ownership,
        executable=executable,
    )


def load_source_rules(source_dir: Path) -> List[SourceRule]:
    """Load all source markdown files in deterministic order."""
    source_rules: List[SourceRule] = []
    for source_path in sorted(source_dir.glob("*.md")):
        if source_path.name in {README_SOURCE, GENERATED_CODEX_SOURCE}:
            continue

        content = source_path.read_text(encoding="utf-8")
        frontmatter, body = parse_frontmatter(content)
        source_rules.append(SourceRule(source_path=source_path, frontmatter=frontmatter, body=body.strip()))

    return source_rules


def load_repo_source_rules(repo_root: Path) -> List[SourceRule]:
    """Load and validate source rules from the repository."""
    source_dir = repo_root / ".rules-source"
    if not source_dir.exists():
        raise ValueError(f"Source directory not found: {source_dir}")

    source_rules = load_source_rules(source_dir)
    if not source_rules:
        print(f"Warning: No .md files found in {source_dir}")
    return source_rules


def iter_skill_files(skill_dir: Path) -> List[Path]:
    """List files under a skill folder, skipping hidden files such as .DS_Store."""
    return [
        path
        for path in skill_dir.rglob("*")
        if path.is_file() and not any(part.startswith(".") for part in path.relative_to(skill_dir).parts)
    ]


def load_source_skills(skills_dir: Path) -> List[SourceSkill]:
    """Load all source skill folders in deterministic order."""
    if not skills_dir.exists():
        return []

    source_skills: List[SourceSkill] = []
    for source_dir in sorted(path for path in skills_dir.iterdir() if path.is_dir()):
        skill_path = source_dir / SKILL_FILE
        if not skill_path.exists():
            raise ValueError(f"skill source is missing {SKILL_FILE}: {source_dir}")

        frontmatter, body = parse_frontmatter(skill_path.read_text(encoding="utf-8"))
        supporting_files = tuple(
            sorted(path.relative_to(source_dir) for path in iter_skill_files(source_dir) if path != skill_path)
        )
        source_skills.append(
            SourceSkill(
                source_dir=source_dir, frontmatter=frontmatter, body=body.strip(), supporting_files=supporting_files
            )
        )

    return source_skills


def sort_generated_outputs(outputs: Sequence[GeneratedOutput]) -> List[GeneratedOutput]:
    return sorted(outputs, key=lambda output: output.relative_path)


def build_expected_outputs(
    repo_root: Path, source_rules: Sequence[SourceRule], source_skills: Sequence[SourceSkill] = ()
) -> List[GeneratedOutput]:
    """Build the full manifest of generated outputs."""
    from rules_render import build_codex_outputs, build_skill_outputs, build_tool_output

    outputs: List[GeneratedOutput] = []

    for rule in source_rules:
        if is_root_template(rule):
            continue
        for tool, relative_output_dir in RULE_TOOL_OUTPUT_DIRS:
            outputs.append(build_tool_output(repo_root, rule, tool, repo_root / relative_output_dir))

    outputs.extend(build_codex_outputs(repo_root, source_rules))
    outputs.extend(build_skill_outputs(repo_root, source_skills, source_rules))
    return sort_generated_outputs(outputs)


def write_generated_outputs(outputs: Sequence[GeneratedOutput]):
    """Write all rendered outputs in deterministic order."""
    for output in sort_generated_outputs(outputs):
        output.path.parent.mkdir(parents=True, exist_ok=True)
        output.path.write_text(output.content, encoding="utf-8")
        output.path.chmod(0o755 if output.executable else 0o644)
        print(f"Generated: {output.path}")


def remove_stale_generated_outputs(repo_root: Path, expected_outputs: Sequence[GeneratedOutput]):
    """Delete generator-owned output files that no longer belong to the expected manifest."""
    from rules_sync import stale_generated_outputs

    skill_roots = {repo_root / CLAUDE_SKILLS_DIR, repo_root / CODEX_SKILLS_DIR}
    for stale_path in stale_generated_outputs(repo_root, expected_outputs):
        stale_path.unlink()
        print(f"Removed stale generated output: {stale_path}")
        skill_root = next((root for root in skill_roots if root in stale_path.parents), None)
        parent = stale_path.parent
        while skill_root is not None and parent != skill_root and not any(parent.iterdir()):
            parent.rmdir()
            parent = parent.parent


def generate_all(repo_root: Path):
    """Generate all tool-specific outputs for the repository."""
    source_rules = load_repo_source_rules(repo_root)
    if not source_rules:
        return
    source_skills = load_source_skills(repo_root / ".rules-source" / SKILLS_SOURCE)
    outputs = build_expected_outputs(repo_root, source_rules, source_skills)
    remove_stale_generated_outputs(repo_root, outputs)
    write_generated_outputs(outputs)
    print("✓ All files generated successfully!")


def check_all(repo_root: Path, *, allow_staged: bool = False):
    """Validate that all generated outputs are in sync with .rules-source."""
    from rules_sync import check_generated_outputs

    source_rules = load_repo_source_rules(repo_root)
    if not source_rules:
        return
    source_skills = load_source_skills(repo_root / ".rules-source" / SKILLS_SOURCE)
    check_generated_outputs(
        repo_root,
        build_expected_outputs(repo_root, source_rules, source_skills),
        allow_staged=allow_staged,
    )
    print("✓ All generated rule outputs are in sync!")
