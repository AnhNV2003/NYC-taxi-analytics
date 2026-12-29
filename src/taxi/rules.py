"""Đọc và kiểm tra rulebook DC1 trước khi khởi chạy các bước làm sạch."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from project_config import PROJECT_ROOT

DEFAULT_RULES_PATH = PROJECT_ROOT / "conf" / "cleaning_rules.yaml"
ACTIONS = {"fix", "flag", "quarantine"}
NAME = re.compile(r"[a-z][a-z0-9_]*")
MACRO = re.compile(r"\$([a-zA-Z_][a-zA-Z_0-9]*)")


@dataclass(frozen=True)
class Rule:
    id: str
    action: str
    when: str
    set: dict[str, str] = field(default_factory=dict)
    invalidates: tuple[str, ...] = ()
    evidence: str = ""


@dataclass(frozen=True)
class Rulebook:
    version: str
    purposes: tuple[str, ...]
    rules: tuple[Rule, ...]
    external_flags: dict[str, tuple[str, ...]]

    def flags_invalidating(self, purpose: str) -> list[str]:
        flags = [r.id for r in self.rules if r.action == "flag" and purpose in r.invalidates]
        flags += [f for f, ps in self.external_flags.items() if purpose in ps]
        return flags


class _RuleLoader(yaml.SafeLoader):
    """PyYAML mặc định giữ giá trị cuối khi một khóa được khai báo nhiều lần."""

    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ValueError(
                f"Trùng khóa YAML trong nhóm bắt đầu ở dòng {node.start_mark.line + 1}"
            )
        return mapping


def _text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label}: cần chuỗi không rỗng")
    return value.strip()


def _name(value, label):
    if not NAME.fullmatch(_text(value, label)) or value != value.strip():
        raise ValueError(f"{label}: tên không hợp lệ {value!r}")
    return value


def _mapping(value, label):
    if not isinstance(value, dict):
        raise ValueError(f"{label}: cần bảng khóa và giá trị")
    return value


def _check_fields(data, allowed, label):
    if unknown := data.keys() - allowed:
        raise ValueError(f"{label}: trường không hỗ trợ {unknown}")


def _purposes(values, label):
    if not isinstance(values, list):
        raise ValueError(f"{label}: cần danh sách mục đích")
    names = tuple(_name(v, label) for v in values)
    if len(set(names)) != len(names):
        raise ValueError(f"{label}: trùng mục đích")
    return names


def load_rules(path: str | Path = DEFAULT_RULES_PATH) -> Rulebook:
    try:
        data = yaml.load(Path(path).read_text(encoding="utf-8"), Loader=_RuleLoader)
    except yaml.YAMLError as exc:
        raise ValueError(f"YAML không hợp lệ trong {path}: {exc}") from exc
    _mapping(data, "rulebook")
    _check_fields(data, {"version", "purposes", "rules", "macros", "external_flags"}, "rulebook")
    version = _text(data.get("version"), "version")
    purposes = _purposes(data.get("purposes"), "purposes")
    if not purposes:
        raise ValueError("purposes: cần ít nhất một mục đích")
    if not isinstance(data.get("rules"), list) or not data["rules"]:
        raise ValueError("rules: cần danh sách quy tắc không rỗng")

    macros = {}
    for name, body in _mapping(data.get("macros", {}), "macros").items():
        macros[_name(name, "macros")] = _text(body, f"macros.{name}")

    def expand(value, label):
        def replace(match):
            name = match[1]
            if name not in macros:
                raise ValueError(f"{label}: macro chưa khai báo ${name}")
            return f"({macros[name]})"

        return MACRO.sub(replace, _text(value, label))

    def invalidates(values, label):
        names = _purposes(values, label)
        if unknown := set(names) - set(purposes):
            raise ValueError(f"{label}: mục đích không tồn tại {unknown}")
        return names

    external = {}
    for name, values in _mapping(data.get("external_flags", {}), "external_flags").items():
        external[_name(name, "external_flags")] = invalidates(values, f"external_flags.{name}")

    rules = []
    seen = set(external)
    for index, raw in enumerate(data["rules"]):
        label = f"rules[{index}]"
        _mapping(raw, label)
        rule_id = _name(raw.get("id"), f"{label}.id")
        _check_fields(raw, {"id", "when", "action", "set", "invalidates", "evidence"}, rule_id)
        if rule_id in seen:
            raise ValueError(f"Trùng id quy tắc hoặc cờ bên ngoài: {rule_id}")
        seen.add(rule_id)
        action = _text(raw.get("action"), f"{rule_id}.action")
        if action not in ACTIONS:
            raise ValueError(f"{rule_id}: action không hợp lệ {action}")
        assignments = _mapping(raw.get("set", {}), f"{rule_id}.set")
        if action == "fix" and not assignments:
            raise ValueError(f"{rule_id}: fix cần có set")
        if action == "quarantine" and "set" in raw:
            raise ValueError(f"{rule_id}: quarantine không hỗ trợ set")
        if action != "flag" and "invalidates" in raw:
            raise ValueError(f"{rule_id}: chỉ flag mới hỗ trợ invalidates")
        rules.append(
            Rule(
                id=rule_id,
                action=action,
                when=expand(raw.get("when"), f"{rule_id}.when"),
                set={
                    _name(k, f"{rule_id}.set"): expand(v, f"{rule_id}.set.{k}")
                    for k, v in assignments.items()
                },
                invalidates=invalidates(raw.get("invalidates", []), f"{rule_id}.invalidates"),
                evidence=_text(raw.get("evidence"), f"{rule_id}.evidence"),
            )
        )
    return Rulebook(version, purposes, tuple(rules), external)
