#!/usr/bin/env python3
"""Generate the embedded Skill catalog from skills/*/skill.json.

Each Skill directory is the source of truth: a manifest (skill.json), an
optional JSON template for `kind: template`, and an agent-facing SKILL.md.
The CLI/MCP binary carries a generated copy so Skill listing, description,
rendering and export do not depend on files next to the source tree.

The generator is the gate for the Skill contract:
  * manifest identity/metadata and the closed file set per directory;
  * a strict JSON Schema subset for `parameters` (the same keywords core/mcp
    validates, no composition keywords or defaults);
  * non-empty examples for templates, each validated against the parameters;
  * every template placeholder is a WHOLE JSON string value, declared in
    `parameters.properties` and listed in `parameters.required`, and every
    required parameter is referenced by the template (no conditional
    placeholders and no defaults exist in the renderer);
  * SKILL.md frontmatter name/description matches the manifest.

Usage:
  python3 tools/gen_skill_catalog.py          # rewrite the generated file
  python3 tools/gen_skill_catalog.py --check  # exit 1 if it is stale
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SKILLS_DIR = ROOT / "skills"
OUT = ROOT / "apps" / "moonflux" / "skill_catalog.mbt"

REQUIRED_FIELDS = [
    "id",
    "version",
    "title",
    "description",
    "when_to_use",
    "kind",
    "produces",
    "write",
    "parameters",
    "examples",
    "skill_md",
]
ALLOWED_FIELDS = set(REQUIRED_FIELDS) | {"template"}

ID_RE = re.compile(r"^[a-z][a-z0-9_]*$")
VERSION_RE = re.compile(
    r"^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$"
)
PLACEHOLDER_RE = re.compile(r"^\{\{([A-Za-z_][A-Za-z0-9_]*)\}\}$")

VALID_TYPES = {"string", "integer", "number", "boolean", "array", "object"}
ALLOWED_SCHEMA_KEYS = {
    "type",
    "description",
    "title",
    "enum",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "items",
    "properties",
    "required",
    "additionalProperties",
}
MAX_DEPTH = 16


def fail(msg: str) -> None:
    raise SystemExit("gen_skill_catalog: " + msg)


def is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def canonical(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def normalize_types(schema: dict, path: str) -> list:
    raw = schema.get("type")
    if isinstance(raw, str):
        names = [raw]
    elif isinstance(raw, list) and raw and all(isinstance(x, str) for x in raw):
        names = list(raw)
        if len(set(names)) != len(names):
            fail(f"{path}: duplicate entries in type")
    else:
        fail(f"{path}: type must be a string or a non-empty array of type names")
    for name in names:
        if name not in VALID_TYPES:
            fail(
                f"{path}: unsupported type {name!r} "
                f"(supported: {', '.join(sorted(VALID_TYPES))})"
            )
    return names


def schema_value_matches(kind: str, value) -> bool:
    if kind == "string":
        return isinstance(value, str)
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "object":
        return isinstance(value, dict)
    if kind == "array":
        return isinstance(value, list)
    if kind == "number":
        return is_number(value)
    if kind == "integer":
        if isinstance(value, bool):
            return False
        if isinstance(value, int):
            return True
        return isinstance(value, float) and value.is_integer()
    return False


def describe_value(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def validate_schema(schema, path: str, *, root: bool = False, depth: int = 0) -> None:
    if depth > MAX_DEPTH:
        fail(f"{path}: schema nesting is deeper than {MAX_DEPTH}")
    if not isinstance(schema, dict):
        fail(f"{path}: schema must be an object")
    unknown = [key for key in schema if key not in ALLOWED_SCHEMA_KEYS]
    if unknown:
        fail(
            f"{path}: unsupported schema keyword(s) {', '.join(sorted(unknown))}; "
            "the generator and core/mcp support only the documented subset"
        )
    if "description" not in schema or not isinstance(schema["description"], str) or not schema["description"].strip():
        fail(f"{path}: every schema node needs a non-empty string description")
    if "title" in schema and (
        not isinstance(schema["title"], str) or not schema["title"].strip()
    ):
        fail(f"{path}: title must be a non-empty string")
    if "type" not in schema:
        fail(f"{path}: type is required")
    types = normalize_types(schema, path)
    if root:
        if "object" not in types:
            fail(f"{path}: parameters schema must have type object")
        if schema.get("additionalProperties") is not False:
            fail(f"{path}: parameters schema must set additionalProperties:false")
        if "properties" not in schema or not isinstance(schema["properties"], dict):
            fail(f"{path}: parameters schema requires a properties object")
        if "required" not in schema or not isinstance(schema["required"], list):
            fail(f"{path}: parameters schema requires a required array")

    if "enum" in schema:
        allowed = schema["enum"]
        if not isinstance(allowed, list) or not allowed:
            fail(f"{path}.enum: must be a non-empty array")
        seen = set()
        for item in allowed:
            if not any(schema_value_matches(t, item) for t in types):
                fail(
                    f"{path}.enum: value {item!r} does not match declared type "
                    f"{types}"
                )
            key = canonical(item)
            if key in seen:
                fail(f"{path}.enum: duplicate value {item!r}")
            seen.add(key)

    if "minimum" in schema:
        if not is_number(schema["minimum"]):
            fail(f"{path}.minimum: must be a number")
        if not any(t in ("number", "integer") for t in types):
            fail(f"{path}.minimum: only valid for number/integer schemas")
    if "maximum" in schema:
        if not is_number(schema["maximum"]):
            fail(f"{path}.maximum: must be a number")
        if not any(t in ("number", "integer") for t in types):
            fail(f"{path}.maximum: only valid for number/integer schemas")
    if "minimum" in schema and "maximum" in schema and schema["minimum"] > schema["maximum"]:
        fail(f"{path}: minimum must not exceed maximum")

    for key in ("minLength", "maxLength", "minItems", "maxItems"):
        if key in schema:
            if not is_int(schema[key]) or schema[key] < 0:
                fail(f"{path}.{key}: must be a non-negative integer")
            if key.endswith("Length") and "string" not in types:
                fail(f"{path}.{key}: only valid for string schemas")
            if key.endswith("Items") and "array" not in types:
                fail(f"{path}.{key}: only valid for array schemas")
    if (
        "minLength" in schema
        and "maxLength" in schema
        and schema["minLength"] > schema["maxLength"]
    ):
        fail(f"{path}: minLength must not exceed maxLength")
    if (
        "minItems" in schema
        and "maxItems" in schema
        and schema["minItems"] > schema["maxItems"]
    ):
        fail(f"{path}: minItems must not exceed maxItems")

    if "items" in schema:
        if "array" not in types:
            fail(f"{path}.items: only valid for array schemas")
        validate_schema(schema["items"], f"{path}.items", depth=depth + 1)
    elif "array" in types:
        fail(f"{path}: array schemas must declare items")

    properties = None
    if "properties" in schema:
        if "object" not in types:
            fail(f"{path}.properties: only valid for object schemas")
        props = schema["properties"]
        if not isinstance(props, dict):
            fail(f"{path}.properties: must be an object")
        properties = props
        for name, child in props.items():
            if not isinstance(name, str) or not name:
                fail(f"{path}.properties: property names must be non-empty strings")
            validate_schema(child, f"{path}.properties.{name}", depth=depth + 1)
    if "required" in schema:
        if "object" not in types:
            fail(f"{path}.required: only valid for object schemas")
        required = schema["required"]
        if not isinstance(required, list) or not all(
            isinstance(x, str) and x for x in required
        ):
            fail(f"{path}.required: must be an array of non-empty strings")
        if len(set(required)) != len(required):
            fail(f"{path}.required: duplicate field names")
        properties = properties or {}
        for name in required:
            if name not in properties:
                fail(
                    f"{path}.required: {name!r} is not declared in properties"
                )
    if "object" in types:
        if properties is None:
            fail(f"{path}: object schemas must declare properties")
        if "required" not in schema:
            fail(f"{path}: object schemas must declare required")
        additional = schema.get("additionalProperties")
        if additional is None:
            fail(f"{path}: object schemas must declare additionalProperties")
        if additional is False:
            pass
        elif isinstance(additional, dict):
            if root:
                fail(f"{path}: parameters schema must set additionalProperties:false")
            validate_schema(additional, f"{path}.additionalProperties", depth=depth + 1)
        else:
            fail(f"{path}: additionalProperties must be false or a schema object")
    elif "additionalProperties" in schema:
        fail(f"{path}.additionalProperties: only valid for object schemas")


def validate_value(schema: dict, value, path: str) -> None:
    types = normalize_types(schema, path)
    # `schema` was validated first, so type is present and well-formed.
    if not any(schema_value_matches(t, value) for t in types):
        fail(
            f"{path}: expected {' or '.join(types)}, got {describe_value(value)}"
        )
    if "enum" in schema:
        allowed = {canonical(item) for item in schema["enum"]}
        if canonical(value) not in allowed:
            fail(
                f"{path}: value {value!r} is not one of the allowed enum values"
            )
    if isinstance(value, str):
        if "minLength" in schema and len(value) < schema["minLength"]:
            fail(f"{path}: string is shorter than minLength {schema['minLength']}")
        if "maxLength" in schema and len(value) > schema["maxLength"]:
            fail(f"{path}: string exceeds maxLength {schema['maxLength']}")
    if is_number(value):
        if "minimum" in schema and value < schema["minimum"]:
            fail(f"{path}: number is below minimum {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            fail(f"{path}: number is above maximum {schema['maximum']}")
    if isinstance(value, list):
        if "minItems" in schema and len(value) < schema["minItems"]:
            fail(f"{path}: array has fewer than minItems {schema['minItems']}")
        if "maxItems" in schema and len(value) > schema["maxItems"]:
            fail(f"{path}: array exceeds maxItems {schema['maxItems']}")
        if "items" in schema:
            for i, item in enumerate(value):
                validate_value(schema["items"], item, f"{path}[{i}]")
    if isinstance(value, dict):
        properties = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in value:
                fail(f"{path}: missing required field {name!r}")
        for name, child in properties.items():
            if name in value:
                validate_value(child, value[name], f"{path}.{name}")
        additional = schema.get("additionalProperties")
        if additional is False:
            for name in value:
                if name not in properties:
                    fail(
                        f"{path}.{name}: unknown field (additionalProperties is false)"
                    )
        elif isinstance(additional, dict):
            for name, child in value.items():
                if name not in properties:
                    validate_value(additional, child, f"{path}.{name}")


def collect_placeholders(node, path: str, names: set) -> None:
    if isinstance(node, dict):
        for key, child in node.items():
            collect_placeholders(child, f"{path}.{key}", names)
    elif isinstance(node, list):
        for i, child in enumerate(node):
            collect_placeholders(child, f"{path}[{i}]", names)
    elif isinstance(node, str):
        match = PLACEHOLDER_RE.match(node)
        if match:
            names.add(match.group(1))
        elif "{{" in node or "}}" in node:
            fail(
                f"template {path}: {node!r} looks like a placeholder but is not a "
                "whole-string value of the form \"{{identifier}}\""
            )


def read_text(path: Path, what: str) -> str:
    if not path.is_file():
        fail(f"missing {what}: {path}")
    try:
        return path.read_text(encoding="utf-8")
    except Exception as exc:  # noqa: BLE001
        fail(f"{path}: cannot read: {exc}")


def validate_frontmatter(text: str, skill_id: str, path: Path) -> None:
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        fail(f"{path}: SKILL.md must start with --- frontmatter")
    closing = None
    for i in range(1, len(lines)):
        if lines[i].strip() == "---":
            closing = i
            break
    if closing is None:
        fail(f"{path}: SKILL.md frontmatter is not closed with ---")
    fields = {}
    for line in lines[1:closing]:
        if not line.strip():
            continue
        if ":" not in line:
            fail(f"{path}: malformed frontmatter line {line!r}")
        key, value = line.split(":", 1)
        key = key.strip()
        if not key:
            fail(f"{path}: empty frontmatter key")
        if key in fields:
            fail(f"{path}: duplicate frontmatter key {key!r}")
        fields[key] = value.strip()
    if fields.get("name") != skill_id:
        fail(
            f"{path}: frontmatter name {fields.get('name')!r} must equal skill id "
            f"{skill_id!r}"
        )
    description = fields.get("description", "")
    if not description:
        fail(f"{path}: frontmatter description must be non-empty")
    body = "\n".join(lines[closing + 1 :]).strip()
    if not body:
        fail(f"{path}: SKILL.md body must be non-empty after frontmatter")


def validate_manifest(skill_dir: Path, data) -> dict:
    if not isinstance(data, dict):
        fail(f"{skill_dir / 'skill.json'}: manifest must be a JSON object")
    for field in REQUIRED_FIELDS:
        if field not in data:
            fail(f"{skill_dir / 'skill.json'}: missing required field {field!r}")
    unknown = sorted(set(data) - ALLOWED_FIELDS)
    if unknown:
        fail(
            f"{skill_dir / 'skill.json'}: unknown field(s) {', '.join(unknown)}"
        )

    skill_id = data["id"]
    if not isinstance(skill_id, str) or not ID_RE.match(skill_id):
        fail(f"{skill_dir / 'skill.json'}: id must be snake_case ([a-z][a-z0-9_]*)")
    if skill_dir.name != skill_id:
        fail(
            f"{skill_dir}: directory name must equal skill id {skill_id!r}"
        )
    version = data["version"]
    if not isinstance(version, str) or not VERSION_RE.match(version):
        fail(f"{skill_dir / 'skill.json'}: version must be semver-ish X.Y.Z")
    for field in ("title", "description", "when_to_use"):
        value = data[field]
        if not isinstance(value, str) or not value.strip():
            fail(f"{skill_dir / 'skill.json'}: {field} must be a non-empty string")
        if "\n" in value:
            fail(f"{skill_dir / 'skill.json'}: {field} must be a single line")
    kind = data["kind"]
    if kind not in ("template", "guide"):
        fail(f"{skill_dir / 'skill.json'}: kind must be template or guide")
    produces = data["produces"]
    if produces not in ("flow", "pipeline", "none"):
        fail(f"{skill_dir / 'skill.json'}: produces must be flow, pipeline or none")
    if data["write"] is not False:
        fail(f"{skill_dir / 'skill.json'}: write must be false")
    if kind == "template" and produces not in ("flow", "pipeline"):
        fail(f"{skill_dir / 'skill.json'}: template skills must produce flow or pipeline")
    if kind == "guide" and produces != "none":
        fail(f"{skill_dir / 'skill.json'}: guide skills must set produces to none")

    skill_md_name = data["skill_md"]
    if not isinstance(skill_md_name, str) or Path(skill_md_name).name != skill_md_name:
        fail(f"{skill_dir / 'skill.json'}: skill_md must be a plain file name")

    template_name = data.get("template")
    if kind == "template":
        if not isinstance(template_name, str) or not template_name:
            fail(f"{skill_dir / 'skill.json'}: template skill requires a template file name")
        if Path(template_name).name != template_name:
            fail(f"{skill_dir / 'skill.json'}: template must be a plain file name")
        if not template_name.endswith(".json"):
            fail(f"{skill_dir / 'skill.json'}: template file must end with .json")
    else:
        if template_name is not None:
            fail(f"{skill_dir / 'skill.json'}: guide must not declare a template")

    allowed_files = {"skill.json", skill_md_name}
    if template_name is not None:
        allowed_files.add(template_name)
    for entry in sorted(skill_dir.iterdir()):
        if entry.is_dir() or entry.name not in allowed_files:
            fail(
                f"{skill_dir}: unexpected entry {entry.name!r}; allowed files are "
                f"{', '.join(sorted(allowed_files))}"
            )
    for name in sorted(allowed_files):
        if not (skill_dir / name).is_file():
            fail(f"{skill_dir}: missing file {name}")

    parameters = data["parameters"]
    validate_schema(parameters, "$.parameters", root=True)
    required = parameters["required"]
    properties = parameters["properties"]

    examples = data["examples"]
    if not isinstance(examples, list):
        fail(f"{skill_dir / 'skill.json'}: examples must be an array")
    if kind == "template" and not examples:
        fail(f"{skill_dir / 'skill.json'}: template skills require at least one example")
    for i, example in enumerate(examples):
        validate_value(parameters, example, f"$.examples[{i}]")

    template_text = None
    if template_name is not None:
        template_text = read_text(skill_dir / template_name, f"{template_name} for {skill_id}")
        try:
            template = json.loads(template_text)
        except Exception as exc:  # noqa: BLE001
            fail(f"{skill_dir / template_name}: invalid JSON: {exc}")
        placeholders = set()
        collect_placeholders(template, "$", placeholders)
        for name in sorted(placeholders):
            if name not in properties:
                fail(
                    f"{skill_dir / template_name}: placeholder {{{{{name}}}}} is not "
                    "declared in parameters.properties"
                )
            if name not in required:
                fail(
                    f"{skill_dir / template_name}: placeholder {{{{{name}}}}} must be "
                    "listed in parameters.required (placeholders cannot be optional)"
                )
        for name in required:
            if name not in placeholders:
                fail(
                    f"{skill_dir / template_name}: required parameter {name!r} is not "
                    "referenced by the template"
                )

    skill_md_path = skill_dir / skill_md_name
    skill_md_text = read_text(skill_md_path, f"{skill_md_name} for {skill_id}")
    validate_frontmatter(skill_md_text, skill_id, skill_md_path)

    return {
        "id": skill_id,
        "version": version,
        "title": data["title"],
        "description": data["description"],
        "when_to_use": data["when_to_use"],
        "kind": kind,
        "produces": produces,
        "write": False,
        "parameters": parameters,
        "examples": examples,
        "template": template_text,
        "skill_md": skill_md_text,
    }


def collect() -> str:
    if not SKILLS_DIR.is_dir():
        fail(f"missing skills directory: {SKILLS_DIR}")
    entries = []
    ids = set()
    for skill_dir in sorted(SKILLS_DIR.iterdir()):
        if not skill_dir.is_dir():
            fail(f"{skill_dir}: unexpected non-directory entry in skills/")
        manifest_path = skill_dir / "skill.json"
        if not manifest_path.is_file():
            fail(f"{skill_dir}: missing skill.json")
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001
            fail(f"{manifest_path}: invalid JSON: {exc}")
        entry = validate_manifest(skill_dir, data)
        if entry["id"] in ids:
            fail(f"{manifest_path}: duplicate skill id {entry['id']!r}")
        ids.add(entry["id"])
        entries.append(entry)
    if not entries:
        fail("no skills found under skills/*/skill.json")
    entries.sort(key=lambda entry: entry["id"])
    payload = {"skills": entries}
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    lines = [
        "// GENERATED by tools/gen_skill_catalog.py; do not edit by hand.",
        "// Source of truth: skills/*/skill.json",
        "",
        "///|",
        "let skill_catalog_json : String =",
        "  #|" + text,
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    rendered = collect()
    if "--check" in sys.argv[1:]:
        if not OUT.exists() or OUT.read_text(encoding="utf-8") != rendered:
            print(f"gen_skill_catalog: {OUT} is stale; run tools/gen_skill_catalog.py")
            raise SystemExit(1)
        print("skill catalog up to date")
        return
    OUT.write_text(rendered, encoding="utf-8")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
