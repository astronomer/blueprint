"""Blueprint CLI for managing reusable task templates and validating DAG definitions."""

import contextlib
import copy
import datetime as dt
import json
import math
import sys
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import click
import yaml
from click.core import ParameterSource
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.syntax import Syntax
from rich.table import Table

from blueprint.core import BlueprintDagArgs, DefaultDagArgs
from blueprint.errors import DagArgsNotFoundError, MultipleDagArgsError
from blueprint.loaders import discover_yaml_files, get_blueprint_info, validate_yaml
from blueprint.registry import BlueprintRegistry
from blueprint.utils import display_path

console = Console()


def _json_default(value: Any) -> Any:
    """Convert non-JSON-native values for CLI JSON serialization."""
    if isinstance(value, dt.date):
        return value.isoformat()
    return str(value)


def _replace_non_finite(value: Any) -> Any:
    """Replace floats that JSON cannot represent with their string names."""
    if isinstance(value, dict):
        return {key: _replace_non_finite(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_replace_non_finite(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        if math.isnan(value):
            return "NaN"
        return "Infinity" if value > 0 else "-Infinity"
    return value


def _to_json(payload: Any) -> str:
    """Serialize a payload as indented, standard JSON."""
    return json.dumps(
        _replace_non_finite(payload), indent=2, default=_json_default, allow_nan=False
    )


def _emit_json(payload: Any) -> None:
    """Write formatted JSON to stdout without Rich wrapping or ANSI codes."""
    click.echo(_to_json(payload))


@contextlib.contextmanager
def _isolate_stdout(enabled: bool) -> Generator[None, None, None]:
    """Redirect incidental stdout output to stderr while preparing JSON responses."""
    if not enabled:
        yield
        return
    with contextlib.redirect_stdout(sys.stderr):
        yield


def _emit_error(
    error: Exception | str,
    *,
    json_output: bool = False,
    hint: str | None = None,
    json_fields: dict[str, Any] | None = None,
) -> None:
    """Report a CLI error in either human-readable or JSON format."""
    if json_output:
        payload: dict[str, Any] = {**(json_fields or {}), "error": str(error)}
        if isinstance(error, Exception):
            payload["error_type"] = type(error).__name__
        if hint:
            payload["hint"] = hint
        _emit_json(payload)
        return

    if (
        isinstance(error, Exception)
        and hasattr(error, "_format_message")
        and callable(error._format_message)
    ):
        console.print(error._format_message())
    else:
        suffix = f"\n  • {hint}" if hint else ""
        console.print(f"[red]Error:[/red] {error}{suffix}")


def _output_format_options(func: Callable[..., Any]) -> Callable[..., Any]:
    """Attach --output-format and --json options to a Click command."""
    func = click.option(
        "--json",
        "as_json",
        is_flag=True,
        default=False,
        help="Output as JSON (shorthand for --output-format=json).",
    )(func)
    return click.option(
        "--output-format",
        "output_format",
        type=click.Choice(["text", "json"], case_sensitive=False),
        default="text",
        help="Output format (default: text).",
    )(func)


def _use_json_output(output_format: str, as_json: bool) -> bool:
    """Resolve whether the active command should emit JSON."""
    ctx = click.get_current_context(silent=True)
    if (
        as_json
        and ctx is not None
        and ctx.get_parameter_source("output_format") is ParameterSource.COMMANDLINE
        and output_format.lower() != "json"
    ):
        msg = "Cannot combine --json with --output-format=text."
        raise click.UsageError(msg)
    return as_json or output_format.lower() == "json"


@click.group(context_settings={"help_option_names": ["-h", "--help"]})
@click.version_option(None, "-v", "--version", package_name="airflow-blueprint")
def cli():
    """Blueprint - Reusable task templates composed into Airflow DAGs.

    Define reusable blueprint classes in Python, compose them into DAGs
    with YAML, and let Blueprint handle validation and wiring.
    """


def _get_configs_to_check(path: str | None) -> list[Path]:
    """Get list of configuration files to check.

    An explicit path is always checked, even if an ``.airflowignore`` entry
    matches it; directory-wide discovery skips ignored files.
    """
    if path:
        return [Path(path)]

    return discover_yaml_files(Path(), "*.dag.yaml")


def _lint_failure(
    config_path: Path, profile: str | None, error: Exception, *, json_output: bool
) -> dict[str, Any]:
    """Report a failed validation and return its result entry."""
    if not json_output:
        label = escape(f"{config_path}" + (f" [{profile}]" if profile else ""))
        console.print(f"[red]FAIL[/red] {label}")
        if hasattr(error, "_format_message") and callable(error._format_message):
            console.print(error._format_message())
        else:
            console.print(f"  [red]Error:[/red] {error}")
    return {
        "file": str(config_path),
        "profile": profile,
        "status": "fail",
        "dag_id": None,
        "dag_args": None,
        "error": str(error),
        "error_type": type(error).__name__,
    }


def _validate_config(
    config_path: Path,
    bp_registry: BlueprintRegistry,
    profile: str | None = None,
    search_root: Path | None = None,
    render_templates: bool = True,
    *,
    json_output: bool = False,
) -> dict[str, Any]:
    """Validate a single configuration file.

    Args:
        config_path: Path to the .dag.yaml file to validate.
        bp_registry: An already-discovered registry to validate against.
        profile: Active variable profile.
        search_root: Outermost directory searched for vars files.
        render_templates: Whether to render Jinja in the YAML before validating it.
        json_output: Suppress human-readable console output when emitting JSON.

    Returns:
        Dictionary describing the validation result for this file and profile.
    """
    label = escape(f"{config_path}" + (f" [{profile}]" if profile else ""))
    try:
        result = validate_yaml(
            str(config_path),
            bp_registry=bp_registry,
            profile=profile,
            search_root=search_root,
            render_templates=render_templates,
        )
    except Exception as e:
        return _lint_failure(config_path, profile, e, json_output=json_output)
    else:
        dag_id = result.get("dag_id")
        template = bp_registry.resolve_dag_args(config_path)
        dag_args_name = None if template is DefaultDagArgs else template.template_name()
        if not json_output:
            applied = "" if dag_args_name is None else f", dag_args={dag_args_name}"
            console.print(f"[green]PASS[/green] {label} (dag_id={dag_id}{applied})")
        return {
            "file": str(config_path),
            "profile": profile,
            "status": "pass",
            "dag_id": dag_id,
            "dag_args": dag_args_name,
        }


def _find_duplicate_dag_ids(dag_ids_to_files: dict[str, list[Path]]) -> dict[str, list[Path]]:
    """Return DAG IDs mapped to multiple configuration files."""
    return {dag_id: files for dag_id, files in dag_ids_to_files.items() if len(files) > 1}


def _check_duplicate_dag_ids(dag_ids_to_files: dict[str, list[Path]]) -> bool:
    """Check for duplicate DAG IDs and report errors.

    Returns:
        True if duplicates found, False otherwise
    """
    from blueprint.errors import DuplicateDAGIdError

    duplicates = _find_duplicate_dag_ids(dag_ids_to_files)
    for dag_id, config_files in duplicates.items():
        console.print("\n[red]Duplicate DAG ID detected:[/red]")
        error = DuplicateDAGIdError(dag_id, config_files)
        console.print(str(error))
    return bool(duplicates)


def _profiles_for_config(
    config_path: Path, profile: str | None, vars_root: Path
) -> list[str | None]:
    """Return the profiles to validate a configuration file against."""
    if profile is not None:
        return [profile]
    from blueprint.vars import declared_profiles

    declared = declared_profiles(config_path, search_root=vars_root)
    return list(declared) if declared else [None]


def _lint_configs(
    configs_to_check: list[Path],
    reg: BlueprintRegistry,
    profile: str | None,
    vars_root: Path,
    render_templates: bool,
    *,
    json_output: bool,
) -> tuple[list[dict[str, Any]], dict[str, list[Path]], bool]:
    """Validate all config files and collect results, duplicate DAG IDs, and error state."""
    errors_found = False
    dag_ids_to_files: dict[str, list[Path]] = {}
    valid_count = 0
    all_results: list[dict[str, Any]] = []

    for config_path in configs_to_check:
        try:
            profiles_to_check = _profiles_for_config(config_path, profile, vars_root)
        except Exception as e:
            all_results.append(_lint_failure(config_path, None, e, json_output=json_output))
            errors_found = True
            continue
        results = [
            _validate_config(
                config_path,
                reg,
                profile=p,
                search_root=vars_root,
                render_templates=render_templates,
                json_output=json_output,
            )
            for p in profiles_to_check
        ]
        all_results.extend(results)
        success = all(entry["status"] == "pass" for entry in results)

        seen_ids = {
            entry["dag_id"] for entry in results if entry["status"] == "pass" and entry["dag_id"]
        }
        for dag_id in seen_ids:
            dag_ids_to_files.setdefault(dag_id, []).append(config_path)

        if success and seen_ids:
            valid_count += 1
        elif not success:
            errors_found = True

    duplicates = _find_duplicate_dag_ids(dag_ids_to_files) if valid_count > 1 else {}
    if duplicates:
        errors_found = True
        if not json_output:
            _check_duplicate_dag_ids(dag_ids_to_files)

    return all_results, duplicates, errors_found


@cli.command()
@click.argument("path", required=False, type=click.Path(exists=True))
@click.option("--template-dir", default=None, help="Directory containing blueprint files")
@click.option(
    "--entry-points/--no-entry-points",
    default=True,
    help="Discover blueprints from installed packages via entry points.",
)
@click.option(
    "--root",
    default=None,
    type=click.Path(exists=True, file_okay=False),
    help="Outermost directory searched for blueprint.vars.yaml. Defaults to the current "
    "directory; set it to the same path build_all_airflow_dags() uses.",
)
@click.option("--profile", default=None, help="Variable profile to resolve against.")
@click.option(
    "--render-templates/--no-render-templates",
    default=True,
    help="Render Jinja in the YAML before validating it. Turn it off for DAGs built with "
    "render_templates=False.",
)
@_output_format_options
def lint(
    path: str | None,
    template_dir: str | None,
    entry_points: bool,
    root: str | None,
    profile: str | None,
    render_templates: bool,
    *,
    output_format: str = "text",
    as_json: bool = False,
):
    """Validate DAG YAML definitions.

    If PATH is provided, validate a specific file.
    Otherwise, validate all .dag.yaml files in the current directory tree,
    skipping files matched by .airflowignore entries.

    Top-level DAG fields are validated against the DAG args template defined
    closest above each file, the same one the builder uses.

    --root scopes the search for blueprint.vars.yaml files only; it does not
    change which .dag.yaml files are validated.
    """
    json_output = _use_json_output(output_format, as_json)
    vars_root = Path(root) if root else Path.cwd()
    with _isolate_stdout(json_output):
        configs_to_check = _get_configs_to_check(path)

    if not configs_to_check:
        if json_output:
            _emit_json({"valid": True, "results": [], "duplicate_dag_ids": {}})
        else:
            console.print("[yellow]No .dag.yaml files found.[/yellow]")
        return

    reg = _discover(
        template_dir,
        entry_points,
        json_output=json_output,
        json_fields={"valid": False, "results": [], "duplicate_dag_ids": {}},
    )
    with _isolate_stdout(json_output):
        all_results, duplicates, errors_found = _lint_configs(
            configs_to_check, reg, profile, vars_root, render_templates, json_output=json_output
        )

    if json_output:
        _emit_json(
            {
                "valid": not errors_found,
                "results": all_results,
                "duplicate_dag_ids": {
                    dag_id: [str(p) for p in files] for dag_id, files in duplicates.items()
                },
            }
        )

    if errors_found:
        sys.exit(1)


def _print_dag_args_table(templates: list[dict[str, Any]], base: Path) -> None:
    """Render discovered DAG args templates, flagging the project default."""
    table = Table(title="DAG Args Templates", show_lines=True)
    table.add_column("Name", style="cyan", no_wrap=True)
    table.add_column("Applies to", style="green", overflow="fold")
    table.add_column("Fallback", style="yellow", no_wrap=True)
    table.add_column("Description", overflow="fold")
    table.add_column("Location", style="dim", overflow="fold")

    for template in templates:
        desc = template["description"].split("\n")[0] if template["description"] else "-"
        directory = template["directory"]
        applies_to = f"{display_path(directory, base=base)}/" if directory else "installed package"
        if template["ambiguous"]:
            applies_to += " (ambiguous)"
        location = template["location"]
        fallback = "declared" if template["is_default"] else ""
        if template["is_fallback"] and not template["is_default"]:
            fallback = "only template"
        table.add_row(
            template["name"],
            applies_to,
            fallback,
            desc,
            display_path(location, base=base) if location else "-",
        )

    console.print(table)


def _vars_table(resolved, config_path: Path, declared: list[str]) -> Table:
    """Build the table of resolved variables shown by `blueprint vars`."""
    title = f"Variables for {config_path.name}"
    if resolved.profile:
        title += f" (profile: {resolved.profile})"
    elif declared:
        title += f" (no profile selected; declared: {', '.join(declared)})"

    table = Table(title=title, show_lines=False)
    table.add_column("Variable", style="cyan", no_wrap=True)
    table.add_column("Value", style="green", overflow="fold")
    table.add_column("Source", style="dim", overflow="fold")

    base = config_path.parent.resolve()
    for name in sorted(resolved.available):
        try:
            value = escape(repr(resolved.resolve_name(name)))
        except Exception as e:
            value = f"[red]{type(e).__name__}[/red]"
            if isinstance(resolved.available[name], dict):
                value = "[yellow]varies by profile[/yellow]"
        source = resolved.sources.get(name)
        source_str = display_path(str(source), base=base) if source else "-"
        table.add_row(name, value, source_str)

    return table


def _serialize_vars(
    resolved: Any,
    config_path: Path,
    declared: list[str],
    *,
    unused: bool,
    referenced_known: bool,
) -> dict[str, Any]:
    """Build a JSON-serializable payload describing resolved DAG variables."""
    from blueprint import vars as bp_vars

    base = config_path.parent.resolve()
    variables: list[dict[str, Any]] = []
    for name in sorted(resolved.available):
        source = resolved.sources.get(name)
        source_str = display_path(str(source), base=base) if source else None
        entry: dict[str, Any] = {"name": name, "value": None, "source": source_str}
        try:
            entry["value"] = resolved.resolve_name(name)
            entry["status"] = "resolved"
        except Exception as e:
            if resolved.profile is None and isinstance(resolved.available[name], dict):
                entry["status"] = "varies_by_profile"
            else:
                entry["status"] = "error"
                entry["error"] = str(e)
                entry["error_type"] = type(e).__name__
        variables.append(entry)

    payload: dict[str, Any] = {
        "file": str(config_path),
        "profile": resolved.profile,
        "declared_profiles": declared,
        "variables": variables,
    }
    if unused:
        if referenced_known:
            payload["unused"] = bp_vars.unused_variables(resolved)
        else:
            payload["unused"] = None
            payload["warning"] = "Pass --profile to see which variables this DAG references."
    return payload


@cli.command("vars")
@click.argument("path", type=click.Path(exists=True))
@click.option(
    "--root",
    default=None,
    type=click.Path(exists=True, file_okay=False),
    help="Outermost directory searched for blueprint.vars.yaml. Defaults to the current "
    "directory; set it to the same path build_all_airflow_dags() uses.",
)
@click.option("--profile", default=None, help="Variable profile to resolve against.")
@click.option(
    "--unused",
    is_flag=True,
    default=False,
    help="Show variables this DAG does not reference.",
)
@_output_format_options
def show_vars(
    path: str,
    profile: str | None,
    unused: bool,
    root: str | None,
    *,
    output_format: str = "text",
    as_json: bool = False,
):
    """Show resolved variables for a DAG YAML file, and where each came from."""
    from blueprint import vars as bp_vars
    from blueprint.loaders import render_yaml_template

    json_output = _use_json_output(output_format, as_json)
    config_path = Path(path)

    try:
        with _isolate_stdout(json_output):
            config, _ = render_yaml_template(
                config_path, context={"profile": profile}, use_airflow_context=False
            )
            vars_root = Path(root) if root else Path.cwd()
            declared = bp_vars.declared_profiles(config_path, search_root=vars_root)
            resolved = bp_vars.collect(config, config_path, profile=profile, search_root=vars_root)
            referenced_known = False
            if profile is not None or not declared:
                _remaining, full = bp_vars.resolve(
                    config, config_path, profile=profile, search_root=vars_root
                )
                resolved, referenced_known = full, True
    except Exception as e:
        _emit_error(e, json_output=json_output)
        sys.exit(1)

    if json_output:
        _emit_json(
            _serialize_vars(
                resolved,
                config_path,
                declared,
                unused=unused,
                referenced_known=referenced_known,
            )
        )
        return

    console.print(_vars_table(resolved, config_path, declared))

    if unused and not referenced_known:
        console.print(
            "\n[yellow]Pass --profile to see which variables this DAG references.[/yellow]"
        )
    elif unused:
        never_used = bp_vars.unused_variables(resolved)
        if never_used:
            console.print(f"\n[yellow]Not referenced by this DAG:[/yellow] {', '.join(never_used)}")
        else:
            console.print("\n[green]Every variable in scope is referenced by this DAG.[/green]")


def _serialize_list_output(
    blueprints: list[dict[str, Any]],
    dag_args_templates: list[dict[str, Any]],
    base: Path,
) -> dict[str, Any]:
    """Build a JSON-serializable payload for `blueprint list`."""
    serialized_blueprints = []
    for bp in blueprints:
        latest_location = bp["locations"].get(bp["latest_version"])
        serialized_blueprints.append(
            {
                "name": bp["name"],
                "class": bp["class"],
                "description": bp["description"],
                "versions": bp["versions"],
                "latest_version": bp["latest_version"],
                "location": display_path(latest_location, base=base) if latest_location else None,
                "locations": {
                    str(v): display_path(loc, base=base) if loc else None
                    for v, loc in bp["locations"].items()
                },
            }
        )

    serialized_dag_args = [
        {
            "name": template["name"],
            "description": template["description"],
            "is_default": template["is_default"],
            "is_fallback": template["is_fallback"],
            "directory": display_path(template["directory"], base=base)
            if template["directory"]
            else None,
            "ambiguous": template["ambiguous"],
            "location": display_path(template["location"], base=base)
            if template["location"]
            else None,
        }
        for template in dag_args_templates
    ]

    return {"blueprints": serialized_blueprints, "dag_args": serialized_dag_args}


@cli.command("list")
@click.option("--template-dir", default=None, help="Directory containing blueprint files")
@click.option(
    "--entry-points/--no-entry-points",
    default=True,
    help="Discover blueprints from installed packages via entry points.",
)
@_output_format_options
def list_blueprints(
    template_dir: str | None,
    entry_points: bool,
    *,
    output_format: str = "text",
    as_json: bool = False,
):
    """List available blueprints and DAG args templates."""
    json_output = _use_json_output(output_format, as_json)
    reg = _discover(template_dir, entry_points, json_output=json_output)
    blueprints = reg.list_blueprints()
    dag_args_templates = reg.list_dag_args()
    base = Path(template_dir).resolve() if template_dir else Path.cwd()

    if json_output:
        _emit_json(_serialize_list_output(blueprints, dag_args_templates, base))
        return

    if not blueprints and not dag_args_templates:
        console.print("[yellow]No blueprints or DAG args templates found.[/yellow]")
        return

    if dag_args_templates:
        _print_dag_args_table(dag_args_templates, base)

    if not blueprints:
        return

    table = Table(title="Available Blueprints", show_lines=True)
    table.add_column("Name", style="cyan", no_wrap=True)
    table.add_column("Versions", style="green", no_wrap=True)
    table.add_column("Description", overflow="fold")
    table.add_column("Class", style="dim", no_wrap=False)
    table.add_column("Location", style="dim", overflow="fold")

    for bp in blueprints:
        versions_str = ", ".join(str(v) for v in bp["versions"])
        desc = bp["description"].split("\n")[0] if bp["description"] else "-"
        location = bp["locations"].get(bp["latest_version"])
        location_str = display_path(location, base=base) if location else "-"
        table.add_row(bp["name"], versions_str, desc, bp["class"], location_str)

    console.print(table)


def _build_example_step(
    blueprint_name: str, version: int | None, info: dict[str, Any]
) -> dict[str, object]:
    """Construct an example step dictionary from blueprint parameter metadata."""
    example_step: dict[str, object] = {"blueprint": blueprint_name}
    if version:
        example_step["version"] = version
    for param_name, param_info in info["parameters"].items():
        if param_info["required"]:
            example_step[param_name] = f"<{param_info['type']}>"
        elif param_info.get("default") is not None:
            example_step[param_name] = param_info["default"]
    return example_step


@cli.command()
@click.argument("blueprint_name")
@click.option("--version", "-v", type=int, default=None, help="Specific version (default: latest)")
@click.option("--template-dir", default=None, help="Directory containing blueprint files")
@click.option(
    "--entry-points/--no-entry-points",
    default=True,
    help="Discover blueprints from installed packages via entry points.",
)
@_output_format_options
def describe(
    blueprint_name: str,
    version: int | None,
    template_dir: str | None,
    entry_points: bool,
    *,
    output_format: str = "text",
    as_json: bool = False,
):
    """Show blueprint parameters and documentation."""
    json_output = _use_json_output(output_format, as_json)
    try:
        with _isolate_stdout(json_output):
            info = get_blueprint_info(
                blueprint_name, template_dir, version=version, discover_entry_points=entry_points
            )
    except Exception as e:
        _emit_error(e, json_output=json_output)
        sys.exit(1)

    example_step = _build_example_step(blueprint_name, version, info)

    if json_output:
        base = Path(template_dir).resolve() if template_dir else Path.cwd()
        current_location = info["locations"].get(info["version"])
        _emit_json(
            {
                "name": info["name"],
                "class": info["class"],
                "version": info["version"],
                "versions": info["versions"],
                "description": info["description"],
                "location": display_path(current_location, base=base) if current_location else None,
                "locations": {
                    str(v): display_path(loc, base=base) if loc else None
                    for v, loc in info["locations"].items()
                },
                "parameters": info["parameters"],
                "schema": info["schema"],
                "example": {"my_step": example_step},
            }
        )
        return

    versions_str = ", ".join(str(v) for v in info["versions"])
    console.print(
        Panel(
            f"[bold cyan]{info['class']}[/bold cyan] (v{info['version']})\n"
            f"{info['description']}\n"
            f"Available versions: {versions_str}",
            title=f"Blueprint: {info['name']}",
        )
    )

    if info["parameters"]:
        table = Table(title="Parameters")
        table.add_column("Name", style="cyan")
        table.add_column("Type", style="green")
        table.add_column("Required", style="yellow")
        table.add_column("Default", style="magenta")
        table.add_column("Description")

        for param_name, param_info in info["parameters"].items():
            table.add_row(
                param_name,
                param_info["type"],
                "Yes" if param_info["required"] else "No",
                str(param_info.get("default", "-")),
                param_info.get("description", "-") or "-",
            )

        console.print(table)

    console.print("\n[bold]Example YAML step:[/bold]")

    yaml_syntax = Syntax(
        yaml.dump({"my_step": example_step}, default_flow_style=False, sort_keys=False),
        "yaml",
        theme="monokai",
    )
    console.print(yaml_syntax)


def _dag_args_template_or_exit(
    bp_registry: BlueprintRegistry,
    name: str,
    template_dir: str | None,
    *,
    json_output: bool = False,
) -> type[BlueprintDagArgs]:
    """Look up a named DAG args template, or resolve the one applying in a directory."""
    if not name:
        return _resolve_dag_args_or_exit(
            bp_registry,
            Path(template_dir or "."),
            hint="Or name one with --dag-args NAME",
            json_output=json_output,
        )

    try:
        return bp_registry.get_dag_args(name)
    except DagArgsNotFoundError as e:
        _emit_error(e, json_output=json_output)
        sys.exit(1)


def _resolve_dag_args_or_exit(
    bp_registry: BlueprintRegistry,
    target_dir: Path,
    hint: str,
    *,
    json_output: bool = False,
) -> type[BlueprintDagArgs]:
    """Resolve the template that applies in a directory, or explain the choice and exit.

    Args:
        bp_registry: An already-discovered registry.
        target_dir: Directory to resolve the template for.
        hint: What the calling command offers for narrowing the choice.
        json_output: Emit error payload as JSON when True.
    """
    try:
        return bp_registry.resolve_dag_args(target_dir)
    except MultipleDagArgsError as e:
        _emit_error(e, json_output=json_output, hint=hint)
        sys.exit(1)


def _discover(
    template_dir: str | None,
    entry_points: bool,
    *,
    json_output: bool = False,
    json_fields: dict[str, Any] | None = None,
) -> BlueprintRegistry:
    """Discover blueprints and templates, reporting discovery failures instead of raising."""
    from blueprint.loaders import get_registry

    try:
        with _isolate_stdout(json_output):
            return get_registry(template_dir, discover_entry_points=entry_points)
    except Exception as e:
        _emit_error(e, json_output=json_output, json_fields=json_fields)
        sys.exit(1)


def _get_trigger_rule_values() -> list[str]:
    """Get valid trigger rule values from the installed Airflow version."""
    import contextlib
    import io
    import warnings

    with warnings.catch_warnings(), contextlib.redirect_stderr(io.StringIO()):
        warnings.simplefilter("ignore")
        from airflow.utils.trigger_rule import TriggerRule

    return sorted(str(r.value) for r in TriggerRule)


def _build_version_schema(
    blueprint_name: str,
    version: int,
    raw_schema: dict,
    trigger_rule_values: list[str],
) -> dict:
    """Build a schema variant for a single version of a blueprint."""
    schema_data = copy.deepcopy(raw_schema)

    if "properties" not in schema_data:
        schema_data["properties"] = {}

    schema_data["properties"]["blueprint"] = {
        "type": "string",
        "const": blueprint_name,
        "description": "The blueprint template to use",
    }
    schema_data["properties"]["version"] = {
        "type": "integer",
        "const": version,
        "description": "The blueprint version",
    }
    schema_data["properties"]["depends_on"] = {
        "type": "array",
        "items": {"type": "string"},
        "description": "Steps that must complete before this step runs",
        "default": [],
    }
    schema_data["properties"]["trigger_rule"] = {
        "type": "string",
        "enum": trigger_rule_values,
        "description": "Trigger rule for this step (default: all_success)",
    }

    if "required" not in schema_data:
        schema_data["required"] = []
    schema_data["required"].insert(0, "blueprint")
    if "version" not in schema_data["required"]:
        schema_data["required"].insert(1, "version")

    schema_data["title"] = blueprint_name
    schema_data["templateType"] = "blueprint"
    schema_data.pop("$schema", None)

    return schema_data


def _build_dag_yaml_schema(dag_args_schema: dict) -> dict:
    schema = copy.deepcopy(dag_args_schema)
    schema["$schema"] = "http://json-schema.org/draft-07/schema#"
    schema["title"] = "DAG"
    schema["templateType"] = "dag_args"
    props = schema.setdefault("properties", {})
    props["dag_id"] = {"type": "string", "description": "Unique DAG identifier"}
    props["steps"] = {
        "type": "object",
        "description": "Blueprint step definitions",
        "additionalProperties": {"type": "object"},
    }
    required = schema.setdefault("required", [])
    for field in ("dag_id", "steps"):
        if field not in required:
            required.insert(0, field)
    return schema


def _write_schema(schema_data: dict[str, Any], output: str | None, *, json_output: bool) -> None:
    """Write a schema to a file or stdout."""
    json_str = _to_json(schema_data)

    if output:
        try:
            Path(output).write_text(json_str)
        except OSError as e:
            _emit_error(e, json_output=json_output)
            sys.exit(1)
        if json_output:
            _emit_json({"output": output})
        else:
            console.print(f"[green]Schema written to {output}[/green]")
    elif not json_output and sys.stdout.isatty():
        syntax = Syntax(json_str, "json", theme="monokai")
        console.print(syntax)
    else:
        click.echo(json_str)


@cli.command()
@click.argument("blueprint_name", required=False, default=None)
@click.option(
    "--dag-args",
    "dag_args",
    is_flag=False,
    flag_value="",
    default=None,
    help="Emit schema for DAG-level YAML fields. Omit the value to resolve the template "
    "that applies in --template-dir.",
)
@click.option("--output", "-o", type=click.Path(), help="Output file (default: stdout)")
@click.option("--template-dir", default=None, help="Directory containing blueprint files")
@click.option(
    "--entry-points/--no-entry-points",
    default=True,
    help="Discover blueprints from installed packages via entry points.",
)
@_output_format_options
def schema(
    blueprint_name: str | None,
    dag_args: str | None,
    output: str | None,
    template_dir: str | None,
    entry_points: bool,
    *,
    output_format: str = "text",
    as_json: bool = False,
):
    """Generate JSON Schema for a blueprint's configuration.

    Emits a single schema covering all versions. Multi-version blueprints
    use oneOf discriminated by the version field.

    With --dag-args, emits the schema for DAG-level YAML (dag_id, steps, and
    any custom dag args fields). A project with several DAG args templates has
    one DAG schema per template: pass --dag-args NAME for a specific one, or
    leave it bare for the template covering the template directory itself.
    """
    json_output = _use_json_output(output_format, as_json)

    if dag_args is not None and blueprint_name:
        _emit_error("Cannot use --dag-args with a blueprint name.", json_output=json_output)
        sys.exit(1)

    if dag_args is None and not blueprint_name:
        _emit_error("Provide a blueprint name or use --dag-args.", json_output=json_output)
        sys.exit(1)

    reg = _discover(template_dir, entry_points, json_output=json_output)

    if dag_args is not None:
        dag_args_cls = _dag_args_template_or_exit(
            reg, dag_args, template_dir, json_output=json_output
        )
        with _isolate_stdout(json_output):
            raw_schema = dag_args_cls.get_schema()
        schema_data = _build_dag_yaml_schema(raw_schema)
    else:
        assert blueprint_name is not None
        try:
            with _isolate_stdout(json_output):
                versions_info = reg.get_all_versions_info(blueprint_name)
                trigger_rule_values = _get_trigger_rule_values()
        except Exception as e:
            _emit_error(e, json_output=json_output)
            sys.exit(1)

        variants = [
            _build_version_schema(
                blueprint_name,
                vi["version"],
                vi["schema"],
                trigger_rule_values,
            )
            for vi in versions_info
        ]

        if len(variants) == 1:
            schema_data = variants[0]
            schema_data["$schema"] = "http://json-schema.org/draft-07/schema#"
        else:
            schema_data = {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": blueprint_name,
                "templateType": "blueprint",
                "oneOf": variants,
                "discriminator": {"propertyName": "version"},
            }

    _write_schema(schema_data, output, json_output=json_output)


def _select_blueprint(blueprints: list[dict[str, Any]]) -> dict[str, Any]:
    """Select a blueprint from the available options."""
    console.print("[bold]Available blueprints:[/bold]")
    for i, bp in enumerate(blueprints):
        desc = bp["description"].split("\n")[0] if bp["description"] else "-"
        versions_str = ", ".join(str(v) for v in bp["versions"])
        console.print(f"  {i + 1}. [cyan]{bp['name']}[/cyan] (v{versions_str}) - {desc}")

    while True:
        try:
            choice = int(console.input("\nSelect blueprint (number): ")) - 1
            if 0 <= choice < len(blueprints):
                return blueprints[choice]
            console.print("[red]Invalid selection[/red]")
        except (ValueError, KeyboardInterrupt):
            console.print("\n[yellow]Cancelled[/yellow]")
            sys.exit(0)


def _convert_param_value(value: object, param_info: dict[str, Any]) -> object:
    if value:
        if param_info["type"] == "integer":
            try:
                return int(value)
            except ValueError:
                console.print("[yellow]Warning: Expected integer, using string[/yellow]")
                return value
        elif param_info["type"] == "boolean":
            return value.lower() in ("true", "yes", "1", "on")
        elif param_info["type"] == "array" and isinstance(value, str):
            return [v.strip() for v in value.split(",")]
    return value


def _collect_parameters(info: dict[str, Any]) -> dict[str, object]:
    """Collect parameter values from user input."""
    config: dict[str, object] = {}

    console.print("\n[bold]Enter configuration values:[/bold]")
    for param_name, param_info in info["parameters"].items():
        prompt = f"{param_name}"
        if param_info.get("description"):
            prompt += f" ({param_info['description']})"

        if not param_info["required"] and param_info.get("default") is not None:
            prompt += f" [default: {param_info['default']}]"

        prompt += ": "

        if param_info["required"]:
            while True:
                value = console.input(prompt)
                if value:
                    break
                console.print("[red]This field is required[/red]")
        else:
            value = console.input(prompt)
            if not value and param_info.get("default") is not None:
                value = param_info["default"]

        config[param_name] = _convert_param_value(value, param_info)

    return config


@cli.command()
@click.option("--template-dir", default=None, help="Directory containing blueprint files")
@click.option(
    "--output-dir",
    default=".",
    help="Output directory for YAML config, which also selects the DAG args template "
    "that applies there.",
)
@click.option(
    "--entry-points/--no-entry-points",
    default=True,
    help="Discover blueprints from installed packages via entry points.",
)
def new(template_dir: str | None, output_dir: str, entry_points: bool):
    """Interactively create a new DAG YAML definition."""
    target_dir = Path(output_dir)

    reg = _discover(template_dir, entry_points)
    blueprints = reg.list_blueprints()

    if not blueprints:
        console.print("[red]No blueprints found.[/red]")
        sys.exit(1)

    dag_args_cls = _resolve_dag_args_or_exit(
        reg, target_dir, hint="Point --output-dir at the directory the DAG will live in"
    )

    selected = _select_blueprint(blueprints)
    console.print(f"\n[green]Selected:[/green] {selected['name']}")

    info = get_blueprint_info(selected["name"], template_dir, discover_entry_points=entry_points)

    dag_id = console.input("\nDAG ID: ")
    if not dag_id:
        console.print("[red]DAG ID is required[/red]")
        sys.exit(1)

    dag_args_schema = dag_args_cls.get_schema()
    dag_args_params = dag_args_schema.get("properties", {})

    dag_args_values: dict[str, object] = {}
    if dag_args_params:
        console.print("\n[bold]DAG arguments:[/bold]")
        dag_args_info = {
            "parameters": {
                name: {
                    "type": prop.get("type", "string"),
                    "description": prop.get("description", ""),
                    "default": prop.get("default"),
                    "required": name in dag_args_schema.get("required", []),
                }
                for name, prop in dag_args_params.items()
            }
        }
        dag_args_values = _collect_parameters(dag_args_info)

    step_name = console.input(f"\nStep name [default: {selected['name']}]: ") or selected["name"]

    step_config = _collect_parameters(info)

    dag_def: dict[str, object] = {
        "dag_id": dag_id,
        **{k: v for k, v in dag_args_values.items() if v},
        "steps": {
            step_name: {
                "blueprint": selected["name"],
                **step_config,
            },
        },
    }

    filename = dag_id.replace("-", "_") + ".dag.yaml"
    file_path = target_dir / filename

    if file_path.exists() and not click.confirm(f"{file_path} already exists. Overwrite?"):
        sys.exit(0)

    file_path.parent.mkdir(parents=True, exist_ok=True)
    with file_path.open("w") as f:
        yaml.dump(dag_def, f, default_flow_style=False, sort_keys=False)

    console.print(f"\n[green]Created {file_path}[/green]")
    console.print("\nTo load this DAG, add a loader.py to your dags/ directory:")
    console.print("  from blueprint import build_all_airflow_dags")
    console.print("  build_all_airflow_dags()")


def main():
    """Main entry point for the CLI."""
    cli()


if __name__ == "__main__":
    main()
