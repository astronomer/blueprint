"""Tests for the Blueprint CLI."""

import json
from pathlib import Path

from click.testing import CliRunner
from conftest import (
    write_dag_args,
    write_dag_yaml,
    write_stub_blueprint,
)

from blueprint.cli import cli


class TestCLI:
    """Test the CLI commands."""

    def test_cli_help(self):
        runner = CliRunner()
        result = runner.invoke(cli, ["--help"])
        assert result.exit_code == 0
        assert "Blueprint" in result.output

    def test_cli_version(self):
        runner = CliRunner()
        result = runner.invoke(cli, ["--version"])
        assert result.exit_code == 0

    def test_list_command_empty(self, tmp_path):
        runner = CliRunner()
        result = runner.invoke(cli, ["list", "--template-dir", str(tmp_path), "--no-entry-points"])
        assert result.exit_code == 0
        assert "No blueprints or DAG args templates found" in result.output

    def test_list_command_with_blueprints(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "test.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class TestConfig(BaseModel):
    x: int = 1

class TestBlueprint(Blueprint[TestConfig]):
    '''A test blueprint.'''
    def render(self, config):
        from airflow.operators.bash import BashOperator
        return BashOperator(task_id=self.step_id, bash_command="echo ok")
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["list", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "test_blueprint" in result.output

    def test_list_shows_versions(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    '''Foo v1.'''
    def render(self, config):
        pass

class FooV2Config(BaseModel):
    y: str = "hello"

class FooV2(Blueprint[FooV2Config]):
    '''Foo v2.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["list", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "foo" in result.output.lower()
        assert "1" in result.output
        assert "2" in result.output

    def test_list_location_is_relative_to_template_dir(self):
        """When --template-dir is given, locations are shown relative to it."""
        runner = CliRunner()
        with runner.isolated_filesystem():
            nested = Path("dags") / "etl"
            nested.mkdir(parents=True)
            (nested / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    '''Foo blueprint.'''
    def render(self, config):
        pass
""")

            result = runner.invoke(
                cli,
                ["list", "--template-dir", "dags"],
                env={"COLUMNS": "200"},
            )

        assert result.exit_code == 0
        assert "Location" in result.output
        # Relative to the template dir ("dags"), not cwd. display_path renders
        # with the OS separator, so build the expected path the same way.
        assert str(Path("etl") / "bp.py") in result.output
        assert str(Path("dags") / "etl" / "bp.py") not in result.output

    def test_describe_command(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel, Field
from blueprint.core import Blueprint

class DetailConfig(BaseModel):
    name: str = Field(description="The name")
    count: int = Field(default=5, description="Count value")

class Detail(Blueprint[DetailConfig]):
    '''A detailed blueprint for testing.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["describe", "detail", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "Detail" in result.output
        assert "name" in result.output
        assert "count" in result.output

    def test_describe_with_version(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    '''Foo v1.'''
    def render(self, config):
        pass

class FooV2Config(BaseModel):
    y: str

class FooV2(Blueprint[FooV2Config]):
    '''Foo v2.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["describe", "foo", "-v", "1", "--template-dir", str(template_dir)]
        )
        assert result.exit_code == 0
        assert "Foo" in result.output
        assert "v1" in result.output

    def test_describe_nonexistent(self, tmp_path):
        template_dir = tmp_path / "empty"
        template_dir.mkdir()

        runner = CliRunner()
        result = runner.invoke(
            cli, ["describe", "nonexistent", "--template-dir", str(template_dir)]
        )
        assert result.exit_code == 1

    def test_lint_valid_yaml(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        yaml_file = tmp_path / "test.dag.yaml"
        yaml_file.write_text("dag_id: test\nsteps:\n  s:\n    blueprint: stub\n")

        runner = CliRunner()
        result = runner.invoke(cli, ["lint", str(yaml_file), "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "PASS" in result.output

    def test_lint_invalid_yaml(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()

        yaml_file = tmp_path / "bad.dag.yaml"
        yaml_file.write_text("dag_id: test\nsteps:\n  s:\n    blueprint: missing\n")

        runner = CliRunner()
        result = runner.invoke(cli, ["lint", str(yaml_file), "--template-dir", str(template_dir)])
        assert result.exit_code == 1
        assert "FAIL" in result.output

    def test_lint_no_render_templates(self, tmp_path):
        write_stub_blueprint(tmp_path)
        yaml_file = write_dag_yaml(tmp_path, "t", 'description: "{{ ds }}"\n')
        args = ["lint", str(yaml_file), "--template-dir", str(tmp_path)]

        assert "'ds' is undefined" in CliRunner().invoke(cli, args).output
        result = CliRunner().invoke(cli, [*args, "--no-render-templates"])
        assert result.exit_code == 0, result.output

    def test_lint_json_no_render_templates(self, tmp_path):
        write_stub_blueprint(tmp_path)
        yaml_file = write_dag_yaml(tmp_path, "t", 'description: "{{ ds }}"\n')
        args = ["lint", str(yaml_file), "--template-dir", str(tmp_path), "--json"]

        rendered = CliRunner().invoke(cli, args)
        assert rendered.exit_code == 1
        assert "'ds' is undefined" in json.loads(rendered.output)["results"][0]["error"]
        kept = CliRunner().invoke(cli, [*args, "--no-render-templates"])
        assert kept.exit_code == 0, kept.output
        assert json.loads(kept.output)["valid"] is True

    def test_lint_no_files(self, tmp_path):
        runner = CliRunner()
        with runner.isolated_filesystem(temp_dir=tmp_path):
            result = runner.invoke(cli, ["lint"])
        assert result.exit_code == 0
        assert "No .dag.yaml files found" in result.output

    def test_lint_skips_airflowignored_files(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        with runner.isolated_filesystem(temp_dir=tmp_path):
            Path("good.dag.yaml").write_text("dag_id: good\nsteps:\n  s:\n    blueprint: stub\n")
            drafts = Path("drafts")
            drafts.mkdir()
            (drafts / "broken.dag.yaml").write_text(
                "dag_id: broken\nsteps:\n  s:\n    blueprint: missing\n"
            )
            Path(".airflowignore").write_text("drafts\n")

            result = runner.invoke(cli, ["lint", "--template-dir", str(template_dir)])

        assert result.exit_code == 0
        assert "good.dag.yaml" in result.output
        assert "broken.dag.yaml" not in result.output

    def test_lint_explicit_path_overrides_airflowignore(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        with runner.isolated_filesystem(temp_dir=tmp_path):
            drafts = Path("drafts")
            drafts.mkdir()
            (drafts / "draft.dag.yaml").write_text(
                "dag_id: draft\nsteps:\n  s:\n    blueprint: stub\n"
            )
            Path(".airflowignore").write_text("drafts\n")

            result = runner.invoke(
                cli, ["lint", "drafts/draft.dag.yaml", "--template-dir", str(template_dir)]
            )

        assert result.exit_code == 0
        assert "PASS" in result.output

    def test_lint_duplicate_dag_ids(self, tmp_path):
        from pathlib import Path

        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        with runner.isolated_filesystem(temp_dir=tmp_path):
            Path("first.dag.yaml").write_text(
                "dag_id: same_id\nsteps:\n  s1:\n    blueprint: stub\n"
            )
            Path("second.dag.yaml").write_text(
                "dag_id: same_id\nsteps:\n  s2:\n    blueprint: stub\n"
            )
            result = runner.invoke(cli, ["lint", "--template-dir", str(template_dir)])

        assert result.exit_code == 1
        assert "Duplicate DAG ID" in result.output

    def test_schema_command_single_version(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel, Field
from blueprint.core import Blueprint

class SchemaConfig(BaseModel):
    name: str = Field(description="The name")

class SchemaBlueprint(Blueprint[SchemaConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["schema", "schema_blueprint", "--template-dir", str(template_dir)]
        )
        assert result.exit_code == 0
        assert "name" in result.output
        assert "schema_blueprint" in result.output
        assert "version" in result.output
        assert "$defs" not in result.output
        assert "$ref" not in result.output
        assert json.loads(result.output)["templateType"] == "blueprint"

    def test_schema_command_multi_version(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel, Field
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    def render(self, config):
        pass

class FooV2Config(BaseModel):
    y: str
    z: bool = True

class FooV2(Blueprint[FooV2Config]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "foo", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "oneOf" in result.output
        assert '"discriminator"' in result.output
        assert '"propertyName": "version"' in result.output
        assert "$defs" not in result.output
        assert "$ref" not in result.output
        parsed = json.loads(result.output)
        assert parsed["templateType"] == "blueprint"
        assert all(variant["templateType"] == "blueprint" for variant in parsed["oneOf"])

    def test_schema_command_version_required(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class BarConfig(BaseModel):
    val: str

class Bar(Blueprint[BarConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "bar", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert '"version"' in result.output
        assert '"blueprint"' in result.output

    def test_schema_dag_args_default(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "--dag-args", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "dag_id" in result.output
        assert "steps" in result.output
        assert "schedule" in result.output
        assert "description" in result.output
        assert '"DAG"' in result.output
        assert json.loads(result.output)["templateType"] == "dag_args"

    def test_schema_dag_args_custom(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "args.py").write_text("""
from pydantic import BaseModel, ConfigDict
from blueprint.core import BlueprintDagArgs

class CustomConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    owner: str = "team"
    retries: int = 3

class CustomArgs(BlueprintDagArgs[CustomConfig]):
    pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "--dag-args", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "dag_id" in result.output
        assert "steps" in result.output
        assert "owner" in result.output
        assert "retries" in result.output
        assert json.loads(result.output)["templateType"] == "dag_args"

    def test_schema_dag_args_with_blueprint_name_errors(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()

        runner = CliRunner()
        result = runner.invoke(
            cli, ["schema", "foo", "--dag-args", "--template-dir", str(template_dir)]
        )
        assert result.exit_code == 1
        assert "Cannot use --dag-args with a blueprint name" in result.output

    def test_schema_no_args_errors(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "--template-dir", str(template_dir)])
        assert result.exit_code == 1
        assert "Provide a blueprint name or use --dag-args" in result.output

    def test_schema_command_base_name_title(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class ExtConfig(BaseModel):
    a: str

class Ext(Blueprint[ExtConfig]):
    def render(self, config):
        pass

class ExtV2Config(BaseModel):
    b: int = 1

class ExtV2(Blueprint[ExtV2Config]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "ext", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        assert "oneOf" in result.output
        schema = json.loads(result.output)
        assert schema["title"] == "ext"
        for variant in schema["oneOf"]:
            assert variant["title"] == "ext"

    def test_schema_title_with_explicit_name(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class MyCustomConfig(BaseModel):
    x: int = 1

class MyCustomClass(Blueprint[MyCustomConfig]):
    name = "weather_ingest"

    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["schema", "weather_ingest", "--template-dir", str(template_dir)]
        )
        assert result.exit_code == 0
        schema = json.loads(result.output)
        assert schema["title"] == "weather_ingest"
        assert "MyCustomClass" not in result.output

    def test_schema_includes_trigger_rule(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "stub", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        schema = json.loads(result.output)
        assert "trigger_rule" in schema["properties"]
        tr_prop = schema["properties"]["trigger_rule"]
        assert tr_prop["type"] == "string"
        assert "enum" in tr_prop
        assert "all_success" in tr_prop["enum"]
        assert "one_success" in tr_prop["enum"]

    def test_schema_includes_depends_on(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class StubConfig(BaseModel):
    x: int = 1

class Stub(Blueprint[StubConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "stub", "--template-dir", str(template_dir)])
        assert result.exit_code == 0
        schema = json.loads(result.output)
        assert "depends_on" in schema["properties"]
        dep_prop = schema["properties"]["depends_on"]
        assert dep_prop["type"] == "array"

    def test_schema_piped_output_is_raw_json(self, tmp_path):
        """When stdout is not a TTY, schema must emit raw JSON parseable by json.loads.

        Regression: previously rendered via Rich Syntax which wrapped/padded lines and
        dropped commas at line boundaries, producing output that looked like JSON but
        failed to parse.
        """
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel, Field
from blueprint.core import Blueprint

class WideConfig(BaseModel):
    a_long_parameter_name_that_would_wrap: str = Field(description="x" * 80)
    another_long_parameter_name: str = Field(description="y" * 80)
    yet_another_one: int = 1

class Wide(Blueprint[WideConfig]):
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(cli, ["schema", "wide", "--template-dir", str(template_dir)])
        assert result.exit_code == 0

        schema = json.loads(result.output)
        assert schema["title"] == "wide"
        assert "a_long_parameter_name_that_would_wrap" in schema["properties"]

        for line in result.output.splitlines():
            assert line == line.rstrip(), f"line has trailing whitespace: {line!r}"
        assert "\x1b[" not in result.output

    def test_schema_output_file_writes_valid_json(self, tmp_path):
        """The --output flag writes raw JSON to the file regardless of TTY state."""
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class OutConfig(BaseModel):
    x: int = 1

class Out(Blueprint[OutConfig]):
    def render(self, config):
        pass
""")

        out_file = tmp_path / "out.json"
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "schema",
                "out",
                "--template-dir",
                str(template_dir),
                "--output",
                str(out_file),
            ],
        )
        assert result.exit_code == 0
        schema = json.loads(out_file.read_text())
        assert schema["title"] == "out"


def _write_nested_dag_args(tmp_path: Path, with_fallback: bool = True) -> Path:
    """Write a template dir where mission/ and sandbox/ each define their own template."""
    template_dir = tmp_path / "dags"
    write_stub_blueprint(template_dir)
    write_dag_args(template_dir / "mission", "MissionDagArgs", "priority", default=with_fallback)
    write_dag_args(template_dir / "sandbox", "SandboxDagArgs", "telescope")
    return template_dir


class TestMultipleDagArgsCLI:
    """CLI behaviour when a project defines more than one DAG args template."""

    def test_list_shows_dag_args_templates(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)

        runner = CliRunner()
        result = runner.invoke(
            cli, ["list", "--template-dir", str(template_dir), "--no-entry-points"]
        )
        assert result.exit_code == 0
        assert "DAG Args Templates" in result.output
        assert "mission_dag_args" in result.output
        assert "sandbox_dag_args" in result.output

    def test_list_reports_discovery_failure_without_a_traceback(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_dag_args(template_dir / "a", "ADagArgs", default=True)
        write_dag_args(template_dir / "b", "BDagArgs", default=True)

        runner = CliRunner()
        result = runner.invoke(
            cli, ["list", "--template-dir", str(template_dir), "--no-entry-points"]
        )
        assert result.exit_code == 1
        assert "default=True" in result.output

    def test_schema_dag_args_by_name(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "schema",
                "--dag-args",
                "sandbox_dag_args",
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
            ],
        )
        assert result.exit_code == 0
        emitted = json.loads(result.output)
        assert emitted["templateType"] == "dag_args"
        assert "telescope" in emitted["properties"]
        assert "priority" not in emitted["properties"]

    def test_schema_dag_args_falls_back_to_the_declared_fallback(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)

        runner = CliRunner()
        result = runner.invoke(
            cli, ["schema", "--dag-args", "--template-dir", str(template_dir), "--no-entry-points"]
        )
        assert result.exit_code == 0
        assert "priority" in json.loads(result.output)["properties"]

    def test_schema_dag_args_ambiguous_errors(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path, with_fallback=False)

        runner = CliRunner()
        result = runner.invoke(
            cli, ["schema", "--dag-args", "--template-dir", str(template_dir), "--no-entry-points"]
        )
        assert result.exit_code == 1
        assert "No BlueprintDagArgs template" in result.output
        assert "mission_dag_args" in result.output
        assert "Or name one with --dag-args NAME" in result.output

    def test_schema_dag_args_unknown_name_errors(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "schema",
                "--dag-args",
                "nope",
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
            ],
        )
        assert result.exit_code == 1
        assert "not found" in result.output

    def test_lint_uses_the_template_above_each_dag(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)
        in_sandbox = write_dag_yaml(
            template_dir / "sandbox", "probe", top_level="telescope: keck\n"
        )
        in_mission = write_dag_yaml(
            template_dir / "mission", "probe", top_level="telescope: keck\n"
        )

        runner = CliRunner()
        base = ["lint", "--template-dir", str(template_dir), "--no-entry-points"]

        sandbox_run = runner.invoke(cli, [*base, str(in_sandbox)])
        assert sandbox_run.exit_code == 0
        assert "PASS" in sandbox_run.output
        assert "dag_args=sandbox_dag_args" in sandbox_run.output

        mission_run = runner.invoke(cli, [*base, str(in_mission)])
        assert mission_run.exit_code == 1
        assert "FAIL" in mission_run.output
        assert "rejected by template 'mission_dag_args'" in mission_run.output
        assert "'telescope': Extra inputs are not permitted" in mission_run.output
        assert "Accepted DAG arguments: priority" in mission_run.output

    def test_lint_names_the_template_in_a_single_template_project(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        write_dag_args(template_dir, "OnlyDagArgs")
        yaml_file = write_dag_yaml(template_dir, "solo")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["lint", str(yaml_file), "--template-dir", str(template_dir), "--no-entry-points"]
        )
        assert result.exit_code == 0
        assert "dag_args=only_dag_args" in result.output

    def test_lint_contested_directory_fails_only_its_own_dags(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        write_dag_args(template_dir / "clean", "CleanDagArgs", field="clean_only")
        write_dag_args(template_dir / "messy", "FirstDagArgs", field="first", file_name="first.py")
        write_dag_args(
            template_dir / "messy", "SecondDagArgs", field="second", file_name="second.py"
        )
        write_dag_yaml(template_dir / "clean", "clean")
        write_dag_yaml(template_dir / "messy", "messy")

        runner = CliRunner()
        clean = runner.invoke(
            cli,
            [
                "lint",
                str(template_dir / "clean" / "clean.dag.yaml"),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
            ],
        )
        assert clean.exit_code == 0
        assert "PASS" in clean.output

        messy = runner.invoke(
            cli,
            [
                "lint",
                str(template_dir / "messy" / "messy.dag.yaml"),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
            ],
        )
        assert messy.exit_code == 1
        assert "are defined in" in messy.output

    def test_lint_ambiguous_dag_args_names_the_file(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path, with_fallback=False)
        yaml_file = write_dag_yaml(template_dir, "orphan")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["lint", str(yaml_file), "--template-dir", str(template_dir), "--no-entry-points"],
        )
        assert result.exit_code == 1
        assert "No BlueprintDagArgs template" in result.output
        assert "mission_dag_args" in result.output
        assert "sandbox_dag_args" in result.output


class TestCLIJsonOutput:
    """Test --json and --output-format=json across CLI commands."""

    def test_list_json_empty(self, tmp_path):
        runner = CliRunner()
        result = runner.invoke(
            cli, ["list", "--template-dir", str(tmp_path), "--no-entry-points", "--json"]
        )
        assert result.exit_code == 0
        assert "\x1b[" not in result.output
        data = json.loads(result.output)
        assert data == {"blueprints": [], "dag_args": []}

    def test_list_output_format_json_with_blueprints_and_dag_args(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)
        (template_dir / "versioned.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    '''Foo v1.'''
    def render(self, config):
        pass

class FooV2Config(BaseModel):
    y: str = "hi"

class FooV2(Blueprint[FooV2Config]):
    '''Foo v2.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "list",
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--output-format",
                "json",
            ],
        )
        assert result.exit_code == 0
        assert "\x1b[" not in result.output
        data = json.loads(result.output)

        blueprints_by_name = {bp["name"]: bp for bp in data["blueprints"]}
        assert "foo" in blueprints_by_name
        assert blueprints_by_name["foo"]["versions"] == [1, 2]
        assert blueprints_by_name["foo"]["latest_version"] == 2
        assert blueprints_by_name["foo"]["class"] == "FooV2"
        assert blueprints_by_name["foo"]["location"] == "versioned.py"
        assert blueprints_by_name["foo"]["locations"] == {"1": "versioned.py", "2": "versioned.py"}

        dag_args_by_name = {d["name"]: d for d in data["dag_args"]}
        assert set(dag_args_by_name) == {"mission_dag_args", "sandbox_dag_args"}
        assert dag_args_by_name["mission_dag_args"]["is_default"] is True
        assert dag_args_by_name["mission_dag_args"]["is_fallback"] is True
        assert dag_args_by_name["mission_dag_args"]["directory"] == "mission"
        assert dag_args_by_name["sandbox_dag_args"]["is_default"] is False

    def test_list_json_discovery_error(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_dag_args(template_dir / "a", "ADagArgs", default=True)
        write_dag_args(template_dir / "b", "BDagArgs", default=True)

        runner = CliRunner()
        result = runner.invoke(
            cli,
            ["list", "--template-dir", str(template_dir), "--no-entry-points", "--json"],
        )
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert "default=True" in data["error"]
        assert data["error_type"] == "MultipleDefaultDagArgsError"

    def test_describe_json(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel, Field
from blueprint.core import Blueprint

class DetailConfig(BaseModel):
    name: str = Field(description="The name")
    count: int = Field(default=5, description="Count value")

class Detail(Blueprint[DetailConfig]):
    '''A detailed blueprint for testing.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli, ["describe", "detail", "--template-dir", str(template_dir), "--json"]
        )
        assert result.exit_code == 0
        assert "\x1b[" not in result.output
        data = json.loads(result.output)
        assert data["name"] == "detail"
        assert data["class"] == "Detail"
        assert data["version"] == 1
        assert data["versions"] == [1]
        assert data["location"] == "bp.py"
        assert data["parameters"]["name"]["required"] is True
        assert data["parameters"]["count"]["default"] == 5
        assert data["example"]["my_step"]["blueprint"] == "detail"
        assert data["example"]["my_step"]["count"] == 5
        assert "schema" in data

    def test_describe_json_specific_version(self, tmp_path):
        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class FooConfig(BaseModel):
    x: int = 1

class Foo(Blueprint[FooConfig]):
    '''Foo v1.'''
    def render(self, config):
        pass

class FooV2Config(BaseModel):
    y: str

class FooV2(Blueprint[FooV2Config]):
    '''Foo v2.'''
    def render(self, config):
        pass
""")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "describe",
                "foo",
                "-v",
                "1",
                "--template-dir",
                str(template_dir),
                "--output-format=json",
            ],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert data["version"] == 1
        assert data["versions"] == [1, 2]
        assert data["example"]["my_step"]["version"] == 1
        assert "x" in data["parameters"]
        assert "y" not in data["parameters"]

    def test_describe_json_nonexistent(self, tmp_path):
        template_dir = tmp_path / "empty"
        template_dir.mkdir()

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "describe",
                "nonexistent",
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
        )
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert "nonexistent" in data["error"]
        assert data["error_type"] == "BlueprintNotFoundError"

    def test_lint_json_no_files(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        runner = CliRunner()
        result = runner.invoke(cli, ["lint", "--json"])
        assert result.exit_code == 0
        assert json.loads(result.output) == {
            "valid": True,
            "results": [],
            "duplicate_dag_ids": {},
        }

    def test_lint_json_valid_and_invalid(self, tmp_path):
        template_dir = _write_nested_dag_args(tmp_path)
        good_yaml = write_dag_yaml(template_dir / "sandbox", "good", top_level="telescope: keck\n")
        bad_yaml = write_dag_yaml(template_dir / "mission", "bad", top_level="telescope: keck\n")

        runner = CliRunner()
        ok = runner.invoke(
            cli,
            [
                "lint",
                str(good_yaml),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
        )
        assert ok.exit_code == 0
        ok_data = json.loads(ok.output)
        assert ok_data["valid"] is True
        assert ok_data["duplicate_dag_ids"] == {}
        assert ok_data["results"] == [
            {
                "file": str(good_yaml),
                "profile": None,
                "status": "pass",
                "dag_id": "good",
                "dag_args": "sandbox_dag_args",
            }
        ]

        bad = runner.invoke(
            cli,
            [
                "lint",
                str(bad_yaml),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--output-format",
                "json",
            ],
        )
        assert bad.exit_code == 1
        bad_data = json.loads(bad.output)
        assert bad_data["valid"] is False
        assert len(bad_data["results"]) == 1
        entry = bad_data["results"][0]
        assert entry["status"] == "fail"
        assert entry["file"] == str(bad_yaml)
        assert "mission_dag_args" in entry["error"]
        assert entry["error_type"]

    def test_lint_json_duplicate_dag_ids(self, tmp_path, monkeypatch):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        work_dir = tmp_path / "work"
        work_dir.mkdir()
        (work_dir / "first.dag.yaml").write_text(
            "dag_id: same_id\nsteps:\n  s1:\n    blueprint: stub\n"
        )
        (work_dir / "second.dag.yaml").write_text(
            "dag_id: same_id\nsteps:\n  s2:\n    blueprint: stub\n"
        )
        monkeypatch.chdir(work_dir)

        runner = CliRunner()
        result = runner.invoke(
            cli, ["lint", "--template-dir", str(template_dir), "--no-entry-points", "--json"]
        )
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert data["valid"] is False
        assert len(data["results"]) == 2
        assert all(r["status"] == "pass" for r in data["results"])
        assert "same_id" in data["duplicate_dag_ids"]
        assert len(data["duplicate_dag_ids"]["same_id"]) == 2

    def test_lint_json_multiple_profiles(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        (tmp_path / "blueprint.vars.yaml").write_text(
            "profiles: [prod, dev]\nvars:\n  val:\n    prod: 1\n"
        )
        dag_file = tmp_path / "multi.dag.yaml"
        dag_file.write_text("dag_id: multi\nsteps:\n  s:\n    blueprint: stub\n    x: ${val}\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "lint",
                str(dag_file),
                "--root",
                str(tmp_path),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
        )
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert data["valid"] is False
        by_profile = {r["profile"]: r for r in data["results"]}
        assert by_profile["prod"]["status"] == "pass"
        assert by_profile["dev"]["status"] == "fail"
        assert "dev" in by_profile["dev"]["error"]

    def test_vars_json_resolved_and_unused(self, tmp_path):
        (tmp_path / "blueprint.vars.yaml").write_text(
            "profiles: [prod, dev]\n"
            "vars:\n"
            "  db:\n"
            "    prod: analytics\n"
            "    dev: sandbox\n"
            "  batch_size: 500\n"
            "  ratio: 0.75\n"
            "  unused_var: 42\n"
        )
        dag_file = tmp_path / "demo.dag.yaml"
        dag_file.write_text(
            "dag_id: demo\n"
            "vars:\n"
            "  local_flag: true\n"
            "steps:\n"
            "  s:\n"
            "    blueprint: stub\n"
            "    a: ${db}\n"
            "    b: ${batch_size}\n"
            "    c: ${ratio}\n"
            "    d: ${local_flag}\n"
        )

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "vars",
                str(dag_file),
                "--root",
                str(tmp_path),
                "--profile",
                "prod",
                "--unused",
                "--json",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "\x1b[" not in result.output
        data = json.loads(result.output)
        assert data["file"] == str(dag_file)
        assert data["profile"] == "prod"
        assert data["declared_profiles"] == ["prod", "dev"]
        by_name = {v["name"]: v for v in data["variables"]}
        assert by_name["db"]["value"] == "analytics"
        assert by_name["db"]["status"] == "resolved"
        assert by_name["db"]["source"] == "blueprint.vars.yaml"
        assert by_name["batch_size"]["value"] == 500
        assert by_name["ratio"]["value"] == 0.75
        assert by_name["local_flag"]["value"] is True
        assert data["unused"] == ["unused_var"]

    def test_vars_json_unreferenced_incomplete_profile_var_reports_error_status(self, tmp_path):
        (tmp_path / "blueprint.vars.yaml").write_text(
            "profiles: [prod, dev]\n"
            "vars:\n"
            "  used_var:\n"
            "    prod: analytics\n"
            "    dev: sandbox\n"
            "  only_dev:\n"
            "    dev: dev_only\n"
        )
        dag_file = tmp_path / "demo.dag.yaml"
        dag_file.write_text("dag_id: demo\nsteps:\n  s:\n    blueprint: stub\n    a: ${used_var}\n")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "vars",
                str(dag_file),
                "--root",
                str(tmp_path),
                "--profile",
                "prod",
                "--json",
            ],
        )
        assert result.exit_code == 0, result.output
        data = json.loads(result.output)
        by_name = {v["name"]: v for v in data["variables"]}
        assert by_name["used_var"]["status"] == "resolved"
        assert by_name["only_dev"]["status"] == "error"
        assert by_name["only_dev"]["value"] is None
        assert by_name["only_dev"]["error_type"] == "IncompleteVariableError"

    def test_list_json_includes_entry_point_blueprint(self, tmp_path):
        runner = CliRunner()
        result = runner.invoke(cli, ["list", "--template-dir", str(tmp_path), "--json"])
        assert result.exit_code == 0
        data = json.loads(result.output)
        by_name = {bp["name"]: bp for bp in data["blueprints"]}
        assert "entry_point_bp_test" in by_name
        assert by_name["entry_point_bp_test"]["location"] == (
            "entry_point_test_blueprints.entrypoint_bp_test"
        )

    def test_lint_json_default_dag_args_is_null(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        yaml_file = write_dag_yaml(tmp_path, "plain")

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "lint",
                str(yaml_file),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert data["valid"] is True
        assert data["results"][0]["dag_args"] is None

    def test_vars_json_without_profile_marks_varying(self, tmp_path):
        (tmp_path / "blueprint.vars.yaml").write_text(
            "profiles: [prod, dev]\nvars:\n  db:\n    prod: analytics\n    dev: sandbox\n"
        )
        dag_file = tmp_path / "demo.dag.yaml"
        dag_file.write_text(
            "dag_id: demo\nvars:\n  fixed: ok\nsteps:\n  s:\n    blueprint: stub\n    a: ${db}\n"
        )

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "vars",
                str(dag_file),
                "--root",
                str(tmp_path),
                "--unused",
                "--output-format=json",
            ],
        )
        assert result.exit_code == 0
        data = json.loads(result.output)
        assert data["profile"] is None
        assert data["declared_profiles"] == ["prod", "dev"]
        by_name = {v["name"]: v for v in data["variables"]}
        assert by_name["db"]["status"] == "varies_by_profile"
        assert by_name["db"]["value"] is None
        assert by_name["fixed"]["status"] == "resolved"
        assert by_name["fixed"]["value"] == "ok"
        assert data["unused"] is None
        assert "warning" in data

    def test_vars_json_error(self, tmp_path):
        dag_file = tmp_path / "broken.dag.yaml"
        dag_file.write_text("dag_id: broken\nsteps:\n  s:\n    blueprint: stub\n    a: ${nope}\n")

        runner = CliRunner()
        result = runner.invoke(cli, ["vars", str(dag_file), "--root", str(tmp_path), "--json"])
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert "nope" in data["error"]
        assert data["error_type"] == "UndefinedVariableError"

    def test_schema_json_bypasses_tty_highlighting_and_formats_errors(self, tmp_path, monkeypatch):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        monkeypatch.setattr("blueprint.cli.sys.stdout.isatty", lambda: True)

        runner = CliRunner()
        ok = runner.invoke(cli, ["schema", "stub", "--template-dir", str(template_dir), "--json"])
        assert ok.exit_code == 0
        assert "\x1b[" not in ok.output
        assert json.loads(ok.output)["title"] == "stub"

        err = runner.invoke(cli, ["schema", "--template-dir", str(template_dir), "--json"])
        assert err.exit_code == 1
        err_data = json.loads(err.output)
        assert "Provide a blueprint name or use --dag-args" in err_data["error"]

        out_file = tmp_path / "schema.json"
        written = runner.invoke(
            cli,
            [
                "schema",
                "stub",
                "--template-dir",
                str(template_dir),
                "--output",
                str(out_file),
                "--json",
            ],
        )
        assert written.exit_code == 0
        assert json.loads(written.output) == {"output": str(out_file)}
        assert json.loads(out_file.read_text())["title"] == "stub"

    def test_conflicting_json_and_text_output_format_errors(self, tmp_path):
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "list",
                "--template-dir",
                str(tmp_path),
                "--no-entry-points",
                "--output-format",
                "text",
                "--json",
            ],
        )
        assert result.exit_code == 2
        assert "Cannot combine --json with --output-format=text" in result.output

    def test_json_stdout_isolated_from_noisy_blueprint_imports(self, tmp_path):
        import subprocess
        import sys

        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "noisy.py").write_text("""
print("incidental stdout during module import")
from pydantic import BaseModel
from blueprint.core import Blueprint

class NoisyConfig(BaseModel):
    x: int = 1

class Noisy(Blueprint[NoisyConfig]):
    '''Noisy blueprint.'''
    def render(self, config):
        pass
""")

        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "blueprint.cli",
                "list",
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        data = json.loads(proc.stdout)
        assert [bp["name"] for bp in data["blueprints"]] == ["noisy"]
        assert "incidental stdout during module import" in proc.stderr

    def test_lint_reports_broken_vars_file_and_checks_remaining_files(self, tmp_path, monkeypatch):
        template_dir = tmp_path / "templates"
        write_stub_blueprint(template_dir)
        work_dir = tmp_path / "work"
        (work_dir / "bad").mkdir(parents=True)
        (work_dir / "bad" / "blueprint.vars.yaml").write_text("profiles: [prod\n")
        for path, dag_id in (("bad/broken", "broken"), ("good", "good")):
            (work_dir / f"{path}.dag.yaml").write_text(
                f"dag_id: {dag_id}\nsteps:\n  s:\n    blueprint: stub\n"
            )
        monkeypatch.chdir(work_dir)
        args = ["lint", "--template-dir", str(template_dir), "--no-entry-points"]

        result = CliRunner().invoke(cli, [*args, "--json"])
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert data["valid"] is False
        by_file = {Path(entry["file"]).name: entry for entry in data["results"]}
        assert by_file["broken.dag.yaml"]["error_type"] == "ProfileError"
        assert by_file["good.dag.yaml"]["status"] == "pass"

        text = CliRunner().invoke(cli, args)
        assert text.exit_code == 1
        assert "FAIL" in text.output
        assert "PASS" in text.output

    def test_lint_json_discovery_error_keeps_result_fields(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_dag_args(template_dir / "a", "ADagArgs", default=True)
        write_dag_args(template_dir / "b", "BDagArgs", default=True)
        dag_file = tmp_path / "x.dag.yaml"
        dag_file.write_text("dag_id: x\nsteps: {}\n")

        result = CliRunner().invoke(
            cli,
            [
                "lint",
                str(dag_file),
                "--template-dir",
                str(template_dir),
                "--no-entry-points",
                "--json",
            ],
        )
        assert result.exit_code == 1
        data = json.loads(result.output)
        assert data["valid"] is False
        assert data["results"] == []
        assert data["error_type"] == "MultipleDefaultDagArgsError"

    def test_json_output_has_no_non_finite_numbers(self, tmp_path):
        def reject(constant):
            raise AssertionError(constant)

        dag_file = tmp_path / "demo.dag.yaml"
        dag_file.write_text(
            "dag_id: demo\nvars:\n  high: .inf\n  low: -.inf\n  missing: .nan\n"
            "steps:\n  s:\n    blueprint: stub\n"
        )
        result = CliRunner().invoke(cli, ["vars", str(dag_file), "--json"])
        assert result.exit_code == 0
        data = json.loads(result.output, parse_constant=reject)
        assert {v["name"]: v["value"] for v in data["variables"]} == {
            "high": "Infinity",
            "low": "-Infinity",
            "missing": "NaN",
        }

        template_dir = tmp_path / "dags"
        template_dir.mkdir()
        (template_dir / "bp.py").write_text("""
from pydantic import BaseModel
from blueprint.core import Blueprint

class LimitConfig(BaseModel):
    limit: float = float("inf")

class Limit(Blueprint[LimitConfig]):
    def render(self, config):
        pass
""")
        for command in ("describe", "schema"):
            result = CliRunner().invoke(
                cli,
                [
                    command,
                    "limit",
                    "--template-dir",
                    str(template_dir),
                    "--no-entry-points",
                    "--json",
                ],
            )
            assert result.exit_code == 0
            json.loads(result.output, parse_constant=reject)

    def test_schema_dag_args_json_isolates_schema_output(self, tmp_path, capfd):
        (tmp_path / "args.py").write_text("""
from pydantic import BaseModel
from blueprint.core import BlueprintDagArgs

class NoisyConfig(BaseModel):
    @classmethod
    def __get_pydantic_json_schema__(cls, core_schema, handler):
        print("schema noise")
        return handler(core_schema)

class NoisyDagArgs(BlueprintDagArgs[NoisyConfig]):
    def render(self, config):
        return {}
""")
        cli.main(
            ["schema", "--dag-args=", "--template-dir", str(tmp_path), "--json"],
            standalone_mode=False,
        )
        captured = capfd.readouterr()
        assert json.loads(captured.out)["title"] == "DAG"
        assert "schema noise" in captured.err

    def test_schema_json_reports_write_error(self, tmp_path):
        template_dir = tmp_path / "dags"
        write_stub_blueprint(template_dir)
        result = CliRunner().invoke(
            cli,
            [
                "schema",
                "stub",
                "--template-dir",
                str(template_dir),
                "-o",
                str(tmp_path / "missing" / "schema.json"),
                "--json",
            ],
        )
        assert result.exit_code == 1
        assert json.loads(result.output)["error_type"] == "FileNotFoundError"
