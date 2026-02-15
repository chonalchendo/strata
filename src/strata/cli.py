"""Strata CLI — Feature store that works.

Define features in Python, run locally, scale to Databricks.
"""

from __future__ import annotations

import getpass
import json as json_lib
import logging
import socket
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated

if TYPE_CHECKING:
    import pyarrow as pa

    import strata.build as build_mod
    import strata.dag as dag_mod
    import strata.freshness as freshness_mod
    import strata.quality as quality_mod

    from rich.tree import Tree

import cyclopts
from loguru import logger
from rich.console import Console

import strata.diff as diff
import strata.discovery as discovery
import strata.errors as errors
import strata.output as output
import strata.infra as infra
import strata.registry as reg_types
import strata.settings as settings
import strata.validation as validation

# Version is defined here and in pyproject.toml
__version__ = "0.1.0"

console = Console()

app = cyclopts.App(
    name="strata",
    help="Feature store that works. Define features in Python, run locally, scale to Databricks.",
    version=__version__,
)


def _handle_error(e: errors.StrataError, *, json_mode: bool = False) -> None:
    """Display a structured error message."""
    if json_mode:
        console.print(json_lib.dumps(e.to_dict(), indent=2))
    else:
        console.print(f"[bold red]Error:[/bold red] {e.context}\n")
        console.print(f"[yellow]Cause:[/yellow] {e.cause}\n")
        console.print(f"[green]Fix:[/green] {e.fix}")


def _configure_verbose(verbose: bool) -> None:
    """Enable debug-level logging when verbose mode is active."""
    if verbose:
        logging.basicConfig(level=logging.DEBUG, force=True)
        logger.enable("strata")


def _get_registry(
    strata_settings: settings.StrataSettings,
) -> infra.RegistryKind:
    """Get registry backend for current environment."""
    return strata_settings.active_environment.registry


def _get_applied_by() -> str:
    """Get user@hostname string for changelog."""
    return f"{getpass.getuser()}@{socket.gethostname()}"


def _discover(
    strata_settings: settings.StrataSettings,
    *,
    quiet: bool = False,
) -> list:
    """Discover definitions, showing a spinner unless quiet mode."""
    if quiet:
        return discovery.discover_definitions(strata_settings)
    with console.status("[bold]Discovering definitions...[/bold]"):
        return discovery.discover_definitions(strata_settings)


@app.command
def new():
    """Create a new Strata project."""
    # TODO: Implement project scaffolding
    console.print("[yellow]Not implemented yet[/yellow]")


@app.command
def env(
    name: Annotated[
        str | None,
        cyclopts.Parameter(help="Environment name to show details for"),
    ] = None,
):
    """Show current environment or details of a specific environment."""
    try:
        strata_settings = settings.load_strata_settings()

        if name:
            # Show specific environment
            if name not in strata_settings.environments:
                raise errors.EnvironmentNotFoundError(
                    env=name,
                    available=list(strata_settings.environments.keys()),
                )
            env_settings = strata_settings.environments[name]
            console.print(f"[bold]Environment:[/bold] {name}")
            console.print(f"  Catalog: {env_settings.catalog or '(not set)'}")
            console.print(f"  Registry: {env_settings.registry.kind}")
            console.print(f"  Backend: {env_settings.backend.kind}")
        else:
            # Show current/default environment
            console.print(
                f"[bold]Current environment:[/bold] {strata_settings.active_env}"
            )
            console.print(f"[dim]Default:[/dim] {strata_settings.default_env}")
            console.print(
                f"[dim]Available:[/dim] {', '.join(strata_settings.environments.keys())}"
            )

    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


@app.command(name="env-list")
def env_list():
    """List all available environments."""
    try:
        strata_settings = settings.load_strata_settings()
        console.print("[bold]Environments:[/bold]")
        for name, env_settings in strata_settings.environments.items():
            marker = (
                " [green](default)[/green]"
                if name == strata_settings.default_env
                else ""
            )
            console.print(f"  {name}{marker}")
            console.print(f"    catalog: {env_settings.catalog or '(not set)'}")
    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


@app.command
def preview(
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to preview"),
    ] = None,
    show_unchanged: Annotated[
        bool,
        cyclopts.Parameter(
            name="--show-unchanged", help="Show unchanged resources"
        ),
    ] = False,
):
    """Preview changes without applying.

    Shows what would be created, updated, or deleted when you run `strata up`.
    """
    try:
        strata_settings = settings.load_strata_settings(env=env_name)
        console.print(
            f"[bold]Previewing changes for {strata_settings.active_env}[/bold]"
        )
        console.print()

        # Discover definitions
        discovered = _discover(strata_settings)

        # Get registry and initialize
        reg = _get_registry(strata_settings)
        reg.initialize()

        # Compute diff
        result = diff.compute_diff(discovered, reg)

        # Render diff
        output.render_diff(result, show_unchanged=show_unchanged)

    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


@app.command
def validate(
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--env", help="Environment to validate against"
        ),
    ] = None,
):
    """Validate project configuration and feature definitions.

    Checks:
    - Configuration file syntax and schema
    - Entity, FeatureTable, SourceTable, Dataset definitions
    - References between objects (entity refs, source refs)
    - Schedule tags against allowed list
    """
    try:
        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        if not json_output:
            console.print(
                f"[bold]Validating project: {strata_settings.name}[/bold]"
            )
            console.print()

            # Validate configuration
            console.print("[green]✓[/green] Configuration valid")
            console.print(f"  Project: {strata_settings.name}")
            console.print(f"  Environment: {strata_settings.active_env}")
            if strata_settings.schedules:
                console.print(
                    f"  Schedules: {', '.join(strata_settings.schedules)}"
                )
            console.print()

            with console.status("[bold]Validating definitions...[/bold]"):
                result = validation.validate_definitions(strata_settings)
        else:
            result = validation.validate_definitions(strata_settings)

        if json_output:
            _render_validate_json(result)
        else:
            # Report warnings
            for issue in result.warnings:
                _render_issue(issue, "yellow", "warning")

            # Report errors
            for issue in result.errors:
                _render_issue(issue, "red", "error")

            console.print()

            if result.has_errors:
                console.print(
                    f"[bold red]Validation failed:[/bold red] {len(result.errors)} error(s)"
                )
            elif result.has_warnings:
                console.print(
                    f"[bold yellow]Validation passed with warnings:[/bold yellow] {len(result.warnings)} warning(s)"
                )
            else:
                console.print("[bold green]✓ Validation passed[/bold green]")

        if result.has_errors:
            raise SystemExit(1)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _render_issue(
    issue: validation.ValidationIssue, color: str, label: str
) -> None:
    """Render a validation issue."""
    console.print(f"[{color}]{label}:[/{color}] {issue.message}")
    if issue.source_file:
        console.print(f"  [dim]File: {issue.source_file}[/dim]")
    if issue.object_kind and issue.object_name:
        console.print(
            f"  [dim]Object: {issue.object_kind} '{issue.object_name}'[/dim]"
        )
    if issue.fix_suggestion:
        console.print(f"  [green]Fix: {issue.fix_suggestion}[/green]")
    console.print()


def _render_validate_json(result: validation.ValidationResult) -> None:
    """Output validation results as machine-readable JSON."""
    output_data = {
        "passed": not result.has_errors,
        "has_warnings": result.has_warnings,
        "error_count": len(result.errors),
        "warning_count": len(result.warnings),
        "issues": [
            {
                "severity": issue.severity,
                "message": issue.message,
                "source_file": issue.source_file,
                "object_kind": issue.object_kind,
                "object_name": issue.object_name,
                "fix_suggestion": issue.fix_suggestion,
            }
            for issue in result.issues
        ],
    }

    console.print(json_lib.dumps(output_data, indent=2))


@app.command
def up(
    dry_run: Annotated[
        bool,
        cyclopts.Parameter(
            name="--dry-run",
            help="Preview changes without applying (alias for preview)",
        ),
    ] = False,
    yes: Annotated[
        bool,
        cyclopts.Parameter(name="--yes", help="Skip confirmation prompt"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to deploy to"),
    ] = None,
):
    """Sync feature definitions to registry.

    Shows changes and prompts for confirmation before applying.
    Use --yes to skip confirmation (for CI/automation).
    Use --dry-run to preview without applying.
    """
    try:
        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        # Discovery phase with timing telemetry
        t0 = time.perf_counter()
        discovered = _discover(strata_settings)
        t_discovery = time.perf_counter() - t0
        logger.debug(
            f"Discovery: {t_discovery * 1000:.1f}ms ({len(discovered)} objects)"
        )

        # Get registry and initialize
        reg = _get_registry(strata_settings)
        reg.initialize()

        # Diff phase with timing telemetry
        t0 = time.perf_counter()
        result = diff.compute_diff(discovered, reg)
        t_diff = time.perf_counter() - t0
        logger.debug(
            f"Diff: {t_diff * 1000:.1f}ms ({len(result.changes)} changes)"
        )

        if dry_run:
            # Just preview
            console.print(
                f"[bold]Preview for {strata_settings.active_env}:[/bold]"
            )
            console.print()
            output.render_diff(result)
            return

        # Show diff
        console.print(f"[bold]Changes for {strata_settings.active_env}:[/bold]")
        console.print()
        output.render_diff(result)

        if not result.has_changes:
            output.render_no_changes()
            return

        # Confirm or auto-apply
        if not yes:
            if not output.prompt_apply():
                output.render_cancelled()
                return

        # Apply phase with timing telemetry
        output.render_apply_start()
        applied_by = _get_applied_by()
        t0 = time.perf_counter()
        applied_count = 0

        for change in result.changes:
            if change.operation == diff.ChangeOperation.UNCHANGED:
                continue

            output.render_apply_progress(change)

            if change.operation in (
                diff.ChangeOperation.CREATE,
                diff.ChangeOperation.UPDATE,
            ):
                obj = reg_types.ObjectRecord(
                    kind=change.kind,
                    name=change.name,
                    spec_hash=change.new_hash,
                    spec_json=change.spec_json,
                    version=1,  # Registry handles versioning
                )
                reg.put_object(obj, applied_by=applied_by)
                applied_count += 1

            elif change.operation == diff.ChangeOperation.DELETE:
                reg.delete_object(
                    change.kind, change.name, applied_by=applied_by
                )
                applied_count += 1

        t_apply = time.perf_counter() - t0
        logger.debug(
            f"Apply: {t_apply * 1000:.1f}ms ({applied_count} changes applied)"
        )
        output.render_apply_complete(result)

    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


@app.command
def build(
    table: Annotated[
        str | None,
        cyclopts.Parameter(
            help="Specific table to build (builds all if not specified)"
        ),
    ] = None,
    schedule: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--schedule", help="Filter tables by schedule tag"
        ),
    ] = None,
    full_refresh: Annotated[
        bool,
        cyclopts.Parameter(
            name="--full-refresh",
            help="Drop and rebuild all tables from scratch",
        ),
    ] = False,
    skip_quality: Annotated[
        bool,
        cyclopts.Parameter(
            name="--skip-quality",
            help="Skip data quality validation during build",
        ),
    ] = False,
    publish_flag: Annotated[
        bool,
        cyclopts.Parameter(
            name="--publish",
            help="Publish online=True tables to online store after build",
        ),
    ] = False,
    start: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--start", help="Backfill start date (YYYY-MM-DD)"
        ),
    ] = None,
    end: Annotated[
        str | None,
        cyclopts.Parameter(name="--end", help="Backfill end date (YYYY-MM-DD)"),
    ] = None,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to build in"),
    ] = None,
):
    """Materialize feature tables.

    Builds all discovered feature tables in DAG order. Use a table name
    to build a specific table (with its dependencies). Use --schedule to
    filter tables by schedule tag.

    Operational overrides:
      --full-refresh drops and rebuilds tables (ignores table write_mode).
      --start / --end builds for a specific date range (backfill).
      --skip-quality bypasses data quality validation.
      --publish syncs online=True tables to online store after build.

    Examples:
        strata build                         # Build all tables
        strata build user_transactions       # Build specific table + deps
        strata build --schedule hourly       # Build hourly-scheduled tables
        strata build --full-refresh          # Drop and rebuild everything
        strata build --skip-quality          # Build without validation
        strata build --publish               # Build then publish online tables
        strata build --start 2024-01-01 --end 2024-02-01  # Backfill range
    """
    try:
        import strata.build as build_mod

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        # Validate schedule tag if provided
        if schedule:
            strata_settings.validate_schedule(schedule)

        # Validate date range: both or neither
        if (start is None) != (end is None):
            console.print(
                "[red]Error:[/red] --start and --end must be used together"
            )
            raise SystemExit(1)

        # Parse date strings
        start_dt = _parse_date(start) if start else None
        end_dt = _parse_date(end) if end else None

        # Print build context header
        if not json_output:
            console.print(
                f"[bold]Building in {strata_settings.active_env}...[/bold]"
            )
            if table:
                console.print(f"  Target: {table}")
            if schedule:
                console.print(f"  Schedule: {schedule}")
            if full_refresh:
                console.print(
                    "  Mode: [yellow]full-refresh[/yellow] (drop and rebuild)"
                )
            if skip_quality:
                console.print("  Quality: [yellow]skipped[/yellow]")
            if publish_flag:
                console.print("  Publish: [green]online tables[/green]")
            if start_dt and end_dt:
                console.print(f"  Date range: {start} to {end}")
            console.print()

        # Discover feature tables
        discovered = _discover(strata_settings, quiet=json_output)
        feature_tables = [
            d.obj for d in discovered if d.kind == "feature_table"
        ]

        if not feature_tables:
            if not json_output:
                console.print("[dim]No feature tables found[/dim]")
            return

        # Filter by schedule tag if provided
        if schedule:
            feature_tables = [
                ft for ft in feature_tables if ft.schedule == schedule
            ]
            if not feature_tables:
                if not json_output:
                    console.print(
                        f"[dim]No feature tables with schedule '{schedule}'[/dim]"
                    )
                return

        # Build using settings backend and registry
        env_cfg = strata_settings.active_environment
        engine = build_mod.BuildEngine(
            backend=env_cfg.backend,
            registry=env_cfg.registry,
        )

        targets = [table] if table else None
        t0 = time.perf_counter()

        result = engine.build(
            tables=feature_tables,
            targets=targets,
            full_refresh=full_refresh,
            start=start_dt,
            end=end_dt,
            skip_quality=skip_quality,
        )

        # Write compile artifacts for successfully-built tables
        _write_build_compile_output(
            strata_settings,
            discovered,
            feature_tables,
            result,
        )

        elapsed = time.perf_counter() - t0

        # Display results
        if json_output:
            _render_build_json(result, elapsed, skip_quality=skip_quality)
        else:
            _render_build_results(result, elapsed, skip_quality=skip_quality)

        # Exit non-zero on failure
        if not result.is_success:
            raise SystemExit(1)

        # Publish if requested (after successful build)
        if publish_flag:
            _publish_tables(
                strata_settings,
                feature_tables,
                json_output=json_output,
            )

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _write_build_compile_output(
    strata_settings: settings.StrataSettings,
    discovered: list,
    feature_tables: list,
    result: "build_mod.BuildResult",
) -> None:
    """Write compile artifacts for successfully-built tables (best-effort)."""
    import strata.build as build_mod
    import strata.compile_output as compile_output
    import strata.compiler as compiler_mod

    successful = {
        r.table_name
        for r in result.table_results
        if r.status == build_mod.BuildStatus.SUCCESS
    }
    if not successful:
        return

    project_root = (
        Path(strata_settings._config_path).parent
        if strata_settings._config_path
        else Path.cwd()
    )
    output_dir = project_root / ".strata" / "compiled"

    # Build disc lookup from discovered objects
    disc_by_name = {d.name: d for d in discovered if d.kind == "feature_table"}
    table_by_name = {ft.name: ft for ft in feature_tables}

    ibis_compiler = compiler_mod.IbisCompiler()

    for table_name in successful:
        disc = disc_by_name.get(table_name)
        ft = table_by_name.get(table_name)
        if disc is None or ft is None:
            continue
        try:
            compiled = ibis_compiler.compile_table(ft)
            compile_output.write_compile_output(
                compiled=compiled,
                disc=disc,
                output_dir=output_dir,
                env=strata_settings.active_env,
                strata_version=__version__,
            )
        except Exception:
            logger.warning(
                "Failed to write compile output for '%s'",
                table_name,
                exc_info=True,
            )


def _parse_date(date_str: str) -> datetime:
    """Parse a YYYY-MM-DD date string into a datetime."""
    try:
        return datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        console.print(
            f"[red]Error:[/red] Invalid date format '{date_str}'. "
            "Expected YYYY-MM-DD."
        )
        raise SystemExit(1)


def _render_build_results(
    result: build_mod.BuildResult,
    elapsed: float,
    *,
    skip_quality: bool = False,
) -> None:
    """Render build results in Pulumi-style output."""
    import strata.build as build_mod

    for table_result in result.table_results:
        status = table_result.status
        name = table_result.table_name

        if status == build_mod.BuildStatus.SUCCESS:
            duration = (
                f" ({table_result.duration_ms:.0f}ms)"
                if table_result.duration_ms is not None
                else ""
            )
            rows = (
                f" [{table_result.row_count} rows]"
                if table_result.row_count is not None
                else ""
            )
            # Show validation status indicator
            quality_indicator = ""
            if table_result.validation_passed is True:
                warn_n = table_result.validation_warnings
                if warn_n > 0:
                    warn_s = "s" if warn_n != 1 else ""
                    quality_indicator = (
                        f" [yellow]({warn_n} warning{warn_s})[/yellow]"
                    )
            console.print(
                f"[green]\u2713[/green] {name}{rows}{duration}{quality_indicator}"
            )
        elif status == build_mod.BuildStatus.FAILED:
            error = f": {table_result.error}" if table_result.error else ""
            console.print(f"[red]\u2717[/red] {name}{error}")
        elif status == build_mod.BuildStatus.SKIPPED:
            error = f": {table_result.error}" if table_result.error else ""
            console.print(f"[yellow]\u2298[/yellow] {name}{error}")

    console.print()

    # Summary line
    parts = []
    if result.success_count:
        parts.append(f"[green]{result.success_count} succeeded[/green]")
    if result.failed_count:
        parts.append(f"[red]{result.failed_count} failed[/red]")
    if result.skipped_count:
        parts.append(f"[yellow]{result.skipped_count} skipped[/yellow]")

    total = len(result.table_results)
    summary = ", ".join(parts) if parts else "0 tables"
    console.print(
        f"[bold]Build complete:[/bold] {summary} ({total} total, {elapsed:.1f}s)"
    )

    # Quality summary
    if skip_quality:
        console.print("[dim]Quality: skipped (--skip-quality)[/dim]")
    elif result.validation_count > 0:
        quality_parts = [f"{result.validation_count} validated"]
        if result.validation_warning_count > 0:
            quality_parts.append(
                f"[yellow]{result.validation_warning_count} warning(s)[/yellow]"
            )
        console.print(f"[dim]Quality: {', '.join(quality_parts)}[/dim]")


def _render_build_json(
    result: "build_mod.BuildResult",
    elapsed: float,
    *,
    skip_quality: bool = False,
) -> None:
    """Output build results as machine-readable JSON."""
    tables = []
    for table_result in result.table_results:
        tables.append(
            {
                "table": table_result.table_name,
                "status": table_result.status.value,
                "duration_ms": table_result.duration_ms,
                "row_count": table_result.row_count,
                "error": table_result.error,
                "validation_passed": table_result.validation_passed,
                "validation_warnings": table_result.validation_warnings,
            }
        )

    output_data = {
        "success": result.is_success,
        "elapsed_seconds": round(elapsed, 2),
        "success_count": result.success_count,
        "failed_count": result.failed_count,
        "skipped_count": result.skipped_count,
        "skip_quality": skip_quality,
        "tables": tables,
    }

    console.print(json_lib.dumps(output_data, indent=2))


@app.command
def compile(
    table: Annotated[
        str | None,
        cyclopts.Parameter(
            help="Specific table to compile (compiles all if not specified)"
        ),
    ] = None,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to compile for"),
    ] = None,
):
    """Generate SQL files to .strata/compiled/ directory.

    Creates query.sql, ibis_expr.txt, lineage.json, and build_context.json
    for each feature table. Useful for debugging and auditing.
    """
    try:
        import strata.compile_output as compile_output
        import strata.compiler as compiler_mod

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)
        console.print(
            f"[bold]Compiling for {strata_settings.active_env}...[/bold]"
        )
        console.print()

        # Discover definitions
        discovered = _discover(strata_settings)

        # Filter to feature tables (only things we compile)
        feature_tables = [d for d in discovered if d.kind == "feature_table"]

        if table:
            # Check if it's a source_table (which can't be compiled)
            source_tables = [d for d in discovered if d.kind == "source_table"]
            for st in source_tables:
                if st.name == table:
                    console.print(
                        f"[red]Error:[/red] '{table}' is a SourceTable"
                    )
                    console.print()
                    console.print(
                        "[dim]Hint: Only FeatureTable definitions can be compiled. "
                        "SourceTables define raw data sources and don't have computed features.[/dim]"
                    )
                    raise SystemExit(1)

            # Filter to specific table
            feature_tables = [d for d in feature_tables if d.name == table]
            if not feature_tables:
                console.print(f"[red]Table '{table}' not found[/red]")
                raise SystemExit(1)

        # Create output directory
        project_root = (
            Path(strata_settings._config_path).parent
            if strata_settings._config_path
            else Path.cwd()
        )
        output_dir = project_root / ".strata" / "compiled"

        ibis_compiler = compiler_mod.IbisCompiler()
        compiled_count = 0

        for disc in feature_tables:
            # Compile the table to real SQL via Ibis
            compiled = ibis_compiler.compile_table(disc.obj)

            # Write enhanced output (query.sql, ibis_expr.txt, lineage.json, build_context.json)
            table_dir = compile_output.write_compile_output(
                compiled=compiled,
                disc=disc,
                output_dir=output_dir,
                env=strata_settings.active_env,
                strata_version=__version__,
            )

            console.print(f"[green]\u2713[/green] {disc.name}")
            console.print(f"  [dim]{table_dir}/query.sql[/dim]")
            console.print(f"  [dim]{table_dir}/lineage.json[/dim]")
            compiled_count += 1

        console.print()
        if compiled_count > 0:
            console.print(
                f"[bold green]Compiled {compiled_count} table(s) to .strata/compiled/[/bold green]"
            )
        else:
            console.print("[dim]No feature tables to compile[/dim]")

    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


VALID_KINDS = ("entity", "feature_table", "source_table", "dataset")


@app.command
def down(
    kind: Annotated[
        str | None,
        cyclopts.Parameter(
            help="Kind of object to remove (entity, feature_table, source_table, dataset)"
        ),
    ] = None,
    name: Annotated[
        str | None,
        cyclopts.Parameter(help="Name of specific object to remove"),
    ] = None,
    yes: Annotated[
        bool,
        cyclopts.Parameter(name="--yes", help="Skip confirmation prompt"),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to remove from"),
    ] = None,
):
    """Remove definitions from registry.

    With no arguments, removes all definitions (like terraform destroy).
    With kind and name, removes a specific object (like terraform state rm).

    Examples:
        strata down                    # Remove all definitions
        strata down entity user        # Remove specific entity
        strata down --yes              # Remove all without confirmation
    """
    try:
        strata_settings = settings.load_strata_settings(env=env_name)

        # Validate arguments: either both kind+name or neither
        if (kind is None) != (name is None):
            console.print(
                "[red]Error:[/red] Must provide both kind and name, or neither"
            )
            console.print(f"[dim]Valid kinds: {', '.join(VALID_KINDS)}[/dim]")
            raise SystemExit(1)

        # Validate kind if provided
        if kind is not None and kind not in VALID_KINDS:
            console.print(f"[red]Error:[/red] Invalid kind '{kind}'")
            console.print(f"[dim]Valid kinds: {', '.join(VALID_KINDS)}[/dim]")
            raise SystemExit(1)

        # Get registry and initialize
        reg = _get_registry(strata_settings)
        reg.initialize()

        if kind is not None and name is not None:
            # Remove specific object
            existing = reg.get_object(kind, name)
            if existing is None:
                console.print(
                    f"[yellow]Object not found:[/yellow] {kind} '{name}'"
                )
                return

            console.print(f"[bold]Removing {kind} '{name}'[/bold]")

            if not yes:
                confirm = console.input(
                    "[yellow]Are you sure? (y/N):[/yellow] "
                )
                if confirm.lower() != "y":
                    console.print("[dim]Cancelled[/dim]")
                    return

            reg.delete_object(kind, name, applied_by=_get_applied_by())
            console.print(f"[green]✓[/green] Removed {kind} '{name}'")

        else:
            # Remove all objects
            objects = reg.list_objects()

            if not objects:
                console.print("[dim]No objects registered[/dim]")
                return

            console.print(
                f"[bold]Removing all definitions ({len(objects)} objects)[/bold]"
            )
            console.print()

            # Show what will be deleted
            from rich.table import Table

            table = Table(show_header=True, header_style="bold")
            table.add_column("Kind")
            table.add_column("Name")

            for obj in objects:
                table.add_row(obj.kind, obj.name)

            console.print(table)
            console.print()

            if not yes:
                confirm = console.input(
                    "[yellow]Are you sure you want to remove all objects? (y/N):[/yellow] "
                )
                if confirm.lower() != "y":
                    console.print("[dim]Cancelled[/dim]")
                    return

            # Delete all objects
            applied_by = _get_applied_by()
            for obj in objects:
                reg.delete_object(obj.kind, obj.name, applied_by=applied_by)
                console.print(f"[red]-[/red] {obj.kind} '{obj.name}'")

            console.print()
            console.print(
                f"[bold green]✓ Removed {len(objects)} object(s)[/bold green]"
            )

    except errors.StrataError as e:
        _handle_error(e)
        raise SystemExit(1)


@app.command
def ls(
    kind: Annotated[
        str | None,
        cyclopts.Parameter(
            help="Filter by kind (entity, feature_table, source_table, dataset)"
        ),
    ] = None,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment to list from"),
    ] = None,
):
    """List registered objects.

    Shows all objects in the registry with version and content hash.
    Optionally filter by kind.

    Examples:
        strata ls                    # List all objects
        strata ls entity             # List only entities
        strata ls feature_table      # List only feature tables
    """
    try:
        strata_settings = settings.load_strata_settings(env=env_name)

        # Validate kind if provided
        if kind is not None and kind not in VALID_KINDS:
            console.print(f"[red]Error:[/red] Invalid kind '{kind}'")
            console.print(f"[dim]Valid kinds: {', '.join(VALID_KINDS)}[/dim]")
            raise SystemExit(1)

        # Get registry and initialize
        reg = _get_registry(strata_settings)
        reg.initialize()

        # List objects
        objects = reg.list_objects(kind=kind)

        if not objects:
            if json_output:
                console.print(json_lib.dumps([], indent=2))
            elif kind:
                console.print(f"[dim]No {kind} objects registered[/dim]")
            else:
                console.print("[dim]No objects registered[/dim]")
            return

        if json_output:
            output_data = [
                {
                    "kind": obj.kind,
                    "name": obj.name,
                    "version": obj.version,
                    "hash": obj.spec_hash[:8],
                }
                for obj in objects
            ]
            console.print(json_lib.dumps(output_data, indent=2))
        else:
            # Display as Rich table
            from rich.table import Table

            table = Table(show_header=True, header_style="bold")
            table.add_column("Kind")
            table.add_column("Name")
            table.add_column("Version")
            table.add_column("Hash")

            for obj in objects:
                table.add_row(
                    obj.kind,
                    obj.name,
                    str(obj.version),
                    obj.spec_hash[:8],
                )

            console.print(table)
            console.print()
            console.print(f"[dim]Total: {len(objects)} object(s)[/dim]")

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


@app.command
def deps(
    table: Annotated[
        str | None,
        cyclopts.Parameter(help="Table to show dependencies for"),
    ] = None,
    all_tables: Annotated[
        bool,
        cyclopts.Parameter(name="--all", help="Show full DAG"),
    ] = False,
    reverse: Annotated[
        bool,
        cyclopts.Parameter(
            name="--reverse",
            help="Show downstream dependents instead of upstream dependencies",
        ),
    ] = False,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Show dependency tree for feature tables.

    With a table name, shows upstream dependencies (what this table
    depends on). Use --reverse to show downstream dependents (what
    depends on this table).

    With --all, shows the full DAG as a tree with root tables at
    the top and derived tables nested beneath.

    Examples:
        strata deps user_features              # Upstream deps
        strata deps user_features --reverse    # Downstream dependents
        strata deps --all                      # Full DAG
        strata deps --all --json               # Full DAG as JSON
    """
    try:
        import strata.dag as dag_mod

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        # Validate arguments: exactly one of table or --all
        if table is None and not all_tables:
            if json_output:
                console.print(
                    json_lib.dumps(
                        {
                            "error": "Must provide a table name or --all",
                            "code": "INVALID_ARGS",
                        },
                        indent=2,
                    )
                )
            else:
                console.print(
                    "[red]Error:[/red] Must provide a table name or --all"
                )
                console.print(
                    "[dim]Usage: strata deps <table> or strata deps --all[/dim]"
                )
            raise SystemExit(1)

        if table is not None and all_tables:
            if json_output:
                console.print(
                    json_lib.dumps(
                        {
                            "error": "Cannot use both a table name and --all",
                            "code": "INVALID_ARGS",
                        },
                        indent=2,
                    )
                )
            else:
                console.print(
                    "[red]Error:[/red] Cannot use both a table name and --all"
                )
                console.print(
                    "[dim]Usage: strata deps <table> or strata deps --all[/dim]"
                )
            raise SystemExit(1)

        # Discover feature tables and build DAG
        discovered = _discover(strata_settings, quiet=json_output)
        feature_tables = [
            d.obj for d in discovered if d.kind == "feature_table"
        ]

        if not feature_tables:
            if not json_output:
                console.print("[dim]No feature tables found[/dim]")
            return

        dag = dag_mod.DAG()
        dag.add_tables(feature_tables)

        if all_tables:
            _deps_all(dag, json_output=json_output)
        else:
            assert table is not None
            _deps_single(dag, table, reverse=reverse, json_output=json_output)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _deps_single(
    dag: "dag_mod.DAG",
    table_name: str,
    *,
    reverse: bool = False,
    json_output: bool = False,
) -> None:
    """Display dependencies for a single table."""

    if table_name not in dag:
        raise errors.StrataError(
            context=f"Showing dependencies for '{table_name}'",
            cause="Table not found in DAG",
            fix="Check the table name. Use 'strata deps --all' to see all tables.",
        )

    if json_output:
        direction = "downstream" if reverse else "upstream"
        if reverse:
            dep_list = dag.get_downstream(table_name, include_self=False)
        else:
            dep_list = dag.get_upstream(table_name, include_self=False)

        output_data = {
            "table": table_name,
            "direction": direction,
            "dependencies": dep_list,
        }
        console.print(json_lib.dumps(output_data, indent=2))
    else:
        from rich.tree import Tree

        direction_label = "dependents" if reverse else "dependencies"
        tree = Tree(f"[bold]{table_name}[/bold]")
        visited: set[str] = {table_name}
        _build_dep_tree(dag, table_name, tree, visited, reverse=reverse)

        if not tree.children:
            console.print(
                f"[bold]{table_name}[/bold] has no {direction_label}"
            )
        else:
            console.print(tree)


def _deps_all(
    dag: "dag_mod.DAG",
    *,
    json_output: bool = False,
) -> None:
    """Display the full DAG."""

    if json_output:
        topo_order = dag.topological_sort()
        nodes = dag.nodes
        tables_data = []
        for name in topo_order:
            node = nodes[name]
            tables_data.append(
                {
                    "name": name,
                    "upstream": sorted(node.upstream),
                    "downstream": sorted(node.downstream),
                }
            )

        output_data = {
            "tables": tables_data,
            "topological_order": topo_order,
        }
        console.print(json_lib.dumps(output_data, indent=2))
    else:
        from rich.tree import Tree

        tree = Tree("[bold]DAG[/bold]")
        nodes = dag.nodes

        # Find root nodes (no upstream deps in DAG)
        roots = sorted(
            name
            for name, node in nodes.items()
            if not any(dep in nodes for dep in node.upstream)
        )

        visited: set[str] = set()
        for root_name in roots:
            visited.add(root_name)
            node = nodes[root_name]
            label = f"[cyan]{root_name}[/cyan] [dim]({node.table.entity.name})[/dim]"
            subtree = tree.add(label)
            _build_dep_tree(
                dag, root_name, subtree, visited, reverse=True
            )

        console.print(tree)


def _build_dep_tree(
    dag: "dag_mod.DAG",
    table_name: str,
    tree: "Tree",
    visited: set[str],
    *,
    reverse: bool = False,
) -> None:
    """Recursively build a dependency tree for Rich Tree display.

    Args:
        dag: The DAG to traverse.
        table_name: Current table node.
        tree: Rich Tree node to add children to.
        visited: Set of already-visited table names (cycle protection).
        reverse: If True, follow downstream edges; otherwise upstream.
    """

    nodes = dag.nodes
    node = nodes.get(table_name)
    if node is None:
        return

    deps = node.downstream if reverse else node.upstream
    for dep_name in sorted(deps):
        if dep_name not in nodes:
            continue
        if dep_name in visited:
            tree.add(f"[dim]{dep_name} (circular ref)[/dim]")
            continue
        visited.add(dep_name)

        dep_node = nodes.get(dep_name)
        label = f"[cyan]{dep_name}[/cyan]"
        if dep_node and not reverse:
            label += f" [dim]({dep_node.table.entity.name})[/dim]"
        elif dep_node and reverse:
            label += f" [dim]({dep_node.table.entity.name})[/dim]"

        subtree = tree.add(label)
        _build_dep_tree(dag, dep_name, subtree, visited, reverse=reverse)


@app.command
def quality(
    table: Annotated[
        str,
        cyclopts.Parameter(help="Table name to check quality for"),
    ],
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    live: Annotated[
        bool,
        cyclopts.Parameter(
            name="--live", help="Run live validation against current data"
        ),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Show data quality results for a table.

    By default, reads the latest quality results from the registry.
    Use --live to run validation against current built data.
    Use --json for machine-readable output (CI pipelines).

    Exit code is non-zero when any error-severity constraint fails.

    Examples:
        strata quality user_features           # Show latest results
        strata quality user_features --live     # Run live validation
        strata quality user_features --json     # JSON output for CI
    """
    try:
        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)
        reg = _get_registry(strata_settings)
        reg.initialize()

        if live:
            if not json_output:
                with console.status("[bold]Running live validation...[/bold]"):
                    result = _run_live_quality(table, strata_settings, reg)
            else:
                result = _run_live_quality(table, strata_settings, reg)
        else:
            result = _load_quality_from_registry(table, reg)

        if result is None:
            return

        if json_output:
            _render_quality_json(result)
        else:
            _render_quality_results(result)

        # Exit non-zero when any error-severity constraint fails
        if not result.passed:
            raise SystemExit(1)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _load_quality_from_registry(
    table_name: str,
    reg: infra.RegistryKind,
) -> "quality_mod.TableValidationResult | None":
    """Load latest quality result from registry, returning None if absent."""
    import strata.quality as quality_mod

    records = reg.get_quality_results(table_name, limit=1)

    if not records:
        console.print(
            f"[yellow]No quality results found for '{table_name}'[/yellow]"
        )
        console.print()
        console.print(
            "[dim]Hint: Run [bold]strata build[/bold] to generate quality results, "
            "or use [bold]strata quality --live[/bold] to validate current data.[/dim]"
        )
        return None

    record = records[0]
    raw = json_lib.loads(record.results_json)

    # Reconstruct TableValidationResult from persisted JSON
    field_results = []
    for fr_data in raw.get("field_results", []):
        constraints = [
            quality_mod.ConstraintResult(
                field_name=cr["field_name"],
                constraint=cr["constraint"],
                passed=cr["passed"],
                severity=cr["severity"],
                expected=cr["expected"],
                actual=cr["actual"],
                rows_checked=cr["rows_checked"],
                rows_failed=cr["rows_failed"],
            )
            for cr in fr_data.get("constraints", [])
        ]
        field_results.append(
            quality_mod.FieldResult(
                field_name=fr_data["field_name"],
                constraints=constraints,
                passed=fr_data["passed"],
            )
        )

    return quality_mod.TableValidationResult(
        table_name=record.table_name,
        field_results=field_results,
        rows_checked=record.rows_checked,
        passed=record.passed,
        has_warnings=record.has_warnings,
    )


def _run_live_quality(
    table_name: str,
    strata_settings: settings.StrataSettings,
    reg: infra.RegistryKind,
) -> "quality_mod.TableValidationResult | None":
    """Run live validation against current built data."""
    from dataclasses import asdict
    from datetime import datetime, timezone

    import strata.quality as quality_mod
    import strata.registry as reg_types

    # Discover definitions to find the target table
    discovered = _discover(strata_settings, quiet=True)
    feature_tables = [d for d in discovered if d.kind == "feature_table"]

    target = None
    for d in feature_tables:
        if d.obj.name == table_name:
            target = d.obj
            break

    if target is None:
        console.print(f"[red]Error:[/red] Table '{table_name}' not found")
        console.print()
        available = [d.obj.name for d in feature_tables]
        if available:
            console.print(
                f"[dim]Available tables: {', '.join(available)}[/dim]"
            )
        raise SystemExit(1)

    # Read data from backend
    env_cfg = strata_settings.active_environment
    backend = env_cfg.backend

    if not backend.table_exists(table_name):
        console.print(
            f"[yellow]No built data found for '{table_name}'[/yellow]"
        )
        console.print(
            "[dim]Hint: Run [bold]strata build[/bold] first to materialize data.[/dim]"
        )
        return None

    data = backend.read_table(table_name)
    result = quality_mod.validate_table(target, data)

    # Persist result to registry
    results_dict = asdict(result)
    record = reg_types.QualityResultRecord(
        id=None,
        timestamp=datetime.now(timezone.utc),
        table_name=table_name,
        passed=result.passed,
        has_warnings=result.has_warnings,
        rows_checked=result.rows_checked,
        results_json=json_lib.dumps(results_dict, default=str),
    )
    reg.put_quality_result(record)

    return result


def _render_quality_results(
    result: "quality_mod.TableValidationResult",
) -> None:
    """Render quality results as a Rich table."""
    from rich.table import Table

    # Header
    status_str = (
        "[green]PASSED[/green]" if result.passed else "[red]FAILED[/red]"
    )
    console.print(f"[bold]Quality: {result.table_name}[/bold]  {status_str}")
    console.print(f"[dim]Rows checked: {result.rows_checked}[/dim]")
    console.print()

    if not result.field_results:
        console.print("[dim]No constraints defined[/dim]")
        return

    # Build Rich table
    rich_table = Table(show_header=True, header_style="bold")
    rich_table.add_column("Field")
    rich_table.add_column("Constraint")
    rich_table.add_column("Expected")
    rich_table.add_column("Actual")
    rich_table.add_column("Status")
    rich_table.add_column("Severity")

    total = 0
    passed_count = 0
    failed_count = 0
    warn_count = 0

    for fr in result.field_results:
        for cr in fr.constraints:
            total += 1

            if cr.passed:
                status = "[green]pass[/green]"
                passed_count += 1
            elif cr.severity == "error":
                status = "[red]FAIL[/red]"
                failed_count += 1
            else:
                status = "[yellow]warn[/yellow]"
                warn_count += 1

            severity_str = (
                f"[red]{cr.severity}[/red]"
                if cr.severity == "error" and not cr.passed
                else f"[yellow]{cr.severity}[/yellow]"
                if cr.severity == "warn" and not cr.passed
                else f"[dim]{cr.severity}[/dim]"
            )

            rich_table.add_row(
                cr.field_name,
                cr.constraint,
                cr.expected,
                cr.actual,
                status,
                severity_str,
            )

    console.print(rich_table)
    console.print()

    # Summary line
    parts = [f"{total} constraints checked"]
    if passed_count:
        parts.append(f"[green]{passed_count} passed[/green]")
    if failed_count:
        parts.append(f"[red]{failed_count} failed[/red]")
    if warn_count:
        parts.append(f"[yellow]{warn_count} warnings[/yellow]")

    console.print(", ".join(parts))


def _render_quality_json(
    result: "quality_mod.TableValidationResult",
) -> None:
    """Output quality results as machine-readable JSON."""
    output_data = {
        "table": result.table_name,
        "passed": result.passed,
        "has_warnings": result.has_warnings,
        "rows_checked": result.rows_checked,
        "fields": [
            {
                "field": fr.field_name,
                "passed": fr.passed,
                "constraints": [
                    {
                        "constraint": cr.constraint,
                        "passed": cr.passed,
                        "severity": cr.severity,
                        "expected": cr.expected,
                        "actual": cr.actual,
                        "rows_checked": cr.rows_checked,
                        "rows_failed": cr.rows_failed,
                    }
                    for cr in fr.constraints
                ],
            }
            for fr in result.field_results
        ],
    }

    console.print(json_lib.dumps(output_data, indent=2))


@app.command
def freshness(
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Show freshness status of feature tables.

    Compares build recency and data recency against SLA thresholds.
    Tables with SLAs show pass/warn/error status. Tables without SLAs
    are shown but always report "fresh".

    Use --json for machine-readable output (CI pipelines).

    Exit code is 1 when any table has error-severity staleness.

    Examples:
        strata freshness              # Rich table output
        strata freshness --json       # JSON output for CI
    """
    try:
        import strata.freshness as freshness_mod

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)
        reg = _get_registry(strata_settings)
        reg.initialize()

        # Discover feature tables
        discovered = _discover(strata_settings, quiet=json_output)
        feature_tables = [
            d.obj for d in discovered if d.kind == "feature_table"
        ]

        if not feature_tables:
            if not json_output:
                console.print("[dim]No feature tables found[/dim]")
            return

        # Get latest build record for each table
        build_records: dict[str, reg_types.BuildRecord | None] = {}
        for ft in feature_tables:
            build_records[ft.name] = reg.get_latest_build(ft.name)

        # Check freshness
        result = freshness_mod.check_freshness(feature_tables, build_records)

        if json_output:
            _render_freshness_json(result)
        else:
            _render_freshness_results(result)

        # Exit non-zero if any table has error-severity staleness
        has_errors = any(t.status == "error" for t in result.tables)
        if has_errors:
            raise SystemExit(1)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _format_staleness(td: timedelta | None) -> str:
    """Format a timedelta as a human-readable relative time string."""
    if td is None:
        return "-"

    total_seconds = int(td.total_seconds())
    if total_seconds < 0:
        return "in the future"
    if total_seconds < 60:
        return f"{total_seconds}s ago"
    if total_seconds < 3600:
        minutes = total_seconds // 60
        return f"{minutes}m ago"
    if total_seconds < 86400:
        hours = total_seconds // 3600
        return f"{hours}h ago"
    days = total_seconds // 86400
    return f"{days}d ago"


def _render_freshness_results(
    result: "freshness_mod.FreshnessResult",
) -> None:
    """Render freshness results as a Rich table."""
    from rich.table import Table as RichTable

    console.print("[bold]Freshness Status[/bold]")
    console.print()

    rich_table = RichTable(show_header=True, header_style="bold")
    rich_table.add_column("Table")
    rich_table.add_column("Last Build")
    rich_table.add_column("Data Freshness")
    rich_table.add_column("SLA")
    rich_table.add_column("Status")

    fresh_count = 0
    stale_count = 0
    unknown_count = 0

    for tf in result.tables:
        # Format last build
        last_build = (
            _format_staleness(tf.build_staleness)
            if tf.build_staleness
            else "never"
        )

        # Format data freshness
        data_freshness = (
            _format_staleness(tf.data_staleness) if tf.data_staleness else "-"
        )

        # Format SLA
        if tf.max_staleness is not None:
            total_seconds = int(tf.max_staleness.total_seconds())
            if total_seconds >= 86400:
                sla_str = f"{total_seconds // 86400}d"
            elif total_seconds >= 3600:
                sla_str = f"{total_seconds // 3600}h"
            elif total_seconds >= 60:
                sla_str = f"{total_seconds // 60}m"
            else:
                sla_str = f"{total_seconds}s"
        else:
            sla_str = "-"

        # Format status
        if tf.status == "fresh":
            status_str = "[green]fresh[/green]"
            fresh_count += 1
        elif tf.status == "warn":
            status_str = "[yellow]warn[/yellow]"
            stale_count += 1
        elif tf.status == "error":
            status_str = "[red]error[/red]"
            stale_count += 1
        else:
            status_str = "[dim]unknown[/dim]"
            unknown_count += 1

        rich_table.add_row(
            tf.table_name,
            last_build,
            data_freshness,
            sla_str,
            status_str,
        )

    console.print(rich_table)
    console.print()

    # Summary line
    parts = []
    if fresh_count:
        parts.append(f"[green]{fresh_count} fresh[/green]")
    if stale_count:
        parts.append(f"[red]{stale_count} stale[/red]")
    if unknown_count:
        parts.append(f"[dim]{unknown_count} unknown[/dim]")

    total = len(result.tables)
    summary = ", ".join(parts) if parts else "0 tables"
    console.print(f"{summary} ({total} total)")


def _render_freshness_json(
    result: "freshness_mod.FreshnessResult",
) -> None:
    """Output freshness results as machine-readable JSON."""
    output_data = {
        "has_stale": result.has_stale,
        "has_unknown": result.has_unknown,
        "tables": [
            {
                "table": tf.table_name,
                "last_build_at": tf.last_build_at.isoformat()
                if tf.last_build_at
                else None,
                "data_timestamp_max": tf.data_timestamp_max.isoformat()
                if tf.data_timestamp_max
                else None,
                "build_staleness_seconds": tf.build_staleness.total_seconds()
                if tf.build_staleness
                else None,
                "data_staleness_seconds": tf.data_staleness.total_seconds()
                if tf.data_staleness
                else None,
                "max_staleness_seconds": tf.max_staleness.total_seconds()
                if tf.max_staleness
                else None,
                "status": tf.status,
                "severity": tf.severity,
                "row_count": tf.row_count,
                "min_row_count": tf.min_row_count,
            }
            for tf in result.tables
        ],
    }

    console.print(json_lib.dumps(output_data, indent=2))


@app.command
def publish(
    table: Annotated[
        str | None,
        cyclopts.Parameter(
            help="Specific table to publish (publishes all online=True tables if not specified)"
        ),
    ] = None,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output results as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Sync features from offline store to online store.

    Reads the latest feature values per entity from the offline store
    (Parquet/Delta) and writes them to the online store (SQLite) for
    low-latency serving via Dataset.lookup_features().

    Only tables with online=True are published. Use a specific table
    name to publish just that table.

    Examples:
        strata publish                   # Publish all online=True tables
        strata publish user_features     # Publish specific table
        strata publish --json            # JSON output for CI
    """
    try:
        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        # Discover feature tables
        discovered = _discover(strata_settings, quiet=json_output)
        feature_tables = [
            d.obj for d in discovered if d.kind == "feature_table"
        ]

        _publish_tables(
            strata_settings,
            feature_tables,
            target_table=table,
            json_output=json_output,
        )

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _publish_tables(
    strata_settings: settings.StrataSettings,
    feature_tables: list,
    *,
    target_table: str | None = None,
    json_output: bool = False,
) -> None:
    """Publish online=True tables from offline store to online store.

    Shared helper used by both ``strata publish`` and ``strata build --publish``.

    Args:
        strata_settings: Loaded project settings.
        feature_tables: All discovered feature tables.
        target_table: Specific table to publish (None = all online=True).
        json_output: Whether to output JSON instead of Rich.
    """
    env_cfg = strata_settings.active_environment
    online_store: infra.OnlineStoreKind | None = env_cfg.online_store

    if online_store is None:
        raise errors.StrataError(
            context="Publishing features to online store",
            cause="No online store configured",
            fix="Add online_store section to strata.yaml (e.g., online_store: {kind: sqlite, path: .strata/online.db}).",
        )

    online_store.initialize()
    backend = env_cfg.backend

    # Filter to target table or online=True tables
    if target_table is not None:
        tables_to_publish = [
            ft for ft in feature_tables if ft.name == target_table
        ]
        if not tables_to_publish:
            raise errors.StrataError(
                context="Publishing features to online store",
                cause="Table '{}' not found".format(target_table),
                fix="Check the table name. Available: {}".format(
                    ", ".join(ft.name for ft in feature_tables) or "(none)"
                ),
            )
        # Warn if table is not online=True but still publish it
        if not tables_to_publish[0].online and not json_output:
            console.print(
                "[yellow]Warning:[/yellow] Table '{}' does not have online=True, publishing anyway.".format(
                    target_table
                )
            )
    else:
        tables_to_publish = [ft for ft in feature_tables if ft.online]

    if not tables_to_publish:
        if json_output:
            console.print(
                json_lib.dumps({"published": 0, "tables": []}, indent=2)
            )
        else:
            console.print(
                "[dim]No online tables found. Set online=True on FeatureTable to enable publishing.[/dim]"
            )
        return

    if not json_output:
        console.print("[bold]Publishing to online store...[/bold]")
        console.print()

    t0_total = time.perf_counter()
    results: list[dict] = []

    for ft in tables_to_publish:
        t0 = time.perf_counter()

        if not backend.table_exists(ft.name):
            if not json_output:
                console.print(
                    "  [yellow]![/yellow] {} [dim](no built data, skipped)[/dim]".format(
                        ft.name
                    )
                )
            results.append(
                {
                    "table": ft.name,
                    "status": "skipped",
                    "reason": "no built data",
                    "entities": 0,
                    "duration_ms": 0,
                }
            )
            continue

        data = backend.read_table(ft.name)
        entity_columns = ft.entity.join_keys
        timestamp_column = ft.timestamp_field or "event_ts"

        online_store.write_batch(
            table_name=ft.name,
            data=data,
            entity_columns=entity_columns,
            timestamp_column=timestamp_column,
        )

        elapsed_ms = (time.perf_counter() - t0) * 1000

        # Count unique entities published
        entity_count = data.num_rows
        if data.num_rows > 0:
            import pyarrow.compute as pc

            if len(entity_columns) == 1:
                entity_count = pc.count_distinct(
                    data.column(entity_columns[0])
                ).as_py()
            else:
                entity_count = data.num_rows  # Approximate for composite keys

        if not json_output:
            console.print(
                "  [green]\u2713[/green] {} [{:,} entities] ({:.0f}ms)".format(
                    ft.name,
                    entity_count,
                    elapsed_ms,
                )
            )

        results.append(
            {
                "table": ft.name,
                "status": "published",
                "entities": entity_count,
                "duration_ms": round(elapsed_ms, 1),
            }
        )

    elapsed_total = time.perf_counter() - t0_total
    published_count = sum(1 for r in results if r["status"] == "published")

    if json_output:
        publish_output = {
            "published": published_count,
            "elapsed_seconds": round(elapsed_total, 2),
            "tables": results,
        }
        console.print(json_lib.dumps(publish_output, indent=2))
    else:
        console.print()
        console.print(
            "[bold]Published {} table(s) in {:.1f}s[/bold]".format(
                published_count,
                elapsed_total,
            )
        )


@app.command
def lineage(
    target: Annotated[
        str,
        cyclopts.Parameter(
            help="Feature to trace, as table.feature or table_name to list features"
        ),
    ],
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Trace column-level lineage for a feature.

    Shows the data flow from source columns through transforms and
    aggregations to the final feature output. Useful for debugging
    data quality issues and understanding feature provenance.

    Use table.feature format to trace a specific feature, or just
    a table name to list available features.

    Examples:
        strata lineage user_features.spend_90d   # Trace specific feature
        strata lineage user_features              # List available features
        strata lineage user_features.spend_90d --json  # JSON output
    """
    try:
        import strata.lineage as lineage_mod

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)

        # Parse target: table.feature or just table
        if "." in target:
            table_name, feature_name = target.split(".", 1)
        else:
            table_name = target
            feature_name = None

        # Discover definitions and find the target table
        discovered = _discover(strata_settings, quiet=json_output)
        feature_tables = {
            d.obj.name: d.obj
            for d in discovered
            if d.kind == "feature_table"
        }

        if table_name not in feature_tables:
            available = sorted(feature_tables.keys())
            raise errors.StrataError(
                context=f"Tracing lineage for '{target}'",
                cause=f"Table '{table_name}' not found",
                fix="Available tables: {}".format(
                    ", ".join(available) if available else "(none)"
                ),
            )

        ft = feature_tables[table_name]

        if feature_name is None:
            # List available features
            features = lineage_mod.list_table_features(ft)

            if json_output:
                output_data = {
                    "table": table_name,
                    "features": features,
                }
                console.print(json_lib.dumps(output_data, indent=2))
            else:
                console.print(
                    f"[bold]Features in {table_name}:[/bold]"
                )
                console.print()
                if features:
                    for fname in features:
                        console.print(
                            f"  [cyan]{fname}[/cyan]"
                        )
                    console.print()
                    console.print(
                        f"[dim]Trace with: strata lineage {table_name}.<feature>[/dim]"
                    )
                else:
                    console.print(
                        "[dim]No computed features defined. "
                        "Use aggregate() or @feature decorator.[/dim]"
                    )
            return

        # Trace specific feature lineage
        try:
            result = lineage_mod.trace_feature_lineage(feature_name, ft)
        except ValueError:
            available = lineage_mod.list_table_features(ft)
            raise errors.StrataError(
                context=f"Tracing lineage for '{target}'",
                cause=f"Feature '{feature_name}' not found in table '{table_name}'",
                fix="Available features: {}".format(
                    ", ".join(available) if available else "(none)"
                ),
            )

        if json_output:
            _render_lineage_json(result)
        else:
            _render_lineage_rich(result)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _render_lineage_rich(result: object) -> None:
    """Render lineage as Rich-formatted arrow chain."""
    import strata.lineage as lineage_mod

    lineage_result: lineage_mod.FeatureLineage = result  # type: ignore[assignment]

    console.print(
        f"[bold]Lineage: {lineage_result.table_name}.{lineage_result.feature_name}[/bold]"
    )
    console.print()

    # Display chain as arrow flow
    for i, node in enumerate(lineage_result.chain):
        if i == 0:
            # Source node
            console.print(
                f"  [cyan]{node.table}[/cyan].[cyan]{node.column}[/cyan]"
            )
        else:
            # Transformation node
            if node.transform:
                console.print(
                    f"    -> [yellow]{node.transform}[/yellow] [dim][{node.table}][/dim]"
                )
            else:
                console.print(
                    f"    -> [cyan]{node.column}[/cyan] [dim][{node.table}][/dim]"
                )

    console.print()

    if lineage_result.entity_keys:
        console.print(
            f"  [dim]Entity keys: {', '.join(lineage_result.entity_keys)}[/dim]"
        )
    if lineage_result.timestamp_field:
        console.print(
            f"  [dim]Timestamp: {lineage_result.timestamp_field}[/dim]"
        )


def _render_lineage_json(result: object) -> None:
    """Output lineage as machine-readable JSON."""
    import strata.lineage as lineage_mod

    lineage_result: lineage_mod.FeatureLineage = result  # type: ignore[assignment]

    output_data = {
        "feature": lineage_result.feature_name,
        "table": lineage_result.table_name,
        "chain": [
            {
                "column": node.column,
                "table": node.table,
                "transform": node.transform,
            }
            for node in lineage_result.chain
        ],
        "entity_keys": lineage_result.entity_keys,
        "timestamp_field": lineage_result.timestamp_field,
    }

    console.print(json_lib.dumps(output_data, indent=2))


def _resolve_delta_table_path(
    table_name: str,
    strata_settings: settings.StrataSettings,
) -> Path:
    """Resolve the filesystem path for a Delta table.

    Validates the backend uses DuckDB and the table data exists on disk.

    Args:
        table_name: Logical table name to resolve.
        strata_settings: Loaded project settings.

    Returns:
        Path to the table data directory.

    Raises:
        StrataError: If backend is not DuckDB or no data exists.
    """
    import strata.infra.backends.duckdb.backend as duckdb_backend

    env_cfg = strata_settings.active_environment
    backend = env_cfg.backend

    if not isinstance(backend, duckdb_backend.DuckDBBackend):
        raise errors.StrataError(
            context=f"Inspecting Delta history for '{table_name}'",
            cause=f"Backend type '{backend.kind}' is not supported for Delta inspection",
            fix="This command requires a DuckDB backend with Delta format.",
        )

    table_path = backend._table_path(table_name)

    if not table_path.exists():
        raise errors.StrataError(
            context=f"Inspecting Delta history for '{table_name}'",
            cause=f"No built data found at {table_path}",
            fix=f"Run 'strata build {table_name}' first to materialize data.",
        )

    return table_path


def _parse_timestamp_filter(value: str) -> datetime:
    """Parse a timestamp string (ISO 8601 or YYYY-MM-DD) into a datetime.

    Args:
        value: Timestamp string to parse.

    Returns:
        Parsed datetime.

    Raises:
        SystemExit: If the string cannot be parsed.
    """
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    console.print(
        f"[red]Error:[/red] Invalid timestamp '{value}'. "
        "Expected ISO 8601 (e.g. 2024-03-15T14:30:00) or YYYY-MM-DD."
    )
    raise SystemExit(1)


def _format_row_count(metrics: dict) -> str:
    """Extract a human-readable row count string from Delta operationMetrics.

    Args:
        metrics: operationMetrics dict from Delta history entry.

    Returns:
        Formatted string like "+1,200 rows" or "~500 rows".
    """
    if not metrics:
        return ""

    # Try various metric keys Delta uses
    for key in (
        "numOutputRows",
        "numTargetRowsInserted",
        "numTargetRowsUpdated",
    ):
        if key in metrics:
            try:
                count = int(metrics[key])
                if key == "numTargetRowsUpdated":
                    return f"~{count:,} rows"
                return f"+{count:,} rows"
            except (ValueError, TypeError):
                continue

    return ""


@app.command
def history(
    table: Annotated[
        str, cyclopts.Parameter(help="Table name to show history for")
    ],
    detail: Annotated[
        bool,
        cyclopts.Parameter(
            name="--detail", help="Show full metadata per version"
        ),
    ] = False,
    from_version: Annotated[
        int | None,
        cyclopts.Parameter(
            name="--from-version", help="Start version (inclusive)"
        ),
    ] = None,
    to_version: Annotated[
        int | None,
        cyclopts.Parameter(
            name="--to-version", help="End version (inclusive)"
        ),
    ] = None,
    since: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--since",
            help="Start timestamp (ISO 8601 or YYYY-MM-DD)",
        ),
    ] = None,
    until: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--until",
            help="End timestamp (ISO 8601 or YYYY-MM-DD)",
        ),
    ] = None,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Show Delta commit history for a feature table.

    Displays version log with timestamps, operations, and row counts.
    Use --detail for full metadata including file stats and parameters.
    Filter by version range or time range.

    Examples:
        strata history user_features                   # Compact version log
        strata history user_features --detail          # Full metadata
        strata history user_features --from-version 2  # From version 2
        strata history user_features --since 2024-03-14  # Since date
        strata history user_features --json            # JSON output
    """
    try:
        import deltalake as dl

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)
        table_path = _resolve_delta_table_path(table, strata_settings)

        # Check if it's actually a Delta table
        if not dl.DeltaTable.is_deltatable(str(table_path)):
            msg = (
                f"Table '{table}' is not stored in Delta format. "
                "History requires Delta format (set format: delta in strata.yaml)."
            )
            if json_output:
                console.print(
                    json_lib.dumps({"error": msg}, indent=2)
                )
            else:
                console.print(f"[yellow]{msg}[/yellow]")
            return

        dt = dl.DeltaTable(str(table_path))
        entries = dt.history()

        # Filter by version range
        if from_version is not None:
            entries = [
                e for e in entries if e.get("version", 0) >= from_version
            ]
        if to_version is not None:
            entries = [
                e for e in entries if e.get("version", 0) <= to_version
            ]

        # Filter by time range
        if since is not None:
            since_dt = _parse_timestamp_filter(since)
            entries = [
                e
                for e in entries
                if e.get("timestamp") is not None
                and e["timestamp"] >= since_dt
            ]
        if until is not None:
            until_dt = _parse_timestamp_filter(until)
            entries = [
                e
                for e in entries
                if e.get("timestamp") is not None
                and e["timestamp"] <= until_dt
            ]

        if json_output:
            _render_history_json(table, entries)
        elif detail:
            _render_history_detail(table, entries)
        else:
            _render_history_compact(table, entries)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _render_history_compact(table_name: str, entries: list[dict]) -> None:
    """Render compact history: one line per version."""
    from rich.table import Table as RichTable

    console.print(
        f"[bold]History: {table_name}[/bold] ({len(entries)} versions)"
    )
    console.print()

    if not entries:
        console.print("[dim]No history entries found[/dim]")
        return

    rich_table = RichTable(show_header=True, header_style="bold")
    rich_table.add_column("Version", justify="right")
    rich_table.add_column("Timestamp")
    rich_table.add_column("Operation")
    rich_table.add_column("Rows")

    for entry in entries:
        version = str(entry.get("version", "?"))
        ts = entry.get("timestamp")
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S") if ts else "-"
        operation = entry.get("operation", "-")
        metrics = entry.get("operationMetrics", {}) or {}
        rows = _format_row_count(metrics)

        rich_table.add_row(f"v{version}", ts_str, operation, rows)

    console.print(rich_table)


def _render_history_detail(table_name: str, entries: list[dict]) -> None:
    """Render detailed history: full metadata per version."""
    console.print(
        f"[bold]History: {table_name}[/bold] ({len(entries)} versions)"
    )
    console.print()

    if not entries:
        console.print("[dim]No history entries found[/dim]")
        return

    for entry in entries:
        version = entry.get("version", "?")
        ts = entry.get("timestamp")
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S") if ts else "-"
        operation = entry.get("operation", "-")
        metrics = entry.get("operationMetrics", {}) or {}
        params = entry.get("operationParameters", {}) or {}

        console.print(f"[bold]v{version}[/bold]  {ts_str}  {operation}")

        # Parameters
        if params:
            for k, v in params.items():
                console.print(f"  [dim]param:[/dim] {k} = {v}")

        # Metrics
        if metrics:
            for k, v in metrics.items():
                console.print(f"  [dim]metric:[/dim] {k} = {v}")

        console.print()


def _render_history_json(table_name: str, entries: list[dict]) -> None:
    """Output history as JSON."""
    versions = []
    for entry in entries:
        version_data: dict = {
            "version": entry.get("version"),
            "timestamp": entry["timestamp"].isoformat()
            if entry.get("timestamp")
            else None,
            "operation": entry.get("operation"),
            "operationMetrics": entry.get("operationMetrics"),
            "operationParameters": entry.get("operationParameters"),
        }
        versions.append(version_data)

    output_data = {"table": table_name, "versions": versions}
    console.print(json_lib.dumps(output_data, indent=2))


@app.command
def changes(
    table: Annotated[
        str, cyclopts.Parameter(help="Table name to show changes for")
    ],
    rows: Annotated[
        bool,
        cyclopts.Parameter(
            name="--rows", help="Show actual changed row data"
        ),
    ] = False,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            name="--limit",
            help="Limit number of rows shown (with --rows)",
        ),
    ] = 100,
    from_version: Annotated[
        int | None,
        cyclopts.Parameter(
            name="--from-version", help="Start version (inclusive)"
        ),
    ] = None,
    to_version: Annotated[
        int | None,
        cyclopts.Parameter(
            name="--to-version", help="End version (inclusive)"
        ),
    ] = None,
    since: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--since", help="Start timestamp (ISO 8601)"
        ),
    ] = None,
    until: Annotated[
        str | None,
        cyclopts.Parameter(
            name="--until", help="End timestamp (ISO 8601)"
        ),
    ] = None,
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
    env_name: Annotated[
        str | None,
        cyclopts.Parameter(name="--env", help="Environment"),
    ] = None,
):
    """Show change data feed (CDC) for a feature table.

    Displays insert/update/delete counts per version. Requires Delta
    format with enable_cdf: true.

    Use --rows to see actual changed data (capped by --limit).

    Examples:
        strata changes user_features                    # CDC summary
        strata changes user_features --rows             # Show changed rows
        strata changes user_features --rows --limit 50  # Limit output
        strata changes user_features --from-version 2   # From version 2
        strata changes user_features --json             # JSON output
    """
    try:
        import deltalake as dl

        _configure_verbose(verbose)
        strata_settings = settings.load_strata_settings(env=env_name)
        table_path = _resolve_delta_table_path(table, strata_settings)

        # Check if it's a Delta table
        if not dl.DeltaTable.is_deltatable(str(table_path)):
            msg = (
                f"Table '{table}' is not stored in Delta format. "
                "Changes requires Delta format (set format: delta in strata.yaml)."
            )
            if json_output:
                console.print(
                    json_lib.dumps({"error": msg}, indent=2)
                )
            else:
                console.print(f"[yellow]{msg}[/yellow]")
            return

        dt = dl.DeltaTable(str(table_path))

        # Build CDF query kwargs from filters
        cdf_kwargs: dict = {"allow_out_of_range": True}
        if from_version is not None:
            cdf_kwargs["starting_version"] = from_version
        if to_version is not None:
            cdf_kwargs["ending_version"] = to_version
        if since is not None:
            cdf_kwargs["starting_timestamp"] = since
        if until is not None:
            cdf_kwargs["ending_timestamp"] = until

        try:
            reader = dt.load_cdf(**cdf_kwargs)
            cdf_table = reader.read_all()
        except Exception as exc:
            exc_msg = str(exc).lower()
            if (
                "change data feed" in exc_msg
                or "cdf" in exc_msg
                or "not enabled" in exc_msg
            ):
                raise errors.StrataError(
                    context=f"Loading change data feed for '{table}'",
                    cause="Change Data Feed (CDF) is not enabled for this table",
                    fix="Enable CDF in strata.yaml: format: {kind: delta, enable_cdf: true}",
                ) from exc
            raise

        if rows:
            if json_output:
                _render_changes_rows_json(table, cdf_table, limit)
            else:
                _render_changes_rows(table, cdf_table, limit)
        else:
            if json_output:
                _render_changes_summary_json(table, cdf_table)
            else:
                _render_changes_summary(table, cdf_table)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _render_changes_summary(table_name: str, cdf_table: "pa.Table") -> None:
    """Render CDC summary: counts per version and change type."""
    import pyarrow.compute as pc

    if cdf_table.num_rows == 0:
        console.print(
            f"[bold]Changes: {table_name}[/bold]  [dim](no changes in range)[/dim]"
        )
        return

    # Group by _commit_version and _change_type
    versions_col = cdf_table.column("_commit_version")
    change_types_col = cdf_table.column("_change_type")

    unique_versions = sorted(
        pc.unique(versions_col).to_pylist(), reverse=True
    )

    # Determine version range for header
    v_min = min(unique_versions)
    v_max = max(unique_versions)
    range_str = (
        f"version {v_min}" if v_min == v_max else f"versions {v_min}-{v_max}"
    )

    console.print(
        f"[bold]Changes: {table_name}[/bold] ({range_str})"
    )
    console.print()

    for version in unique_versions:
        mask = pc.equal(versions_col, version)
        version_types = pc.filter(change_types_col, mask).to_pylist()

        inserts = sum(1 for t in version_types if t == "insert")
        updates = sum(
            1
            for t in version_types
            if t in ("update_postimage", "update_preimage")
        )
        # Count update pairs (preimage + postimage = 1 update)
        updates = updates // 2 if updates > 0 else 0
        deletes = sum(1 for t in version_types if t == "delete")

        parts = []
        if inserts:
            parts.append(f"+{inserts:,} inserts")
        else:
            parts.append("0 inserts")
        if updates:
            parts.append(f"~{updates:,} updates")
        else:
            parts.append("0 updates")
        if deletes:
            parts.append(f"-{deletes:,} deletes")
        else:
            parts.append("0 deletes")

        console.print(f"  v{version}  {', '.join(parts)}")


def _render_changes_summary_json(
    table_name: str, cdf_table: "pa.Table"
) -> None:
    """Output CDC summary as JSON."""
    import pyarrow.compute as pc

    versions_data = []

    if cdf_table.num_rows > 0:
        versions_col = cdf_table.column("_commit_version")
        change_types_col = cdf_table.column("_change_type")

        unique_versions = sorted(
            pc.unique(versions_col).to_pylist(), reverse=True
        )

        for version in unique_versions:
            mask = pc.equal(versions_col, version)
            version_types = pc.filter(change_types_col, mask).to_pylist()

            inserts = sum(1 for t in version_types if t == "insert")
            updates = sum(
                1
                for t in version_types
                if t in ("update_postimage", "update_preimage")
            )
            updates = updates // 2 if updates > 0 else 0
            deletes = sum(1 for t in version_types if t == "delete")

            versions_data.append(
                {
                    "version": version,
                    "inserts": inserts,
                    "updates": updates,
                    "deletes": deletes,
                }
            )

    output_data = {"table": table_name, "versions": versions_data}
    console.print(json_lib.dumps(output_data, indent=2))


def _render_changes_rows(
    table_name: str, cdf_table: "pa.Table", limit: int
) -> None:
    """Render actual changed rows as a Rich table."""
    from rich.table import Table as RichTable

    total = cdf_table.num_rows
    if total == 0:
        console.print(
            f"[bold]Changes: {table_name}[/bold]  [dim](no changes in range)[/dim]"
        )
        return

    # Apply limit
    display_table = cdf_table.slice(0, min(limit, total))

    console.print(
        f"[bold]Changes: {table_name}[/bold] ({total} rows, showing {display_table.num_rows})"
    )
    console.print()

    rich_table = RichTable(show_header=True, header_style="bold")
    for col_name in display_table.column_names:
        rich_table.add_column(col_name)

    for i in range(display_table.num_rows):
        row_values = []
        for col_name in display_table.column_names:
            val = display_table.column(col_name)[i].as_py()
            row_values.append(str(val) if val is not None else "-")
        rich_table.add_row(*row_values)

    console.print(rich_table)

    if total > limit:
        console.print(
            f"\n[dim]Showing {limit} of {total} rows. Use --limit to show more.[/dim]"
        )


def _render_changes_rows_json(
    table_name: str, cdf_table: "pa.Table", limit: int
) -> None:
    """Output changed rows as JSON."""
    total = cdf_table.num_rows
    display_table = cdf_table.slice(0, min(limit, total))

    rows_data = []
    for i in range(display_table.num_rows):
        row: dict = {}
        for col_name in display_table.column_names:
            val = display_table.column(col_name)[i].as_py()
            row[col_name] = val
        rows_data.append(row)

    output_data = {
        "table": table_name,
        "rows": rows_data,
        "total": total,
        "limit": limit,
    }
    console.print(
        json_lib.dumps(output_data, indent=2, default=str)
    )


def _resolve_registry(
    env_or_path: str,
    strata_settings: settings.StrataSettings | None,
) -> infra.RegistryKind:
    """Resolve an environment name or file path to a registry instance.

    Args:
        env_or_path: Either an environment name from strata.yaml or a path
            to a SQLite registry database file.
        strata_settings: Loaded project settings (may be None if no strata.yaml).

    Returns:
        Registry instance ready for initialization.

    Raises:
        StrataError: If the environment or path cannot be resolved.
    """
    import strata.infra.backends.sqlite.registry as sqlite_reg

    # Try environment name first
    if strata_settings is not None and env_or_path in strata_settings.environments:
        return strata_settings.environments[env_or_path].registry

    # Check if it looks like a file path
    if "/" in env_or_path or "\\" in env_or_path or env_or_path.endswith(".db"):
        path = Path(env_or_path)
        if not path.exists():
            raise errors.StrataError(
                context=f"Resolving registry path '{env_or_path}'",
                cause="Registry file not found",
                fix=f"Check the path exists: {env_or_path}",
            )
        return sqlite_reg.SqliteRegistry(path=str(path))

    # Neither environment name nor file path
    available = (
        list(strata_settings.environments.keys())
        if strata_settings is not None
        else []
    )
    available_str = ", ".join(available) if available else "(none)"
    raise errors.StrataError(
        context=f"Resolving '{env_or_path}' as environment or registry path",
        cause=f"'{env_or_path}' is not a known environment and does not look like a file path",
        fix=f"Use an environment name ({available_str}) or a file path (e.g., .strata/registry.db)",
    )


def _compute_registry_diff(
    from_reg: infra.RegistryKind,
    to_reg: infra.RegistryKind,
) -> diff.DiffResult:
    """Compare two registries and produce a DiffResult.

    Objects present in ``to_reg`` but not ``from_reg`` are CREATEs.
    Objects in both with different hashes are UPDATEs.
    Objects in both with same hash are UNCHANGED.
    Objects in ``from_reg`` but not ``to_reg`` are DELETEs.

    Args:
        from_reg: Source registry ("from" side).
        to_reg: Target registry ("to" side).

    Returns:
        DiffResult with all changes.
    """
    from_objects = from_reg.list_objects()
    to_objects = to_reg.list_objects()

    from_map = {(obj.kind, obj.name): obj for obj in from_objects}
    to_map = {(obj.kind, obj.name): obj for obj in to_objects}

    changes: list[diff.Change] = []

    # All keys from both sides
    all_keys = set(from_map.keys()) | set(to_map.keys())

    for key in all_keys:
        kind, name = key
        in_from = key in from_map
        in_to = key in to_map

        if in_to and not in_from:
            # Only in target: CREATE
            to_obj = to_map[key]
            changes.append(
                diff.Change(
                    operation=diff.ChangeOperation.CREATE,
                    kind=kind,
                    name=name,
                    old_hash=None,
                    new_hash=to_obj.spec_hash,
                    spec_json=to_obj.spec_json,
                )
            )
        elif in_from and in_to:
            from_obj = from_map[key]
            to_obj = to_map[key]
            if from_obj.spec_hash != to_obj.spec_hash:
                # Different hash: UPDATE
                changes.append(
                    diff.Change(
                        operation=diff.ChangeOperation.UPDATE,
                        kind=kind,
                        name=name,
                        old_hash=from_obj.spec_hash,
                        new_hash=to_obj.spec_hash,
                        spec_json=to_obj.spec_json,
                    )
                )
            else:
                # Same hash: UNCHANGED
                changes.append(
                    diff.Change(
                        operation=diff.ChangeOperation.UNCHANGED,
                        kind=kind,
                        name=name,
                        old_hash=from_obj.spec_hash,
                        new_hash=to_obj.spec_hash,
                        spec_json=to_obj.spec_json,
                    )
                )
        elif in_from and not in_to:
            # Only in source: DELETE
            from_obj = from_map[key]
            changes.append(
                diff.Change(
                    operation=diff.ChangeOperation.DELETE,
                    kind=kind,
                    name=name,
                    old_hash=from_obj.spec_hash,
                    new_hash=None,
                    spec_json=None,
                )
            )

    # Sort for deterministic output
    changes.sort(key=lambda c: (c.kind, c.name))

    return diff.DiffResult(changes=changes)


@app.command(name="diff")
def env_diff(
    from_env: Annotated[
        str,
        cyclopts.Parameter(
            name="--from", help="Source environment name or registry path"
        ),
    ],
    to_env: Annotated[
        str,
        cyclopts.Parameter(
            name="--to", help="Target environment name or registry path"
        ),
    ],
    json_output: Annotated[
        bool,
        cyclopts.Parameter(name="--json", help="Output as JSON"),
    ] = False,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            name=["-v", "--verbose"], help="Enable debug logging"
        ),
    ] = False,
):
    """Compare registries across environments.

    Shows what's different between two environments: which definitions
    exist in one but not the other, and which have been modified. Useful
    for promotion workflows and environment parity checks.

    Both --from and --to are required. They accept either environment
    names from strata.yaml or direct paths to SQLite registry files.

    Examples:
        strata diff --from dev --to staging       # Compare environments
        strata diff --from .strata/dev.db --to .strata/stg.db  # Compare files
        strata diff --from dev --to staging --json # JSON output
    """
    try:
        _configure_verbose(verbose)

        # Try to load settings (may fail if no strata.yaml -- ok if both args are paths)
        strata_settings: settings.StrataSettings | None = None
        try:
            strata_settings = settings.load_strata_settings()
        except errors.StrataError:
            pass

        # Resolve both registries
        from_reg = _resolve_registry(from_env, strata_settings)
        to_reg = _resolve_registry(to_env, strata_settings)

        # Initialize both registries
        from_reg.initialize()
        to_reg.initialize()

        # Compute cross-registry diff
        result = _compute_registry_diff(from_reg, to_reg)

        if json_output:
            _render_diff_json(result, from_env, to_env)
        else:
            console.print(
                f"[bold]Comparing:[/bold] {from_env} -> {to_env}"
            )
            console.print()
            output.render_diff(result, show_unchanged=True)

    except errors.StrataError as e:
        _handle_error(e, json_mode=json_output)
        raise SystemExit(1)


def _render_diff_json(
    result: diff.DiffResult,
    from_label: str,
    to_label: str,
) -> None:
    """Output cross-environment diff as machine-readable JSON."""
    changes_data = []
    for change in result.changes:
        if change.operation == diff.ChangeOperation.UNCHANGED:
            continue
        changes_data.append(
            {
                "operation": change.operation.value,
                "kind": change.kind,
                "name": change.name,
                "from_hash": change.old_hash[:8] if change.old_hash else None,
                "to_hash": change.new_hash[:8] if change.new_hash else None,
            }
        )

    output_data = {
        "from": from_label,
        "to": to_label,
        "summary": result.summary(),
        "changes": changes_data,
    }

    console.print(json_lib.dumps(output_data, indent=2))
