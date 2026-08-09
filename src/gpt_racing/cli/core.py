#!/usr/bin/env python3
"""Thin click CLI wiring: config + client -> pipeline -> persistence/print."""

import click

from gpt_racing import persistence, pipeline
from gpt_racing.config import load_config
from gpt_racing.ingestion.iracing import IracingClient


def core_entrypoint(config, out_path, _overwrite=False, client=None):
    config = load_config(config)
    if client is None:
        client = IracingClient()

    if not persistence.prepare_output_dir(out_path, _overwrite):
        return

    out = pipeline.run_pipeline(config, client)
    persistence.write_pipeline_outputs(out, out_path, config.render)


def list_drivers_entrypoint(config):
    config = load_config(config)
    client = IracingClient()

    name_df = pipeline.list_driver_names(config, client)

    for row in name_df.sort("display_name").iter_rows(named=True):
        print(f"{{ name: '{row['display_name']}' }},")


def update_season_entrypoint(config_path, league_id: int, season_id: int) -> None:
    client = IracingClient()
    new_races = pipeline.sync_league_races(config_path, league_id, season_id, client)
    if not new_races:
        print("No new races found.")
        return
    for r in new_races:
        print(f"Added: subsession_id={r['subsession_id']} ({r['track_name']})")


@click.group
def cli():
    pass


@cli.command("run")
@click.argument("config")
@click.argument("out_path")
def core(config, out_path):
    core_entrypoint(config, out_path)


@cli.command("list-drivers")
@click.argument("config")
def list_drivers(config):
    list_drivers_entrypoint(config)


@cli.command("update-season")
@click.argument("config")
@click.argument("league_id", type=int)
@click.argument("season_id", type=int)
def update_season(config, league_id, season_id):
    update_season_entrypoint(config, league_id, season_id)


if __name__ == "__main__":
    cli()
