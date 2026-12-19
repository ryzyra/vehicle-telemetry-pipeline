"""Vehicle Telemetry Pipeline: EV CAN bus simulator and decoder."""

from importlib.resources import files

import cantools

__version__ = "0.1.0"

DEFAULT_DBC = files("vtp").joinpath("dbc/ev_powertrain.dbc")


def load_dbc(path: str | None = None) -> cantools.database.can.Database:
    return cantools.database.load_file(str(path or DEFAULT_DBC))
