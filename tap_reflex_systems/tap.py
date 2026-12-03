"""Reflex Systems dataset extraction using the Hotglue Singer SDK."""

import json
from importlib.resources import files

from hotglue_singer_sdk import Tap
from hotglue_singer_sdk.helpers.capabilities import AlertingLevel

from tap_reflex_systems.streams import ReflexSystemsStream


class TapReflexSystems(Tap):
    name = "tap-reflex-systems"
    alerting_level = AlertingLevel.WARNING
    config_jsonschema = {
        "type": "object",
        "properties": {
            "api_url": {
                "type": "string",
                # SDK URL formatting must never interpolate configuration secrets.
                "pattern": r"^https://[^/?#@\s{}]+(?:/[^?#\s{}]*)?$",
            },
            "api_key": {"type": "string", "secret": True, "minLength": 1},
            "page_size": {
                "type": "integer", "minimum": 1, "maximum": 1000, "default": 1000,
            },
            "start_date": {"type": "string", "format": "date-time"},
            "dataset_names": {
                "type": "object",
                "additionalProperties": {"type": "string", "minLength": 1},
                "default": {},
            },
        },
        "required": ["api_key", "api_url"],
    }

    def discover_streams(self):
        schemas = json.loads(
            files("tap_reflex_systems").joinpath("schemas.json").read_text()
        )
        return [
            ReflexSystemsStream(self, name=name, schema=schema)
            for name, schema in schemas.items()
        ]
