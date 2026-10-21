from dagster import Definitions
from market.orchestration import defs


def test_dagster_definitions_load():
    Definitions.validate_loadable(defs)
