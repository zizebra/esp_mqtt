#!/usr/bin/env python
import argparse
import logging
from config_defaults import *
from config import *

parser = argparse.ArgumentParser(description="EskomSePush API v3 to Homie MQTT bridge")
parser.add_argument(
    "--search-area",
    metavar="QUERY",
    help="Search EskomSePush API v3 areas and print matching v3 area IDs",
)
args, _ = parser.parse_known_args()

# create logger
logger = logging.getLogger("esp_mqtt")
logger.setLevel(LOGGING_LEVEL_CONSOLE)

# create formatter and add it to the handlers
formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")

# create file handler which logs even debug messages
if LOGGING_FILE != None:
    fh = logging.FileHandler(LOGGING_FILE)
    fh.setLevel(LOGGING_LEVEL_FILE)
    fh.setFormatter(formatter)
    logger.addHandler(fh)

# create console handler with a higher log level
ch = logging.StreamHandler()
ch.setLevel(LOGGING_LEVEL_CONSOLE)
ch.setFormatter(formatter)
logger.addHandler(ch)

import esp

if args.search_area:
    client = esp.ESP()
    client.shutdown()
    result = client.search_areas(args.search_area)
    for area in (result or {}).get("areas", []):
        print(
            "{} | {} | {} | {}".format(
                area.get("id"),
                area.get("name"),
                area.get("municipality"),
                area.get("province"),
            )
        )
else:
    esp_instance = esp.ESP()
    esp_instance.main_loop()
