#!/usr/bin/env python
import logging
from time import sleep
from datetime import datetime, timedelta, time as dt_time
import paho.mqtt.client as mqtt
from pytz import timezone
import requests

from config_defaults import *
from config import *

logger = logging.getLogger("esp_mqtt").getChild(__name__)

# API v3 defaults if not set in config_defaults.py / config.py
DEFAULT_API_URL = "https://developer.sepush.co.za/business/3.0/"
DEFAULT_TIMEZONE = "Africa/Johannesburg"
DEFAULT_FAR_AWAY_DATE = datetime(2099, 12, 31, 23, 59, 59, tzinfo=timezone(DEFAULT_TIMEZONE))


class ESP:
    def __init__(self):
        """Initialise ESP"""
        logger.debug("Initialising ESP class...")

        self.api_url = globals().get("ESP_API_URL", DEFAULT_API_URL)
        if not self.api_url.endswith("/"):
            self.api_url += "/"

        self.tz_name = globals().get("TIMEZONE", DEFAULT_TIMEZONE)
        self.tz = timezone(self.tz_name)
        self.far_away_date = globals().get("FAR_AWAY_DATE", DEFAULT_FAR_AWAY_DATE)
        if self.far_away_date.tzinfo is None:
            self.far_away_date = self.tz.localize(self.far_away_date)

        self.esp_test = globals().get("ESP_TEST", False)
        self.mqtt_username = globals().get("MQTT_USERNAME", None)
        self.mqtt_password = globals().get("MQTT_PASSWORD", None)
        self.mqtt_client_id = globals().get("MQTT_CLIENT_ID", "esp_mqtt")
        self.homie_base_topic = globals().get("HOMIE_BASE_TOPIC", "homie")
        self.homie_device_id = globals().get("HOMIE_DEVICE_ID", "esp-loadshedding")
        self.homie_device_name = globals().get("HOMIE_DEVICE_NAME", "EskomSePush")
        self.homie_device_version = globals().get("HOMIE_DEVICE_VERSION", "3.0.0")
        self.homie_implementation = globals().get("HOMIE_IMPLEMENTATION", "esp_mqtt_v3")
        self.homie_qos = globals().get("HOMIE_MQTT_QOS", 1)
        self.homie_retain = globals().get("HOMIE_MQTT_RETAIN", True)
        self.homie_init_seconds = globals().get("HOMIE_INIT_SECONDS", 3600)
        self.homie_publish_all_seconds = globals().get("HOMIE_PUBLISH_ALL_SECONDS", 900)
        self.esp_refresh_api_counts_seconds = globals().get("ESP_REFRESH_API_COUNTS_SECONDS", 1800)
        self.homie_max_events = globals().get("HOMIE_MAX_EVENTS", 5)

        # MQTT client
        self.mqtt = mqtt.Client(client_id=self.mqtt_client_id)
        self.mqtt.on_connect = self.on_mqtt_connect
        self.mqtt.on_disconnect = self.on_mqtt_disconnect
        self.mqtt.on_message = self.homie_message

        # MQTT Will
        will_topic = "{}/{}/{}".format(self.homie_base_topic, self.homie_device_id, "$state")
        self.mqtt.will_set(
            will_topic, payload="lost", qos=self.homie_qos, retain=self.homie_retain
        )

        # Area (v3 uses underscore-delimited IDs, e.g. za_wc_cpt_...)
        self.area_id = ESP_AREA_ID
        if self.area_id and "-" in self.area_id and "_" not in self.area_id:
            logger.warning(
                "Area ID '%s' looks like a legacy API v2 ID. Update to an API v3 area ID from /business/3.0/areas_search.",
                self.area_id,
            )
        self.area_name = None
        self.region_name = None

        # Events
        self.events = []

        # API related
        epoch_start = self.tz.localize(datetime(1900, 1, 1, 0, 0, 0))
        self.last_api_update = None
        self.next_api_update = epoch_start

        # API allowance
        self.api_count = None
        self.api_limit = None
        self.api_limit_type = None

        # Status
        self.status_loadshedding = None
        self.status_loadshedding_next_start = self.far_away_date
        self.status_loadshedding_next_end = self.far_away_date
        self.status_loadshedding_end = self.far_away_date
        self.status_warning_5min = None
        self.status_warning_15min = None
        self.status_note = None

        # Timers
        self.homie_init_time = epoch_start
        self.homie_publish_all_time = epoch_start
        self.esp_api_counts_refresh_time = epoch_start
        self.next_status_time = epoch_start

        self.mqtt_connect(
            host=MQTT_HOST,
            port=MQTT_PORT,
            username=self.mqtt_username,
            password=self.mqtt_password,
        )
        self.do_homie_init = True

        logger.debug("Initialised ESP class.")

    def on_mqtt_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to MQTT...")
            self.mqtt.subscribe(
                "{}/{}/{}/{}/{}/{}".format(self.homie_base_topic, "+", "+", "+", "set", "#")
            )
            self.do_homie_init = True
        else:
            logger.info("Connection to MQTT failed with return code {}.".format(rc))

    def on_mqtt_disconnect(self, client, userdata, rc):
        logger.info("MQTT was disconnected with return code {}".format(rc))

    def mqtt_connect(
        self,
        host="localhost",
        port=1883,
        username=None,
        password=None,
        keepalive=60,
        bind_address="",
    ):
        logger.info("Connecting to MQTT...")

        if username is not None and password is not None:
            self.mqtt.username_pw_set(username=username, password=password)
        connected = False
        while not connected:
            try:
                self.mqtt.connect(host, port, keepalive, bind_address)
                connected = True
            except Exception as e:
                logger.error("{} for MQTT. Retrying...".format(e))
                sleep(5)
        self.mqtt.loop_start()

    def homie_publish(self, topic, message):
        self.mqtt.publish(
            topic=topic, payload=message, qos=self.homie_qos, retain=self.homie_retain
        )

    def homie_message(self, client, userdata, message):
        logger.info(
            "message topic={}, message={}".format(
                message.topic, message.payload.decode("utf-8", errors="replace")
            )
        )

    def main_loop(self):
        """Wait for and then process scheduled updates."""
        while True:
            sleep(5)
            now = datetime.now(self.tz)
            if self.do_homie_init or now > self.homie_init_time + timedelta(
                seconds=self.homie_init_seconds
            ):
                self.homie_init()
            elif now > self.next_api_update:
                self.get_area()
                self.update_loadshedding_status()
                self.homie_publish_all()
            elif now > self.next_status_time:
                self.update_loadshedding_status()
                self.homie_publish_all()
            elif now > self.homie_publish_all_time + timedelta(
                seconds=self.homie_publish_all_seconds
            ):
                self.update_loadshedding_status()
                self.homie_publish_all()
            elif now > self.esp_api_counts_refresh_time + timedelta(
                seconds=self.esp_refresh_api_counts_seconds
            ):
                self.get_api()
                self.homie_publish_all()

    def homie_publish_device_state(self, state):
        topic = "{}/{}/{}".format(self.homie_base_topic, self.homie_device_id, "$state")
        self.homie_publish(topic, state)

    def homie_init(self):
        self.homie_init_device()
        self.homie_init_area()
        self.homie_init_api()
        self.homie_init_status()

        self.homie_publish_device_state("ready")
        self.homie_init_time = datetime.now(self.tz)
        self.do_homie_init = False

    def homie_init_device(self):
        base = "{}/{}".format(self.homie_base_topic, self.homie_device_id)
        self.homie_publish("{}/$homie".format(base), self.homie_device_version)
        self.homie_publish("{}/$name".format(base), self.homie_device_name)
        self.homie_publish_device_state("init")
        self.homie_publish("{}/$nodes".format(base), "area,api,status")
        self.homie_publish("{}/$extensions".format(base), "")
        self.homie_publish("{}/$implementation".format(base), self.homie_implementation)

    def homie_publish_all(self, init=False):
        self.homie_publish_area()
        self.homie_publish_api()
        self.homie_publish_status()
        self.homie_publish_all_time = datetime.now(self.tz)

    def homie_init_node(self, node_id, name, type=None, properties=None):
        base = "{}/{}/{}".format(self.homie_base_topic, self.homie_device_id, node_id)
        self.homie_publish("{}/$name".format(base), name)
        if type is not None:
            self.homie_publish("{}/$type".format(base), type)
        if properties is not None:
            self.homie_publish("{}/$properties".format(base), properties)

    def homie_message_boolean(self, value):
        return "true" if value else "false"

    def homie_publish_boolean(self, topic, value):
        self.homie_publish(topic, self.homie_message_boolean(value))

    def homie_message_datetime(self, value):
        if value is None:
            return ""
        return value.isoformat()

    def homie_publish_property(self, node_id, property_id, datatype, value=None):
        if value is not None:
            topic = "{}/{}/{}/{}".format(
                self.homie_base_topic, self.homie_device_id, node_id, property_id
            )
            if datatype == "boolean":
                message = self.homie_message_boolean(value)
            elif datatype == "datetime":
                message = self.homie_message_datetime(value)
            else:
                message = value
            self.homie_publish(topic, message)

    def homie_init_property(
        self,
        node_id,
        property_id,
        name,
        datatype,
        format=None,
        settable=False,
        retained=True,
        unit=None,
    ):
        base = "{}/{}/{}/{}".format(
            self.homie_base_topic, self.homie_device_id, node_id, property_id
        )
        self.homie_publish("{}/$name".format(base), name)
        homie_datatype = "string" if datatype == "datetime" else datatype
        self.homie_publish("{}/$datatype".format(base), homie_datatype)
        if format is not None:
            self.homie_publish("{}/$format".format(base), format)
        self.homie_publish_boolean("{}/$settable".format(base), settable)
        self.homie_publish_boolean("{}/$retained".format(base), retained)
        if unit is not None:
            self.homie_publish("{}/$unit".format(base), unit)

    def homie_init_area(self):
        self.homie_init_node(
            node_id="area",
            name="Area",
            properties="areaid,areaname,regionname",
        )
        self.homie_init_property("area", "areaid", "Area ID", "string")
        self.homie_init_property("area", "areaname", "Area Name", "string")
        self.homie_init_property("area", "regionname", "Region Name", "string")

    def homie_init_api(self):
        self.homie_init_node(
            node_id="api",
            name="API",
            properties="lastapiupdate,apicount,apilimit,apilimittype",
        )
        self.homie_init_property("api", "lastapiupdate", "Last Update", "datetime")
        self.homie_init_property("api", "apicount", "API Count", "integer")
        self.homie_init_property("api", "apilimit", "API Limit", "integer")
        self.homie_init_property("api", "apilimittype", "API Limit Type", "string")

    def homie_init_status(self):
        self.homie_init_node(
            node_id="status",
            name="Loadshedding status",
            properties="loadshedding,warning15min,warning5min,loadsheddingnextstart,loadsheddingnextend,loadsheddingend,note",
        )
        self.homie_init_property("status", "loadshedding", "Current Loadshedding", "boolean")
        self.homie_init_property("status", "warning15min", "Loadshedding 15 minute Warning", "boolean")
        self.homie_init_property("status", "warning5min", "Loadshedding 5 minute Warning", "boolean")
        self.homie_init_property("status", "loadsheddingnextstart", "Loadshedding Start Time", "datetime")
        self.homie_init_property("status", "loadsheddingnextend", "Loadshedding Next End Time", "datetime")
        self.homie_init_property("status", "loadsheddingend", "Loadshedding End Time", "datetime")
        self.homie_init_property("status", "note", "Status Note", "string")

    def homie_publish_status(self):
        self.homie_publish_property("status", "loadshedding", "boolean", self.status_loadshedding)
        self.homie_publish_property("status", "warning5min", "boolean", self.status_warning_5min)
        self.homie_publish_property("status", "warning15min", "boolean", self.status_warning_15min)
        self.homie_publish_property("status", "loadsheddingnextstart", "datetime", self.status_loadshedding_next_start)
        self.homie_publish_property("status", "loadsheddingnextend", "datetime", self.status_loadshedding_next_end)
        self.homie_publish_property("status", "loadsheddingend", "datetime", self.status_loadshedding_end)
        self.homie_publish_property("status", "note", "string", self.status_note)

    def homie_publish_area(self):
        self.homie_publish_property("area", "areaid", "string", self.area_id)
        self.homie_publish_property("area", "areaname", "string", self.area_name)
        self.homie_publish_property("area", "regionname", "string", self.region_name)

    def homie_init_events(self):
        for i in range(1, self.homie_max_events + 1):
            node_id = "event{}".format(i)
            self.homie_init_node(
                node_id=node_id,
                name="Event {}".format(i),
                type=None,
                properties="start,end,note",
            )
            self.homie_init_property(node_id, "start", "Start Time", "datetime", settable=False)
            self.homie_init_property(node_id, "end", "End Time", "datetime", settable=False)
            self.homie_init_property(node_id, "note", "Note", "string", settable=False)

    def homie_publish_events(self):
        for i in range(1, self.homie_max_events + 1):
            node_id = "event{}".format(i)
            event = self.events[i - 1] if len(self.events) >= i else {"start": None, "end": None, "note": None}
            self.homie_publish_property(node_id, "start", "datetime", event["start"])
            self.homie_publish_property(node_id, "end", "datetime", event["end"])
            self.homie_publish_property(node_id, "note", "string", event["note"])

    def homie_publish_api(self):
        self.homie_publish_property("api", "lastapiupdate", "datetime", self.last_api_update)
        self.homie_publish_property("api", "apicount", "integer", self.api_count)
        self.homie_publish_property("api", "apilimit", "integer", self.api_limit)
        self.homie_publish_property("api", "apilimittype", "string", self.api_limit_type)

    def seconds_until_end_of_day(self, dt):
        """Return seconds remaining until midnight at the end of dt's day."""
        tomorrow = dt.date() + timedelta(days=1)
        midnight_tomorrow = self.tz.localize(datetime.combine(tomorrow, dt_time.min))
        return max(1.0, (midnight_tomorrow - dt).total_seconds())

    def update_next_api_update(self):
        if (
            self.api_limit is not None
            and self.api_count is not None
            and self.last_api_update is not None
        ):
            remaining = max(0, self.api_limit - self.api_count)
            seconds_left = self.seconds_until_end_of_day(self.last_api_update)
            self.next_api_update = self.last_api_update + timedelta(
                seconds=seconds_left / (remaining + 1)
            )

    def get_request(self, url, params=None):
        logger.debug("get_request: %s params=%s", url, params)
        headers = {"token": ESP_API_TOKEN}
        try:
            response = requests.get(url, headers=headers, params=params, timeout=15)
            response.raise_for_status()
            return response.json()
        except Exception as e:
            logger.error("Problem with GET request to %s: %s", url, e)
            return None

    def search_areas(self, text):
        """Helper to look up API v3 underscore-formatted area IDs."""
        url = self.api_url + "areas_search"
        return self.get_request(url=url, params={"text": text})

    def get_api(self):
        logger.debug("Get api_allowance...")
        url = self.api_url + "api_allowance"
        r = self.get_request(url=url)
        if r is not None and "allowance" in r:
            allowance = r["allowance"]
            self.api_count = allowance.get("count")
            self.api_limit = allowance.get("limit")
            self.api_limit_type = allowance.get("type")
            self.update_next_api_update()
            self.esp_api_counts_refresh_time = datetime.now(self.tz)

    def get_area(self):
        self.get_api()
        if self.api_limit is not None and self.api_count is not None:
            if self.api_limit - self.api_count > 0:
                logger.debug("Get area (v3): %s", self.area_id)
                params = {"id": self.area_id}
                if self.esp_test:
                    params["test"] = "future"
                url = self.api_url + "area"
                r = self.get_request(url=url, params=params)
                if r is not None:
                    info = r.get("info", {})
                    self.area_name = info.get("name")
                    self.region_name = info.get("region") or info.get("municipality")
                    parsed_events = []
                    for raw_event in r.get("events", []):
                        ev = dict(raw_event)
                        ev["start_string"] = ev["start"]
                        ev["start"] = datetime.fromisoformat(ev["start_string"])
                        ev["end_string"] = ev["end"]
                        ev["end"] = datetime.fromisoformat(ev["end_string"])
                        parsed_events.append(ev)
                    self.events = parsed_events
                    self.last_api_update = datetime.now(self.tz)
                self.get_api()

    def update_loadshedding_status(self):
        now = datetime.now(self.tz)
        self.status_loadshedding = False
        self.status_loadshedding_next_start = self.far_away_date
        self.status_loadshedding_next_end = self.far_away_date
        self.status_loadshedding_end = self.far_away_date
        self.status_note = "Not loadshedding"

        for event in self.events:
            if event["start"] <= now < event["end"]:
                self.status_loadshedding = True
                self.status_loadshedding_end = event["end"]
                self.status_note = event.get("note", "Loadshedding")
            if event["start"] > now and event["start"] < self.status_loadshedding_next_start:
                self.status_loadshedding_next_start = event["start"]
            if event["end"] > now and event["end"] < self.status_loadshedding_next_end:
                self.status_loadshedding_next_end = event["end"]

        self.next_status_time = now + timedelta(minutes=5)

        if self.status_loadshedding_next_start >= self.far_away_date:
            self.status_warning_5min = False
            self.status_warning_15min = False
        else:
            delta_next = self.status_loadshedding_next_start - now
            self.status_warning_5min = delta_next < timedelta(minutes=5)
            self.status_warning_15min = delta_next < timedelta(minutes=15)

            warning_5_time = self.status_loadshedding_next_start - timedelta(minutes=5)
            if warning_5_time > now and warning_5_time < self.next_status_time:
                self.next_status_time = warning_5_time
            if self.status_loadshedding_next_start > now and self.status_loadshedding_next_start < self.next_status_time:
                self.next_status_time = self.status_loadshedding_next_start

        if self.status_loadshedding_end < self.far_away_date and self.status_loadshedding_end > now:
            if self.status_loadshedding_end < self.next_status_time:
                self.next_status_time = self.status_loadshedding_end
