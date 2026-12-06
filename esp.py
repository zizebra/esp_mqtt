#!/usr/bin/env python
import logging
import signal
from time import sleep
from datetime import datetime, timedelta, time as dt_time
import paho.mqtt.client as mqtt
from pytz import timezone
import requests

from config_defaults import *
from config import *

logger = logging.getLogger("esp_mqtt").getChild(__name__)

DEFAULT_FAILURE_BACKOFF_SECONDS = 15 * 60


class ESP:
    def __init__(self):
        """Initialise ESP"""
        logger.debug("Initialising ESP class...")
        self.tz = timezone(TIMEZONE)
        self.failure_backoff_seconds = globals().get(
            "ESP_FAILURE_BACKOFF_SECONDS", DEFAULT_FAILURE_BACKOFF_SECONDS
        )
        self.mqtt_tls_enabled = globals().get("MQTT_TLS_ENABLED", False)
        self.mqtt_tls_ca_certs = globals().get("MQTT_TLS_CA_CERTS", None)
        self.mqtt_tls_insecure = globals().get("MQTT_TLS_INSECURE", False)
        self._running = True

        # mqtt client
        self.mqtt = mqtt.Client(client_id=MQTT_CLIENT_ID)
        self.mqtt.on_connect = self.on_mqtt_connect
        self.mqtt.on_disconnect = self.on_mqtt_disconnect
        self.mqtt.on_message = self.homie_message

        # MQTT Will
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$state")
        self.mqtt.will_set(
            topic, payload="lost", qos=HOMIE_MQTT_QOS, retain=HOMIE_MQTT_RETAIN
        )

        # area
        self.area_id = ESP_AREA_ID
        if self.area_id and "-" in self.area_id and "_" not in self.area_id:
            logger.warning(
                "Area ID '%s' looks like an API v2 ID. Update to a v3 ID using --search-area.",
                self.area_id,
            )
        self.area_name = None
        self.region_name = None

        # events
        self.events = []

        # API related
        epoch_start = self.tz.localize(datetime(1900, 1, 1, 0, 0, 0))
        self.last_api_update = None
        self.next_api_update = epoch_start

        # API allowance
        self.api_count = None
        self.api_limit = None
        self.api_limit_type = None

        # status
        self.status_loadshedding = None
        self.status_loadshedding_next_start = FAR_AWAY_DATE
        self.status_loadshedding_next_end = FAR_AWAY_DATE
        self.status_loadshedding_end = FAR_AWAY_DATE
        self.status_warning_5min = None
        self.status_warning_15min = None
        self.status_note = None

        # timers
        self.homie_init_time = epoch_start
        self.homie_publish_all_time = epoch_start
        self.esp_api_counts_refresh_time = epoch_start
        self.next_status_time = epoch_start

        self._install_signal_handlers()
        self.mqtt_connect(
            host=MQTT_HOST,
            port=MQTT_PORT,
            username=MQTT_USERNAME,
            password=MQTT_PASSWORD,
            keepalive=MQTT_KEEPALIVE,
        )
        self.do_homie_init = True

        logger.debug("Initialised ESP class.")

    def _install_signal_handlers(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                signal.signal(sig, self._handle_shutdown_signal)
            except Exception as e:
                logger.debug("Could not register signal handler for %s: %s", sig, e)

    def _handle_shutdown_signal(self, signum, frame):
        logger.info("Received signal %s; initiating clean shutdown...", signum)
        self._running = False

    def shutdown(self):
        logger.info("Shutting down ESP MQTT client...")
        try:
            self.homie_publish_device_state("disconnected")
            sleep(0.2)
            self.mqtt.loop_stop()
            self.mqtt.disconnect()
        except Exception as e:
            logger.error("Error during MQTT shutdown: %s", e)

    def on_mqtt_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to MQTT...")
            self.mqtt.subscribe(
                "{}/{}/{}/{}/{}/{}".format(HOMIE_BASE_TOPIC, "+", "+", "+", "set", "#")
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
        logger.info("Connecting to mqtt...")

        if username is not None and password is not None:
            self.mqtt.username_pw_set(username=username, password=password)

        if self.mqtt_tls_enabled:
            self.mqtt.tls_set(ca_certs=self.mqtt_tls_ca_certs)
            if self.mqtt_tls_insecure:
                self.mqtt.tls_insecure_set(True)

        while self._running:
            try:
                self.mqtt.connect(host, port, keepalive, bind_address)
                break
            except Exception as e:
                logger.error("{} for MQTT.  Retrying...".format(e))
                sleep(5)
        if self._running:
            self.mqtt.loop_start()

    def homie_publish(self, topic, message):
        info = self.mqtt.publish(
            topic=topic, payload=message, qos=HOMIE_MQTT_QOS, retain=HOMIE_MQTT_RETAIN
        )
        if hasattr(info, "rc") and info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.error("MQTT publish failed (rc=%s) for topic %s", info.rc, topic)

    def homie_message(self, client, userdata, message):
        logger.info(
            "message topic={}, message={}".format(
                message.topic, str(message.payload.decode("utf-8", errors="replace"))
            )
        )

    def _event_nodes_csv(self):
        return ",".join(["event{}".format(i) for i in range(1, HOMIE_MAX_EVENTS + 1)])

    def main_loop(self):
        """Wait for and then process messages."""
        try:
            while self._running:
                sleep(5)
                if not self._running:
                    break
                now = datetime.now(self.tz)
                if self.do_homie_init or now > self.homie_init_time + timedelta(
                    seconds=HOMIE_INIT_SECONDS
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
                    seconds=HOMIE_PUBLISH_ALL_SECONDS
                ):
                    self.update_loadshedding_status()
                    self.homie_publish_all()
                elif now > self.esp_api_counts_refresh_time + timedelta(
                    seconds=ESP_REFRESH_API_COUNTS_SECONDS
                ):
                    self.get_api()
                    self.homie_publish_all()
        finally:
            self.shutdown()

    def homie_publish_device_state(self, state):
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$state")
        self.homie_publish(topic, state)

    def homie_init(self):
        self.homie_init_device()
        self.homie_init_area()
        self.homie_init_api()
        self.homie_init_status()
        self.homie_init_events()

        self.homie_publish_device_state("ready")
        self.homie_init_time = datetime.now(self.tz)
        self.do_homie_init = False

    def homie_init_device(self):
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$homie")
        self.homie_publish(topic, HOMIE_DEVICE_VERSION)
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$name")
        self.homie_publish(topic, HOMIE_DEVICE_NAME)
        self.homie_publish_device_state("init")
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$nodes")
        nodes = "area,api,status,{}".format(self._event_nodes_csv())
        self.homie_publish(topic, nodes)
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$extensions")
        self.homie_publish(topic, HOMIE_DEVICE_EXTENSIONS)
        topic = "{}/{}/{}".format(HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, "$implementation")
        self.homie_publish(topic, HOMIE_IMPLEMENTATION)

    def homie_publish_all(self, init=False):
        self.homie_publish_area()
        self.homie_publish_api()
        self.homie_publish_events()
        self.homie_publish_status()
        self.homie_publish_all_time = datetime.now(self.tz)

    def homie_init_node(self, node_id, name, type=None, properties=None):
        topic = "{}/{}/{}/{}".format(
            HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, "$name"
        )
        self.homie_publish(topic, name)
        if type is not None:
            topic = "{}/{}/{}/{}".format(
                HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, "$type"
            )
            self.homie_publish(topic, type)
        if properties is not None:
            topic = "{}/{}/{}/{}".format(
                HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, "$properties"
            )
            self.homie_publish(topic, properties)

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
                HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id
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
        topic = "{}/{}/{}/{}/{}".format(
            HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$name"
        )
        self.homie_publish(topic, name)
        if datatype == "datetime":
            datatype = "string"
        topic = "{}/{}/{}/{}/{}".format(
            HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$datatype"
        )
        self.homie_publish(topic, datatype)
        if format is not None:
            topic = "{}/{}/{}/{}/{}".format(
                HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$format"
            )
            self.homie_publish(topic, format)
        topic = "{}/{}/{}/{}/{}".format(
            HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$settable"
        )
        self.homie_publish_boolean(topic, settable)
        topic = "{}/{}/{}/{}/{}".format(
            HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$retained"
        )
        self.homie_publish_boolean(topic, retained)
        if unit is not None:
            topic = "{}/{}/{}/{}/{}".format(
                HOMIE_BASE_TOPIC, HOMIE_DEVICE_ID, node_id, property_id, "$unit"
            )
            self.homie_publish(topic, unit)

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
        for i in range(1, HOMIE_MAX_EVENTS + 1):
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
        for i in range(1, HOMIE_MAX_EVENTS + 1):
            node_id = "event{}".format(i)
            if len(self.events) >= i:
                event = self.events[i - 1]
            else:
                event = {"start": None, "end": None, "note": None}
            self.homie_publish_property(node_id, "start", "datetime", event["start"])
            self.homie_publish_property(node_id, "end", "datetime", event["end"])
            self.homie_publish_property(node_id, "note", "string", event.get("note"))

    def homie_publish_api(self):
        self.homie_publish_property("api", "lastapiupdate", "datetime", self.last_api_update)
        self.homie_publish_property("api", "apicount", "integer", self.api_count)
        self.homie_publish_property("api", "apilimit", "integer", self.api_limit)
        self.homie_publish_property("api", "apilimittype", "string", self.api_limit_type)

    def seconds_until_end_of_day(self, dt):
        """Get seconds until end of day on the datetime passed."""
        tomorrow = dt + timedelta(days=1)
        return (
            self.tz.localize(datetime.combine(tomorrow, dt_time.min)) - dt
        ).total_seconds()

    def _apply_failure_backoff(self, reason):
        now = datetime.now(self.tz)
        self.next_api_update = now + timedelta(seconds=self.failure_backoff_seconds)
        logger.warning(
            "Backing off API polling for %ss (%s). Next attempt at %s",
            self.failure_backoff_seconds,
            reason,
            self.next_api_update.isoformat(),
        )

    def update_next_api_update(self):
        if self.api_limit is not None and self.api_count is not None and self.last_api_update is not None:
            remaining = max(0, self.api_limit - self.api_count)
            t = self.seconds_until_end_of_day(self.last_api_update)
            self.next_api_update = self.last_api_update + timedelta(
                seconds=t / (remaining + 1)
            )

    def get_request(self, url, params=None):
        logger.debug("get_request: {} params={}".format(url, params))
        headers = {"token": ESP_API_TOKEN}
        try:
            response = requests.get(url, headers=headers, params=params, timeout=15)
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as e:
            status = e.response.status_code if e.response is not None else "unknown"
            body = e.response.text[:200] if e.response is not None else ""
            logger.error("HTTP %s from %s: %s", status, url, body)
            return None
        except Exception as e:
            logger.error("Problem with get request to {}: {}".format(url, e))
            return None

    def search_areas(self, query):
        """Query API v3 /areas_search for matching areas."""
        url = ESP_API_URL + "areas_search"
        return self.get_request(url=url, params={"text": query})

    def get_api(self):
        logger.debug("Get api_allowance...")
        url = ESP_API_URL + "api_allowance"
        r = self.get_request(url=url)
        if r is not None and "allowance" in r:
            self.api_count = r["allowance"]["count"]
            self.api_limit = r["allowance"]["limit"]
            self.api_limit_type = r["allowance"]["type"]
            self.esp_api_counts_refresh_time = datetime.now(self.tz)
            if self.last_api_update is not None:
                self.update_next_api_update()
        else:
            self._apply_failure_backoff("api_allowance unavailable")

    def get_area(self):
        self.get_api()
        if self.api_limit is None or self.api_count is None:
            return
        remaining = self.api_limit - self.api_count
        if remaining <= 0:
            logger.warning("API allowance exhausted (%s/%s); skipping /area call.", self.api_count, self.api_limit)
            self._apply_failure_backoff("quota exhausted")
            return

        logger.debug("Get area...")
        params = {"id": self.area_id}
        if ESP_TEST:
            params["test"] = "future"
        url = ESP_API_URL + "area"
        r = self.get_request(url=url, params=params)
        if r is None or "events" not in r:
            self._apply_failure_backoff("invalid or failed /area response")
            return

        info = r.get("info", {})
        self.area_name = info.get("name")
        self.region_name = info.get("region") or info.get("municipality")
        parsed_events = []
        for event in r.get("events", []):
            ev = dict(event)
            ev["start_string"] = ev["start"]
            ev["start"] = datetime.fromisoformat(ev["start_string"])
            ev["end_string"] = ev["end"]
            ev["end"] = datetime.fromisoformat(ev["end_string"])
            parsed_events.append(ev)
        parsed_events.sort(key=lambda item: item["start"])
        self.events = parsed_events
        self.last_api_update = datetime.now(self.tz)
        if self.api_count is not None and self.api_limit is not None:
            self.api_count = min(self.api_limit, self.api_count + 1)
        self.update_next_api_update()

    def update_loadshedding_status(self):
        now = datetime.now(self.tz)
        self.status_loadshedding = False
        self.status_loadshedding_next_start = FAR_AWAY_DATE
        self.status_loadshedding_next_end = FAR_AWAY_DATE
        self.status_loadshedding_end = FAR_AWAY_DATE
        self.status_note = "Not loadshedding"

        for event in self.events:
            if event["start"] <= now < event["end"]:
                self.status_loadshedding = True
                self.status_loadshedding_end = event["end"]
                self.status_note = event.get("note", "Loadshedding")
            elif event["start"] > now and event["start"] < self.status_loadshedding_next_start:
                self.status_loadshedding_next_start = event["start"]
                self.status_loadshedding_next_end = event["end"]

        self.next_status_time = now + timedelta(minutes=5)
        if self.status_loadshedding_next_start >= FAR_AWAY_DATE:
            self.status_warning_5min = False
            self.status_warning_15min = False
        else:
            delta_next = self.status_loadshedding_next_start - now
            self.status_warning_5min = delta_next < timedelta(minutes=5)
            self.status_warning_15min = delta_next < timedelta(minutes=15)

            warning_5_time = self.status_loadshedding_next_start - timedelta(minutes=5)
            if warning_5_time > now and warning_5_time < self.next_status_time:
                self.next_status_time = warning_5_time
            if self.status_loadshedding_next_start < self.next_status_time:
                self.next_status_time = self.status_loadshedding_next_start

        if self.status_loadshedding_end < FAR_AWAY_DATE and self.status_loadshedding_end > now:
            if self.status_loadshedding_end < self.next_status_time:
                self.next_status_time = self.status_loadshedding_end
