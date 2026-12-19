"""Test application of identities"""
import os
import subprocess
import sys
from datetime import datetime, timedelta

import pytz

from gpsdio_segment.core import Segmentizer
from gpsdio_segment.msg_processor import Identity


class _MsgGenerator(object):
    def __init__(self, interval=timedelta(minutes=4)):
        self._timestamp = datetime.utcnow().replace(tzinfo=pytz.UTC)
        self._msgid = 1
        self._interval = interval

    def make_position_message(self):
        msg = {
            "msgid": self._msgid,
            "ssvid": 1,
            "lat": 0,
            "lon": 0,
            "type": "AIS.1",
            "timestamp": self._timestamp,
            "course": 0,
            "speed": 0,
        }
        self._timestamp += self._interval
        self._msgid += 1
        return msg

    def make_identity_message(self, shipname="boatymcboatface"):
        msg = {
            "msgid": self._msgid,
            "ssvid": 1,
            "type": "AIS.5",
            "timestamp": self._timestamp,
            "shipname": shipname,
        }
        self._timestamp += self._interval
        self._msgid += 1
        return msg


def test_identity_before():
    gen = _MsgGenerator()
    messages = []
    messages.append(gen.make_identity_message())
    for i in range(20):
        messages.append(gen.make_position_message())

    segments = [x for x in Segmentizer(messages) if not x.noise]

    assert len(segments) == 1
    identities = [x["identities"] for x in segments[0].msgs]
    for i in range(3):
        assert len(identities[i]) == 1
        assert identities[i] == {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        }
    for i in range(3, 20):
        assert identities[i] == {}


def test_identity_after():
    gen = _MsgGenerator()
    messages = []
    for i in range(20):
        messages.append(gen.make_position_message())
    messages.append(gen.make_identity_message())

    segments = [x for x in Segmentizer(messages) if not x.noise]

    assert len(segments) == 1
    identities = [x["identities"] for x in segments[0].msgs]
    for i in range(17):
        assert identities[i] == {}
    for i in range(17, 20):
        assert len(identities[i]) == 1
        assert identities[i] == {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        }


def test_multiple_identities():
    gen = _MsgGenerator()
    messages = []
    for i in range(6):
        messages.append(gen.make_position_message())
    messages.append(gen.make_identity_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_identity_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_position_message())
    messages.append(gen.make_identity_message("samiam"))
    for i in range(6):
        messages.append(gen.make_position_message())

    segments = [x for x in Segmentizer(messages) if not x.noise]

    assert len(segments) == 1
    identities = [x["identities"] for x in segments[0].msgs]

    assert identities == [
        {},
        {},
        {},
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 2
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 2
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 2
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
        },
        {
            Identity(
                shipname="boatymcboatface",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1,
        },
        {
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {
            Identity(
                shipname="samiam",
                callsign=None,
                imo=None,
                transponder_type="AIS-A",
                length=None,
                width=None,
            ): 1
        },
        {},
        {},
        {},
    ]


_AIS27_ORDER_SCRIPT = """
from datetime import datetime

import pytz

from gpsdio_segment.matcher import Matcher
from gpsdio_segment.msg_processor import MsgProcessor

ts = datetime(2020, 1, 1, 0, 0, tzinfo=pytz.UTC)
processor = MsgProcessor(Matcher.very_slow, ssvid=1)
processor._store_info(
    {"type": "AIS.5", "timestamp": ts, "shipname": "A", "destination": "DEST A"}
)
processor._store_info(
    {"type": "AIS.24", "timestamp": ts, "shipname": "B", "destination": "DEST B"}
)
msg = {"type": "AIS.27", "timestamp": ts}
processor.add_info_to_msg(msg)
print([i.transponder_type for i in msg["identities"]])
print([d.destination for d in msg["destinations"]])
"""


def test_identities_and_destinations_order_is_deterministic():
    outputs = set()
    for seed in range(8):
        result = subprocess.run(
            [sys.executable, "-c", _AIS27_ORDER_SCRIPT],
            env={**os.environ, "PYTHONHASHSEED": str(seed)},
            capture_output=True,
            text=True,
            check=True,
        )
        outputs.add(result.stdout)

    assert outputs == {"['AIS-A', 'AIS-B']\n['DEST A', 'DEST B']\n"}
