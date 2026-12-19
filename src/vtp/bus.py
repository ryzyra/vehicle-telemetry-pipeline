"""Map short bus specs to python-can buses."""

from __future__ import annotations

import can

BUS_HELP = (
    "udp (UDP-multicast virtual CAN; works across processes on Windows/macOS/Linux), "
    "virtual[:channel] (in-process), socketcan:vcan0 (Linux), or any python-can "
    "'interface:channel' such as pcan:PCAN_USBBUS1"
)


def open_bus(spec: str) -> can.BusABC:
    interface, _, channel = spec.partition(":")
    if interface == "udp":
        from can.interfaces.udp_multicast import UdpMulticastBus

        return can.Bus(interface="udp_multicast", channel=channel or UdpMulticastBus.DEFAULT_GROUP_IPv4)
    if interface == "virtual":
        return can.Bus(interface="virtual", channel=channel or "vtp", preserve_timestamps=True)
    if not channel:
        raise ValueError(f"bus spec {spec!r} needs a channel, e.g. socketcan:vcan0")
    return can.Bus(interface=interface, channel=channel)
