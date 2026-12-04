import fcntl
import os
import socket
import struct

RDMA_DEVICES_PATH = "/sys/class/infiniband"

SIOCGIFADDR = 0x8915


def _get_ipv4_address(netdev):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            ifreq = fcntl.ioctl(
                s.fileno(),
                SIOCGIFADDR,
                struct.pack("256s", netdev.encode()[:15]))
        except OSError:
            return None

    return socket.inet_ntoa(ifreq[20:24])


def get_soft_roce_address():
    """
    Returns the IPv4 address of the network device that a soft-RoCE device is
    attached to: an RDMA connection over soft-RoCE can be established only to
    such an address.
    """

    devices = []
    if os.path.isdir(RDMA_DEVICES_PATH):
        devices = sorted(os.listdir(RDMA_DEVICES_PATH))

    for device in devices:
        # only the software devices have a parent network device
        parent = os.path.join(RDMA_DEVICES_PATH, device, "parent")
        if not os.path.isfile(parent):
            continue

        with open(parent) as f:
            netdev = f.read().strip()

        address = _get_ipv4_address(netdev)
        if address:
            return address

    raise RuntimeError(
        "no soft-RoCE device with an IPv4 address, RDMA devices: {}".format(
            devices))
