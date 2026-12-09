import ipaddress
import os

RDMA_DEVICES_PATH = "/sys/class/infiniband"

ROCE_V2 = "RoCE v2"


def _read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        # the attributes of an empty GID table entry cannot be read
        return None


def _get_port_addresses(port):
    """
    Returns the IP addresses of an active RoCE port: its GID table mirrors the
    addresses of the network device that the port is attached to.
    """

    state = _read(os.path.join(port, "state")) or ""
    if not state.endswith("ACTIVE"):
        return []

    if _read(os.path.join(port, "link_layer")) != "Ethernet":
        return []

    addresses = []
    for index in sorted(os.listdir(os.path.join(port, "gids")), key=int):
        # a hardware device has a RoCE v1 entry for each address as well
        gid_type = _read(os.path.join(port, "gid_attrs", "types", index))
        if gid_type != ROCE_V2:
            continue

        gid = ipaddress.IPv6Address(_read(os.path.join(port, "gids", index)))
        address = gid.ipv4_mapped or gid
        # a link-local address cannot be used without a scope
        if not address.is_link_local:
            addresses.append(address)

    return addresses


def get_rdma_address(devices_path=RDMA_DEVICES_PATH):
    """
    Returns an IP address of an active RoCE device, either a soft-RoCE or a
    hardware one: an RDMA connection can be established only to such an
    address. An IPv4 address is preferred to an IPv6 one.
    """

    devices = []
    if os.path.isdir(devices_path):
        devices = sorted(os.listdir(devices_path))

    addresses = []
    for device in devices:
        ports = os.path.join(devices_path, device, "ports")
        if not os.path.isdir(ports):
            continue

        for port in sorted(os.listdir(ports), key=int):
            addresses += _get_port_addresses(os.path.join(ports, port))

    for version in [4, 6]:
        for address in addresses:
            if address.version == version:
                return str(address)

    raise RuntimeError(
        "no active RoCE device with an IP address, RDMA devices: {}".format(
            devices))
