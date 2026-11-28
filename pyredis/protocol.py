import struct
from typing import Optional, List

MAX_MSG_SIZE = 4096
MAX_ARGS = 1024

# Status Code
RES_OK = 0
RES_ERR = 1
RES_NX = 2


def parse_req(data: bytes) -> Optional[List[bytes]]:

    if len(data) < 4:
        print("Not enough data to parse")
        return None

    # Read no of args
    (n_args,) = struct.unpack("<I", data[:4])

    if n_args > MAX_ARGS:
        print("Error: Max no of args supplied")
        return None

    cmd = []
    pos = 4

    for _ in range(n_args):
        if pos + 4 > len(data):
            print("Error: Incomplete data")
            return None
        sz = struct.unpack("<I", data[pos : pos + 4])[0]
        pos += 4

        if pos + sz > len(data):
            print("Error: Incomplete data")
            return None

        cmd.append(data[pos : pos + sz])
        pos += sz

    if pos != len(data):
        print("Error: parsing the request")
        return None

    return cmd


def encode_response(rescode: int, res_data: bytes) -> bytes:
    # Construct the reply message: length | status code | data
    inner_len = 4 + len(res_data)
    return struct.pack("<I", inner_len) + struct.pack("<I", rescode) + res_data
