"""Native marker-bit write codec and lifecycle tests.

The peer implements independent bit-addressed
writes and byte-addressed reads.

All communication remains on loopback.
"""

import asyncio
import unittest

from dataclasses import FrozenInstanceError

from gecomm import (
    AsyncSrtpDriver,
    ConfigurationError,
    PLCServiceError,
    ProtocolError,
    SrtpDriver,
    StatusCode,
    WriteOutcome,
)

from gecomm.protocol import (
    BitWrite,
    WordRead,
    decode_bit_write,
    encode_bit_write,
    encode_memory_write,
)

from test_session import ScriptedPeer


# Synthetic native marker request.
# Address is M5, not byte 5.
BIT_SET = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101074c04000100"
    "ff00000000000000"
)

BIT_CLEAR = bytes.fromhex(
    "0200060000000000"
    "0001000000000000"
    "0001000000000000"
    "00000000000006c0"
    "00000000100e0000"
    "0101074c04000100"
    "0000000000000000"
)

BIT_ACK = bytes.fromhex(
    "0300060000000000"
    "0000000000000000"
    "0001000000000000"
    "00000000000006d4"
    "100e000000000000"
    "0101000000000000"
    "0000ff0000000000"
)


class BitCodecTests(unittest.TestCase):

    def test_exact_set_request(self):
        self.assertEqual(
            encode_bit_write(
                BitWrite("M", 5, True),
                6,
            ),
            BIT_SET,
        )

    def test_exact_clear_request(self):
        self.assertEqual(
            encode_bit_write(
                BitWrite("M", 5, False),
                6,
            ),
            BIT_CLEAR,
        )

    def test_descriptor_metadata(self):
        request = BitWrite(
            "M", 5, True
        )

        self.assertEqual(
            request.offset, 4
        )

        self.assertEqual(
            request.selector, 0x4C
        )

        self.assertEqual(
            request.payload, b"\x01"
        )

        self.assertEqual(
            request.payload_size, 1
        )

        self.assertEqual(
            request.count, 1
        )

    def test_descriptor_immutable(self):
        request = BitWrite(
            "M", 5, True
        )

        with self.assertRaises(
            FrozenInstanceError
        ):
            request.value = False

    def test_wire_address_boundary(self):
        request = BitWrite(
            "M", 65536, True
        )

        frame = encode_bit_write(
            request, 6
        )

        self.assertEqual(
            frame[44:46],
            b"\xff\xff",
        )

        for start in (
            0, -1, 65537, True, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                BitWrite(
                    "M", start, True
                )

    def test_restricted_areas(self):
        for area in (
            "R", "I", "Q", "T", "G",
            "S", "SA", "SB", "SC",
            "AI", "AQ",
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                BitWrite(area, 1, True)

    def test_invalid_descriptor_values(self):
        for value in (
            0, 1, 2, None, "true"
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                BitWrite("M", 1, value)

    def test_generic_write_dispatch(self):
        request = BitWrite(
            "M", 5, True
        )

        self.assertEqual(
            encode_memory_write(
                request, 6
            ),
            BIT_SET,
        )

        with self.assertRaises(
            ConfigurationError
        ):
            encode_memory_write(
                WordRead("R", 1),
                6,
            )

    def test_acknowledgment(self):
        result = decode_bit_write(
            BIT_ACK,
            BitWrite("M", 5, True),
            6,
        )

        self.assertEqual(
            result.sequence, 6
        )

    def test_invalid_acknowledgment(self):
        with self.assertRaises(
            ProtocolError
        ):
            decode_bit_write(
                BIT_ACK,
                BitWrite("M", 5, True),
                7,
            )

    def test_service_rejection(self):
        frame = bytearray(BIT_ACK)

        frame[31] = 0xD1
        frame[42:44] = b"\x01\x07"

        with self.assertRaises(
            PLCServiceError
        ) as context:
            decode_bit_write(
                frame,
                BitWrite("M", 5, True),
                6,
            )

        self.assertEqual(
            context.exception.major, 1
        )

        self.assertEqual(
            context.exception.minor, 7
        )


class BitPeer(ScriptedPeer):
    """Independent synthetic marker memory endpoint."""

    def __init__(self, behavior=None):
        super().__init__(behavior)

        self.memory = {
            0: 0xA5,
            1: 0x5A,
        }

        self.writes = []

    async def _serve(
        self,
        reader,
        writer,
        connection,
    ):
        try:
            initial = await reader.readexactly(56)

            if initial != bytes(56):
                raise AssertionError(
                    "Expected initialization"
                )

            self.initializations += 1

            writer.write(
                b"\x01" + bytes(55)
            )

            await writer.drain()

            while True:
                request = await reader.readexactly(
                    56
                )

                self.requests.append(
                    (connection, request)
                )

                service = request[42]
                selector = request[43]

                offset = int.from_bytes(
                    request[44:46], "little"
                )

                count = int.from_bytes(
                    request[46:48], "little"
                )

                reply = bytearray(56)

                reply[0] = 3
                reply[2] = request[2]
                reply[31] = 0xD4
                reply[40:42] = b"\x01\x01"

                if service == 7:
                    if (
                        selector != 0x4C
                        or count != 1
                        or request[48] not in (0, 255)
                    ):
                        raise AssertionError(
                            "Expected a native bit write"
                        )

                    byte_index, bit = divmod(
                        offset, 8
                    )

                    old = self.memory.get(
                        byte_index, 0
                    )

                    mask = 1 << bit

                    value = (
                        request[48] == 255
                    )

                    self.memory[byte_index] = (
                        old | mask
                        if value
                        else old & ~mask
                    )

                    self.writes.append(
                        (offset + 1, value)
                    )

                elif service == 4:
                    if (
                        selector != 0x16
                        or count > 6
                    ):
                        raise AssertionError(
                            "Expected a short marker-byte read"
                        )

                    for i in range(count):
                        reply[44 + i] = (
                            self.memory.get(
                                offset + i, 0
                            )
                        )

                else:
                    raise AssertionError(
                        "Unexpected service"
                    )

                if self.behavior is not None:
                    reply = await self.behavior(
                        connection,
                        request,
                        bytes(reply),
                    )

                if reply is None:
                    return

                writer.write(reply)

                await writer.drain()

        except (
            asyncio.IncompleteReadError,
            ConnectionError,
        ):
            pass

        finally:
            writer.close()

            try:
                await writer.wait_closed()

            except OSError:
                pass


class BitWriteTests(
    unittest.IsolatedAsyncioTestCase
):

    async def peer(self, behavior=None):
        peer = await BitPeer(
            behavior
        ).start()

        self.addAsyncCleanup(peer.close)

        return peer

    def driver(self, peer, **options):
        settings = {
            "allow_write": True,
            "reconnect_min": 0.001,
            "reconnect_max": 0.01,
        }

        settings.update(options)

        driver = AsyncSrtpDriver(
            "127.0.0.1",
            peer.port,
            **settings,
        )

        self.addAsyncCleanup(driver.close)

        return driver

    async def test_set_preserves_neighbors(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%M5", True, verify=True
        )

        self.assertTrue(result)

        self.assertIs(result.value, True)

        self.assertEqual(
            result.type, "BOOL"
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        # Original A5 changes only at bit 4.
        self.assertEqual(
            peer.memory[0], 0xB5
        )

        self.assertEqual(
            peer.memory[1], 0x5A
        )

        self.assertEqual(
            peer.writes, [(5, True)]
        )

        self.assertEqual(
            [r[42] for _, r in peer.requests],
            [7, 4],
        )

    async def test_clear_preserves_neighbors(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%M3", False, verify=True
        )

        self.assertTrue(result)

        self.assertIs(result.value, False)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            peer.memory[0], 0xA1
        )

        self.assertEqual(
            peer.writes, [(3, False)]
        )

    async def test_no_read_modify_write(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%M5", True
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        # Exactly one physical request.
        self.assertEqual(
            len(peer.requests), 1
        )

        request = peer.requests[0][1]

        self.assertEqual(
            request[43], 0x4C
        )

        self.assertEqual(
            peer.memory[0], 0xB5
        )

    async def test_bit_address_across_byte_boundary(self):
        peer = await self.peer()
        driver = self.driver(peer)

        result = await driver.write(
            "%M9", True, verify=True
        )

        self.assertTrue(result)

        self.assertEqual(
            peer.memory[0], 0xA5
        )

        self.assertEqual(
            peer.memory[1], 0x5B
        )

    async def test_sync_verified_bit_write(self):
        peer = await self.peer()

        driver = SrtpDriver(
            "127.0.0.1",
            peer.port,
            allow_write=True,
            verify_writes=True,
        )

        self.addAsyncCleanup(
            asyncio.to_thread,
            driver.close,
        )

        result = await asyncio.to_thread(
            driver.write,
            "%M5",
            True,
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertIs(result.value, True)

        self.assertEqual(
            peer.memory[0], 0xB5
        )

    async def test_neighbor_changes_do_not_fail_verification(self):
        async def behavior(connection, request, reply):
            if request[42] == 4:
                frame = bytearray(reply)

                # Independently change neighboring
                # bits in the acquired byte.
                frame[44] ^= 0x03

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        result = await driver.write(
            "%M5", True, verify=True
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.VERIFIED,
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_requested_bit_mismatch_fails_verification(self):
        async def behavior(connection, request, reply):
            if request[42] == 4:
                frame = bytearray(reply)

                frame[44] &= ~0x10

                return bytes(frame)

            return reply

        peer = await self.peer(behavior)
        driver = self.driver(peer)

        result = await driver.write(
            "%M5", True, verify=True
        )

        self.assertFalse(result)

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.CONFIRMED,
        )

        self.assertEqual(
            result.status.code,
            StatusCode.VERIFICATION_FAILED,
        )

        self.assertEqual(
            len(peer.writes), 1
        )

    async def test_lost_ack_never_replays_bit_write(self):
        async def behavior(connection, request, reply):
            if request[42] == 7:
                return None

            return reply

        peer = await self.peer(behavior)

        driver = self.driver(
            peer, read_retries=5
        )

        result = await driver.write(
            "%M5", True, verify=True
        )

        self.assertEqual(
            result.write_outcome,
            WriteOutcome.UNCERTAIN,
        )

        self.assertEqual(
            peer.writes, [(5, True)]
        )

        self.assertEqual(
            len(peer.requests), 1
        )

    async def test_write_disabled(self):
        peer = await self.peer()

        driver = self.driver(
            peer, allow_write=False
        )

        result = await driver.write(
            "%M5", True
        )

        self.assertEqual(
            result.status.code,
            StatusCode.WRITE_DISABLED,
        )

        self.assertEqual(
            peer.connections, 0
        )

    async def test_invalid_bit_writes_have_no_wire_io(self):
        peer = await self.peer()
        driver = self.driver(peer)

        for address, value in (
            ("%M65537", True),
            ("%M1", 2),
            ("%M1", "true"),
            ("%M1{8}", [True] * 8),
            ("%Q1", True),
            ("%I1", True),
            ("%S1", True),
        ):
            result = await driver.write(
                address, value
            )

            self.assertEqual(
                result.write_outcome,
                WriteOutcome.NOT_ATTEMPTED,
            )

        self.assertEqual(
            peer.connections, 0
        )


if __name__ == "__main__":
    unittest.main()