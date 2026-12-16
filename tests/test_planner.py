"""Offline immutable read-planning regression tests."""

import struct
import unittest

from dataclasses import FrozenInstanceError

from gecomm import (
    ConfigurationError,
    ProtocolError,
    StatusCode,
    TagSpec,
)

from gecomm.planner import (
    compile_read,
    decode_fragment,
)

from gecomm.protocol import (
    DiscreteRead,
    WordRead,
)


class PlannerTests(unittest.TestCase):

    @staticmethod
    def transfers(plan):
        return [
            (
                block.transfer.area,
                block.transfer.start,
                block.transfer.count,
            )
            for block in plan.blocks
        ]

    def test_adjacent_registers_merge(self):
        plan = compile_read(
            *(
                f"%R{i}"
                for i in range(100, 200)
            )
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 100)],
        )

        self.assertEqual(
            plan.request_count, 100
        )

        self.assertEqual(
            len(plan.blocks[0].fragments),
            100,
        )

    def test_duplicate_requests_merge(self):
        plan = compile_read(
            "%R100",
            "%R100",
            TagSpec("%R100", "INT"),
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 1)],
        )

        self.assertEqual(
            [
                f.item_index
                for f in plan.blocks[0].fragments
            ],
            [0, 1, 2],
        )

    def test_overlapping_arrays_merge(self):
        plan = compile_read(
            "%R100{10}",
            "%R105{10}",
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 15)],
        )

    def test_mixed_data_types_share_block(self):
        plan = compile_read(
            TagSpec("%R100", "INT"),
            TagSpec("%R101", "REAL"),
            TagSpec("%R103", "UINT"),
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 4)],
        )

    def test_different_areas_never_merge(self):
        plan = compile_read(
            "%R1",
            "%AI1",
            "%AQ1",
            "%I1",
            "%M1",
        )

        self.assertEqual(
            plan.transfer_count, 5
        )

        self.assertEqual(
            {
                b.transfer.area
                for b in plan.blocks
            },
            {"R", "AI", "AQ", "I", "M"},
        )

    def test_default_does_not_read_word_gaps(self):
        plan = compile_read(
            "%R100", "%R102"
        )

        self.assertEqual(
            self.transfers(plan),
            [
                ("R", 100, 1),
                ("R", 102, 1),
            ],
        )

    def test_configurable_gap_merging(self):
        plan = compile_read(
            "%R100",
            "%R102",
            merge_gap_bytes=2,
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 3)],
        )

        self.assertEqual(
            plan.statistics.optimized_payload_bytes,
            6,
        )

        self.assertEqual(
            plan.statistics.unoptimized_payload_bytes,
            4,
        )

    def test_word_gap_limit_is_in_bytes(self):
        plan = compile_read(
            "%R100",
            "%R102",
            merge_gap_bytes=1,
        )

        self.assertEqual(
            plan.transfer_count, 2
        )

    def test_maximum_payload_limit(self):
        plan = compile_read(
            *(
                f"%R{i}"
                for i in range(1, 11)
            ),
            max_payload=8,
        )

        self.assertEqual(
            self.transfers(plan),
            [
                ("R", 1, 4),
                ("R", 5, 4),
                ("R", 9, 2),
            ],
        )

    def test_multiword_elements_not_split(self):
        plan = compile_read(
            "%R100",
            TagSpec("%R101", "REAL"),
            "%R103",
            max_payload=4,
        )

        self.assertEqual(
            self.transfers(plan),
            [
                ("R", 100, 1),
                ("R", 101, 2),
                ("R", 103, 1),
            ],
        )

    def test_large_array_fragment_offsets(self):
        plan = compile_read(
            TagSpec("%R100", "REAL", 5),
            max_payload=8,
        )

        self.assertEqual(
            self.transfers(plan),
            [
                ("R", 100, 4),
                ("R", 104, 4),
                ("R", 108, 2),
            ],
        )

        fragments = [
            b.fragments[0]
            for b in plan.blocks
        ]

        self.assertEqual(
            [
                f.element_offset
                for f in fragments
            ],
            [0, 2, 4],
        )

        self.assertEqual(
            [
                f.element_count
                for f in fragments
            ],
            [2, 2, 1],
        )

    def test_bits_in_one_byte_share_read(self):
        plan = compile_read(
            "%M1",
            "%M3",
            "%M8",
        )

        self.assertEqual(
            self.transfers(plan),
            [("M", 1, 8)],
        )

        self.assertEqual(
            plan.blocks[0].payload_size,
            1,
        )

    def test_adjacent_discrete_bytes_merge(self):
        plan = compile_read(
            "%M8",
            "%M9",
        )

        self.assertEqual(
            self.transfers(plan),
            [("M", 1, 16)],
        )

    def test_discrete_gap_merging(self):
        plan = compile_read(
            "%M1",
            "%M17",
            merge_gap_bytes=1,
        )

        self.assertEqual(
            self.transfers(plan),
            [("M", 1, 24)],
        )

        separate = compile_read(
            "%M1",
            "%M17",
        )

        self.assertEqual(
            separate.transfer_count, 2
        )

    def test_discrete_alignment_respects_payload(self):
        plan = compile_read(
            "%M7{12}",
            max_payload=1,
        )

        self.assertEqual(
            self.transfers(plan),
            [
                ("M", 1, 8),
                ("M", 9, 8),
                ("M", 17, 8),
            ],
        )

        self.assertEqual(
            [
                b.fragments[0].element_count
                for b in plan.blocks
            ],
            [2, 8, 2],
        )

    def test_invalid_requests_keep_original_positions(self):
        plan = compile_read(
            "%R100",
            "invalid",
            "%R65535{4}",
            "%R101",
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 100, 2)],
        )

        self.assertEqual(
            plan.items[1].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            plan.items[2].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            [
                f.item_index
                for f in plan.blocks[0].fragments
            ],
            [0, 3],
        )

    def test_insufficient_payload_for_type(self):
        plan = compile_read(
            TagSpec("%R100", "REAL"),
            "%R200",
            max_payload=2,
        )

        self.assertEqual(
            plan.items[0].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            self.transfers(plan),
            [("R", 200, 1)],
        )

    def test_mixed_type_fragment_decoding(self):
        plan = compile_read(
            TagSpec("%R100", "INT"),
            TagSpec("%R101", "REAL"),
            TagSpec("%R103", "UINT"),
        )

        block = plan.blocks[0]

        payload = struct.pack(
            "<hfH",
            -123,
            12.5,
            65535,
        )

        decoded = {
            fragment.item_index: decode_fragment(
                plan,
                block,
                fragment,
                payload,
            )
            for fragment in block.fragments
        }

        self.assertEqual(
            decoded,
            {
                0: (-123,),
                1: (12.5,),
                2: (65535,),
            },
        )

    def test_duplicate_interpretations(self):
        plan = compile_read(
            TagSpec("%R100", "INT"),
            TagSpec("%R100", "UINT"),
        )

        block = plan.blocks[0]

        decoded = {
            fragment.item_index: decode_fragment(
                plan,
                block,
                fragment,
                b"\xff\xff",
            )
            for fragment in block.fragments
        }

        self.assertEqual(
            decoded,
            {0: (-1,), 1: (65535,)},
        )

    def test_unaligned_bit_fragment_decoding(self):
        plan = compile_read(
            "%M7{10}",
            "%M4",
            "%M16",
        )

        block = plan.blocks[0]

        decoded = {
            fragment.item_index: decode_fragment(
                plan,
                block,
                fragment,
                b"\xc8\x08",
            )
            for fragment in block.fragments
        }

        expected = tuple(
            bool((byte >> bit) & 1)
            for byte in (0xC8, 0x08)
            for bit in range(8)
        )

        self.assertEqual(
            decoded[0],
            expected[6:16],
        )

        self.assertEqual(
            decoded[1], (True,)
        )

        self.assertEqual(
            decoded[2], (False,)
        )

    def test_split_array_reconstruction_mapping(self):
        plan = compile_read(
            "%R100{10}",
            max_payload=8,
        )

        reconstructed = [None] * 10

        for block in plan.blocks:
            transfer = block.transfer

            payload = struct.pack(
                "<" + "H" * transfer.count,
                *range(
                    transfer.start,
                    transfer.start + transfer.count,
                ),
            )

            for fragment in block.fragments:
                values = decode_fragment(
                    plan,
                    block,
                    fragment,
                    payload,
                )

                start = fragment.element_offset

                reconstructed[
                    start:start + len(values)
                ] = values

        self.assertEqual(
            reconstructed,
            list(range(100, 110)),
        )

    def test_malformed_payload_rejected(self):
        plan = compile_read("%R100")

        block = plan.blocks[0]

        with self.assertRaises(ProtocolError):
            decode_fragment(
                plan,
                block,
                block.fragments[0],
                b"\x00",
            )

    def test_statistics(self):
        plan = compile_read(
            *(
                f"%R{i}"
                for i in range(1, 101)
            ),
            "invalid",
        )

        stats = plan.statistics

        self.assertEqual(
            stats.logical_requests, 101
        )

        self.assertEqual(
            stats.valid_requests, 100
        )

        self.assertEqual(
            stats.invalid_requests, 1
        )

        self.assertEqual(
            stats.unoptimized_transfers, 100
        )

        self.assertEqual(
            stats.optimized_transfers, 1
        )

        self.assertEqual(
            stats.transfers_saved, 99
        )

        self.assertAlmostEqual(
            stats.transfer_reduction, 0.99
        )

        self.assertEqual(
            stats.optimized_payload_bytes, 200
        )

    def test_plan_immutability(self):
        plan = compile_read(
            "%R100", "%R101"
        )

        self.assertIsInstance(
            plan.blocks, tuple
        )

        self.assertIsInstance(
            plan.items, tuple
        )

        self.assertIsInstance(
            plan.blocks[0].fragments,
            tuple,
        )

        with self.assertRaises(
            FrozenInstanceError
        ):
            plan.max_payload = 1

        with self.assertRaises(
            FrozenInstanceError
        ):
            plan.blocks[0].fragments[0].start = 1

    def test_all_invalid_plan(self):
        plan = compile_read(
            "invalid",
            "%R0",
        )

        self.assertEqual(
            plan.transfer_count, 0
        )

        self.assertEqual(
            plan.statistics.valid_requests,
            0,
        )

        self.assertEqual(
            plan.statistics.transfer_reduction,
            0.0,
        )

    def test_empty_request_rejected(self):
        with self.assertRaises(
            ConfigurationError
        ):
            compile_read()

    def test_invalid_planner_options(self):
        for value in (
            0, -1, True, 1025, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                compile_read(
                    "%R1",
                    max_payload=value,
                )

        for value in (
            -1, True, 1025, 1.5
        ):
            with self.assertRaises(
                ConfigurationError
            ):
                compile_read(
                    "%R1",
                    merge_gap_bytes=value,
                )

    def test_deterministic_compilation(self):
        requests = (
            "%R200",
            "%M5",
            "%R100",
            "%R101",
            "%M6",
        )

        first = compile_read(*requests)

        second = compile_read(*requests)

        self.assertEqual(
            first, second
        )

    def test_wire_boundaries(self):
        plan = compile_read(
            "%R65536",
            "%M524288",
        )

        self.assertEqual(
            plan.statistics.valid_requests,
            2,
        )

        for block in plan.blocks:
            if isinstance(
                block.transfer,
                WordRead,
            ):
                self.assertEqual(
                    block.transfer.start,
                    65536,
                )

            elif isinstance(
                block.transfer,
                DiscreteRead,
            ):
                self.assertEqual(
                    block.transfer.aligned_stop,
                    524289,
                )


if __name__ == "__main__":
    unittest.main()