"""Offline cross-caller read composition tests."""

import unittest

from dataclasses import FrozenInstanceError

from gecomm import (
    ConfigurationError,
    StatusCode,
    TagSpec,
    compile_read,
)

from gecomm.coalescing import (
    combine_plans,
    compatibility_key,
)

from gecomm.planner import decode_fragment


class CoalescingTests(unittest.TestCase):

    def test_four_identical_plans_share_one_block(self):
        plan = compile_read(
            *(
                f"%R{i}"
                for i in range(100, 356)
            )
        )

        group = combine_plans(
            plan, plan, plan, plan
        )

        self.assertEqual(
            group.caller_count, 4
        )

        self.assertEqual(
            group.plan.request_count, 1024
        )

        self.assertEqual(
            group.source_transfers, 4
        )

        self.assertEqual(
            group.plan.transfer_count, 1
        )

        self.assertEqual(
            group.transfers_saved, 3
        )

        self.assertEqual(
            group.plan.blocks[0].transfer.start,
            100,
        )

        self.assertEqual(
            group.plan.blocks[0].transfer.count,
            256,
        )

    def test_adjacent_caller_requests_merge(self):
        first = compile_read(
            "%R100", "%R101"
        )

        second = compile_read(
            "%R102", "%R103"
        )

        group = combine_plans(
            first, second
        )

        self.assertEqual(
            group.plan.transfer_count, 1
        )

        self.assertEqual(
            group.plan.blocks[0].transfer.count,
            4,
        )

    def test_mixed_interpretations_share_bytes(self):
        first = compile_read(
            TagSpec("%R100", "INT")
        )

        second = compile_read(
            TagSpec("%R100", "UINT")
        )

        group = combine_plans(
            first, second
        )

        block = group.plan.blocks[0]

        decoded = [None, None]

        for fragment in block.fragments:
            decoded[fragment.item_index] = (
                decode_fragment(
                    group.plan,
                    block,
                    fragment,
                    b"\xff\xff",
                )[0]
            )

        self.assertEqual(
            group.partition(decoded),
            ((-1,), (65535,)),
        )

    def test_caller_result_order_preserved(self):
        first = compile_read(
            "%R200", "%R100"
        )

        second = compile_read(
            "%R101"
        )

        third = compile_read(
            "%R300", "%R102", "%R103"
        )

        group = combine_plans(
            first, second, third
        )

        self.assertEqual(
            [item.label for item in group.plan.items],
            [
                "%R200",
                "%R100",
                "%R101",
                "%R300",
                "%R102",
                "%R103",
            ],
        )

        self.assertEqual(
            group.partition(
                [200, 100, 101, 300, 102, 103]
            ),
            (
                (200, 100),
                (101,),
                (300, 102, 103),
            ),
        )

    def test_invalid_items_preserve_positions(self):
        first = compile_read(
            "invalid", "%R100"
        )

        second = compile_read(
            "%R101", "%R0"
        )

        group = combine_plans(
            first, second
        )

        self.assertEqual(
            group.plan.transfer_count, 1
        )

        self.assertEqual(
            group.plan.items[0].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            group.plan.items[3].error.code,
            StatusCode.INVALID_REQUEST,
        )

        self.assertEqual(
            [
                fragment.item_index
                for fragment
                in group.plan.blocks[0].fragments
            ],
            [1, 2],
        )

    def test_discrete_callers_share_aligned_byte(self):
        first = compile_read("%M1")
        second = compile_read("%M8")

        group = combine_plans(
            first, second
        )

        self.assertEqual(
            group.plan.transfer_count, 1
        )

        self.assertEqual(
            group.plan.blocks[0].payload_size,
            1,
        )

    def test_gap_policy_preserved(self):
        first = compile_read(
            "%R100",
            merge_gap_bytes=2,
        )

        second = compile_read(
            "%R102",
            merge_gap_bytes=2,
        )

        group = combine_plans(
            first, second
        )

        self.assertEqual(
            group.plan.transfer_count, 1
        )

        self.assertEqual(
            group.plan.blocks[0].transfer.count,
            3,
        )

        self.assertEqual(
            group.plan.merge_gap_bytes,
            2,
        )

    def test_incompatible_gap_policy(self):
        with self.assertRaises(ConfigurationError):
            combine_plans(
                compile_read("%R100"),
                compile_read(
                    "%R102",
                    merge_gap_bytes=2,
                ),
            )

    def test_incompatible_payload_limits(self):
        with self.assertRaises(ConfigurationError):
            combine_plans(
                compile_read("%R100"),
                compile_read(
                    "%R101",
                    max_payload=128,
                ),
            )

    def test_fallback_policy_excluded(self):
        plan = compile_read(
            "%R100",
            fallback_reads=2,
            fallback_statuses=((1, 7),),
        )

        self.assertIsNone(
            compatibility_key(plan)
        )

        with self.assertRaises(ConfigurationError):
            combine_plans(plan, plan)

    def test_combined_request_limit(self):
        plan = compile_read(
            "%R100", "%R101"
        )

        with self.assertRaises(ConfigurationError):
            combine_plans(
                plan,
                plan,
                max_requests=3,
            )

    def test_combined_caller_limit(self):
        plan = compile_read("%R100")

        with self.assertRaises(ConfigurationError):
            combine_plans(
                plan,
                plan,
                max_callers=1,
            )

    def test_single_caller_reuses_original_plan(self):
        plan = compile_read(
            "%R100", "%R101"
        )

        group = combine_plans(plan)

        self.assertIs(
            group.plan, plan
        )

        self.assertEqual(
            group.transfers_saved, 0
        )

    def test_original_plans_unchanged(self):
        first = compile_read("%R100")
        second = compile_read("%R101")

        group = combine_plans(
            first, second
        )

        self.assertEqual(
            first.request_count, 1
        )

        self.assertEqual(
            second.request_count, 1
        )

        self.assertEqual(
            first.blocks[0].fragments[0].item_index,
            0,
        )

        self.assertEqual(
            second.blocks[0].fragments[0].item_index,
            0,
        )

        self.assertEqual(
            group.plan.request_count,
            2,
        )

    def test_combined_plan_immutable(self):
        plan = compile_read("%R100")

        group = combine_plans(plan, plan)

        with self.assertRaises(FrozenInstanceError):
            group.source_transfers = 0

        with self.assertRaises(FrozenInstanceError):
            group.callers[0].start = 100

    def test_partition_rejects_wrong_result_count(self):
        plan = compile_read("%R100")

        group = combine_plans(plan, plan)

        with self.assertRaises(ConfigurationError):
            group.partition([100])

        with self.assertRaises(ConfigurationError):
            group.partition([100, 100, 100])

    def test_empty_and_invalid_inputs(self):
        with self.assertRaises(ConfigurationError):
            combine_plans()

        with self.assertRaises(ConfigurationError):
            combine_plans("%R100")

        plan = compile_read("%R100")

        for limit in (0, -1, True, 1.5):
            with self.assertRaises(ConfigurationError):
                combine_plans(
                    plan,
                    max_callers=limit,
                )

            with self.assertRaises(ConfigurationError):
                combine_plans(
                    plan,
                    max_requests=limit,
                )


if __name__ == "__main__":
    unittest.main()