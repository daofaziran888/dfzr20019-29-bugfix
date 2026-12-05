"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    Review,
    Withdraw,
    acknowledge,
    claim,
    enqueue,
    handoff_review,
    jobs,
    lookup_reference,
    withdraw,
)
from app.intake_fields import PAYLOADS
from app.services.delivery import DeliveryService
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()

    def test_withdrawn_record_cannot_be_resurrected_by_replay_or_claim(self):
        # P8 的 B12 发起投递并被撤回，旧客户端随后重放同一发起动作。
        old = enqueue(Delivery(reference="B12", message="撤回前内容"))
        credential = withdraw(old["id"], Withdraw(operator="值班员"))["withdraw_token"]
        self.assertEqual(lookup_reference("B12")["state"], "已撤回")

        with self.assertRaises(HTTPException) as replay:
            enqueue(Delivery(reference="B12", message="撤回前内容"))
        self.assertEqual(replay.exception.status_code, 409)
        self.assertEqual(lookup_reference("B12")["state"], "已撤回")

        # 撤回记录不会被队列领取，旧动作领不到任何消息。
        with self.assertRaises(HTTPException) as empty:
            claim(Lease(worker="node-01"))
        self.assertEqual(empty.exception.status_code, 409)
        self.assertTrue(credential)

    def test_late_success_receipt_is_registered_without_reviving_withdrawal(self):
        old = enqueue(Delivery(reference="B12", message="撤回前内容"))
        withdraw(old["id"], Withdraw(operator="值班员"))

        # 评估平台对撤回前内容的成功回执迟到，即便携带旧租约 token 也只能登记事实。
        result = acknowledge(
            old["id"],
            Receipt(token="stale-client-token", confirmation="EVAL-CONF-77", note="平台迟到成功"),
        )
        self.assertEqual(result["state"], "已撤回")
        self.assertTrue(result["registered"])
        self.assertEqual(result["confirmation"], "EVAL-CONF-77")
        self.assertEqual(len(result["next_actions"]), 2)
        stored = lookup_reference("B12")
        self.assertEqual(stored["state"], "已撤回")
        self.assertEqual(stored["attempts"][0]["confirmation"], "EVAL-CONF-77")
        # 同一确认号重复送达时幂等去重，确认号不丢失也不重复登记。
        again = acknowledge(old["id"], Receipt(token="x", confirmation="EVAL-CONF-77"))
        self.assertEqual(len(again["attempts"]), 1)

    def test_reissue_needs_own_reference_and_valid_credential(self):
        old = enqueue(Delivery(reference="B12", message="撤回前内容"))
        credential = withdraw(old["id"], Withdraw(operator="值班员"))["withdraw_token"]

        # 声明补发关系却不带凭据，不能补发。
        with self.assertRaises(HTTPException):
            enqueue(Delivery(reference="B12-R1", message="修正内容", reissue_of="B12"))
        # 凭据错误不能补发。
        with self.assertRaises(HTTPException):
            enqueue(
                Delivery(
                    reference="B12-R1",
                    message="修正内容",
                    reissue_of="B12",
                    withdraw_token="wrong",
                )
            )
        # 不能用另一个目标的记录代替它：指向不存在或未撤回的记录一律拒绝。
        other = enqueue(Delivery(reference="B99", message="仍在途的另一目标"))
        with self.assertRaises(HTTPException):
            enqueue(
                Delivery(
                    reference="B99-R",
                    message="修正内容",
                    reissue_of="B99",
                    withdraw_token=credential,
                )
            )
        with self.assertRaises(HTTPException):
            enqueue(
                Delivery(
                    reference="B12-R1",
                    message="修正内容",
                    reissue_of="NOPE",
                    withdraw_token=credential,
                )
            )
        # 补发必须使用独立业务号，不能复用原编号。
        with self.assertRaises(HTTPException):
            enqueue(
                Delivery(
                    reference="B12",
                    message="修正内容",
                    reissue_of="B12",
                    withdraw_token=credential,
                )
            )

        reissue = enqueue(
            Delivery(
                reference="B12-R1",
                message="修正内容",
                reissue_of="B12",
                withdraw_token=credential,
            )
        )
        self.assertEqual(reissue["reissue_of"], "B12")
        self.assertEqual(reissue["state"], "待领取")

        # 同一原申请只能找回唯一补发结果。
        with self.assertRaises(HTTPException):
            enqueue(
                Delivery(
                    reference="B12-R2",
                    message="再次修正",
                    reissue_of="B12",
                    withdraw_token=credential,
                )
            )

        # 队列按序领取两笔合法活动投递（另一目标 B99 与新补发），
        # 撤回的 B12 永远轮不到：两笔领完后再领取应提示无可领取消息。
        first = claim(Lease(worker="node-01"))
        self.assertEqual(first["id"], other["id"])
        lease = claim(Lease(worker="node-02"))
        self.assertEqual(lease["id"], reissue["id"])
        acknowledge(lease["id"], Receipt(token=lease["token"], confirmation="EVAL-CONF-78"))
        with self.assertRaises(HTTPException) as drained:
            claim(Lease(worker="node-03"))
        self.assertEqual(drained.exception.status_code, 409)
        self.assertEqual(lookup_reference("B12")["state"], "已撤回")

        # 通过原申请编号可以找回补发记录，且列表可按原申请过滤。
        self.assertEqual(jobs(origin="B12")[0]["reference"], "B12-R1")
        self.assertEqual(lookup_reference("B12-R1")["reissue_of"], "B12")

    def test_late_receipt_can_be_routed_to_review(self):
        old = enqueue(Delivery(reference="B12", message="撤回前内容"))
        withdraw(old["id"], Withdraw(operator="值班员"))
        acknowledge(old["id"], Receipt(token="x", confirmation="EVAL-CONF-77"))
        review = handoff_review(
            old["id"], Review(confirmation="EVAL-CONF-77", note="请复核新旧内容关联")
        )
        self.assertEqual(review["state"], "已撤回")
        self.assertEqual(review["routed"], "复核")
        stored = lookup_reference("B12")
        # 复核与迟到回执是不同路由的独立事实，即便确认号相同也要各自留痕。
        self.assertEqual(
            [(item["route"], item["confirmation"]) for item in stored["attempts"]],
            [("迟到回执", "EVAL-CONF-77"), ("复核", "EVAL-CONF-77")],
        )
        # 同一路由重复转交同一确认号仍然幂等。
        handoff_review(old["id"], Review(confirmation="EVAL-CONF-77"))
        self.assertEqual(len(lookup_reference("B12")["attempts"]), 2)

    def test_withdraw_is_terminal_and_active_ack_keeps_confirmation(self):
        job = enqueue(Delivery(reference="W1", message="内容"))
        withdraw(job["id"], Withdraw(operator="值班员"))
        with self.assertRaises(HTTPException):
            withdraw(job["id"], Withdraw(operator="值班员"))
        active = enqueue(Delivery(reference="W2", message="内容"))
        lease = claim(Lease(worker="w"))
        done = acknowledge(
            lease["id"], Receipt(token=lease["token"], confirmation="EVAL-CONF-90")
        )
        self.assertEqual(done["state"], "已完成")
        self.assertEqual(lookup_reference("W2")["attempts"][0]["confirmation"], "EVAL-CONF-90")
        self.assertEqual(active["reference"], "W2")


class DeliveryRecordTests(unittest.TestCase):
    """投递记录工作台账：撤回为终态，重放原动作不得复活。"""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"WORKBENCH_DB": str(Path(temp) / "workbench.db")})
        )
        # 单例 Store 在进程启动时已按旧路径建库，这里强制按临时库重建。
        import app.services.base as base_module
        import app.services.delivery as delivery_module
        import app.store as store_module

        fresh_store = store_module.Store()
        self.enterContext(patch.object(store_module, "store", fresh_store, create=True))
        self.enterContext(patch.object(base_module, "store", fresh_store, create=True))
        self.enterContext(patch.object(delivery_module, "store", fresh_store, create=True))
        self.service = DeliveryService()

    def _values(self):
        return {"目标平台": "评估平台", "批次编号": "P8-B12", "推送状态": "在途"}

    def test_withdrawn_record_rejects_replayed_initiation(self):
        entry, missing = self.service.create_entry(self._values())
        self.assertEqual(missing, [])
        entry, _ = self.service.run_action(entry["id"], "发起投递")
        self.assertEqual(entry["status"], "已确认")
        entry, _ = self.service.run_action(entry["id"], "撤回记录")
        self.assertEqual(entry["status"], "已撤回")

        # 旧客户端重放「发起投递」与「提交确认」均被拒绝，撤回状态保持生效。
        revived, message = self.service.run_action(entry["id"], "发起投递")
        self.assertIsNone(revived)
        self.assertIn("撤回", message)
        confirmed, _ = self.service.run_action(entry["id"], "提交确认")
        self.assertIsNone(confirmed)
        self.assertEqual(self.service.get_entry(entry["id"])["status"], "已撤回")
