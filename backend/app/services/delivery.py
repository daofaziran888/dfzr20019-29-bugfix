"""投递任务领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.store import store


class DeliveryService(BaseModuleService):
    MODULE = "delivery"
    ENTITY = "投递记录"
    OPERATION_TERM = "发起投递"
    ACTION_HOLD = None
    LIST_FIELDS = ["目标平台", "批次编号", "推送状态", "投递时刻", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["目标平台", "批次编号", "推送状态"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"发起投递": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]
    # 撤回是终态：旧客户端重放原发起动作或确认动作不得把记录复活为活动投递。
    TERMINAL_ACTIONS = {"撤回记录"}

    def run_action(self, entry_id: int, action: str) -> tuple[dict | None, str]:
        with store.edit(self.MODULE):
            entry = store.find(self.MODULE, entry_id)
            if entry is None:
                return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
            if entry.get("status") == self.STATUS_ORDER[-1]:
                return (
                    None,
                    f"{self.ENTITY}已撤回，撤回为终态，重放「{action}」不能恢复；"
                    "请以修正内容另开补发记录",
                )
            return self._run_action(entry_id, action)
