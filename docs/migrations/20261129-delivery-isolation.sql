-- 已有的 cp_delivery 库：投递按接收端领任务、同一行按顺序推（docs/design/ha-and-isolation.md 第 2 节）。新建的库用 06-cp-delivery.sql。
-- 运行一次即可；先停投递服务。已有任务的 ordering_key 为空，不参与排队。
USE cp_delivery;

ALTER TABLE delivery_task
    ADD COLUMN ordering_key CHAR(64) NULL AFTER subscription_snapshot,
    ADD INDEX idx_task_target_claim (target_name, status, next_retry_at),
    ADD INDEX idx_task_order (ordering_key);
