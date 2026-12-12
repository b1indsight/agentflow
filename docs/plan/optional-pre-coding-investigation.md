# 可选的编码前调查

新建 Flow 时可让 Worker 先查清仓库现状，再由编码会话使用调查结论。

## 初始方案

### 验收示例

在[首次交付](../feature-walkthroughs/first-delivery.md)中勾选“编码前调查”，等价于在已有创建请求中加入开关。

```python
client.post("/api/flows", json={**target, "task_content": "修复搜索分页", "investigate": True})
```

预期 Ask 返回相关文件、现有行为、风险和验证建议。首轮编码单独收到这份参考资料。缺失或空白报告使 Ask 失败，可重试。省略开关保留原行为。

### 接口和兼容性

[控制端和 Worker](../architecture/components.md) 在本次 Attempt 的 INITIAL 载荷保存选择，AskTask.investigate 默认关闭，AskResult.investigation 和 CodingTask.investigation 默认空缺。升级双方协议。重试复用冻结的任务，修订和新 Attempt 不自动开启。任务原文和图片引用保持不变。

### 取舍

复用只读 Ask 能在已有工作区完成调查并沿用失败处理。单独调度会多启动一次模型并增加恢复状态。代价是调查与命名共用准备阶段的模型和输出预算。

## 变更记录
