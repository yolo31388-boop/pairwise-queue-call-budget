"""Deterministic batch pipeline for the store queue-call probe.

每一条输入是一张取号小票上的读数向量 ``values``（例如各柜台的服务计数）。
输出把该读数归入轮转号段中的一个标签：所有读数之和对号段数取模。对应
``probe.build_cases`` 中 ``expect = {"label": sum(values) % labels}`` 的口径。

实现原则：

* 无共享可变状态 —— 任意批次顺序、重复调用、reset 前后结果完全一致，
  因此不会出现「同一个号被重复叫出」这类与调用历史相关的漂移。
* 纯函数 —— 不修改输入、不缓存整批输出，峰值内存只与单批结果规模相关，
  多次运行之间没有增长。
* 热路径只做一次求和与一次取模，逐条处理与整批处理复杂度线性。
"""

_DEFAULT_LABELS = 10

# 号段数（标签个数）。业务侧如需调整号段，可通过 options 覆盖；
# 默认与探针的 PARAMS["labels"] 一致。
_LABELS = _DEFAULT_LABELS


def reset():
    """清空所有派生状态。

    当前实现本身不持有跨批次状态；保留该入口是为了让调用方依赖的
    「一批结束即隔离」语义有明确的落点（换门店/换批次时不串号）。
    """
    global _LABELS
    _LABELS = _DEFAULT_LABELS


def prepare(items):
    """批次预处理：只做一次轻量结构校验，不预计算、不留存整批数据。

    探针在开始计量内存之前调用本函数，因此这里刻意不缓存任何与批次
    规模成正比的中间结果，避免预分配把峰值内存推高。
    """
    if items is None:
        return
    for item in items:
        if not isinstance(item, dict) or "values" not in item:
            raise ValueError("each item must be a mapping with a 'values' field")
    return None


def _resolve_labels(options):
    if options:
        try:
            labels = int(options.get("labels", _LABELS))
        except (TypeError, ValueError, AttributeError):
            labels = _LABELS
        if labels > 0:
            return labels
    return _LABELS


def process(batch, options=None):
    """对整批取号读数做归属判定，返回与输入等长的结果列表。

    时间复杂度 O(len(batch) * width)，空间复杂度 O(len(batch))，
    不读取、不写入任何模块级可变状态。
    """
    if not batch:
        return []
    labels = _resolve_labels(options)
    return [{"label": sum(payload["values"]) % labels} for payload in batch]
