"""数据处理自动化流水线：读取 -> 清洗 -> 统计 -> 校验 -> 人工确认 -> 生成报告。"""

from __future__ import annotations

import os
from operator import add
from typing import Annotated, TypedDict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

plt.rcParams["font.sans-serif"] = ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False


class PipelineState(TypedDict, total=False):
    input_path: str
    output_dir: str
    raw_rows: int
    clean_rows: int
    records: list[dict]
    stats: dict
    issues: list[str]
    approved: bool
    report_paths: list[str]
    logs: Annotated[list[str], add]


def load_data(state: PipelineState) -> dict:
    """读取原始 CSV，保留原始行数。"""
    df = pd.read_csv(state["input_path"], encoding="utf-8-sig")
    logs = [f"读取原始数据：{len(df)} 行，字段 {list(df.columns)}"]
    return {"raw_rows": len(df), "records": df.to_dict("records"), "logs": logs}


def clean_data(state: PipelineState) -> dict:
    """统一字段名、去除空行与重复行、转换金额与日期。"""
    df = pd.DataFrame(state["records"])
    df.columns = [str(c).strip().lower() for c in df.columns]
    df = df.dropna(how="all")
    before = len(df)
    df = df.drop_duplicates()
    df["amount"] = pd.to_numeric(df.get("amount"), errors="coerce")
    df["date"] = pd.to_datetime(df.get("date"), errors="coerce")
    df = df.dropna(subset=["order_id", "category", "amount", "date"])
    df["amount"] = df["amount"].astype(float)
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    issues = [f"清洗：去掉空行/重复/无效行共 {before - len(df)} 行"]
    logs = [f"清洗后有效数据：{len(df)} 行"]
    return {"clean_rows": len(df), "records": df.to_dict("records"), "issues": issues, "logs": logs}


def analyze(state: PipelineState) -> dict:
    """按品类统计订单量、销售额和客单价。"""
    df = pd.DataFrame(state["records"])
    df["date"] = pd.to_datetime(df["date"])
    group = df.groupby("category", as_index=False).agg(
        orders=("order_id", "count"),
        sales=("amount", "sum"),
    )
    group["avg_amount"] = (group["sales"] / group["orders"]).round(2)
    stats = {
        "total_orders": int(len(df)),
        "total_sales": round(float(df["amount"].sum()), 2),
        "avg_amount": round(float(df["amount"].mean()), 2),
        "date_range": [str(df["date"].min().date()), str(df["date"].max().date())],
        "by_category": group.to_dict("records"),
    }
    logs = [f"统计完成：{stats['total_orders']} 单，销售额 {stats['total_sales']} 元"]
    return {"stats": stats, "logs": logs}


def check_quality(state: PipelineState) -> dict:
    """检查异常金额与缺失信息，供后续人工确认时查看。"""
    df = pd.DataFrame(state["records"])
    issues = list(state.get("issues", []))
    negative = df[df["amount"] < 0]
    if len(negative):
        issues.append(f"异常：{len(negative)} 条订单金额为负数，统计时已计入，请确认是否剔除")
    for col in ["region", "channel"]:
        missing = int(df[col].isna().sum()) if col in df.columns else len(df)
        if missing:
            issues.append(f"提示：{col} 字段有 {missing} 条为空")
    if not any("异常" in i for i in issues):
        issues.append("校验通过：未发现异常金额")
    logs = [f"数据校验完成，共 {len(issues)} 条提示"]
    return {"issues": issues, "logs": logs}


def review(state: PipelineState) -> dict:
    """生成报告前暂停，等待人工确认；确认后继续，拒绝则终止。"""
    decision = interrupt({
        "summary": {
            "clean_rows": state["clean_rows"],
            "total_sales": state["stats"]["total_sales"],
        },
        "issues": state["issues"],
        "question": "是否确认生成报告？输入 approve 继续，reject 终止",
    })
    approved = str(decision).strip().lower() == "approve"
    logs = ["人工审核通过，继续生成报告" if approved else "人工审核拒绝，流程终止"]
    return {"approved": approved, "logs": logs}


def write_report(state: PipelineState) -> dict:
    """输出统计表、柱状图与运行日志。"""
    out = state["output_dir"]
    os.makedirs(out, exist_ok=True)
    stats = state["stats"]
    group = pd.DataFrame(stats["by_category"])

    csv_path = os.path.join(out, "category_stats.csv")
    group.to_csv(csv_path, index=False, encoding="utf-8-sig")

    chart_path = os.path.join(out, "category_sales.png")
    plt.figure(figsize=(8, 4))
    plt.bar(group["category"], group["sales"], color="#4C78A8")
    plt.title("Sales by Category")
    plt.xlabel("Category")
    plt.ylabel("Sales")
    plt.tight_layout()
    plt.savefig(chart_path, dpi=120)
    plt.close()

    log_lines = list(state.get("logs", [])) + list(state.get("issues", []))
    log_lines.append(f"最终结果：{stats['total_orders']} 单 / 销售额 {stats['total_sales']} 元 / 客单价 {stats['avg_amount']} 元")
    log_path = os.path.join(out, "run_log.txt")
    with open(log_path, "w", encoding="utf-8") as f:
        f.write("\n".join(log_lines) + "\n")

    return {
        "report_paths": [csv_path, chart_path, log_path],
        "logs": [f"报告已生成：{csv_path}, {chart_path}, {log_path}"],
    }


def build_graph():
    """组装流程，并挂载 MemorySaver 以支持记忆与断点续跑。"""
    graph = StateGraph(PipelineState)
    for name, fn in [
        ("load_data", load_data),
        ("clean_data", clean_data),
        ("analyze", analyze),
        ("check_quality", check_quality),
        ("review", review),
        ("write_report", write_report),
    ]:
        graph.add_node(name, fn)

    graph.add_edge(START, "load_data")
    graph.add_edge("load_data", "clean_data")
    graph.add_edge("clean_data", "analyze")
    graph.add_edge("analyze", "check_quality")
    graph.add_edge("check_quality", "review")
    graph.add_conditional_edges(
        "review",
        lambda state: "write_report" if state.get("approved") else END,
        {"write_report": "write_report", END: END},
    )
    graph.add_edge("write_report", END)

    return graph.compile(checkpointer=MemorySaver())
