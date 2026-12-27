"""命令行入口：python main.py"""

from __future__ import annotations

import argparse
import os

from langgraph.types import Command

from pipeline.graph import build_graph


def main() -> None:
    parser = argparse.ArgumentParser(description="运行数据处理自动化流水线")
    parser.add_argument("--input", default="data/sample_orders.csv", help="原始数据 CSV 路径")
    parser.add_argument("--output", default="output", help="报告输出目录")
    parser.add_argument("--thread", default="demo-run", help="会话 ID，用于记忆与断点续跑")
    args = parser.parse_args()

    graph = build_graph()
    config = {"configurable": {"thread_id": args.thread}}
    initial = {"input_path": args.input, "output_dir": args.output}

    print("=== 第一次运行：执行到人工审核节点自动暂停 ===")
    paused = graph.invoke(initial, config=config)
    if "__interrupt__" in paused:
        payload = paused["__interrupt__"][0].value
        print("待确认信息：", payload["summary"])
        for item in payload["issues"]:
            print("  -", item)
        print("=== 人工确认后从断点继续 ===")
        result = graph.invoke(Command(resume="approve"), config=config)
    else:
        result = paused

    print("\n=== 执行日志 ===")
    for line in result.get("logs", []):
        print(" ", line)
    print("\n=== 生成文件 ===")
    for p in result.get("report_paths", []):
        print(" ", os.path.abspath(p))


if __name__ == "__main__":
    main()
