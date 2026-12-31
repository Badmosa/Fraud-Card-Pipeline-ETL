import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Draw each result table in output/results/ as images/<name>.png.
#   python -m src.table_image                  all tables
#   python -m src.table_image landing_summary  just the ones named
import json
import re
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

from src import config

plt.rcParams["font.family"] = ["Segoe UI", "DejaVu Sans"]

NAVY, TEXT, STRIPE, LINE = "#1B2A49", "#1F2933", "#F4F6FA", "#D5DBE5"
GOOD, BAD = "#1B7F4B", "#B42318"
DPI, FONT, PAD, ROW_H = 160, 11, 0.16, 0.36      # inches unless noted
NUMBER = re.compile(r"^[-+]?\$?[\d,]*\.?\d+\s?(%|s|x|MB|KB)?$")


def text_width(renderer, text, bold=False):
    probe = plt.gcf().text(0, 0, text, fontsize=FONT, fontweight="bold" if bold else "normal")
    width = probe.get_window_extent(renderer).width / DPI
    probe.remove()
    return width


def draw(name):
    table = json.loads((config.RESULTS_DIR / f"{name}.json").read_text(encoding="utf-8"))
    columns, rows, title = table["columns"], table["rows"], table["title"]
    fig = plt.figure(figsize=(1, 1), dpi=DPI)
    renderer = fig.canvas.get_renderer()

    # Each column is as wide as its longest cell needs, measured in the real font.
    widths = [
        max([text_width(renderer, columns[i], True)] + [text_width(renderer, r[i]) for r in rows]) + 2 * PAD
        for i in range(len(columns))
    ]
    title_w = text_width(renderer, title, True) * 13 / FONT + 0.15
    total = sum(widths)
    if title_w > total:
        widths = [w * title_w / total for w in widths]
        total = title_w
    margin, title_h = 0.12, 0.42
    width, height = total + 2 * margin, ROW_H * (len(rows) + 1) + title_h + 2 * margin
    fig.set_size_inches(width, height)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set(xlim=(0, width), ylim=(height, 0))
    ax.axis("off")
    ax.text(margin, margin + title_h / 2 - 0.04, title, fontsize=13, fontweight="bold", color=NAVY, va="center")

    # A column is right-aligned when every filled cell in it is a number.
    numeric = [all(NUMBER.match(r[i]) for r in rows if r[i]) and any(r[i] for r in rows) for i in range(len(columns))]
    for n, row in enumerate([columns] + rows):
        top, x = margin + title_h + n * ROW_H, margin
        ax.add_patch(Rectangle((margin, top), total, ROW_H, lw=0,
                               fc=NAVY if n == 0 else (STRIPE if n % 2 == 0 else "white")))
        for i, cell in enumerate(row):
            color = "white" if n == 0 else {"PASS": GOOD, "FAIL": BAD}.get(cell, TEXT)
            bold = n == 0 or cell in ("PASS", "FAIL")
            ax.text(x + widths[i] - PAD if numeric[i] else x + PAD, top + ROW_H / 2, cell, fontsize=FONT,
                    color=color, fontweight="bold" if bold else "normal",
                    ha="right" if numeric[i] else "left", va="center_baseline", parse_math=False)
            x += widths[i]
        if n:
            ax.plot([margin, margin + total], [top + ROW_H] * 2, color=LINE, lw=0.7)
    out = config.ROOT / "images" / f"{name}.png"
    out.parent.mkdir(exist_ok=True)
    fig.savefig(out, dpi=DPI, facecolor="white")
    plt.close(fig)
    print(f"images/{name}.png  {int(width * DPI)}x{int(height * DPI)}")


if __name__ == "__main__":
    for result in sys.argv[1:] or sorted(p.stem for p in config.RESULTS_DIR.glob("*.json")):
        draw(result)
