"""Build the README diagrams as hand-laid-out SVG (light + dark variants).

Run from the repo root:  python docs/diagrams/build_svgs.py
Every event, LSN and count comes from tests/fixtures/topic_dump.jsonl and the output of
`python -m cdc_lakehouse.simulate` (the first run and the replay shown in the README).
"""

from __future__ import annotations

from pathlib import Path
from xml.sax.saxutils import escape

OUT = Path(__file__).parent

SANS = (
    "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, "
    "sans-serif, 'Apple Color Emoji', 'Segoe UI Emoji'"
)
MONO = "ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, 'Liberation Mono', monospace"

THEMES = {
    "light": {
        "bg": "#ffffff",
        "border": "#d0d7de",
        "fg": "#1f2328",
        "muted": "#59636e",
        "arrow": "#59636e",
        "track": "#f6f8fa",
        "source": ("#e7f0fd", "#0550ae"),
        "capture": ("#ffebe9", "#cf222e"),
        "log": ("#f0f3f6", "#424a53"),
        "stream": ("#fff1e5", "#bc4c00"),
        "lake": ("#d8f6f6", "#0b6e78"),
        "local": ("#fbefff", "#8250df"),
        "good": ("#dafbe1", "#1a7f37"),
        "skip": ("#fff8c5", "#9a6700"),
        "bad": ("#ffebe9", "#cf222e"),
        "chips": {
            "postgres": ("#ddf4ff", "#0550ae"),
            "debezium": ("#ffebe9", "#cf222e"),
            "kafka": ("#f0f3f6", "#24292f"),
            "spark": ("#fff1e5", "#bc4c00"),
            "delta": ("#d8f6f6", "#0b6e78"),
            "python": ("#fff8c5", "#7d4e00"),
            "rust": ("#fbefff", "#8250df"),
            "docker": ("#e7f0fd", "#0969da"),
        },
    },
    "dark": {
        "bg": "#0d1117",
        "border": "#30363d",
        "fg": "#e6edf3",
        "muted": "#9198a1",
        "arrow": "#9198a1",
        "track": "#161b22",
        "source": ("#0c2140", "#58a6ff"),
        "capture": ("#3a1418", "#ff7b72"),
        "log": ("#161b22", "#c9d1d9"),
        "stream": ("#3d1d00", "#ffa657"),
        "lake": ("#0b3036", "#56d4dd"),
        "local": ("#2b1a4a", "#d2a8ff"),
        "good": ("#0f2419", "#3fb950"),
        "skip": ("#2a2310", "#e3b341"),
        "bad": ("#3a1418", "#ff7b72"),
        "chips": {
            "postgres": ("#0c2d6b", "#79c0ff"),
            "debezium": ("#3a1418", "#ff7b72"),
            "kafka": ("#21262d", "#e6edf3"),
            "spark": ("#3d1d00", "#ffa657"),
            "delta": ("#0b3036", "#56d4dd"),
            "python": ("#3b2f00", "#e3b341"),
            "rust": ("#2b1a4a", "#d2a8ff"),
            "docker": ("#0c2140", "#58a6ff"),
        },
    },
}

# Engine / tool chips: key -> (label, palette, width in px).
CHIPS = {
    "postgres": ("PostgreSQL 16", "postgres", 116),
    "debezium": ("Debezium 2.7", "debezium", 110),
    "connect": ("Kafka Connect", "kafka", 116),
    "kafka": ("Apache Kafka", "kafka", 110),
    "kraft": ("KRaft", "kafka", 56),
    "spark": ("PySpark 3.5", "spark", 100),
    "sss": ("Structured Streaming", "spark", 164),
    "delta": ("Delta Lake", "delta", 92),
    "python": ("Python", "python", 66),
    "deltars": ("delta-rs", "rust", 76),
    "kcat": ("kcat", "kafka", 50),
    "docker": ("Docker Compose", "docker", 128),
}
LEGEND = ["postgres", "debezium", "kafka", "spark", "delta", "python", "deltars", "docker"]


def _est(s: str, mono: bool, size: float = 13) -> float:
    """Generous text-width estimate, used only to space chips and text."""
    per = size * (0.6 if mono else 0.53)
    return round(sum(per * 1.4 if ord(ch) > 0x2000 else per for ch in s), 2)


class Svg:
    def __init__(self, w: int, h: int, t: dict, title: str):
        self.w, self.h, self.t = w, h, t
        self.parts: list[str] = []
        self.title = title

    def add(self, s: str) -> None:
        self.parts.append(s)

    def rect(self, x, y, w, h, fill, stroke=None, rx=10, sw=1.5, dash=None):
        st = f' stroke="{stroke}" stroke-width="{sw}"' if stroke else ""
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(
            f'<rect x="{round(x, 2)}" y="{round(y, 2)}" width="{round(w, 2)}" height="{round(h, 2)}" '
            f'rx="{rx}" fill="{fill}"{st}{da}/>'
        )

    def text(self, x, y, s, size=14, weight=400, fill=None, anchor="start", mono=False):
        fam = MONO if mono else SANS
        self.add(
            f'<text x="{round(x, 2)}" y="{round(y, 2)}" font-family="{escape(fam, {chr(39): "&apos;"})}" '
            f'font-size="{size}" font-weight="{weight}" fill="{fill or self.t["fg"]}" '
            f'text-anchor="{anchor}" xml:space="preserve">{escape(s)}</text>'
        )

    def lines(self, x, y, items, size=14, lh=20, anchor="start", fill=None):
        """items: str (sans) or (str, dict(mono/weight/fill/size))."""
        for i, it in enumerate(items):
            s, kw = (it, {}) if isinstance(it, str) else it
            self.text(
                x,
                y + i * lh,
                s,
                size=kw.get("size", size),
                weight=kw.get("weight", 400),
                fill=kw.get("fill", fill),
                anchor=anchor,
                mono=kw.get("mono", False),
            )

    def line(self, x1, y1, x2, y2, color=None, sw=2, dash=None, head=True):
        c = color or self.t["arrow"]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        mk = ' marker-end="url(#ah)"' if head else ""
        self.add(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{c}" stroke-width="{sw}"{da}{mk}/>')

    def path_arrow(self, d, color=None, dash=None):
        c = color or self.t["arrow"]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="2"{da} marker-end="url(#ah)"/>')

    def badge(self, cx, cy, n, color, r=13):
        self.add(f'<circle cx="{cx}" cy="{cy}" r="{r}" fill="{color}"/>')
        self.text(
            cx, cy + 5, str(n), size=14 if r > 11 else 12.5, weight=700, fill=self.t["bg"], anchor="middle"
        )

    def header(self, title, subtitle):
        self.text(24, 38, title, size=21, weight=700)
        self.text(24, 62, subtitle, size=14, fill=self.t["muted"])

    def chip(self, x, y, key) -> float:
        """Draw a tool chip with its text baseline at y; return the right edge."""
        label, pal, w = CHIPS[key]
        fill, accent = self.t["chips"][pal]
        self.rect(x, y - 15, w, 21, fill, accent, rx=10.5, sw=1.2)
        self.text(x + w / 2, y, label, size=13, weight=700, fill=accent, anchor="middle")
        return x + w

    def pill(self, x, y, w, label, key, size=12.5):
        """A coloured status pill centred on x with its text baseline at y."""
        fill, accent = self.t[key]
        self.rect(x - w / 2, y - 15, w, 22, fill, accent, rx=11, sw=1.2)
        self.text(x, y, label, size=size, weight=700, fill=accent, anchor="middle")

    @staticmethod
    def _item(it):
        """'@key' -> chip, ('mono', s) -> monospace, ('bold', s), plain str -> sans."""
        if isinstance(it, str) and it.startswith("@"):
            return "chip", it[1:], CHIPS[it[1:]][2]
        kind, s = ("sans", it) if isinstance(it, str) else it
        return kind, s, _est(s, kind == "mono")

    def chain_width(self, items, gap=6) -> float:
        return sum(self._item(it)[2] for it in items) + gap * (len(items) - 1)

    def chain(self, x, y, items, gap=6, fill=None, end=None, center=None) -> float:
        """Lay out chips and text left to right; right-align at `end` or center on `center`."""
        if end is not None:
            x = end - self.chain_width(items, gap)
        if center is not None:
            x = center - self.chain_width(items, gap) / 2
        for it in items:
            kind, s, w = self._item(it)
            if kind == "chip":
                self.chip(x, y, s)
            else:
                self.text(
                    x,
                    y,
                    s,
                    size=13,
                    weight=700 if kind == "bold" else 400,
                    mono=kind == "mono",
                    fill=fill or (self.t["muted"] if s == "→" else None),
                )
            x += w + gap
        return x - gap

    def legend(self, x, y, keys=None, caption="Engines & tools:"):
        x = self.chain(x, y, [("bold", caption)], fill=self.t["muted"]) + 10
        for k in keys or LEGEND:
            x = self.chip(x, y, k) + 7

    def render(self) -> str:
        t = self.t
        return (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" '
            f'viewBox="0 0 {self.w} {self.h}" role="img" aria-label="{escape(self.title)}">\n'
            f"<title>{escape(self.title)}</title>\n"
            f'<defs><marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" '
            f'markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" '
            f'fill="{t["arrow"]}"/></marker></defs>\n'
            f'<rect x="0.75" y="0.75" width="{self.w - 1.5}" height="{self.h - 1.5}" rx="14" '
            f'fill="{t["bg"]}" stroke="{t["border"]}" stroke-width="1.5"/>\n'
            + "\n".join(self.parts)
            + "\n</svg>\n"
        )


def card(s: Svg, x, y, w, h, key, title, body, size=13, lh=19, top=58):
    band, accent = s.t[key]
    s.rect(x, y, w, h, band, accent, rx=12)
    s.add(f'<rect x="{x}" y="{y}" width="{w}" height="6" rx="3" fill="{accent}"/>')
    s.text(x + w / 2, y + 32, title, size=15, weight=700, anchor="middle")
    s.lines(x + w / 2, y + top, body, size=size, lh=lh, anchor="middle")


def mono(s: str, size=11.5):
    return (s, {"mono": True, "size": size})


# --------------------------------------------------------------------------- 1
def big_picture(t: dict) -> Svg:
    s = Svg(
        1000,
        620,
        t,
        "Big picture: Postgres changes are captured by Debezium into Kafka "
        "and applied by Spark with Delta MERGE",
    )
    s.header(
        "The big picture",
        "Every row change in Postgres  →  a Kafka event  →  a Spark micro-batch  →  "
        "one Delta MERGE per table",
    )
    y, h, w, gap = 112, 250, 172, 21
    mid = y + 120
    xs = [20 + i * (w + gap) for i in range(5)]
    stages = [
        (
            "source",
            "1 · SOURCE DATABASE",
            "🐘 Postgres",
            [
                "the app's tables",
                mono("orders · customers"),
                "",
                "the write-ahead log",
                "records every change",
                mono("wal_level=logical"),
            ],
            ["@postgres"],
        ),
        (
            "capture",
            "2 · CDC CAPTURE",
            "📡 Debezium",
            [
                "tails the log through",
                "a replication slot",
                "",
                "one JSON event per",
                "inserted, updated or",
                "deleted row",
            ],
            ["@debezium", "@connect"],
        ),
        (
            "log",
            "3 · RAW CHANGE LOG",
            "📨 Kafka topics",
            [
                "one topic per table",
                mono("shop.public.orders", 10.5),
                "key = primary key",
                "",
                "at-least-once: a retry",
                "can re-send old events",
            ],
            ["@kafka", "@kraft"],
        ),
        (
            "stream",
            "4 · STREAM PROCESSING",
            "⚡ Spark",
            [
                "parse each event",
                "watermark on event time",
                "drop exact duplicates",
                "keep newest per key",
                "(highest LSN)",
                mono("foreachBatch(...)"),
            ],
            ["@spark", "@sss"],
        ),
        (
            "lake",
            "5 · LAKEHOUSE TABLES",
            "🗄️ Delta MERGE",
            [
                "upsert into one table",
                "per source table",
                mono("s._lsn > t._lsn"),
                "deletes = soft deletes",
                mono("_is_deleted = true"),
                "bad events → DLQ",
            ],
            ["@delta"],
        ),
    ]
    for x, (key, lane, title, body, chips) in zip(xs, stages, strict=True):
        s.text(x + w / 2, y - 12, lane, size=11.5, weight=700, fill=s.t[key][1], anchor="middle")
        card(s, x, y, w, h, key, title, body, size=12.5, lh=19, top=60)
        if len(chips) == 1:
            s.chain(0, y + h - 16, chips, center=x + w / 2)
        else:
            s.chain(0, y + h - 44, chips[:1], center=x + w / 2)
            s.chain(0, y + h - 16, chips[1:], center=x + w / 2)
    for i in range(4):
        s.line(xs[i] + w + 1, mid, xs[i + 1] - 2, mid)

    # checkpoint note under Spark + Delta
    cy = y + h + 18
    s.rect(xs[3], cy, xs[4] + w - xs[3], 44, s.t["track"], s.t["border"], rx=10, dash="5 4")
    s.text(
        (xs[3] + xs[4] + w) / 2,
        cy + 18,
        "💾 checkpoint: Kafka offsets per batch",
        size=12.5,
        weight=700,
        anchor="middle",
    )
    s.text(
        (xs[3] + xs[4] + w) / 2,
        cy + 36,
        "+ Delta transaction id = no double writes",
        size=12.5,
        anchor="middle",
    )

    # local simulation lane
    ly, lh_ = 468, 100
    fill, accent = s.t["local"]
    s.rect(20, ly, 960, lh_, fill, accent, rx=12, dash="6 5")
    s.text(
        40,
        ly + 28,
        "🧪 Local simulation — no Docker, no Java. This is what the tests and CI run.",
        size=14.5,
        weight=700,
        fill=accent,
    )
    s.chain(
        40,
        ly + 68,
        [
            "recorded events",
            ("mono", "*.jsonl"),
            "→",
            ("bold", "LocalPipeline"),
            "@python",
            "→",
            "same merge rules",
            ("mono", "merge.py"),
            "→",
            "@deltars",
            ("bold", "MERGE "),
            "→",
            "real Delta tables",
        ],
    )
    ax = xs[2] + w / 2
    s.path_arrow(f"M {ax} {y + h + 2} L {ax} {ly - 3}", dash="5 4")
    s.text(ax + 10, y + h + 40, "record a topic", size=12, fill=s.t["muted"])
    s.chain(ax + 10, y + h + 66, ["with", "@kcat"], fill=s.t["muted"])

    s.legend(24, 600)
    return s


# --------------------------------------------------------------------------- 2
def merge_rules(t: dict) -> Svg:
    s = Svg(
        1000, 548, t, "Merge rules: events for one key may arrive out of order; the highest LSN always wins"
    )
    s.header(
        "Out of order, duplicated, deleted: the newest change still wins",
        "Real events from the test fixture, in the order Kafka delivered them. "
        "LSN = position in the Postgres log.",
    )
    bw, bh, bg = 128, 108, 14
    x0 = 130
    fx = x0 + 5 * (bw + bg) + 10

    def event(x, y, n, what, lsn, verdict, vkey):
        s.rect(x, y, bw, bh, s.t["track"], s.t["border"], rx=10)
        s.badge(x + 16, y + 19, n, s.t["muted"], r=10)
        s.text(x + bw / 2 + 8, y + 24, what[0], size=13, weight=700, anchor="middle")
        s.text(x + bw / 2, y + 45, what[1], size=12, anchor="middle", fill=s.t["muted"])
        lsn_label = f"LSN {lsn}" if lsn else "no payload"
        s.text(x + bw / 2, y + 68, lsn_label, size=13, weight=700, anchor="middle", mono=True)
        s.pill(x + bw / 2, y + 96, bw - 12, verdict, vkey, size=11.5)

    rows = [
        (
            "order 103",
            [
                (("insert", "status NEW"), 2000, "✓ insert", "good"),
                (("update", "NEW → PAID"), 2600, "✓ update", "good"),
                (("update", "PAID → SHIPPED"), 3000, "✓ update", "good"),
                (("re-delivered", "old PAID event"), 2600, "⏭ 2600 ≤ 3000", "skip"),
            ],
            ("SHIPPED", "_lsn 3000", "live row", "good"),
        ),
        (
            "order 102",
            [
                (("snapshot", "status NEW"), 1000, "✓ insert", "good"),
                (("update", "NEW → PAID"), 2200, "✓ update", "good"),
                (("delete", "row removed"), 2800, "✓ soft delete", "bad"),
                (("tombstone", "value = null"), None, "ignored", "skip"),
                (("late update", "arrives last"), 2150, "⏭ 2150 < 2800", "skip"),
            ],
            ("deleted", "_lsn 2800", "stays deleted", "bad"),
        ),
    ]
    y = 92
    for label, events, final in rows:
        s.text(24, y + 48, label, size=16, weight=700)
        s.text(24, y + 70, "arrival order →", size=12, fill=s.t["muted"])
        for i, (what, lsn, verdict, vkey) in enumerate(events):
            x = x0 + i * (bw + bg)
            event(x, y, i + 1, what, lsn, verdict, vkey)
            if i:
                s.line(x - bg + 1, y + bh / 2, x - 2, y + bh / 2, sw=1.5)
        last = x0 + (len(events) - 1) * (bw + bg) + bw
        s.line(last + 2, y + bh / 2, fx - 3, y + bh / 2)
        fill, accent = s.t[final[3]]
        s.rect(fx, y, 980 - fx, bh, fill, accent, rx=12, sw=2)
        cx = (fx + 980) / 2
        s.text(cx, y + 24, "row in Delta", size=12, fill=s.t["muted"], anchor="middle")
        s.text(cx, y + 54, final[0], size=19, weight=700, anchor="middle", fill=accent)
        s.text(cx, y + 77, final[1], size=12.5, anchor="middle", mono=True)
        s.text(cx, y + 97, final[2], size=12.5, anchor="middle", fill=s.t["muted"])
        y += bh + 30

    ry = y + 6
    fill, accent = s.t["lake"]
    s.rect(20, ry, 960, 150, fill, accent, rx=12)
    s.text(40, ry + 30, "The whole rule: one Delta MERGE per table per micro-batch", size=15, weight=700)
    s.chain(0, ry + 30, ["@spark", "@delta", "@deltars"], end=962)
    s.lines(
        40,
        ry + 60,
        [
            mono("MERGE INTO orders t USING batch s ON t.id = s.id", 13),
            mono("WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *  -- a newer change: apply it", 13),
            mono(
                "WHEN NOT MATCHED THEN INSERT *                      "
                "-- a new key (deletes insert a tombstone row)",
                13,
            ),
        ],
        lh=21,
    )
    s.text(
        40,
        ry + 134,
        "Before the MERGE, rows for the same key inside one batch are collapsed to the highest LSN, "
        "so batch boundaries never change the result.",
        size=12.5,
        fill=s.t["muted"],
    )
    return s


# --------------------------------------------------------------------------- 3
def exactly_once(t: dict) -> Svg:
    s = Svg(
        1000, 590, t, "Exactly-once and replay: checkpoints plus Delta transaction ids make re-runs harmless"
    )
    s.header(
        "Crash, re-run, replay: nothing is written twice",
        "Kafka offsets live in the checkpoint. "
        "The batch number is stamped into the Delta commit as an app transaction.",
    )
    y, bw, bh, gap = 92, 172, 112, 25
    steps = [
        ("stream", "Save plan", ["checkpoint records", "the Kafka offset", "range for batch N"]),
        ("log", "Read Kafka", ["fetch exactly that", "offset range", "(same on a re-run)"]),
        ("stream", "Clean up", ["parse · watermark", "drop duplicates ·", "newest per key"]),
        ("lake", "Delta MERGE", ["commit is tagged", mono("txnAppId=main"), mono("txnVersion=N")]),
        ("stream", "Mark done", ["checkpoint records", "batch N committed"]),
    ]
    xs = [20 + i * (bw + gap) for i in range(5)]
    for i, (x, (key, title, body)) in enumerate(zip(xs, steps, strict=True)):
        fill, accent = s.t[key]
        s.rect(x, y, bw, bh, fill, accent, rx=12)
        s.badge(x + 22, y + 24, i + 1, accent, r=12)
        s.text(x + bw / 2 + 12, y + 29, title, size=15, weight=700, anchor="middle")
        s.lines(x + bw / 2, y + 56, body, size=12.5, lh=18, anchor="middle")
        if i:
            s.line(x - gap + 1, y + bh / 2, x - 2, y + bh / 2)

    cx = xs[4] - gap / 2
    bad_fill, bad = s.t["bad"]
    s.line(cx, y + bh + 4, cx, y + bh + 20, color=bad, head=False, dash="3 3")
    s.text(cx, y + bh + 42, "💥 crash here", size=13, weight=700, fill=bad, anchor="middle")

    ry = y + bh + 56
    s.rect(20, ry, 960, 84, bad_fill, bad, rx=12, dash="6 5")
    s.text(40, ry + 28, "On restart, Spark re-runs batch N with the same offsets.", size=14.5, weight=700)
    s.text(
        960,
        ry + 28,
        "test_crash_between_sink_commit_and_checkpoint_is_harmless",
        size=11,
        mono=True,
        fill=s.t["muted"],
        anchor="end",
    )
    s.chain(
        40,
        ry + 60,
        [
            "Delta's log already holds",
            ("mono", "txnVersion=N"),
            "for",
            ("mono", "main"),
            "→",
            ("bold", "the MERGE is skipped"),
            "→",
            "step 5 runs. No duplicate rows, no double updates.",
        ],
    )

    py_ = ry + 120
    s.text(24, py_, "Replay: read the whole topic again to recover late events", size=16, weight=700)
    s.text(
        24,
        py_ + 22,
        "Same fixture. The replay uses a new app id, starts at offset 0 and allows 1 day of lateness.",
        size=12.5,
        fill=s.t["muted"],
    )
    cols = [
        (
            "First run",
            "--app-id main",
            [
                ("applied", "11 inserts, updates and deletes", "good"),
                ("held back", "2 events older than the watermark", "skip"),
                ("dead letter", "1 record that is not valid JSON", "bad"),
            ],
        ),
        (
            "Replay",
            "--app-id replay-1 --starting-offset 0",
            [
                ("applied", "1 insert: late order 104 appears", "good"),
                ("no-op", "12 older or already-applied events", "skip"),
                ("unchanged", "order 102 stays deleted", "bad"),
            ],
        ),
    ]
    for i, (title, sub, items) in enumerate(cols):
        x = 20 + i * 490
        s.rect(x, py_ + 38, 470, 140, s.t["track"], s.t["border"], rx=12)
        s.text(x + 20, py_ + 66, title, size=15, weight=700)
        s.text(x + 452, py_ + 66, sub, size=11.5, fill=s.t["muted"], anchor="end", mono=True)
        for j, (tag, desc, key) in enumerate(items):
            yy = py_ + 102 + j * 28
            s.pill(x + 78, yy, 112, tag, key)
            s.text(x + 148, yy, desc, size=13.5)
    s.line(491, py_ + 108, 508, py_ + 108)
    return s


def main() -> None:
    for name, fn in [
        ("big-picture", big_picture),
        ("merge-rules", merge_rules),
        ("exactly-once", exactly_once),
    ]:
        for theme, t in THEMES.items():
            suffix = "" if theme == "light" else "-dark"
            (OUT / f"{name}{suffix}.svg").write_text(fn(t).render(), encoding="utf-8", newline="\n")
    print("wrote", ", ".join(sorted(p.name for p in OUT.glob("*.svg"))))


if __name__ == "__main__":
    main()
