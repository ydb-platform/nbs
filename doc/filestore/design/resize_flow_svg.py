#!/usr/bin/env python3
#
# Generates the animated diagrams of resize_flow.md: looping SVGs without
# JavaScript, so that they can be embedded into Markdown. Every frame is a
# group that is visible for its slot of the loop.
#
# Usage: ./resize_flow_svg.py
#        ./resize_flow_svg.py --png <dir>   # frame previews, needs Pillow
#

import os
import sys
from html import escape

WIDTH = 1000
HEIGHT = 580
FRAME_SECONDS = 5.0

GREY = "#f4f4f4"
BORDER = "#bbb"
ACTIVE = "#fff3c4"
ACTIVE_BORDER = "#d4a017"
DONE = "#dff0d8"
DONE_BORDER = "#7cae6a"
FAST = "#dbe9ff"
FAST_BORDER = "#5b8fd9"
FAILED = "#f8d7da"
FAILED_BORDER = "#c9606a"
ARROW = "#555"

SIZES = {"h": 20, "b": 14, "n": 13, "s": 11}
BOLD = {"h", "b"}


################################################################################


class Frame:
    def __init__(self):
        self.items = []

    def rect(self, x, y, w, h, fill=GREY, stroke=BORDER, dash=False):
        self.items.append(("rect", x, y, w, h, fill, stroke, dash))

    def text(self, x, y, s, cls="n", anchor="start", fill="#222"):
        self.items.append(("text", x, y, s, cls, anchor, fill))

    def arrow(self, x1, y1, x2, y2, dash=False):
        self.items.append(("path", [(x1, y1), (x2, y2)], dash))

    def path(self, points, dash=False):
        self.items.append(("path", points, dash))

    def box(self, x, y, w, h, title, fill=GREY, stroke=BORDER, sub=None):
        self.rect(x, y, w, h, fill, stroke)
        self.text(x + 12, y + 22, title, "b")
        if sub:
            self.text(x + 12, y + 40, sub, "s", fill="#444")

    def chip(self, x, y, label, fill=GREY, stroke=BORDER, dash=False, w=64):
        self.rect(x, y, w, 26, fill, stroke, dash)
        self.text(x + w / 2, y + 18, label, "s", "middle")


def frame_base(title, caption):
    f = Frame()
    f.text(24, 34, title, "h")
    f.rect(24, HEIGHT - 90, WIDTH - 48, 62, "#fafafa", BORDER)
    for i, line in enumerate(caption):
        f.text(40, HEIGHT - 64 + i * 20, line, "n")
    return f


################################################################################
# Diagram 1: the steps of a resize that adds an ordinary and a fast shard.

STEP_X = 290
STEP_W = 200
STEP_H = 58
STEPS = [
    ("Describe", "TMultiShardDescribeActor", 96),
    ("Alter", "TMultiShardAlterActor", 186),
    ("Create", "TMultiShardCreateActor", 276),
    ("Configure", "TMultiShardConfigureActor", 366),
]

TARGET_X = 560
SS_Y = 66
SS_W = 240
DR_X = 816
DR_W = 160
TABLET_Y = 166
TABLET_W = 200
SHARDS_Y = 306
SHARD_W = 98
SHARD_STEP = 106

# (name, fast)
SHARDS = [("s1", False), ("s2", True), ("s3", False), ("s4", True)]
EXISTING = 2


def shard_names(begin, end):
    return " ".join(name for name, _ in SHARDS[begin:end])


def steps_frame(
        caption,
        active=None,
        done=0,
        plan=False,
        size="100 GiB",
        created=0,
        saved=0,
        devices=False,
        configured=0,
        configuring=(),
        new_topology=False,
        targets=(),
        starts=()):
    f = frame_base("Resize of a filesystem", caption)
    count = EXISTING + created

    # The orchestrator.
    fill, stroke = GREY, BORDER
    if active == "plan":
        fill, stroke = ACTIVE, ACTIVE_BORDER
    f.box(24, 96, 220, 328, "TResizeFileStoreActor", fill, stroke)
    f.text(36, 136, "ResizeFileStore request:", "s", fill="#444")
    f.text(36, 154, "200 GiB, 2 shards, 2 fast", "n")
    if plan:
        f.text(36, 190, "Plan", "b")
        f.text(36, 212, "alter: main fs", "n")
        f.text(36, 232, "create: s3, s4 fast", "n")
        f.text(36, 252, "configure: s1 .. s4, main", "n")

    # The step actors.
    for i, (name, cls, y) in enumerate(STEPS):
        fill, stroke = GREY, BORDER
        if i < done:
            fill, stroke = DONE, DONE_BORDER
        if active == i:
            fill, stroke = ACTIVE, ACTIVE_BORDER
        f.box(STEP_X, y, STEP_W, STEP_H, name, fill, stroke, cls)
        if active == i:
            f.arrow(244, y + STEP_H / 2, STEP_X, y + STEP_H / 2)

    # SchemeShard and DiskRegistry share the top row.
    f.box(TARGET_X, SS_Y, SS_W, 80, "SchemeShard")
    f.text(TARGET_X + 12, SS_Y + 46, "main fs: " + size, "n")
    f.text(TARGET_X + 12, SS_Y + 68, "shards: " + shard_names(0, count),
           "n")
    f.box(DR_X, SS_Y, DR_W, 80, "DiskRegistry")
    disks = "s2"
    if devices:
        disks = "s2, s4"
    f.text(DR_X + 12, SS_Y + 46, "devices of", "n")
    f.text(DR_X + 12, SS_Y + 68, disks, "n")

    # Main tablet.
    f.box(TARGET_X, TABLET_Y, TABLET_W, 96, "Main tablet")
    topology = shard_names(0, EXISTING)
    if new_topology:
        topology = shard_names(0, len(SHARDS))
    f.text(TARGET_X + 12, TABLET_Y + 44, "size: " + size, "n")
    f.text(TARGET_X + 12, TABLET_Y + 64, "topology: " + topology, "n")
    if saved:
        f.text(TARGET_X + 12, TABLET_Y + 84,
               "created: " + shard_names(EXISTING, EXISTING + saved), "n")

    # Shard tablets, one shape per shard.
    f.text(TARGET_X, SHARDS_Y - 10, "Shard tablets", "b")
    # The new shards are configured first.
    order = list(range(EXISTING, len(SHARDS))) + list(range(EXISTING))
    for i in range(count):
        name, fast = SHARDS[i]
        x = TARGET_X + i * SHARD_STEP
        fill, stroke = GREY, BORDER
        if fast:
            fill, stroke = FAST, FAST_BORDER
        state = "old topology"
        if i >= EXISTING:
            state = "not configured"
        if order.index(i) < configured:
            stroke = DONE_BORDER
            state = "new topology"
            if i >= EXISTING:
                state = "configured"
        if i in configuring or i in starts:
            stroke = ACTIVE_BORDER
        f.rect(x, SHARDS_Y, SHARD_W, 66, fill, stroke)
        kind = "ordinary"
        if fast:
            kind = "fast"
        f.text(x + 10, SHARDS_Y + 22, name, "b")
        f.text(x + SHARD_W - 10, SHARDS_Y + 22, kind, "s", "end", "#444")
        f.text(x + 10, SHARDS_Y + 50, state, "s", fill="#444")

    target_y = {
        "ss": SS_Y + 40,
        "tablet": TABLET_Y + 48,
        "shards": SHARDS_Y + 33,
    }
    if isinstance(active, int):
        y = STEPS[active][2] + STEP_H / 2
        for target in targets:
            if target == "shards":
                # One arrow per configured shard, from under the row.
                for i in configuring:
                    x = TARGET_X + i * SHARD_STEP + SHARD_W / 2
                    f.path([
                        (STEP_X + STEP_W, y),
                        (x, y),
                        (x, SHARDS_Y + 66)])
                continue
            if target != "dr":
                f.arrow(STEP_X + STEP_W, y, TARGET_X, target_y[target])
                continue
            # Around SchemeShard, over the top row.
            x = STEP_X + STEP_W
            f.path([
                (x, y),
                (x + 20, y),
                (x + 20, SS_Y - 12),
                (DR_X + DR_W / 2, SS_Y - 12),
                (DR_X + DR_W / 2, SS_Y)])

    # SchemeShard talks to the tablets itself.
    if active == 1:
        x = TARGET_X + TABLET_W / 2
        f.arrow(x, SS_Y + 80, x, TABLET_Y, True)
    for i in starts:
        x = TARGET_X + i * SHARD_STEP + SHARD_W / 2
        f.arrow(min(x, TARGET_X + SS_W - 12), SS_Y + 80, x, SHARDS_Y, True)

    return f


def steps_frames():
    count = len(SHARDS)
    new = count - EXISTING
    after_create = dict(
        plan=True, size="200 GiB", created=new, saved=new, devices=True)
    return [
        steps_frame(
            ["A filesystem of 100 GiB with an ordinary and a fast shard is"
             " resized to 200 GiB,",
             "two ordinary and two fast shards."]),
        steps_frame(
            ["Describe reads everything the later steps need: the configs"
             " of the filesystem and its shards,",
             "the topology and the saved shard creation state. Nothing is"
             " changed."],
            active=0,
            targets=("ss", "tablet")),
        steps_frame(
            ["The resize actor validates the request and builds the plan:"
             " new configs, shards to create,",
             "topology to configure. A rejected request has changed"
             " nothing."],
            active="plan",
            done=1,
            plan=True),
        steps_frame(
            ["Alter resizes the main filesystem in SchemeShard, SchemeShard"
             " passes the new config to the main",
             "tablet. The shards of a strict filesystem are resized the"
             " same way."],
            active=1,
            done=1,
            plan=True,
            size="200 GiB",
            targets=("ss",)),
        steps_frame(
            ["Create, the ordinary shard: the step asks SchemeShard for s3,"
             " SchemeShard starts its tablet.",
             "The shards are shown one by one; they are created in"
             " parallel, up to the request limit."],
            active=2,
            done=2,
            plan=True,
            size="200 GiB",
            created=1,
            targets=("ss",),
            starts=(2,)),
        steps_frame(
            ["In throttled mode the created shard is saved in the main"
             " tablet: a retry will not create it again.",
             "The filesystem does not use the new shard yet."],
            active=2,
            done=2,
            plan=True,
            size="200 GiB",
            created=1,
            saved=1,
            targets=("tablet",)),
        steps_frame(
            ["Create, the fast shard: the step asks SchemeShard for s4,"
             " SchemeShard starts its tablet."],
            active=2,
            done=2,
            plan=True,
            size="200 GiB",
            created=2,
            saved=1,
            targets=("ss",),
            starts=(3,)),
        steps_frame(
            ["s4 is saved in the main tablet as soon as SchemeShard has"
             " created it, before it has devices."],
            active=2,
            done=2,
            plan=True,
            size="200 GiB",
            created=2,
            saved=2,
            targets=("tablet",)),
        steps_frame(
            ["A fast shard takes one more round: the step asks SchemeShard"
             " for the tablet id of s4 and",
             "allocates devices for that tablet in the DiskRegistry. s4"
             " gets them when it is configured."],
            active=2,
            done=2,
            targets=("ss", "dr"),
            **after_create),
        steps_frame(
            ["Configure starts with the new shards: each learns its shard"
             " number and its main filesystem.",
             "The fast shard is given its devices."],
            active=3,
            done=3,
            configured=new,
            configuring=tuple(range(EXISTING, count)),
            targets=("shards",),
            **after_create),
        steps_frame(
            ["The existing shards get the new topology only now: a shard"
             " places nodes in the new shards",
             "right away, so the new shards have to be ready."],
            active=3,
            done=3,
            configured=count,
            configuring=tuple(range(EXISTING)),
            targets=("shards",),
            **after_create),
        steps_frame(
            ["The main tablet is configured last. It stores the new"
             " topology and starts to place nodes",
             "in the new shards."],
            active=3,
            done=3,
            configured=count,
            new_topology=True,
            targets=("tablet",),
            **after_create),
        steps_frame(
            ["The resize actor replies. A failure before the main tablet"
             " is configured leaves its topology",
             "unchanged; the caller retries the resize."],
            done=4,
            configured=count,
            new_topology=True,
            **after_create),
    ]


################################################################################
# Diagram 2: shard creation with a request limit and the saved state.

SHARD_NAMES = ["s3", "s4", "s5", "s6 fast"]
CELL_X = 250
CELL_W = 150
ROW_REQUEST = 150
ROW_LOCAL = 250
ROW_SAVED = 330

STATE_STYLE = {
    "waiting": (GREY, BORDER),
    "creating": (ACTIVE, ACTIVE_BORDER),
    "devices": (ACTIVE, ACTIVE_BORDER),
    "created": (DONE, DONE_BORDER),
    "skipped": ("#fff", DONE_BORDER),
    "failed": (FAILED, FAILED_BORDER),
    "unknown": (GREY, BORDER),
    "planned": (GREY, BORDER),
}

STATE_TEXT = {
    "waiting": "waiting",
    "creating": "creating",
    "devices": "allocating devices",
    "created": "created",
    "skipped": "skipped: bit is set",
    "failed": "create failed",
    "unknown": "no reply seen",
    "planned": "planned",
}


def creation_frame(
        caption,
        attempt,
        states,
        in_flight,
        local,
        saved,
        version,
        save_in_flight=False,
        result=None,
        target="shards [2, 6), config hash H",
        names=SHARD_NAMES,
        started=True):
    f = frame_base("Shard creation: request limit and saved state", caption)

    f.text(24, 74, attempt, "b")
    f.text(24, 96,
           "MaxShardManagementRequestsInFlight = 2;"
           " target: " + target,
           "s", fill="#444")

    f.text(24, ROW_REQUEST - 14, "Shards to create", "b")
    if started:
        f.text(24, ROW_REQUEST + 28, "in flight: %d / 2" % in_flight, "n")
    for i, name in enumerate(names):
        x = CELL_X + i * (CELL_W + 14)
        fill, stroke = STATE_STYLE[states[i]]
        f.rect(x, ROW_REQUEST, CELL_W, 56, fill, stroke,
               states[i] == "waiting" or states[i] == "unknown")
        f.text(x + 12, ROW_REQUEST + 22, name, "b")
        f.text(x + 12, ROW_REQUEST + 42, STATE_TEXT[states[i]], "s",
               fill="#444")

    f.text(24, ROW_LOCAL - 14, "Created shards", "b")
    rows = [(ROW_SAVED, saved)]
    if started:
        f.text(24, ROW_LOCAL + 22, "in the create step", "n")
        rows.append((ROW_LOCAL, local))
    f.text(24, ROW_SAVED + 22, "in the main tablet", "n")
    f.text(24, ROW_SAVED + 42, "version %d" % version, "s", fill="#444")
    for i, name in enumerate(SHARD_NAMES):
        x = CELL_X + i * (CELL_W + 14)
        if not started:
            f.text(x + CELL_W / 2, ROW_SAVED - 8, name, "s", "middle",
                   "#444")
        for y, bits in rows:
            fill, stroke, label = "#fff", BORDER, "0"
            if bits[i]:
                fill, stroke, label = DONE, DONE_BORDER, "1"
            f.rect(x, y, CELL_W, 34, fill, stroke)
            f.text(x + CELL_W / 2, y + 23, label, "b", "middle")

    if save_in_flight:
        f.arrow(210, ROW_LOCAL + 36, 210, ROW_SAVED - 2)
        f.text(200, ROW_LOCAL + 60, "save", "s", "end", "#444")

    if result:
        text, ok = result
        fill, stroke = FAILED, FAILED_BORDER
        if ok:
            fill, stroke = DONE, DONE_BORDER
        f.rect(24, 400, WIDTH - 48, 40, fill, stroke)
        f.text(40, 426, text, "b")

    return f


def creation_frames():
    first = "First attempt"
    retry = "Retry of the same request"
    return [
        creation_frame(
            ["Four shards are missing from the topology. The target of the"
             " creation is their range and a hash",
             "of their configs. No shard of the range is marked as"
             " created."],
            first, ["waiting"] * 4, 0, [0, 0, 0, 0], [0, 0, 0, 0], 0),
        creation_frame(
            ["The create step works on as many shards as the limit allows"
             " and starts the next one",
             "when one is finished."],
            first, ["creating", "creating", "waiting", "waiting"], 2,
            [0, 0, 0, 0], [0, 0, 0, 0], 0),
        creation_frame(
            ["s3 is created: its bit is set in the step and the state is"
             " sent to the main tablet.",
             "The freed slot goes to s5."],
            first, ["created", "creating", "creating", "waiting"], 2,
            [1, 0, 0, 0], [0, 0, 0, 0], 0, save_in_flight=True),
        creation_frame(
            ["s4 is created while the save is in flight. Only one save is"
             " in flight, so its bit waits",
             "in the step. The freed slot goes to s6."],
            first, ["created", "created", "creating", "creating"], 2,
            [1, 1, 0, 0], [0, 0, 0, 0], 0, save_in_flight=True),
        creation_frame(
            ["The tablet answers with the saved state. The step still has"
             " a bit that is not saved,",
             "so it sends the state again with the new version."],
            first, ["created", "created", "creating", "creating"], 2,
            [1, 1, 0, 0], [1, 0, 0, 0], 1, save_in_flight=True),
        creation_frame(
            ["The create of s5 fails and the resize fails with it. The save"
             " that was in flight is still applied.",
             "The answer about s6 is never seen: the shard may exist, but"
             " its bit is not saved."],
            first, ["created", "created", "failed", "unknown"], 0,
            [1, 1, 0, 0], [1, 1, 0, 0], 2,
            result=("The resize fails. The filesystem still uses its old"
                    " shards.", False)),
        creation_frame(
            ["The retry reads the saved state. It has the target of the"
             " retry, so the saved bits",
             "are its own progress: s3 and s4 are skipped, s5 and s6 are"
             " created."],
            retry, ["skipped", "skipped", "creating", "creating"], 2,
            [1, 1, 0, 0], [1, 1, 0, 0], 2),
        creation_frame(
            ["s5 is created and saved. s6 is created, possibly for the"
             " second time, and keeps its slot",
             "until its devices are allocated."],
            retry, ["skipped", "skipped", "created", "devices"], 1,
            [1, 1, 1, 1], [1, 1, 1, 0], 3, save_in_flight=True),
        creation_frame(
            ["Every shard is created and every bit is saved. Only now the"
             " create step replies",
             "and the shards are configured."],
            retry, ["skipped", "skipped", "created", "created"], 0,
            [1, 1, 1, 1], [1, 1, 1, 1], 4,
            result=("The shards are created. Configure starts.", True)),
        creation_frame(
            ["A resize that plans other shards has another target. The"
             " saved creation is unfinished,",
             "so this resize is rejected before it changes anything."],
            "Instead of the retry: a resize that plans three shards",
            ["planned"] * 3, 0, [0, 0, 0, 0], [1, 1, 0, 0], 2,
            result=("E_INVALID_STATE: the unfinished shard creation has"
                    " another target.", False),
            target="shards [2, 5), config hash H2",
            names=["s3", "s4", "s5"],
            started=False),
    ]


################################################################################


def visibility(index, count):
    values = ["hidden"] * count
    values[index] = "visible"
    key_times = ["%.4f" % (i / count) for i in range(count)]
    return (
        '<animate attributeName="visibility" values="%s" keyTimes="%s" '
        'calcMode="discrete" dur="%.1fs" repeatCount="indefinite"/>' % (
            ";".join(values), ";".join(key_times), count * FRAME_SECONDS))


def render_item(item):
    kind = item[0]
    if kind == "rect":
        _, x, y, w, h, fill, stroke, dash = item
        extra = ""
        if dash:
            extra = ' stroke-dasharray="5,4"'
        return (
            '<rect x="%g" y="%g" width="%g" height="%g" rx="6" fill="%s" '
            'stroke="%s"%s/>' % (x, y, w, h, fill, stroke, extra))
    if kind == "text":
        _, x, y, s, cls, anchor, fill = item
        return (
            '<text x="%g" y="%g" class="%s" text-anchor="%s" fill="%s">%s'
            '</text>' % (x, y, cls, anchor, fill, escape(s)))
    _, points, dash = item
    extra = ""
    if dash:
        extra = ' stroke-dasharray="5,4"'
    return (
        '<polyline points="%s" fill="none" stroke="%s" stroke-width="2" '
        'marker-end="url(#arr)"%s/>' % (
            " ".join("%g,%g" % point for point in points), ARROW, extra))


def render_svg(frames, label):
    out = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" '
        'viewBox="0 0 %d %d" font-family="DejaVu Sans, Arial, sans-serif" '
        'role="img" aria-label="%s">' % (
            WIDTH, HEIGHT, WIDTH, HEIGHT, escape(label)),
        '<style>.h{font-size:20px;font-weight:bold} '
        '.b{font-size:14px;font-weight:bold} .n{font-size:13px} '
        '.s{font-size:11px}</style>',
        '<defs><marker id="arr" markerWidth="8" markerHeight="8" refX="7" '
        'refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="%s"/>'
        '</marker></defs>' % ARROW,
        '<rect width="%d" height="%d" fill="#fff"/>' % (WIDTH, HEIGHT),
    ]
    for i, frame in enumerate(frames):
        # Without animation support the first frame is shown.
        initial = "hidden"
        if i == 0:
            initial = "visible"
        out.append('<g visibility="%s">' % initial)
        out.append(visibility(i, len(frames)))
        out.extend(render_item(item) for item in frame.items)
        out.append('</g>')
    # A running progress bar of the loop.
    total = len(frames) * FRAME_SECONDS
    out.append(
        '<rect x="24" y="%d" width="%d" height="4" fill="#ddd"/>' % (
            HEIGHT - 18, WIDTH - 48))
    out.append(
        '<rect x="24" y="%d" width="0" height="4" fill="#d9480f">'
        '<animate attributeName="width" from="0" to="%d" dur="%.1fs" '
        'repeatCount="indefinite"/></rect>' % (
            HEIGHT - 18, WIDTH - 48, total))
    out.append('</svg>')
    return "\n".join(out) + "\n"


def render_png(frames, prefix):
    from PIL import Image, ImageDraw, ImageFont

    def font(cls):
        name = "DejaVuSans.ttf"
        if cls in BOLD:
            name = "DejaVuSans-Bold.ttf"
        return ImageFont.truetype(name, SIZES[cls])

    for i, frame in enumerate(frames):
        image = Image.new("RGB", (WIDTH, HEIGHT), "#fff")
        draw = ImageDraw.Draw(image)
        for item in frame.items:
            kind = item[0]
            if kind == "rect":
                _, x, y, w, h, fill, stroke, dash = item
                draw.rounded_rectangle(
                    (x, y, x + w, y + h), 6, fill=fill, outline=stroke)
            elif kind == "text":
                _, x, y, s, cls, anchor, fill = item
                anchors = {"start": "ls", "middle": "ms", "end": "rs"}
                draw.text((x, y), s, font=font(cls), fill=fill,
                          anchor=anchors[anchor])
                width = draw.textlength(s, font=font(cls))
                if anchor == "start" and x + width > WIDTH - 30:
                    print("too wide (%d): %s" % (x + width, s),
                          file=sys.stderr)
            else:
                _, points, dash = item
                draw.line(points, fill=ARROW, width=2)
                x2, y2 = points[-1]
                draw.ellipse((x2 - 4, y2 - 4, x2 + 4, y2 + 4), fill=ARROW)
        image.save("%s_%02d.png" % (prefix, i + 1))


DIAGRAMS = [
    ("resize_flow_steps", steps_frames,
     "The steps of a filestore resize"),
    ("resize_flow_shard_creation", creation_frames,
     "Shard creation with a request limit and saved state"),
]


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    for name, make_frames, label in DIAGRAMS:
        frames = make_frames()
        if len(sys.argv) == 3 and sys.argv[1] == "--png":
            render_png(frames, os.path.join(sys.argv[2], name))
            continue
        with open(os.path.join(here, name + ".svg"), "w") as out:
            out.write(render_svg(frames, label))


if __name__ == "__main__":
    main()
