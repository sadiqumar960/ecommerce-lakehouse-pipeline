
from PIL import Image, ImageDraw, ImageFont
from pathlib import Path
import math

# ============================================================
# REAL-TIME E-COMMERCE DATA LAKEHOUSE
# Optimised architecture animation
# ============================================================

WIDTH, HEIGHT = 1700, 1000
FINAL_SIZE = (1700, 1000)

SOURCE_OUTPUT = Path("docs/diagrams/ecommerce_pipeline_workflow.gif")
OUTPUT = Path("docs/diagrams/ecommerce_pipeline_workflow_optimized.gif")

FRAME_COUNT = 72
FRAME_DURATION = 70
TARGET_BYTES = 2_950_000

PALETTE_LEVELS = [256]

BG = "#0B1422"
PANEL = "#142338"
PANEL_ACTIVE = "#1B3550"
LINE = "#496987"
LINE_DIM = "#263B52"
WHITE = "#F2F6FC"
MUTED = "#9DB0C5"
CYAN = "#36CBEA"
AMBER = "#FFBE4A"
GREEN = "#43D69A"
VIOLET = "#A99BFF"

FONT_REGULAR = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
]

FONT_BOLD = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf",
]


def font(paths, size):
    for path in paths:
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


F_TITLE = font(FONT_BOLD, 34)
F_SUB = font(FONT_REGULAR, 17)
F_NODE = font(FONT_BOLD, 19)
F_DESC = font(FONT_REGULAR, 14)
F_SECTION = font(FONT_BOLD, 15)
F_FOOT = font(FONT_REGULAR, 13)


# ============================================================
# NODE GEOMETRY
# ============================================================

NODES = {
    "producer": (
        55, 300, 245, 112,
        "PYTHON EVENT GENERATOR",
        "Correlated order + payment events", CYAN
    ),
    "kafka": (
        365, 300, 245, 112,
        "APACHE KAFKA",
        "Orders + payments topics", CYAN
    ),
    "spark": (
        675, 300, 270, 112,
        "SPARK STREAMING",
        "Parse • validate • deduplicate", AMBER
    ),
    "bronze": (
        1050, 105, 250, 112,
        "BRONZE",
        "Raw Kafka event records", AMBER
    ),
    "silver_orders": (
        1050, 300, 250, 112,
        "SILVER ORDERS",
        "Validated and deduplicated", GREEN
    ),
    "silver_payments": (
        1050, 495, 250, 112,
        "SILVER PAYMENTS",
        "Validated and deduplicated", GREEN
    ),
    "gold": (
        1370, 495, 265, 112,
        "GOLD METRICS",
        "One-minute payment metrics", VIOLET
    ),
    "lakehouse": (
        55, 745, 330, 112,
        "PARQUET LAKEHOUSE",
        "Primary V2 output", CYAN
    ),
    "recovery": (
        465, 745, 330, 112,
        "V3 RECOVERY DATASET",
        "Separate replay / validation output", AMBER
    ),
    "airflow": (
        875, 745, 270, 112,
        "APACHE AIRFLOW",
        "Manual data-quality DAG", AMBER
    ),
    "report": (
        1225, 745, 265, 112,
        "QUALITY REPORT",
        "PyArrow validation results", GREEN
    ),
}


# ============================================================
# CONNECTIONS
# ============================================================

EDGES = [
    ("producer", "kafka",
     [(300, 356), (365, 356)], CYAN),

    ("kafka", "spark",
     [(610, 356), (675, 356)], CYAN),

    ("spark", "bronze",
     [(945, 330), (990, 330),
      (990, 161), (1050, 161)], AMBER),

    ("spark", "silver_orders",
     [(945, 356), (1050, 356)], GREEN),

    ("spark", "silver_payments",
     [(945, 382), (990, 382),
      (990, 551), (1050, 551)], GREEN),

    ("silver_payments", "gold",
     [(1300, 551), (1370, 551)], VIOLET),

    # Primary V2 lakehouse storage.
    ("bronze", "lakehouse",
     [(1050, 161), (1020, 161),
      (1020, 680), (220, 680),
      (220, 745)], AMBER),

    ("silver_orders", "lakehouse",
     [(1050, 356), (1000, 356),
      (1000, 700), (300, 700),
      (300, 745)], GREEN),

    ("silver_payments", "lakehouse",
     [(1050, 551), (980, 551),
      (980, 720), (350, 720),
      (350, 745)], GREEN),

    ("gold", "lakehouse",
     [(1500, 607), (1500, 700),
      (370, 700), (370, 745)], VIOLET),

    # Separate V3 replay/recovery output.
    ("spark", "recovery",
     [(810, 412), (810, 650),
      (630, 650), (630, 745)], AMBER),

    # Airflow validates V3 recovery data, not the primary V2 path.
    ("recovery", "airflow",
     [(795, 801), (875, 801)], AMBER),

    ("airflow", "report",
     [(1145, 801), (1225, 801)], GREEN),
]


# ============================================================
# DRAWING HELPERS
# ============================================================

def rounded_panel(draw, box, radius, fill, outline, width=2):
    draw.rounded_rectangle(
        box,
        radius=radius,
        fill=fill,
        outline=outline,
        width=width
    )


def draw_grid(draw):
    for x in range(30, WIDTH, 40):
        draw.line((x, 0, x, HEIGHT), fill="#101E30", width=1)

    for y in range(20, HEIGHT, 40):
        draw.line((0, y, WIDTH, y), fill="#101E30", width=1)


def path_length(points):
    return sum(
        math.hypot(b[0] - a[0], b[1] - a[1])
        for a, b in zip(points, points[1:])
    )


def point_on_path(points, distance):
    remaining = distance

    for a, b in zip(points, points[1:]):
        segment = math.hypot(
            b[0] - a[0],
            b[1] - a[1]
        )

        if segment == 0:
            continue

        if remaining <= segment:
            ratio = remaining / segment

            return (
                a[0] + (b[0] - a[0]) * ratio,
                a[1] + (b[1] - a[1]) * ratio
            )

        remaining -= segment

    return points[-1]


def draw_arrowhead(draw, points, color):
    a, b = points[-2], points[-1]

    angle = math.atan2(
        b[1] - a[1],
        b[0] - a[0]
    )

    size = 13

    left = (
        b[0] - size * math.cos(angle - 0.48),
        b[1] - size * math.sin(angle - 0.48)
    )

    right = (
        b[0] - size * math.cos(angle + 0.48),
        b[1] - size * math.sin(angle + 0.48)
    )

    draw.polygon([b, left, right], fill=color)


# ============================================================
# NODE RENDERING
# ============================================================

def draw_node(draw, name, active):
    x, y, w, h, title, subtitle, accent = NODES[name]

    fill = PANEL_ACTIVE if active else PANEL
    border = accent if active else "#35506C"
    border_width = 4 if active else 2

    if active:
        draw.rounded_rectangle(
            (x - 7, y - 7, x + w + 7, y + h + 7),
            radius=24,
            outline=accent,
            width=2
        )

    rounded_panel(
        draw,
        (x, y, x + w, y + h),
        18,
        fill,
        border,
        border_width
    )

    rounded_panel(
        draw,
        (x + 7, y + 7, x + w - 7, y + h - 7),
        13,
        fill,
        "#29425D",
        1
    )

    title_box = draw.textbbox((0, 0), title, font=F_NODE)
    title_width = title_box[2] - title_box[0]

    draw.text(
        (x + (w - title_width) / 2, y + 27),
        title,
        font=F_NODE,
        fill=accent
    )

    desc_box = draw.textbbox((0, 0), subtitle, font=F_DESC)
    desc_width = desc_box[2] - desc_box[0]

    draw.text(
        (x + (w - desc_width) / 2, y + 69),
        subtitle,
        font=F_DESC,
        fill=MUTED
    )


# ============================================================
# ANIMATED PARTICLES
# ============================================================

def draw_edge(draw, points, color, phase, edge_index):
    draw.line(
        points,
        fill=LINE_DIM,
        width=5,
        joint="curve"
    )

    draw.line(
        points,
        fill=LINE,
        width=2,
        joint="curve"
    )

    draw_arrowhead(draw, points, LINE)

    total = path_length(points)

    if total <= 0:
        return

    for particle in range(2):
        position = (
            phase * 0.72
            + particle * 0.5
            + edge_index * 0.11
        ) % 1.0

        px, py = point_on_path(points, position * total)

        r = 7

        draw.ellipse(
            (px-r-3, py-r-3, px+r+3, py+r+3),
            fill="#263F57"
        )

        draw.ellipse(
            (px-r, py-r, px+r, py+r),
            fill=color
        )

        draw.ellipse(
            (px-3, py-3, px+3, py+3),
            fill=WHITE
        )


# ============================================================
# FRAME GENERATION
# ============================================================

def make_frame(frame_index):
    image = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(image)

    draw_grid(draw)

    draw.text(
        (55, 38),
        "REAL-TIME E-COMMERCE DATA PIPELINE",
        font=F_TITLE,
        fill=WHITE
    )

    draw.text(
        (57, 88),
        "Event ingestion • streaming transformation • lakehouse quality validation",
        font=F_SUB,
        fill=MUTED
    )

    draw.line(
        (55, 126, WIDTH - 55, 126),
        fill="#304B67",
        width=2
    )

    draw.text(
        (55, 245),
        "STREAMING DATA PATH",
        font=F_SECTION,
        fill=CYAN
    )

    draw.text(
        (55, 690),
        "STORAGE & QUALITY VALIDATION",
        font=F_SECTION,
        fill=AMBER
    )

    draw.text(
        (1050, 72),
        "LAKEHOUSE LAYERS",
        font=F_SECTION,
        fill=MUTED
    )

    phase = (frame_index / FRAME_COUNT) % 1.0

    for index, (_, _, points, color) in enumerate(EDGES):
        draw_edge(draw, points, color, phase, index)

    focus_sequence = list(NODES.keys())

    active_node = focus_sequence[
        (frame_index // 7) % len(focus_sequence)
    ]

    for name in NODES:
        draw_node(draw, name, name == active_node)

    legend_y = 920

    draw.ellipse(
        (58, legend_y, 72, legend_y + 14),
        fill=CYAN
    )

    draw.text(
        (82, legend_y - 2),
        "STREAMING FLOW",
        font=F_FOOT,
        fill=MUTED
    )

    draw.ellipse(
        (260, legend_y, 274, legend_y + 14),
        fill=AMBER
    )

    draw.text(
        (284, legend_y - 2),
        "LAKEHOUSE / RECOVERY",
        font=F_FOOT,
        fill=MUTED
    )

    draw.ellipse(
        (590, legend_y, 604, legend_y + 14),
        fill=GREEN
    )

    draw.text(
        (614, legend_y - 2),
        "DATA QUALITY",
        font=F_FOOT,
        fill=MUTED
    )

    draw.text(
        (WIDTH - 440, legend_y - 2),
        "LOCAL IMPLEMENTATION • V3 QUALITY DATASET",
        font=F_FOOT,
        fill=MUTED
    )

    return image


# ============================================================
# SHARED PALETTE
# ============================================================

def build_shared_palette(frames, colors):
    sample_width = 170
    sample_height = 100

    montage = Image.new(
        "RGB",
        (sample_width, sample_height * len(frames))
    )

    for index, frame in enumerate(frames):
        sample = frame.resize(
            (sample_width, sample_height),
            Image.Resampling.LANCZOS
        )

        montage.paste(
            sample,
            (0, index * sample_height)
        )

    return montage.quantize(
        colors=colors,
        method=Image.Quantize.MEDIANCUT,
        dither=Image.Dither.NONE
    )


# ============================================================
# GIF OPTIMISATION
# ============================================================

def export_optimised_gif(frames):
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)

    # Resize once, rather than once per palette attempt.
    resized_frames = [
        frame.resize(
            FINAL_SIZE,
            Image.Resampling.LANCZOS
        )
        for frame in frames
    ]

    best_size = None
    best_palette = None

    for colors in PALETTE_LEVELS:
        print(f"Optimising with {colors} colours...")

        palette = build_shared_palette(
            resized_frames,
            colors
        )

        optimised_frames = [
            frame.quantize(
                palette=palette,
                dither=Image.Dither.NONE
            )
            for frame in resized_frames
        ]

        optimised_frames[0].save(
            OUTPUT,
            save_all=True,
            append_images=optimised_frames[1:],
            duration=FRAME_DURATION,
            loop=0,
            optimize=True,
            disposal=1
        )

        file_size = OUTPUT.stat().st_size

        if best_size is None or file_size < best_size:
            best_size = file_size
            best_palette = colors

        print(
            f"Current size: {file_size / 1_000_000:.3f} MB"
        )

        if file_size <= TARGET_BYTES:
            print("\nSUCCESS!")
            print(f"Output: {OUTPUT}")
            print(f"Frames: {FRAME_COUNT}")
            print(f"Resolution: {FINAL_SIZE[0]}x{FINAL_SIZE[1]}")
            print(
                f"Animation: {FRAME_COUNT * FRAME_DURATION / 1000:.2f} seconds"
            )
            print(f"Palette: {colors} colours")
            print(f"Final size: {file_size / 1_000_000:.3f} MB")
            return

    print("\nTarget not reached.")

    print(
        f"Smallest attempted output: {best_size / 1_000_000:.3f} MB "
        f"using {best_palette} colours."
    )

    print(f"Output retained at: {OUTPUT}")


# ============================================================
# MAIN
# ============================================================

def main():
    print("Generating animation frames...")

    frames = [
        make_frame(i)
        for i in range(FRAME_COUNT)
    ]

    print("Starting GIF optimisation...")

    export_optimised_gif(frames)


if __name__ == "__main__":
    main()
