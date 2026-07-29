#!/usr/bin/env python3
"""Generate the PWA icon set in web/icons/.

Pure stdlib on purpose: no Pillow, no rsvg, nothing to install. Shapes are
drawn analytically and 3x supersampled for antialiasing, then written as
8-bit RGB PNGs.

    python3 scripts/gen-icons.py           # write web/icons/*.png
    python3 scripts/gen-icons.py --check   # verify the committed PNGs match

`--check` compares decoded pixels rather than file bytes: DEFLATE output is not
guaranteed identical across zlib versions, so a byte comparison would fail on a
runner whose zlib differs from the machine that generated the icons.

Regenerate only when the mark changes; the PNGs are committed.
"""

from __future__ import annotations

import struct
import sys
import zlib
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "web" / "icons"

BG = (0x0B, 0x0F, 0x14)
BAR = (0x34, 0xD3, 0x99)
ALERT = (0xF5, 0x9E, 0x0B)
SS = 3  # supersample factor


def rounded_rect(x: float, y: float, w: float, h: float, r: float):
    """Coverage test for an axis-aligned rounded rectangle."""

    def inside(px: float, py: float) -> bool:
        if not (x <= px <= x + w and y <= py <= y + h):
            return False
        cx = min(max(px, x + r), x + w - r)
        cy = min(max(py, y + r), y + h - r)
        return (px - cx) ** 2 + (py - cy) ** 2 <= r * r

    return inside


def circle(cx: float, cy: float, r: float):
    def inside(px: float, py: float) -> bool:
        return (px - cx) ** 2 + (py - cy) ** 2 <= r * r

    return inside


def render(size: int, maskable: bool) -> list[bytes]:
    """The mark: three ascending bars (a rising signal) plus an alert dot.

    `maskable` keeps the glyph inside the 80% safe zone and fills the whole
    canvas with background, since the launcher may crop to a circle.
    """
    s = float(size)
    shapes: list[tuple[callable, tuple[int, int, int]]] = []

    if maskable:
        shapes.append((lambda px, py: True, BG))
        scale, pad = 0.62, 0.19 * s
    else:
        shapes.append((rounded_rect(0, 0, s, s, 0.18 * s), BG))
        scale, pad = 0.76, 0.12 * s

    # Bar geometry inside the glyph box.
    box = s * scale
    bar_w = box * 0.20
    gap = (box - 3 * bar_w) / 2.0
    heights = (0.38, 0.66, 1.0)
    radius = bar_w * 0.28
    for i, frac in enumerate(heights):
        bx = pad + i * (bar_w + gap)
        bh = box * frac
        by = pad + box - bh
        shapes.append((rounded_rect(bx, by, bar_w, bh, radius), BAR))

    # Alert dot, top-right of the tallest bar.
    dot_r = bar_w * 0.46
    dot_cx = pad + 2 * (bar_w + gap) + bar_w - dot_r * 0.15
    dot_cy = pad + box * (1.0 - heights[2]) + dot_r * 0.30
    shapes.append((circle(dot_cx, dot_cy, dot_r), ALERT))

    rows = []
    step = 1.0 / SS
    offsets = [(i + 0.5) * step for i in range(SS)]
    for y in range(size):
        row = bytearray()
        for x in range(size):
            acc = [0, 0, 0]
            for dy in offsets:
                py = y + dy
                for dx in offsets:
                    px = x + dx
                    # Later shapes paint over earlier ones.
                    color = (0, 0, 0)
                    for hit, c in shapes:
                        if hit(px, py):
                            color = c
                    acc[0] += color[0]
                    acc[1] += color[1]
                    acc[2] += color[2]
            n = SS * SS
            row += bytes((acc[0] // n, acc[1] // n, acc[2] // n))
        rows.append(bytes(row))
    return rows


def png(width: int, height: int, rows: list[bytes]) -> bytes:
    raw = b"".join(b"\x00" + r for r in rows)  # filter type 0 per scanline

    def chunk(tag: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data))
            + tag
            + data
            + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
        )

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", zlib.compress(raw, 9))
        + chunk(b"IEND", b"")
    )


def decode_rows(data: bytes) -> tuple[int, int, list[bytes]]:
    """Read back an 8-bit RGB, filter-0 PNG of the kind this script writes."""
    if data[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError("not a PNG")
    pos = 8
    width = height = 0
    idat = b""
    while pos < len(data):
        (length,) = struct.unpack(">I", data[pos : pos + 4])
        tag = data[pos + 4 : pos + 8]
        payload = data[pos + 8 : pos + 8 + length]
        if tag == b"IHDR":
            width, height, depth, color, *_ = struct.unpack(">IIBBBBB", payload)
            if (depth, color) != (8, 2):
                raise ValueError(f"unexpected PNG format: depth={depth} color={color}")
        elif tag == b"IDAT":
            idat += payload
        pos += 12 + length
    raw = zlib.decompress(idat)
    stride = width * 3 + 1
    rows = [raw[i * stride + 1 : (i + 1) * stride] for i in range(height)]
    return width, height, rows


TARGETS = [
    ("icon-192.png", 192, False),
    ("icon-512.png", 512, False),
    ("icon-maskable-512.png", 512, True),
    ("apple-touch-icon.png", 180, True),
]


def main() -> None:
    check = "--check" in sys.argv[1:]
    OUT.mkdir(parents=True, exist_ok=True)
    stale: list[str] = []

    for name, size, maskable in TARGETS:
        path = OUT / name
        rows = render(size, maskable)
        label = f"{path.relative_to(OUT.parent.parent)}  {size}x{size}"
        if not check:
            path.write_bytes(png(size, size, rows))
            print(label)
            continue
        try:
            width, height, committed = decode_rows(path.read_bytes())
        except (OSError, ValueError) as err:
            stale.append(f"{name}: {err}")
            continue
        if (width, height, committed) != (size, size, rows):
            stale.append(f"{name}: committed pixels differ from the generator")
        else:
            print(f"ok    {label}")

    if stale:
        for line in stale:
            print(f"FAIL  {line}", file=sys.stderr)
        print("\nrun: python3 scripts/gen-icons.py  and commit web/icons", file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
