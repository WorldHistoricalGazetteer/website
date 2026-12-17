#!/usr/bin/env python3
"""Render the WHG logo with its name in Raleway, beside and beneath (needs Pillow and rsvg-convert)."""
import io
import subprocess
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw, ImageFont

STATIC = Path(__file__).resolve().parent.parent / 'whg' / 'static'
IMAGES = STATIC / 'images'
FONT = str(STATIC / 'fonts' / 'Raleway' / 'Raleway-SemiBold.ttf')
BLUE = (0, 64, 128, 255)  # the logo's own blue
PAD = 24


def mark():
    # The SVG wraps a 501px-wide bitmap: render at 600px (its native scale) and trim.
    png = subprocess.run(['rsvg-convert', '-w', '600', str(IMAGES / 'whg_logo.svg')],
                         check=True, capture_output=True).stdout
    im = Image.open(io.BytesIO(png)).convert('RGBA')
    return im.crop(im.getbbox())


def cut_out(im):
    """Make the logo's white fill see-through: whiteness (the red channel, 0 in the blue) becomes alpha."""
    r, _, _, a = im.split()
    ink = r.point(lambda v: min(255, round((255 - v) * 255 / 225)))
    out = Image.new('RGBA', im.size, BLUE)
    out.putalpha(ImageChops.multiply(a, ink))
    return out


def text(lines, size, gap):
    """Centred lines, trimmed to their ink."""
    font = ImageFont.truetype(FONT, size)
    widths = [int(font.getlength(line)) for line in lines]
    step = size + gap
    im = Image.new('RGBA', (max(widths) + 2 * size, step * len(lines) + size))
    draw = ImageDraw.Draw(im)
    for i, line in enumerate(lines):
        draw.text((im.width / 2, size + i * step), line, font=font, fill=BLUE, anchor='ms')
    return im.crop(im.getbbox())


def save(name, size, placed):
    canvas = Image.new('RGBA', (size[0] + 2 * PAD, size[1] + 2 * PAD))
    for im, (x, y) in placed:
        canvas.alpha_composite(im, (x + PAD, y + PAD))
    canvas.save(IMAGES / name, optimize=True)
    print(name, canvas.size)


for suffix, logo in (('', mark()), ('_clear', cut_out(mark()))):
    name = text(['World Historical Gazetteer'], 130, 0)
    gap = 56
    h = max(logo.height, name.height)
    save(f'whg_logo_name_beside{suffix}.png', (logo.width + gap + name.width, h),
         [(logo, (0, (h - logo.height) // 2)), (name, (logo.width + gap, (h - name.height) // 2))])

    name = text(['World Historical', 'Gazetteer'], 90, 20)
    gap = 40
    w = max(logo.width, name.width)
    save(f'whg_logo_name_beneath{suffix}.png', (w, logo.height + gap + name.height),
         [(logo, ((w - logo.width) // 2, 0)), (name, ((w - name.width) // 2, logo.height + gap))])
