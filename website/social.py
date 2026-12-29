"""
The picture a chat or a social network shows for a link to the site: the landing page's
headline, and its crab standing on a pipeline. Drawn with the site's fonts and the app's crab,
so nobody has to redraw it when they change.
"""
import re
from pathlib import Path
from typing import List, Tuple

from PIL import Image, ImageDraw, ImageFont

WIDTH, HEIGHT = 1200, 630
EDGE = 64
GROUND = HEIGHT - 28
PIXEL = 23  # of the crab
# The dark theme of assets/css/base.css.
BACKGROUND, RAISED, TEXT, SOFT = '#18181c', '#292a2f', '#f5f5f7', '#adb1bc'
BLUE, VIOLET, YELLOW, BRAND = '#4877ff', '#7d55ec', '#ffcc19', '#e88b61'
MOON, STAR = '#2f3c78', '#5167bd'
HEADLINE = [
    ('Load in ', 'SQL', BLUE, ','), ('clean in ', 'Rust', VIOLET, ','),
    ('score in ', 'Python', VIOLET, ','), ('chart in ', 'R', YELLOW, '.'),
]
STARS = [(-5, -4), (2, -5), (12, -5), (18, -3), (-4, 3), (18, 5)]


def font(fonts: Path, name: str, size: int, weight: int) -> ImageFont.FreeTypeFont:
    loaded = ImageFont.truetype(str(fonts / name), size)
    loaded.set_variation_by_axes([weight])
    return loaded


def squares(path: str) -> List[Tuple[float, float, float, float]]:
    """The rectangles of a path of the crab: each is M x y h width v height."""
    return [
        (float(x), float(y), float(width), float(height))
        for x, y, width, height in re.findall(
            r'M(-?[\d.]+) (-?[\d.]+)h([\d.]+)v([\d.]+)h-[\d.]+z', path)
    ]


def mark(logo: Path, height: int) -> Image.Image:
    """The M of the logo, with its gradient."""
    source = logo.read_text()
    scale = 4 * height / 14
    shape = Image.new('L', (round(20 * scale), round(14 * scale)))
    for attributes in re.findall(r'<path ([^>]+)/>', source):
        points: List[Tuple[float, float]] = []
        x = y = 0.0
        for command, values in re.findall(
                r'([MLHV])([-\d. ]*)', re.search(r'\bd="([^"]+)"', attributes).group(1)):
            numbers = [float(value) for value in values.split()]
            x = numbers[0] if command != 'V' else x
            y = numbers[-1] if command != 'H' else y
            points.append((x * scale, y * scale))
        opacity = re.search(r'opacity="([\d.]+)"', attributes)
        solid = float(opacity.group(1)) if opacity else 1
        ImageDraw.Draw(shape).polygon(points, fill=round(255 * solid))
    start, end = ((125, 85, 236), (42, 178, 254))
    colors = Image.new('RGB', shape.size)
    pen = ImageDraw.Draw(colors)
    for column in range(shape.width):
        at = max(0.0, (column / shape.width - 0.28) / 0.72)
        pen.line([(column, 0), (column, shape.height)],
                 fill=tuple(round(a + (b - a) * at) for a, b in zip(start, end)))
    colors.putalpha(shape)
    return colors.resize((round(shape.width / 4), round(shape.height / 4)), Image.LANCZOS)


def draw(target: Path, fonts: Path, logo: Path, crab: List[Tuple[str, str]]) -> None:
    """crab: a path and its color for each part, the moon first with no color."""
    picture = Image.new('RGB', (WIDTH, HEIGHT), BACKGROUND)
    pen = ImageDraw.Draw(picture)

    sign = mark(logo, 34)
    picture.paste(sign, (EDGE, 58), sign)
    name = font(fonts, 'atkinson.woff2', 46, 700)
    at = EDGE + sign.width + 14
    pen.text((at, 92), 'Mage', TEXT, name, 'ls')
    pen.text((at + pen.textlength('Mage', name), 92), 'ML', BRAND, name, 'ls')

    words, code = font(fonts, 'alkatra.woff2', 84, 600), font(fonts, 'fira-code.woff2', 66, 500)
    baseline = 212
    for before, language, color, after in HEADLINE:
        x = EDGE + pen.textlength(before, words)
        pen.text((EDGE, baseline), before, TEXT, words, 'ls')
        width = pen.textlength(language, code) + 36
        box = (x, baseline - 62, x + width, baseline + 20)
        pen.rounded_rectangle(box, 12, color)
        pen.rounded_rectangle((box[0], box[1], box[2], box[3] - 6), 10, RAISED)
        pen.text((x + 18, baseline), language, TEXT, code, 'ls')
        pen.text((x + width + 3, baseline), after, TEXT, words, 'ls')
        baseline += 102

    left, top = WIDTH - EDGE - 17 * PIXEL, GROUND - 16 * PIXEL
    for x, y in STARS:
        pen.rectangle((left + x * PIXEL, top + y * PIXEL,
                       left + (x + 1) * PIXEL - 1, top + (y + 1) * PIXEL - 1), STAR)
    for path, color in crab:
        for x, y, width, height in squares(path):
            pen.rectangle((left + x * PIXEL, top + y * PIXEL, left + (x + width) * PIXEL - 1,
                           min(GROUND, top + (y + height) * PIXEL) - 1), color or MOON)

    # What it stands on: the five blocks of the page's pipeline.
    step = WIDTH / 5
    for index, color in enumerate((BLUE, VIOLET, VIOLET, VIOLET, YELLOW)):
        pen.rectangle((index * step, GROUND, (index + 1) * step - (0 if index == 4 else 7), HEIGHT),
                      color)
    picture.save(target, optimize=True)
