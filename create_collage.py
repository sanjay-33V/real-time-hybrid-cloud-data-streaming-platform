from PIL import Image, ImageDraw, ImageFont
from pathlib import Path

folder = Path("docs/monitoring/screenshots")

files = [
    ("MICROSERVICES HEALTH MONITORING", "health-monitoring.png"),
    ("CENTRALIZED LOGGING DASHBOARD", "centralized-logs.png"),
    ("GRAFANA ALERT MONITORING", "alert-monitoring.png"),
]

background = "#f1f5f9"
header_color = "#14213d"
padding = 40
gap = 35
header_height = 65
target_width = 1400

images = []

for title, filename in files:
    path = folder / filename
    if not path.exists():
        raise FileNotFoundError(f"Missing screenshot: {path}")

    img = Image.open(path).convert("RGB")
    new_height = round(img.height * target_width / img.width)
    img = img.resize((target_width, new_height), Image.Resampling.LANCZOS)
    images.append((title, img))

total_height = padding * 2 + sum(
    header_height + img.height for _, img in images
) + gap * (len(images) - 1)

collage = Image.new(
    "RGB",
    (target_width + padding * 2, total_height),
    background
)

draw = ImageDraw.Draw(collage)
font = ImageFont.truetype(
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 28
)

y = padding

for title, img in images:
    draw.text((padding, y), title, fill=header_color, font=font)
    y += header_height
    collage.paste(img, (padding, y))
    y += img.height + gap

output = folder / "grafana-monitoring-collage.png"
collage.save(output, optimize=True)

print(f"Collage created: {output}")
print(f"Image dimensions: {collage.width} x {collage.height}")
print(f"File size: {output.stat().st_size / 1024:.1f} KB")
