"""Generates one distinct illustrated SVG per cake (swap for real photos later)."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
CAKE_IMAGES_DIR = PROJECT_ROOT / "static" / "images" / "cakes"
CAKE_IMAGES_DIR.mkdir(parents=True, exist_ok=True)

# slug: (bg1, bg2, sponge, cream, drip/top colour, topping kind)
CAKES = {
    "chocolate-truffle": ("#3a1a22", "#702B3B", "#4a2418", "#6b3a28", "#2b130d", "choc"),
    "red-velvet": ("#702B3B", "#D9A0A7", "#a8283c", "#fff4ee", "#fff4ee", "crumb"),
    "strawberry-cake": ("#f3c1c8", "#fbe3e6", "#f8cdd3", "#fff7f4", "#e0405a", "strawberry"),
    "vanilla-cake": ("#f4e9dd", "#fff8f0", "#f2dfb5", "#fffdf7", "#e9d6a6", "sprinkle"),
    "black-forest": ("#2b1a1f", "#5a2a36", "#3b2019", "#fdf6ee", "#c0182f", "cherry"),
    "blueberry-cake": ("#cfd3ee", "#ece9f8", "#e8e2f4", "#fffaf8", "#3b4a9c", "blueberry"),
    "pineapple-cake": ("#fbe7a1", "#fff5cf", "#f9e7a8", "#fffdf2", "#f2b81c", "pineapple"),
    "butterscotch-cake": ("#e8b86a", "#f7dba3", "#d99a45", "#f6e2b8", "#b9702a", "nuts"),
    "oreo-chocolate-cake": ("#2a2024", "#554249", "#2d1a16", "#efe6df", "#1a1112", "oreo"),
    "mango-cream-cake": ("#ffd36b", "#ffecb3", "#ffc94d", "#fff6dc", "#f59a1b", "mango"),
}


def topping(kind, cx, top, accent):
    s = ""
    if kind == "choc":
        for i, dx in enumerate((-70, -25, 20, 65)):
            s += f'<path d="M{cx+dx-14} {top-4} q14 -34 28 0 z" fill="#1d0c08"/>'
        s += f'<circle cx="{cx}" cy="{top-18}" r="16" fill="#8b1d2e"/><circle cx="{cx-5}" cy="{top-23}" r="4" fill="#fff" opacity=".35"/>'
    elif kind == "crumb":
        for dx in range(-90, 100, 18):
            s += f'<circle cx="{cx+dx}" cy="{top-6}" r="7" fill="#a8283c"/>'
        s += f'<path d="M{cx-12} {top-12} q12 -30 24 0 q-12 10 -24 0z" fill="#d9304a"/>'
    elif kind == "strawberry":
        for dx in (-70, -25, 25, 70):
            s += f'<path d="M{cx+dx} {top-4} c-18 -4 -20 -30 0 -36 c20 6 18 32 0 36z" fill="#e0304c"/><path d="M{cx+dx-8} {top-38} l8 -8 l8 8z" fill="#3a8a3f"/>'
    elif kind == "sprinkle":
        cols = ["#D9A0A7", "#702B3B", "#f2b81c", "#7bb7a1"]
        for i in range(30):
            x = cx - 100 + (i * 37) % 200
            y = top + 6 + (i * 13) % 40
            s += f'<rect x="{x}" y="{y}" width="9" height="3" rx="1.5" fill="{cols[i%4]}" transform="rotate({i*47%180} {x} {y})"/>'
        s += f'<path d="M{cx-4} {top-4} v-36 M{cx+14} {top-4} v-28" stroke="#702B3B" stroke-width="3"/><ellipse cx="{cx-4}" cy="{top-44}" rx="5" ry="8" fill="#f2b81c"/><ellipse cx="{cx+14}" cy="{top-34}" rx="5" ry="8" fill="#f2b81c"/>'
    elif kind == "cherry":
        for dx in (-60, 0, 60):
            s += f'<path d="M{cx+dx} {top-14} q8 -26 20 -30" stroke="#3a6b2b" stroke-width="3" fill="none"/><circle cx="{cx+dx}" cy="{top-12}" r="14" fill="#c0182f"/><circle cx="{cx+dx-4}" cy="{top-17}" r="4" fill="#fff" opacity=".4"/>'
        for dx in range(-90, 100, 14):
            s += f'<path d="M{cx+dx} {top+2} q4 -10 8 0z" fill="#2b130d"/>'
    elif kind == "blueberry":
        for i, (dx, dy) in enumerate([(-70, 0), (-40, -10), (-10, 2), (25, -8), (55, 0), (80, -6), (10, -22), (-25, -24)]):
            s += f'<circle cx="{cx+dx}" cy="{top+dy-6}" r="11" fill="{accent}"/><circle cx="{cx+dx}" cy="{top+dy-12}" r="3" fill="#1e2763"/>'
    elif kind == "pineapple":
        for dx in (-70, -23, 24, 71):
            s += f'<circle cx="{cx+dx}" cy="{top-10}" r="18" fill="{accent}"/><circle cx="{cx+dx}" cy="{top-10}" r="8" fill="#fff5cf"/><circle cx="{cx+dx}" cy="{top-10}" r="18" fill="none" stroke="#c98d0a" stroke-width="2"/>'
        s += f'<circle cx="{cx}" cy="{top-12}" r="9" fill="#d3162b"/>'
    elif kind == "nuts":
        for i, dx in enumerate(range(-90, 100, 20)):
            s += f'<ellipse cx="{cx+dx}" cy="{top-6}" rx="9" ry="6" fill="#8a4b17" transform="rotate({i*30%60-30} {cx+dx} {top-6})"/>'
        s += f'<path d="M{cx-60} {top+4} v40 q0 12 12 0 v-34 M{cx+10} {top+4} v52 q0 12 12 0 v-46 M{cx+60} {top+4} v30 q0 12 12 0 v-24" fill="{accent}"/>'
    elif kind == "oreo":
        for dx in (-65, 0, 65):
            s += f'<circle cx="{cx+dx}" cy="{top-12}" r="20" fill="#1a1112"/><circle cx="{cx+dx}" cy="{top-12}" r="12" fill="#efe6df" opacity=".9"/><circle cx="{cx+dx}" cy="{top-12}" r="20" fill="none" stroke="#000" stroke-width="2"/>'
    elif kind == "mango":
        for dx in (-70, -28, 14, 56):
            s += f'<path d="M{cx+dx} {top-4} q18 -38 36 0 q-18 12 -36 0z" fill="{accent}"/><path d="M{cx+dx+6} {top-8} q12 -22 24 0" stroke="#fff" opacity=".4" fill="none" stroke-width="2"/>'
        s += f'<path d="M{cx-4} {top-30} q10 -16 22 -4 q-8 14 -22 4z" fill="#3a8a3f"/>'
    return s


for slug, (b1, b2, sponge, cream, accent, kind) in CAKES.items():
    cx, top = 200, 170
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 400" role="img" aria-label="{slug.replace('-', ' ')}">
<defs><linearGradient id="bg" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="{b1}"/><stop offset="1" stop-color="{b2}"/></linearGradient>
<linearGradient id="sh" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#000" stop-opacity=".18"/><stop offset=".35" stop-color="#fff" stop-opacity=".12"/><stop offset="1" stop-color="#000" stop-opacity=".22"/></linearGradient></defs>
<rect width="400" height="400" fill="url(#bg)"/>
<circle cx="70" cy="60" r="90" fill="#fff" opacity=".07"/><circle cx="350" cy="340" r="110" fill="#fff" opacity=".07"/>
<ellipse cx="{cx}" cy="318" rx="165" ry="22" fill="#000" opacity=".25"/>
<ellipse cx="{cx}" cy="306" rx="170" ry="24" fill="#f4e9dd"/><ellipse cx="{cx}" cy="300" rx="170" ry="22" fill="#fff8f0"/>
<path d="M{cx-115} {top+20} v100 a115 22 0 0 0 230 0 v-100z" fill="{sponge}"/>
<path d="M{cx-115} {top+78} h230 v14 h-230z" fill="{cream}"/>
<path d="M{cx-115} {top+20} v100 a115 22 0 0 0 230 0 v-100z" fill="url(#sh)"/>
<ellipse cx="{cx}" cy="{top+20}" rx="115" ry="26" fill="{cream}"/>
<path d="M{cx-115} {top+20} a115 26 0 0 1 230 0 v10 q-10 22 -20 0 q-12 28 -24 0 q-14 30 -26 0 q-10 20 -22 0 q-14 26 -28 0 q-12 22 -24 0 q-12 18 -22 0 q-10 14 -64 0z" fill="{cream}"/>
{topping(kind, cx, top + 14, accent)}
<text x="200" y="378" text-anchor="middle" font-family="Georgia,serif" font-style="italic" font-size="20" fill="#fff" opacity=".85">Bake &amp; Bliss</text>
</svg>'''
    (CAKE_IMAGES_DIR / f"{slug}.svg").write_text(svg, encoding="utf-8")

# Hero cake: tall berry drip cake
hero = '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 600 600" role="img" aria-label="Berry chocolate drip cake">
<defs><radialGradient id="g" cx=".5" cy=".4" r=".7"><stop offset="0" stop-color="#9c3a4d"/><stop offset="1" stop-color="#4a1522"/></radialGradient>
<linearGradient id="sh" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#000" stop-opacity=".15"/><stop offset=".4" stop-color="#fff" stop-opacity=".15"/><stop offset="1" stop-color="#000" stop-opacity=".2"/></linearGradient></defs>
<rect width="600" height="600" fill="url(#g)"/>
<g fill="#fff" opacity=".9"><circle cx="90" cy="110" r="4"/><circle cx="120" cy="90" r="3"/><circle cx="70" cy="140" r="3"/><circle cx="150" cy="120" r="4"/></g>
<rect x="70" y="190" width="14" height="200" rx="6" fill="#b08a57"/><path d="M60 190 h34 l-6 -40 h-22z" fill="#c9a36a"/>
<ellipse cx="300" cy="500" rx="270" ry="44" fill="#000" opacity=".3"/>
<ellipse cx="300" cy="480" rx="270" ry="46" fill="#a8703f"/><ellipse cx="300" cy="470" rx="270" ry="44" fill="#c58a52"/>
<path d="M150 260 v190 a150 30 0 0 0 300 0 v-190z" fill="#f2d6b3"/>
<path d="M150 260 v190 a150 30 0 0 0 300 0 v-190z" fill="url(#sh)"/>
<path d="M150 410 v40 a150 30 0 0 0 300 0 v-40z" fill="#a8283c"/>
<ellipse cx="300" cy="260" rx="150" ry="34" fill="#4a2418"/>
<path d="M150 260 a150 34 0 0 1 300 0 v22 q-8 50 -20 0 q-10 70 -26 0 q-10 40 -22 0 q-12 90 -30 0 q-10 50 -24 0 q-12 60 -28 0 q-10 40 -26 0 q-10 70 -30 0 q-20 30 -44 0z" fill="#4a2418"/>
<path d="M170 258 q130 -36 260 0" stroke="#fff" opacity=".25" stroke-width="4" fill="none"/>
<g><path d="M300 215 c-44 -6 -52 -70 0 -86 c52 16 44 80 0 86z" fill="#d9304a"/><path d="M280 140 l20 -26 l20 26z" fill="#3a8a3f"/>
<circle cx="230" cy="240" r="24" fill="#c2203f"/><circle cx="370" cy="236" r="26" fill="#c2203f"/><circle cx="330" cy="248" r="16" fill="#2b3a8a"/><circle cx="262" cy="250" r="15" fill="#2b3a8a"/>
<g fill="#fff"><circle cx="205" cy="212" r="5"/><circle cx="395" cy="208" r="5"/><circle cx="300" cy="122" r="5"/><circle cx="270" cy="200" r="4"/></g></g>
<circle cx="500" cy="470" r="24" fill="#c2203f"/><circle cx="540" cy="450" r="16" fill="#2b3a8a"/>
</svg>'''
(PROJECT_ROOT / "static" / "images" / "hero-cake.svg").write_text(hero, encoding="utf-8")
print("ok", len(CAKES) + 1)
