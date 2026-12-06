# THE REAL BUILDINGS: what each NBA arena does differently from bowl.py's
# made-up one, read by bowl.py when it is run with ARENA=<key> (and written
# to public/img/arena/bowl-<key>.bin - see bowlData.ts ARENA_BOWLS for which
# team plays in which). Anything left out is as the made-up bowl has it.
#
#   LR, RD, LRISE: the lower bowl's rows, how deep each is (ft), and how
#     much each rises over the one below (ft: the first, and how much more
#     each row on).
#   UR, URD, URISE: the same for the upper deck.
#   SEAT: the seats' color (the bake's; the game's is arenaSpec.ts).
#   ROOF_GAP: from the upper deck's top row up to the roof's deck (ft).
#   CEILING: "vaults" - between the trusses, the roof's underside in grey
#     acoustic vaults (VAULTS a bay, each VAULT_RISE ft from its foot to its
#     crown; CEIL: their color).
#   WALL: "plain" - no LED screens round the floor, a plain dark wall.
#   RC: how round the stands' front is at the corners (ft).
#   ENDS: floor seats behind the baskets - the stands' front moved back
#     (see bowl.py FLOOR SEATS).
#   BOXES: the suite levels as open boxes, a column between each, the
#     first level's front a solid wall (BOX_FRONT, COLUMN: their colors);
#     the second's slab - the upper deck's front - trimmed in GREEN.
#   TOP: "rafters" - behind the upper deck's last row a standing bar along
#     a rail, its back wall's PILASTERs; over it, cantilevered out over the
#     last rows, a level of glass-fronted rooms with a row of benches out in
#     front of them, under a canopy of SLATS with a TAN_EDGE (see bowl.py).

# The seats of the neutral copies (see school-* below), the game's as well
# (arenaSpec.ts NEUTRAL_SEAT).
NEUTRAL_SEAT = "#3d4048"

ARENAS = {
    # TD Garden, Boston (1995-): the Loge all round (16-26 rows), the club
    # and suite levels (5 and 6) each fronted by a ribbon board, the
    # Balcony - 15 steep rows - and over it Level 9: the Back Row Bar behind
    # the last row (2019) and the Rafters, glass studios level with the
    # banners, with a row of seats out in front. All-black seats since the
    # 2019 renovation. Its roof's underside: grey vaults between deep
    # trusses (Alex's photo from under the banners, 2026-12-03).
    "garden": {
        # (Alex's seat views, 2026-12-04: the Loge runs to row 23; the boxes
        # fronted in copper with columns between them; both slabs a lit
        # ribbon, the second trimmed in green - the Balcony's front; the
        # Rafters out over its last rows under a tan slatted canopy.)
        "LR": 23,
        "BOXES": True,
        # (No screens round the floor: Alex's courtside photo.)
        "WALL": "plain",
        # (Its floor - a hockey rink's - runs on 53 ft past each baseline,
        # round at the corners as a rink is: behind the courtside rows a
        # low wall, 12 rows of black chairs on low risers in three blocks,
        # a row of tables, then the Loge. Alex's photos and TickPick's,
        # 2026-12-04; see bowl.py FLOOR SEATS.)
        "RC": 16.0,
        "ENDS": {
            "back": 53.0,
            "wall": (13.0, 2.6),
            "wallY": (-4.0, 54.0),
            "first": 14.0,
            "rows": 12,
            "pitch": 2.85,
            "rise": 0.2,
            "aisles": (12.0, 38.0),
            "aisleW": 3.6,
            "tables": True,
        },
        "BOX_FRONT": "#8a4a34",
        "COLUMN": "#7d776c",
        "GREEN": "#1f4a2e",
        "PILASTER": "#b08a5c",
        "SLATS": "#b9a27a",
        "TAN_EDGE": "#cdb98f",
        "UR": 15,
        "URD": 2.7,
        "URISE": (2.0, 0.025),
        "SEAT": "#17181b",
        "ROOF_GAP": 44.0,
        "CEILING": "vaults",
        "CEIL": "#4b4e54",
        "VAULTS": 3,
        "VAULT_RISE": 5.5,
        "TOP": "rafters",
    },
}


# THE COLLEGE BUILDINGS: ten made-up ones by size, for the schools (see
# src/common/collegeArenas.ts - a school plays in the one its seats put it
# in). 1 to 5 are bowls, smaller each step:
#   SUITES: how many levels of suites (2 as the made-up one, 1, none - with
#     none, the upper deck rises from the walkway round the lower bowl's
#     top, a ribbon board along the face between: a cross aisle);
#   UPPER_WRAP: the upper deck along the sides only, round so much of each
#     corner (left out: all round);
#   ROOF_MIN: the roof no lower (the catwalk and the board stay at 98 ft).
for _tier, _spec in {
    # 1, 18,000 seats and more (Alex's photos of the biggest, 2026-12-06,
    # arenas/college/1-mega): no suites - the lower bowl, a walkway round
    # its top under a lit ribbon all the way round, and over it a huge steep
    # upper deck all round;
    # behind each basket a flat floor of chairs on low risers before the
    # lower bowl starts.
    1: {
        "LR": 24,
        "SUITES": 0,
        "CROSS": 6.0,
        "UR": 26,
        "URD": 2.7,
        "URISE": (1.95, 0.02),
        # The front of the stands square at the corners (the seating
        # chart: each side's sections run on past the baseline to the ends'
        # floor seats, a walkway between), the screens only along the sides
        # (the photos: a plain dark wall round the corners and ends).
        "RC": 8.0,
        "WALL_X": (-6.0, 100.0),
        "ENDS": {
            "back": 34.0,
            "wall": (12.0, 2.6),
            "wallY": (-4.0, 54.0),
            "first": 13.0,
            "rows": 7,
            "pitch": 2.85,
            "rise": 0.3,
            "aisles": (12.0, 38.0),
            "aisleW": 3.6,
            "tables": False,
        },
    },
    # 2, 15,000-18,000: the Kohl Center's (Alex's seat views and chart,
    # 2026-12-06, arenas/college/2-big-kohl) - its own twin's (MAD) and
    # every school's that size. Along the floor no screens, a low dark wall;
    # the lower bowl's rows (A-T and the floor rows) all round, none at each
    # corner's first ten (a gap in to the floor - the chart's white wedges);
    # behind each basket the rows pulled out on risers, an aluminium rail
    # each side of each aisle, a loop at every row. Over the lower bowl
    # boxes fronted in white panels (the school's color in them), glass
    # behind; their slab's face the first ribbon. Over it the 200s - nine
    # rows - a walkway behind them under glass boxes, a dark column at each
    # aisle; that slab's face the second ribbon. The 300s over it, set back,
    # steep, ending at a grey block wall (a door at each aisle) under a dark
    # soffit; the dark roof's trusses over all. Two copies (Alex,
    # 2026-12-06): this one neutral (grey seats) for every school that size,
    # school-MAD below its twin's own (its red seats).
    2: {
        "RC": 6.0,
        "END_BACK": 15.0,
        "WALL": "plain",
        "WALL_H": 1.6,
        "Z0": 0.6,
        "LR": 25,
        "FLOOR_ROWS": (5, 0.45),
        "LRISE": (0.9, 0.012),
        "TUNNELS": False,
        "CORNER_VOIDS": {"rows": 10, "front": 28.0, "back": 12.0},
        "END_RAILS": True,
        "SUITES": 1,
        "BOX_PANELS": True,
        "TIER2": {"rows": 9, "rd": 2.75, "rise": 1.7, "glass": 9.5},
        "UR": 12,
        "URD": 2.7,
        "URISE": (1.95, 0.02),
        "VOMS": False,
        "TOP": "soffit",
        "SOFFIT": {"over": 3, "high": 10.0},
        "ROOF_GAP": 26.0,
        "COLUMN_MAT": "fascia",
        "SEAT": NEUTRAL_SEAT,
        # (The chart's sections: the lower bowl's 106-110 along each side,
        # 108 at center court; two behind one basket (101-102), three
        # behind the other (114-116); three round each corner. The 200s:
        # four along each side, the 300s five.)
        "AISLES": {
            "lower": {"x": (2.0, 32.0, 62.0, 92.0), "yl": (11.0, 39.0), "yr": (25.0,), "corner": 2},
            "mid": {"x": (17.0, 47.0, 77.0), "yl": (11.0, 39.0), "yr": (25.0,), "corner": 2},
            "upper": {"x": (-5.5, 29.5, 64.5, 99.5), "yl": (11.0, 39.0), "yr": (25.0,), "corner": 2},
        },
    },
    # 3, 12,500-15,000: Mackey Arena's (Alex's seat views and chart,
    # 2026-12-06, arenas/college/3-large-mackey) - its own twin's (WLA) and
    # every school's that size; see MACKEY below.
    3: None,
    # 4, 10,500-12,500: the same, smaller.
    4: {"LR": 20, "SUITES": 0, "UR": 15},
    # 5, 8,500-10,500: the upper rows along the sides and round the
    # corners; the ends low.
    5: {"LR": 18, "SUITES": 0, "UR": 16, "UPPER_WRAP": 1.0},
}.items():
    if _spec is not None:
        ARENAS[f"college{_tier}"] = {"ROOF_MIN": 112.0, **_spec}

# Mackey Arena (1967): round, under a ribbed aluminium dome. Its chart: 18
# lower sections in a ring round the floor, an aisle between each, 18 upper
# ones over a cross aisle, a tunnel (vomitory) out onto it at the foot of
# each upper aisle - in line with the lower aisles; a ramp up through the
# middle of one end's lower bowl (section 14). Rows: the lower 1-18, the
# upper 1-25. The seat views: the lower bowl gold benches but for the four
# sections along the side across from the scorer's table (8-11), black
# chairs, as are the floor seats - on the table's side blocks of folding
# chairs on the floor behind it (VIS, HOME), on the other the first rows on
# low risers down to the floor (Floor); the upper deck dark grey chairs. A
# plain dark wall round the floor, LED screens against it each side of each
# basket; a black pipe rail along the lower bowl's top; the upper deck's
# front a dark wall over the cross aisle, a rail on it, its tunnels' mouths
# in it; behind its last row a walkway and a dark wall up to the dome's
# foot, four dark video boards round it; under the dome a ring of lights
# over center court and a light truss each side of it along the court.
MACKEY = {
    "ROOF_MIN": 112.0,
    "END_BACK": 15.0,
    "SIDE_BACK": 28.0,
    "RC": 30.0,
    "WALL": "plain",
    "WALL_H": 3.4,
    "Z0": 3.8,
    "LR": 18,
    "RD": 2.3,
    "LRISE": (1.25, 0.004),
    "TUNNELS": False,
    "SUITES": 0,
    "UPPER_FRONT": {"walk": 7.0, "wall": 4.5},
    "TOP_RAIL": "pipe",
    "VOMS": "aisles",
    "VOM_ROWS": 4,
    "VOM_W": 7.0,
    "VOM_FACE": "panel",
    "LIGHT_STEPS": True,
    "UR": 25,
    "URD": 2.4,
    "URISE": (2.05, 0.008),
    "AISLES": {
        "lower": {"angles": [10.0 + 20.0 * k for k in range(18)], "at": 20.0},
        "upper": {"angles": [10.0 + 20.0 * k for k in range(18)], "at": 70.0},
    },
    "SEAT_STYLES": {"lower": {"default": ".b", "c2": [(50.0, 130.0)]}},
    "SIDES": {
        "far": {"first": 13.0, "rows": 4, "pitch": 3.0, "rise": 0.0, "aisles": (30.0, 64.0)},
        "near": {"first": 13.0, "rows": 5, "pitch": 3.0, "rise": 0.6},
    },
    "RAMP": {"angle": 0.0, "w": 11.0, "wall": 3.5},
    "END_SCREENS": [(1.0, 9.0, 0.6, 5.8), (49.0, 9.0, 0.6, 5.8)],
    "TOP": "dome",
    "DOME": {"walk": 5.0, "wall": 17.0, "rise": 30.0, "ring": 52.0, "ring_z": 118.0, "truss": 110.0, "boards": (45.0, 135.0, 225.0, 315.0)},
    "CEIL": "#5d564c",
    "TAN_EDGE": "#7d7466",
}
# TWO COPIES of each (Alex, 2026-12-06): the school's own - its colors -
# and a neutral one any school that size plays in.
ARENAS["college3"] = {**MACKEY, "SEAT": NEUTRAL_SEAT, "SEAT2": NEUTRAL_SEAT, "BENCH": "#8d9096"}
ARENAS["school-WLA"] = {**MACKEY, "SEAT": "#2a2b2e", "SEAT2": "#141517", "BENCH": "#c99a2e"}

# Each real college building twice (Alex, 2026-12-06): college<tier> the
# neutral copy every school that size plays in, school-<abbrev> its twin's
# own in the school's colors (bowlData.ts COLLEGE_BOWLS; the seats' color
# is the game's - arenaSpec.ts - but the bake's light off them is in the
# file). Rupp's (college1) was baked with dark seats: one file serves both.
ARENAS["school-MAD"] = {**ARENAS["college2"], "SEAT": "#a5141f"}


def arena_spec(key):
    if not key:
        return {}
    if key not in ARENAS:
        raise SystemExit(f"no arena {key!r} (arenas.py has {', '.join(sorted(ARENAS))})")
    return ARENAS[key]
