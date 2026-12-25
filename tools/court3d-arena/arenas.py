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
#   ROOF_ARCH: how far the roof and its trusses come down from the middle to
#     190 ft along the court, and to 160 ft across it (ft); TRUSS_RUN: from
#     where to where along the court the trusses stand; STEEL: their color.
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

import json
import math
import os

# The seats of the neutral copies (see school-* below), the game's as well
# (arenaSpec.ts NEUTRAL_SEAT).
NEUTRAL_SEAT = "#3d4048"


def own_art(key):
    # A school's own art on its building's walls (its words, its mark), as
    # triangles where they stand in it, traced off photos: with the rest of
    # the real names in Team Info's folder, not here. (For DECKS "panels".)
    d = os.environ.get("OWN_ART", os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../../bbgmhistoric/college/arenas/art"))
    if not os.path.exists(os.path.join(d, key + ".json")) and os.environ.get("ARENA") != "school-" + key:
        return []  # (Building another one, that folder not here.)
    with open(os.path.join(d, key + ".json")) as f:
        return [{"mat": m, "pts": [tuple(p) for p in t], "out": o} for m, t, o in json.load(f)]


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
        # (Its sizes from two game photos solved together, 2026-12-24: the
        # Loge's top row 28 ft over the floor behind two rows on the floor's
        # own risers, the ribbon boards' middles 39.5 and 47.9 ft up, the
        # boxes' levels close over each other between them.)
        "LR": 25,
        "FLOOR_ROWS": (2, 0.5),
        "LRISE": (0.85, 0.0245),
        "TUNNEL_ROWS": (10, 15),
        "DB": 77.0,
        # (19,156 seats for basketball.)
        "SEAT_W": 1.9,
        "LEVELS": [
            {"zb": 29.6, "za": 30.6, "front": 33.6, "zb2": 31.5, "zc": 37.4},
            {"za": 38.1, "zb2": 39.0, "zc": 45.8},
        ],
        "ZU": 46.5,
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
    # 4, 10,500-12,500: the Pan American Center's (Alex's photos and chart,
    # 2026-12-06, arenas/college/4-bowl-pan-am) - its own twin's (LCR) and
    # every school's that size. A 1968 dome. Round the floor, pulled-out
    # stands (eight rows) on every side - at the corners none, the floor
    # running on in to the corner sections' front; along each side low
    # boards in front of them, a tunnel through them at center court. Over
    # them a walkway along the front of the fixed lower bowl (17 rows), its
    # front and every row behind cut straight across each corner (the
    # chart's octagon). Round its top a cross aisle, the concourse's doors
    # in the wall behind it; over that wall the 200s along each side and
    # round the corners (15 rows), none behind the baskets: there a wall up
    # to the roof - at one end (north) six suites over the lower bowl's
    # top, a ribbon board along them, at the other a wall of framed
    # pictures. The 200s end at a light concrete wall, the dark roof's
    # trusses over all. Crimson seats (school-LCR below).
    4: {
        "OCTAGON": 5.5,
        "END_BACK": 13.0,
        "LR": 26,
        "RD": 2.75,
        "Z0": 1.0,
        "FLOOR_ROWS": (8, 1.0),
        "LRISE": (1.3, 0.02),
        "SUITES": 0,
        "CROSS": 9.0,
        "UR": 15,
        "URD": 2.75,
        "URISE": (1.8, 0.02),
        "UPPER_WRAP": 0.85,
        "SEAT": NEUTRAL_SEAT,
        "WALK": {"row": 8, "w": 3.0, "z": 1.0, "up": 2.0},
        "CORNER_VOIDS": {"rows": 9, "front": 10.0, "back": 40.0},
        "TUNNELS": False,
        "TUNNEL_X": (47.0,),
        "TUNNEL_ROWS": (0, 11),
        "TUNNEL_W": 7.0,
        "WALL_X": (-10.0, 104.0),
        "WALL_H": 3.0,
        "WALL_H_ENDS": 1.0,
        "CROSS_DOORS": {"x": (16.0, 78.0), "corner": True},
        "END_TOPS": {"left": "suites", "right": "pictures"},
        "PICTURES": {"high": 11.0, "every": 5.5},
        "TOP_MAT": "panel",
        # (The chart's sections: the lower bowl's five along each side
        # (107-111), three across each end (101-103), two round each corner
        # (104-105) from bend to bend; the 200s' along each side (206-212),
        # an aisle at center court.)
        "AISLES": {
            "lower": {"x": (2.0, 32.0, 62.0, 92.0), "yl": (13.0, 37.0), "yr": (13.0, 37.0), "corner_at": (0.15, 0.5, 0.85)},
            "upper": {"x": (-8.5, 28.5, 47.0, 65.5, 102.5), "corner_at": (0.15, 0.5, 0.85)},
        },
    },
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
    "SEAT_STYLES": {"lower": {"default": "bench", "dark": [(50.0, 130.0)]}},
    "SIDES": {
        "far": {"first": 13.0, "rows": 4, "pitch": 3.0, "rise": 0.0, "aisles": (30.0, 64.0)},
        "near": {"first": 13.0, "rows": 5, "pitch": 3.0, "rise": 0.6},
    },
    "RAMP": {"angle": 0.0, "w": 11.0, "wall": 3.5},
    "END_SCREENS": [(1.0, 9.0, 0.6, 5.8), (49.0, 9.0, 0.6, 5.8)],
    "RIBDOME": {"walk": 5.0, "wall": 17.0, "rise": 30.0, "ring": 52.0, "ring_z": 118.0, "truss": 110.0, "boards": (45.0, 135.0, 225.0, 315.0)},
    "CEIL": "#5d564c",
    "TAN_EDGE": "#7d7466",
}
# TWO COPIES (Alex, 2026-12-06): the neutral one any school that size plays
# in (the game's), and its twin's own (the custom college file's, see
# bbgmhistoric college/arenas.csv) - its seats dark grey, the chairs along
# the far side black, its benches gold (the file gives the game the colors).
ARENAS["college3"] = {**MACKEY, "SEAT": NEUTRAL_SEAT}
ARENAS["school-WLA"] = {**MACKEY, "SEAT": "#2a2b2e"}

# Each real college building twice (Alex, 2026-12-06): college<tier> (or
# its own name) the neutral copy, the game's, every school that size plays
# in; school-<abbrev> its twin's own in the school's colors - the custom
# college file's, not the game's: its bake goes to achum5/bbgmhistoric
# college/arenas/ and the file's school entry points at it (School Info
# "arena": building, bin, light, seat colors - see SchoolArena). The seats'
# color is drawn by the game, but the bake's light off them is in the file.
# Rupp's (college1) was baked with dark seats: its twin's entry needs no
# files of its own, only its seat color.
ARENAS["school-MAD"] = {**ARENAS["college2"], "SEAT": "#a5141f"}
ARENAS["school-LCR"] = {**ARENAS["college4"], "SEAT": "#7a1a2a"}


# CHAIFETZ ARENA (tier 4, Alex's photos and the concourse chart, 2026-12-06,
# arenas/college/4-bowl-chaifetz) - two copies: "chaifetz", neutral, any
# school's; "school-GWY", its twin's own. Far side the south (the scorer's
# table, 112-117), the west end on the right. One bowl round one
# concourse: the 100s (rows A-W) from the floor - no wall round it, a rail
# along row A - none of the corner sections' rows A-G (106, 112, 117 run
# H-W: a dark way in under each corner); a cross aisle over them, a grey
# wall with a portal at each aisle; the 200s from its top (A-K along the
# sides, more round the ends), entered from the front. Along each side
# behind the 200s the suites (301-316), open at the front over a white
# parapet; round the ends a grey braced wall. One LED ribbon all round,
# along the suites' slab; over it the pale braced wall up to the roof's
# grey steel. The sideline 100s' middle sections (103-104, 114-115) black
# chairs, the west end's (119-122) blue bench bleachers, the rest blue.
CHAIFETZ = {
    "RC": 8.0,
    "END_BACK": 16.0,
    "WALL": "plain",
    "WALL_H": 1.3,
    "Z0": 0.9,
    "LR": 23,
    "RD": 2.65,
    "LRISE": (0.75, 0.009),
    "TUNNELS": False,
    "CORNER_VOIDS": {"rows": 7, "front": 34.0, "back": 16.0},
    "WALK_UP": 4.0,
    "SUITES": 0,
    "CROSS": 2.8,
    "CROSS_WALL": "plain",
    "UR": 14,
    "URD": 2.6,
    "URISE": (1.4, 0.012),
    "UR_SIDES": {"rows": 11, "x": (-8.0, 102.0)},
    "VOM_AT": "lower",
    "TOP": "suites_ribbon",
    "SUITE_TOP": {"step": 3.5, "high": 10.5, "ribbon": 2.4, "over": 3.0},
    # (No board over center court - four in the corners: the roof as low
    # as the real one's, the catwalk under its trusses.)
    "ROOF_Z": 96.0,
    "CATWALK_Z": 82.0,
    "STEEL_MAT": "alum",
    "COLUMN_MAT": "panel",
    "SIDE_SUITES": 8,
    "DARK_X": (16.0, 78.0),
    "BENCH_END": 1,
    # (Photo 04 against the court's own lines: the 100s' aisles at x 16,
    # 47, 78, a portal into the 200s' front at the head of each; the 200s'
    # a third of a section west - x 20, 57, 95. The chart: across each
    # end's middle, two down each corner; the 200s' ends at y 7 and 38.)
    "AISLES": {
        "lower": {"x": (16.0, 47.0, 78.0), "yl": (25.0,), "yr": (25.0,), "corner": 2},
        "upper": {"x": (20.0, 57.0, 95.0), "yl": (7.0, 38.0), "yr": (7.0, 38.0), "corner": 1},
    },
}
ARENAS["chaifetz"] = {**CHAIFETZ, "SEAT": NEUTRAL_SEAT}
ARENAS["school-GWY"] = {**CHAIFETZ, "SEAT": "#1d4fb8"}


# REDBIRD ARENA, Normal, Illinois (1989-) - tier 5 (8,500-10,500): its
# twin's (NML) and, neutral, any school's that size (Alex's photos and the
# 2019 seating chart, 2026-12-06, arenas/college/5-mid-redbird). One bowl
# of sixteen rows down to the floor - a low dark wall along its front, the
# first rows on the pull-out risers - its front 12 ft off each sideline and
# 17.5 off each baseline, round at the corners; at one end, by the corner,
# a way in from the floor cut up through every row to the walkway. Round
# its top a walkway behind a white parapet (a gap at each aisle, a tan
# column at the middle of each section), the open concourse behind it under
# the upper deck, TVs along its ceiling; the upper deck's front over it a
# ribbon board under a warm grey band. Fourteen rows of upper deck all
# round, ending at a red wall behind tan columns under the grey ring beam,
# air drums round it. Over all the fabric roof: a low dome of white
# fabric pleated between steel cables to a red hub at its crown, a red
# ring truss of court lights hung under it over the walkway. Red seats.
REDBIRD = {
    "END_BACK": 17.5,
    "RC": 14.0,
    "WALL": "plain",
    "WALL_H": 2.8,
    "Z0": 2.2,
    "LR": 16,
    "LRISE": (1.05, 0.03),
    "TUNNELS": False,
    # (Photos 02, 03 and 12: up through the end's rows by its corner.)
    "SLOTS": [{"end": "r", "y": 46.0, "front": 13.0, "back": 12.0}],
    "SUITES": 0,
    "PARAPET": {"h": 5.0, "open": 5.5, "deep": 14.0, "gap": 4.6},
    "CROSS": 15.3,
    "FRONT_MAT": "column",
    "UR": 14,
    "URD": 2.75,
    "URISE": (1.95, 0.02),
    "VOMS": False,
    "TOP": "dome",
    "DOME": {"wall": 11.0, "beam": 3.0, "cables": 64, "pleat": 6.0, "ring": 0.0},
    "CATWALK_Z": 70.0,
    "ROOF_MIN": 118.0,
    "ROOF_GAP": 0.0,
    "SEAT": "#8e1a22",
    "TRIM": "#b0101e",
    # (The chart's sections: along each side 115-119 / 103-107, 117 and
    # 104 at center court; one aisle down the middle of each end; two round
    # each corner. Up top 38 sections, an aisle at center court.)
    "AISLES": {
        "lower": {"x": (3.0, 21.0, 38.0, 56.0, 73.0, 91.0), "yl": (25.0,), "yr": (25.0,), "corner": 2},
        "upper": {"x": (4.5, 25.5, 47.0, 68.5, 89.5), "yl": (13.5, 25.0, 36.5), "yr": (17.0, 33.0), "corner": 5},
    },
}
# Two copies (Alex, 2026-12-06): "school-NML", its own - red seats, the
# ring truss, hub and top wall in the school's red (game side: its color),
# baked for the School Info file (bbgmhistoric college/arenas/) - and
# "redbird", the game's, any school's that size: grey seats, the red gone
# grey.
ARENAS["school-NML"] = REDBIRD
# (Its grey as the game's, arenaSpec.ts SCHOOL_NEUTRAL.)
ARENAS["redbird"] = {**REDBIRD, "SEAT": NEUTRAL_SEAT, "TRIM": "#4a4e56"}


# The Maravich Center, Baton Rouge (1972-): tier 3's dome (Alex's seat
# views and chart, 2026-12-06, arenas/college/3-large-maravich) - the
# branded copy its twin's (BTR, purple seats), the neutral one any
# school's. Round the floor the 100s on retractable risers - a skirt of
# the school's color along their foot, black rails up every aisle - a
# walkway behind their top row, a dark wall (a stripe of the school's color
# along its foot, a small board on it over each corner); the 200s over it
# (14 rows), the walkway round the top of them - its portals into the 300s
# where the chart's letters are - and the 300s (22 rows) behind a wall up
# from it, steep, ending at a dark wall. No ribbon board. Over it all the
# concrete dome, its underside in radial stripes, a pale line round it;
# hung under its middle a round ceiling, the court's floodlights round its
# rim; a booth on the far side's top, a white truss from it up to the rim.
MARAVICH = {
    # (Sizes from its seat views: the cameras of three of them solved from
    # the court's lines, the stands' edges in them traced out - the
    # stands' front 17.5 ft off each sideline, the 100s' top 8 ft up 48 ft
    # out, the walkway round the 200s' top 20 ft up 90 ft out, the 300s'
    # top row 50 ft up 155 ft out; the round ceiling 69 ft up, 80 ft
    # across from the middle.)
    "SIDE_BACK": 17.5,
    "END_BACK": 24.0,
    "FLOOR_RING": True,
    "RC": 16.0,
    "WALL": "plain",
    "WALL_H": 1.0,
    "WALL_MAT": "trim",
    "Z0": 0.9,
    "LR": 13,
    "RD": 2.4,
    "LRISE": (0.55, 0.008),
    "TUNNELS": False,
    "END_RAILS": "all",
    "SUITES": 0,
    "RIBBON": False,
    "WALL_STRIPE": (0.2, 0.9),
    "CORNER_BOARDS": (12.0, 2.0, 0.15),
    "TIER2": {"rows": 14, "rd": 2.6, "rise": 0.62, "boxes": False, "wall": 2.2},
    "UFRONT": 6.0,
    "UZ0": 2.4,
    "UR": 22,
    "URD": 2.65,
    "URISE": (1.15, 0.01),
    "TOP": "shell",
    "SHELL": {
        "wall": 7.0,
        "crown": 80.0,
        "drum_r": 80.0,
        "disc": 69.0,
        "rim": 4.5,
        "stripes": 60,
        "line": 0.42,
        "floods": 48,
        "BOOTH": {"x": 47.0, "w": 34.0, "h": 10.0, "over": 3.0},
    },
    "COLUMN": "#8a8172",
    "SEAT": "#46207f",
    "TRIM": "#46207f",
    # (The chart's sections: the 100s four along each side, two behind one
    # basket, three (the students') behind the other, two round each
    # corner; the 200s four along each side, two at each end, four round
    # each corner; the 300s three along each side's straight, two at each
    # end, nine round each corner. Its 22 portals.)
    "AISLES": {
        "lower": {"x": (0.0, 22.0, 47.0, 72.0, 94.0), "yl": (4.0, 25.0, 46.0), "yr": (4.0, 13.0, 37.0, 46.0), "corner": 1},
        "mid": {"x": (0.0, 22.0, 47.0, 72.0, 94.0), "yl": (4.0, 25.0, 46.0), "yr": (4.0, 25.0, 46.0), "corner": 3},
        "upper": {"x": (11.0, 34.0, 60.0, 83.0), "yl": (14.0, 36.0), "yr": (14.0, 36.0), "corner": 8},
    },
    "PORTALS": {"x": (2.0, 47.0, 92.0), "yl": (25.0,), "yr": (25.0,), "corner": (0.167, 0.389, 0.611, 0.833)},
}
# Its two copies: college3-dome the neutral one (grey seats, grey trim),
# school-BTR its twin's own (purple seats, the purple wall round the floor).
ARENAS["college3-dome"] = {**MARAVICH, "SEAT": NEUTRAL_SEAT, "TRIM": "#4a4e56"}
ARENAS["school-BTR"] = MARAVICH


# Cameron Indoor Stadium (1940), Durham: a gym, not a bowl (Alex's seat views
# and chart, 2026-12-06, arenas/college/5-mid-cameron). On the floor,
# telescopic bench bleachers pulled out along both sides - ten rows, the far
# side's (the students') bare oak, the near side's painted the school's
# color - their ends cut back toward the corners; the press row along the
# far sideline in front of them, its tables' fronts a strip of screens.
# Behind one basket (the left) rows of folding chairs, a barrier, a raised
# platform with more chairs on it; behind the other two rows of chairs, the
# band on a carpeted riser at the far side's end, low grey bleachers beside
# it. Round it all the upper level's front, a wall down to the floor: dark
# oak, a band of the school's color, an oak parapet between pilasters. Over
# it the upper level all round - fifteen steep rows of chairs, octagonal
# (its corners cut off), a portal at row E beside each aisle. Behind the
# top row the plastered wall up to the ceiling; nine cream steel frames
# across the building 26 ft apart, up the walls and round a big knee into
# the rafters; purlins, a ceiling of boards, and rows of hanging lamps.
# Royal blue seats. (Its own and - grey seats, grey trim - every school
# that size's: see bowlData.ts COLLEGE_BOWLS.)
CAMERON = {
    "SIDE_BACK": 13.0,
    "END_BACK": 38.7,
    "CHAMFER": 4.3,
    "RC": 0.5,
    "LOWER": False,
    "SUITES": 0,
    "RIBBON": False,
    "DB": 21.5,
    "ZU": 12.0,
    "UFRONT": 1.5,
    "UR": 15,
    "URD": 1.87,
    "URISE": (1.72, 0.0),
    "VOM_ROW": 5,
    "VOM_BESIDE": 2.0,
    "VOM_W": 6.0,
    "BALCONY": {"band": (8.9, 11.3), "top": 15.6, "pilaster": 12.0, "doors": (-2.5, 52.5), "doorW": 6.0, "doorH": 8.0},
    "TOP": "gym",
    "ROOF": "frames",
    "ROOF_Z": 66.0,
    "CATWALK_Z": 51.0,
    "FRAMES": {"n": 8, "every": 26.0, "bottom": 58.0, "depth": 4.0, "width": 1.6, "spring": 3.0, "drop": 7.0},
    "ROOF_MAT": "woodDark",
    "LAMP_POWER": 15000,
    "LAMP_COLOR": (1.0, 0.86, 0.68),
    "HOUSE": 0.15,
    "AISLES": {
        "upper": {"x": (-25.4, 23.2, 71.5, 119.8), "yl": (-1.3, 50.6), "yr": (-1.3, 50.6), "corner": 1},
    },
    "GYM": {
        "bleachers": {
            "rows": 10,
            "rd": 2.15,
            "rise": 0.96,
            "x_front": 58.6,
            "x_back": 43.0,
            "aisles": (-25.4, 23.2, 71.5, 119.8),
            "far": {"deck": "woodLight", "riser": "woodDark", "bench": "woodLight"},
            "near": {"deck": "tread", "riser": "trim", "bench": "trim"},
        },
        "booth": {"x": (7.0, 87.0), "y": (109.0, 117.0), "z": (42.0, 47.5), "stair": {"x": (40.0, 54.0), "y": 108.0, "z": 34.0}},
        "press": {"x": (-5.4, 99.3), "front": 5.4, "deep": 2.2, "h": 2.6, "chairs": 1.4},
        "ends": {
            "left": [
                {"kind": "chairs", "b": 13.2, "rows": 1, "y": (-3.0, 53.0)},
                {"kind": "fence", "runs": [((23.0, -6.5), (23.0, 22.5)), ((23.0, 27.5), (23.0, 56.5))]},
                {"kind": "platform", "b": (23.6, 60.2), "y": (-7.0, 57.0), "h": 1.2, "mat": "alum"},
                {"kind": "chairs", "b": 26.0, "rows": 2, "z": 1.2, "y": (-6.0, 56.0), "aisles": (10.0, 25.0, 40.0)},
            ],
            "right": [
                {"kind": "chairs", "b": 15.0, "rows": 2, "y": (-6.0, 56.0), "aisles": (25.0,)},
                {"kind": "platform", "b": (24.0, 44.0), "y": (-7.0, 9.0), "h": 1.2, "mat": "fascia"},
                {"kind": "people", "b": (24.0, 44.0), "y": (-7.0, 9.0), "z": 1.2},
                {"kind": "fence", "runs": [((23.6, -7.0), (23.6, 9.4)), ((23.6, 9.4), (44.0, 9.4))]},
                {"kind": "risers", "b": 24.0, "rows": 7, "rd": 2.3, "rise": 0.75, "y": (10.0, 57.0), "deck": "alum", "riser": "riser", "bench": "alum"},
            ],
        },
    },
    "SEAT": NEUTRAL_SEAT,
    "TRIM": "#4a4d55",
}
ARENAS["cameron"] = CAMERON
# (The school's own: royal blue seats, its blue on the band and the near
# side's bleachers.)
ARENAS["school-DUR"] = {**CAMERON, "SEAT": "#203a80", "TRIM": "#1d47a8"}


# ROCKET MORTGAGE FIELDHOUSE, Cleveland (as rebuilt in 2019), all of it
# measured (2026-12-22): the plan and the heights off the arena's own seat
# viewer, solved against the court's lines, the floor seats off its floor
# plan. North (sections 101-104, 124-126) is the left end, the scorer's
# table's side (105-110) the far one. Laid out in decks.py's parts; where
# each number is from is a section's edge, a row's height or a wall's there.
#   The sides: 14 rows from the floor (105-110, 118-123), the founders'
# suites along their top under the first ribbon board. The ends: rows that
# start 5.5 ft up over a dark wall (101-104, 111-117, 124-126), a tunnel to
# the floor at each corner under 104, 111, 117 and 124. Over both, the C and
# M sections, one deck all the way round; a ring of suites under the second
# ribbon board (the left end's dark with red posts, the rest wood); the 200s.
# The right end's own: a lounge of black seats and wood boxes in place of the
# M sections' back rows, an open bar in place of the 200s, a pale wall behind
# it (its sign left off).
# (Each: feet or degrees, and the D it was measured at, where it matters.)
S, C, E = (lambda v, *D: ("S", v, *D)), (lambda v, *D: ("C", v, *D)), (lambda v, *D: ("E", v, *D))
_CLE_UPPER = {"front": 101.3, "rd": 2.745, "z0": 55.7, "rise": 1.875}


def _cle_z(rows):
    return _CLE_UPPER["z0"] + (rows - 1) * _CLE_UPPER["rise"]


# (The ways through to the concourse at the top of each of the sides' aisles.)
_CLE_THROUGH = [("at", S(v), 2.6) for v in (0, 35, 70)]


def _cle_floor_end(sg):
    # Behind a basket (sg -1 the left): six rows of chairs, then four in
    # boxes fronted in pale panels, up to a walk along the end sections'
    # front; four small boxes at each corner.
    x = lambda b: -b if sg < 0 else 94.0 + b
    f = 0 if sg < 0 else 180
    return [
        {"at": (x(15.4), 24.8), "face": f, "w": 44.6, "rows": 6, "pitch": 2.75, "z0": 0.0, "rise": 0.38, "aisles": (0.0,), "aisleW": 5.1},
        {"at": (x(31.9), 24.8), "face": f, "w": 44.6, "rows": 4, "pitch": 3.95, "z0": 2.3, "rise": 0.75, "aisles": (0.0,), "aisleW": 5.1, "panel": 2.8},
        *({"at": (x(15.4), y), "face": f, "w": 4.6, "rows": 4, "pitch": 3.7, "z0": 0.0, "rise": 0.38, "panel": 2.8} for y in (-3.7, 53.3)),
        # (The steps up to the walk, at each end of it.)
        *({"at": (x(39.0), y), "face": f, "w": 4.4, "rows": 9, "pitch": 1.0, "z0": 0.59, "rise": 0.59, "kind": None} for y in (-0.4, 50.0)),
    ]


CLEVELAND = {
    "SIDE_BACK": 17.6,
    "END_BACK": 52.3,
    "RC": 17.6,
    "WALL": "plain",
    "SEAT": "#5a1626",
    "TRIM": "#861c2e",
    "PLASTER": "#8d8169",
    "CREAM": "#9a8f7a",
    "BRICK": "#5a3b2e",
    "PANEL": "#a9b4b2",
    "TRUSS_GRID": True,
    "WOOD": "#6e4728",
    "WOOD_LIGHT": "#8a5c34",
    "WOOD_DARK": "#2a211d",
    "ROOF_GAP": 50.0,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 55.2, "ribbons": [(19.1, 20.9), (54.9, 57.4)], "upper": (99.9, 55.7), "top": (143.0, 82.0)},
        "decks": [
            # The sides' lower rows (105-110, 118-123).
            {
                "span": ("side", C(57)), "edge": [(17.6, C(69)), (34.0, C(56)), (56.0, C(57))],
                "front": 17.6, "rows": 14, "rd": 2.74, "z0": 0.1, "rise": (0.75, 0.0),
                "aisles": [S(0), S(35), S(70), [(17.6, C(66)), (34.0, C(58.5)), (56.0, C(60))]],
                "mats": ("slab", "riserL", "concreteL"), "wall": "trim", "ends": [(0, "trim", 0.9)],
            },
            # The ends' (101-104, 111-117, 124-126).
            {
                "span": ("end", C(57)), "edge": [(20.0, C(16)), (34.0, C(33)), (35.4, C(33)), (35.5, C(57)), (60.0, C(57))],
                "front": 20.0, "rows": 14, "rd": 2.76, "z0": 5.5, "rise": (0.96, 0.0),
                "aisles": [E(17), [(20.0, C(3)), (58.0, C(19))], [(36.0, C(43)), (58.0, C(45.5))]],
                "mats": ("slab", "riserL", "concreteL"), "wall": "woodDark", "jut": ("trim", 3.0), "rail": 3.2,
                "ends": [(0, "woodDark", 2.8), (35.4, "trim", 2.8)],
            },
            # The C and M sections.
            {
                "span": ("ring",), "front": 58.7, "rows": 16, "rd": 2.67, "z0": 19.5, "rise": (1.56, 0.0), "kind": "bal",
                "foot": 18.4, "mats": ("slab", "riserL", "concreteL"),
                "aisles": [S(0), S(35), S(70), C(70), C(46), C(21), E(19)],
                "short": [(("end", C(47), "right"), 7)],
                "ways": [
                    {"at": [C(46)], "w": 8.4, "rows": (1, 8), "stairs": (-1, 1), "stairW": 3.6},
                    {"at": [C(21)], "w": 9.6, "rows": (1, 8), "stairs": (-1,)},
                    {"at": [E(19), C(69.5)], "w": 9.6, "rows": (1, 8), "stairs": (1,)},
                ],
                "pens": [
                    {"from": C(16.6), "to": E(24.2), "rows": (1, 4), "wall": "trim"},
                    {"from": C(74), "to": S(72.2), "rows": (1, 4), "wall": "trim"},
                ],
            },
            # The right end's lounge, and the wood boxes either side of it.
            {
                "span": ("end", C(27), "right"), "front": 77.6, "rows": 6, "rd": 3.8, "z0": 34.0, "rise": (1.75, 0.0), "kind": "dark", "seatW": 2.25,
                "foot": 28.0, "wall": "fascia", "mats": ("slab", "riserL", "concreteL"), "aisles": [E(0), C(3)], "edge": [(77.6, C(27))],
            },
            {
                "span": ("corner", C(27), C(47), "fr", "nr"), "front": 77.6, "rows": 4, "rd": 5.8, "z0": 33.4, "rise": (2.9, 0.0), "kind": "dark",
                "foot": 28.0, "wall": "wood", "jut": None, "mats": ("concrete", "wood", "concrete"), "aisles": [C(37)], "handrails": False,
            },
            # The 200s: 17 rows along the middle of the far side, 15 round
            # the corners and the ends, 10 in front of the near side's press
            # box.
            {
                "span": ("ring",), "front": 101.3, "rows": 17, "rd": 2.745, "z0": 55.7, "rise": (1.875, 0.0), "kind": "upper",
                "foot": 55.7, "mats": ("slab", "riserL", "concreteL"),
                "aisles": [S(0), S(35), S(70), C(79.5), C(62), C(45), C(28.5), C(12), E(17)],
                "gaps": [("end", C(14.5), "right")],
                "short": [(("end", S(50)), 15), (("side", S(41), "near"), 10), (("side", S(26), "near"), 9)],
                "ways": [
                    {"at": [S(0), C(79.5), C(28.5)], "w": 8.0, "rows": (1, 8), "stairs": (-1, 1), "stairW": 3.6},
                    {"at": [S(35), C(62), C(12)], "w": 9.6, "rows": (1, 8), "stairs": (-1,)},
                    {"at": [S(70), C(45), E(17)], "w": 9.6, "rows": (1, 8), "stairs": (1,)},
                ],
                "pens": [
                    {"from": S(40.2), "to": S(64.8), "rows": (1, 4), "wall": "trim", "doors": 2},
                    {"from": C(59.2), "to": C(47.8), "rows": (1, 4), "wall": "trim", "doors": 2},
                    {"from": C(9.2), "to": E(22.2), "rows": (1, 4), "wall": "trim", "doors": 2},
                ],
            },
            # (The bar's front row of seats.)
            {"span": ("end", C(13), "right"), "edge": [(101.3, C(13))], "front": 101.3, "rows": 1, "rd": 2.8, "z0": 55.7, "rise": (0.0, 0.0), "foot": 55.7, "wall": None, "kind": "upper", "aisles": [E(0), E(20)], "handrails": False},
        ],
        "rooms": [
            # The founders' suites, a way through to the concourse at the
            # top of each aisle.
            {"span": ("side", C(58)), "D": (56.0, 68.0), "z": (11.5, 18.9), "every": 11.6, "rows": 1, "gaps": _CLE_THROUGH, "ends": "gold", "lights": 2},
            # The ring of suites over the C and M sections.
            {"span": ("end", C(62), "left"), "D": (101.6, 114.0), "z": (47.6, 54.6), "every": 11.5, "rows": 2, "step": 0.7, "mats": ("fascia", "fascia", "trim"), "floor": "concrete", "ceil": "fascia", "counter": False, "lights": 2, "lit": 0.35},
            {"span": ("from", "fl", C(62), "fr", C(47)), "D": (101.6, 114.0), "z": (47.6, 54.6), "every": 12.5, "rows": 2, "step": 0.7, "mats": ("suiteCeil", "suiteWall", None), "gaps": _CLE_THROUGH, "ends": "gold", "lights": 2},
            {"span": ("from", "nr", C(47), "nl", C(62)), "D": (101.6, 114.0), "z": (47.6, 54.6), "every": 12.5, "rows": 2, "step": 0.7, "mats": ("suiteCeil", "suiteWall", None), "gaps": _CLE_THROUGH, "ends": "gold", "lights": 2},
            {"span": ("end", C(47), "right"), "D": (101.6, 120.0), "z": (45.8, 54.6), "every": 14.0, "rows": 1, "mats": ("woodLight", "suiteAccent", None), "lights": 3},
        ],
        "strips": [
            # The first ribbon board, on the slab over the founders' suites.
            {"span": ("side", C(58)), "mat": "ribbon", "pts": [(55.2, 19.1), (55.2, 20.9)]},
            {"span": ("side", C(58)), "mat": "fascia", "pts": [(58.0, 18.8), (55.2, 18.8), (55.2, 19.1)]},
            {"span": ("side", C(58)), "mat": "fascia", "pts": [(55.2, 20.9), (55.2, 21.1), (55.7, 21.1), (55.7, 19.5)]},
            {"span": ("side", C(58)), "mat": "concrete", "pts": [(55.7, 19.5), (58.7, 19.5)]},
            {"span": ("side", C(58)), "mat": "trim", "pts": [(56.0, 9.8), (56.0, 12.8), (56.4, 12.8)], "gaps": _CLE_THROUGH},
            *(
                {"span": ("at", S(v), 2.6), "mat": m, "pts": p}
                for v in (0, 35, 70)
                for m, p in (
                    ("concreteL", [(56.0, 9.8), (56.0, 10.7), (57.2, 10.7), (57.2, 11.5), (66.0, 11.5)]),
                    ("concourse", [(66.0, 11.5), (66.0, 18.9)]),
                    ("concreteL", [(101.4, 42.9), (101.4, 44.5), (102.6, 44.5), (102.6, 46.1), (110.0, 46.1)]),
                    ("concourse", [(110.0, 46.1), (110.0, 54.6)]),
                )
            ),
            # The red wall behind the C and M sections, up to the suites.
            {"span": ("ring",), "mat": "trim", "pts": [(101.42, 42.9), (101.42, 47.6), (101.8, 47.6)], "gaps": [("end", C(47), "right"), *_CLE_THROUGH]},
            {"span": ("end", C(47), "right"), "mat": "fascia", "pts": [(100.6, 42.0), (100.6, 46.6), (101.8, 46.6)]},
            # The second, all the way round.
            {"span": ("ring",), "mat": "ribbon", "pts": [(99.9, 54.9), (99.9, 57.4)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(102.0, 54.6), (99.9, 54.6), (99.9, 54.9)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(99.9, 57.4), (99.9, 57.6), (100.4, 57.6), (100.4, 55.7)]},
            {"span": ("ring",), "mat": "concrete", "pts": [(100.4, 55.7), (101.3, 55.7)]},
            # Behind the 200s: a tan wall, a soffit out over the last rows.
            {"span": ("from", "nl", S(50), "fl", S(50)), "mat": "plaster", "pts": [(142.7, _cle_z(15)), (142.7, 99.3)], "n": 2},
            {"span": ("from", "fr", S(50), "fr", C(14.5)), "mat": "plaster", "pts": [(142.7, _cle_z(15)), (142.7, 99.3)], "n": 2},
            {"span": ("from", "nr", C(14.5), "nr", S(50)), "mat": "plaster", "pts": [(142.7, _cle_z(15)), (142.7, 99.3)], "n": 2},
            {"span": ("side", S(50), "far"), "mat": "plaster", "pts": [(148.1, _cle_z(17)), (148.1, 99.8)], "n": 2, "ends": None},
            {"span": ("from", "nr", S(50), "nr", S(41)), "mat": "plaster", "pts": [(148.1, _cle_z(17)), (148.1, 99.8)]},
            {"span": ("from", "nl", S(41), "nl", S(50)), "mat": "plaster", "pts": [(148.1, _cle_z(17)), (148.1, 99.8)]},
            {"span": ("ring",), "mat": "concrete", "pts": [(149.0, 99.8), (118.5, 97.6)], "n": 3},
            {"span": ("ring",), "mat": "concrete", "pts": [(118.5, 97.6), (118.5, 100.4)]},
            {"span": ("ring",), "mat": "black", "pts": [(118.5, 100.4), (176.0, 131.9)]},
            # The near side's press box: a tan front, a dark slot of windows.
            {"span": ("side", S(24), "near"), "mat": "plaster", "pts": [(125.6, _cle_z(9)), (125.6, 98.4)], "n": 2},
            {"span": ("side", S(20), "near"), "mat": "black", "pts": [(125.5, 79.5), (125.5, 82.0)]},
            {"span": ("side", S(20), "near"), "mat": "black", "pts": [(125.5, 85.5), (125.5, 91.0)]},
            # The right end's bar: its floor, the dark front under the pale
            # wall, the counter.
            {"span": ("end", C(14.5), "right"), "mat": "concrete", "pts": [(101.3, 55.7), (127.0, 55.7)], "n": 3},
            {"span": ("end", C(14.5), "right"), "mat": "fascia", "pts": [(127.0, 55.7), (127.0, 65.0)]},
            {"span": ("end", C(14.5), "right"), "mat": "panel", "pts": [(126.0, 65.0), (126.0, 98.2)], "n": 3},
            {"span": ("end", E(20), "right"), "mat": "woodLight", "pts": [(114.0, 55.7), (114.0, 59.2)]},
            {"span": ("end", E(20), "right"), "mat": "counterTop", "pts": [(114.0, 59.2), (116.5, 59.2)]},
            {"span": ("end", E(16), "right"), "mat": "stepLight", "pts": [(126.9, 60.0), (126.9, 62.4)]},
            *({"span": ("end", E(16), "right"), "mat": "mullion", "pts": [(125.9, z), (125.9, z + 0.35)]} for z in (68.0, 73.0, 78.0, 83.0, 88.0)),
            # The corners' tunnels: the floor on in, the dark way under 104,
            # 111, 117 and 124.
            {"span": ("corner", C(10), C(72)), "mat": "tunnelFloor", "pts": [(17.6, 0.0), (36.0, 0.0)], "n": 3},
            {"span": ("corner", C(36), C(50)), "mat": "black", "pts": [(35.4, 0.0), (35.4, 8.6)]},
        ],
        "posts": [
            {"at": [C(79.5), C(62), C(45), C(28.5), C(12), E(17)], "D": 142.2, "z": (_cle_z(15) - 1.0, 99.0), "half": (1.3, 0.8), "mat": "cream", "only": ("fl", "nl")},
            {"at": [C(79.5), C(62), C(45), C(28.5)], "D": 142.2, "z": (_cle_z(15) - 1.0, 99.0), "half": (1.3, 0.8), "mat": "cream", "only": ("fr", "nr")},
            {"at": [S(0), S(35)], "D": 147.6, "z": (_cle_z(17) - 1.0, 99.6), "half": (1.3, 0.8), "mat": "cream", "only": ("fl", "fr")},
            {"at": [E(v) for v in (0, 4, 8, 12, 16)], "D": 125.8, "z": (68.0, 88.35), "half": (0.18, 0.1), "mat": "mullion", "only": ("fr", "nr")},
        ],
        "walls": [
            {"at": C(14.5), "only": ("fr", "nr"), "mat": "brick", "pts": [(101.3, 55.7), (143.0, 55.7), (143.0, _cle_z(15)), (104.0, 55.7)]},
            {"at": C(14.5), "only": ("fr", "nr"), "mat": "plaster", "pts": [(126.0, 72.0), (143.0, 82.0), (143.0, 99.0), (126.0, 98.2)]},
            {"at": S(41), "only": ("nl", "nr"), "mat": "plaster", "pts": [(128.8, _cle_z(10)), (148.1, _cle_z(17)), (148.1, 99.8), (128.8, 98.4)]},
            {"at": S(50), "mat": "plaster", "pts": [(142.7, _cle_z(15)), (148.1, _cle_z(17)), (148.1, 99.8), (142.7, 99.3)]},
        ],
        "slants": [
            {"from": (S(24), 125.6), "to": (S(41), 128.8), "z": (_cle_z(9), 98.4), "mat": "plaster", "only": ("nl", "nr")},
        ],
        "blocks": [
            *_cle_floor_end(-1),
            *_cle_floor_end(1),
            # The far side: two rows behind each bench, a row of boxes fronted
            # in pale panels between them.
            {"at": (-5.3, -12.6), "face": 90, "w": 29.5, "rows": 2, "pitch": 2.45, "z0": 0.4, "rise": 0.5},
            {"at": (99.3, -12.6), "face": 90, "w": 29.5, "rows": 2, "pitch": 2.45, "z0": 0.4, "rise": 0.5},
            *({"at": (x, -12.2), "face": 90, "w": 7.0, "rows": 2, "pitch": 2.6, "z0": 0.4, "rise": 0.4, "panel": 2.8, "panelRows": 1} for x in (17.8, 25.8, 33.8, 41.6, 52.4, 60.2, 68.2, 76.2)),
            # The near side: two rows behind the courtside one.
            {"at": (47.0, 61.9), "face": 270, "w": 110.0, "rows": 2, "pitch": 2.75, "aisles": (-33.5, -17.7, 0.7, 19.5, 34.5), "aisleW": 3.0},
        ],
        "boxes": [
            {"x": (-54.8, -47.8), "y": (-4.0, 54.0), "z": (0.0, 5.3), "mat": "woodDark"},
            {"x": (141.8, 148.8), "y": (-4.0, 54.0), "z": (0.0, 5.3), "mat": "woodDark"},
        ],
    },
}
ARENAS["cleveland"] = CLEVELAND


# SPECTRUM CENTER, Charlotte (as its bowl was rebuilt by October 2025), all of
# it measured (2026-12-22) the way Cleveland's was: every row, aisle, way in,
# ribbon board and wall in feet off its own seat views, solved against the
# court's lines, two or more to each number. 101-104 and 116-117 are to the
# left, the scorer's table's side (104-106) the far one. Its near side is 4.7
# ft closer to the floor than its far one: here both are at the middle of the
# two. Colors off game photos (its seats are all black, the views' grey).
#   Its size off three game photos solved together (2026-12-24): the seat views
# draw it a quarter too wide and deep, so every measure out from the middle of
# the floor is 0.8 of theirs; the ribbon boards' middles are 46 and 58.1 ft up,
# the right end's 46.5, the walk behind the lower bowl 19.7.
#   No round corner anywhere: two flats to each, at 32 and 61 degrees, every
# row and ring behind the first keeping them (FACETS). One lower deck all the
# way round, 12 low rows then 12 steeper, its ways out to the floor cut deep
# into it at three corners; at the left end it runs on up under the suites, 35
# rows, elsewhere three tiers of tables stand behind it. Over them the first
# ribbon board, a ring of suites open in front, the second board, the 200s
# with their front rows down by the board.
#   The right end's own: the 200s cut away between two corners, six rows
# (216-218) down over one ribbon board, a bar on the deck behind them and a
# tall wall at the back with its two white uprights (its signs left off).
_CHA_UP = {"front": 110.2, "rd": 2.67, "z0": 63.0, "rise": 1.97}


def _cha_z(rows):
    return _CHA_UP["z0"] + rows * _CHA_UP["rise"]


# (The gaps between the tables: aisles down through the loge.)
_CHA_LOGE = [("at", s, 1.7) for s in (S(7.6), S(34.0), S(49.6), S(66.0), C(77), C(57.5), C(30), C(4))]
_CHA_LOGE_SPAN = ("from", "fl", C(83), "nl", C(83))
_CHA_SUITES = ("from", "nr", C(34), "fr", C(34))
_CHA_OPEN = ("from", "fr", C(34), "nr", C(34))
# Where its ways out to the floor run between the sections: the line down the
# side of the end's (109/110) and the one down the corner's (107/112).
_CHA_IN = [(13.32, E(23.2)), (39.96, C(5.7)), (61.4, C(4.7))]
_CHA_OUT = [(13.32, C(74)), (23.08, C(63)), (43.24, C(57.4)), (83.0, C(57.4))]


def _cha_side(q, line, lo, hi, z0, z1):
    # A wall down the side of one of them, along its line, up over the rows'
    # own height beside it.
    pts = [p for p in line if lo < p[0] < hi]
    at = lambda D: [(a, sa) for a, sa in line if a <= D][-1][1] if D not in [a for a, _ in line] else dict(line)[D]
    ds = [lo, *(p[0] for p in pts), hi]
    zt = lambda D: z0 + (z1 - z0) * (D - lo) / (hi - lo)
    return [
        {"from": (at(a), a), "to": (at(b), b), "z": ((0.0, zt(a)), (0.0, zt(b))), "mat": "plaster", "only": (q,), "rail": 2.6}
        for a, b in zip(ds, ds[1:])
    ]


CHARLOTTE = {
    "SIDE_BACK": 13.32,
    "END_BACK": 20.96,
    "RC": 4.8,
    "FACETS": [(57.6, 38.32), (61.84, 35.68), (67.96, 24.48)],
    "WALL": "plain",
    "SEAT": "#17181c",
    "TRIM": "#3d8397",
    "SUITE_WALL": "#d6c19c",
    "PLASTER": "#2e2e33",
    "PANEL": "#d9dbdc",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 48.0,
    "TRUSS_PANEL": 18.0,
    "ROOF_GAP": 36.0,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 94.16, "ribbons": [(45.0, 47.0), (56.7, 59.5)], "upper": (101.68, 59.5), "top": (169.0, 106.3)},
        "aisleW": 3.2,
        "decks": [
            # The lower bowl, one deck all the way round.
            {
                "span": ("ring",), "front": 13.32, "rows": 35, "rd": 2.88, "seatW": 1.8, "z0": 0.4, "rises": [(1, 0.59), (13, 1.03)], "rise": (1.03, 0.0),
                "foot": 0.0, "mats": ("slab", "riserL", "concreteL"), "wall": "plaster", "accent": "plaster", "wayMat": "plaster",
                "short": [(("from", "fl", C(83), "nl", C(83)), 24), (("end", E(11.2), "left"), 24)],
                "aisles": [
                    *({"at": S(v), "only": (q,), "rows": (0, 24)} for q, v in (("fl", 53.0), ("fl", 17.84), ("fr", 25.6), ("fr", 54.4), ("nl", 51.6), ("nl", 20.64), ("nr", 19.76), ("nr", 50.16))),
                    {"at": ("C", 79.7, 70.2), "rows": (14, 24)},
                    {"at": ("C", 58.0, 71.0), "only": ("nl",), "rows": (9, 35)},
                    {"at": [(23.0, C(66)), (41.64, C(60.9)), (84.2, C(58.3)), (114.2, C(58.3))], "only": ("fl",), "rows": (1, 35)},
                    {"at": [(23.08, C(64.5)), (43.24, C(58.6)), (83.0, C(58.4))], "only": ("fr", "nr"), "rows": (4, 24)},
                    {"at": [(13.32, E(21.52)), (29.4, C(2.7)), (51.0, C(4.1)), (95.8, C(2.7)), (114.2, C(2.7))], "only": ("nl",)},
                    {"at": [(13.32, E(21.12)), (48.28, C(4.0)), (95.0, C(2.4)), (114.2, C(2.4))], "only": ("fl",)},
                    {"at": [(13.32, E(20.48)), (39.8, C(3.9)), (83.0, C(2.5))], "only": ("fr", "nr"), "rows": (0, 24)},
                    {"at": E(0.8), "only": ("nl", "nr"), "rows": (0, 24)},
                ],
                "ways": [{"at": [("C", 79.7, 84.6)], "w": 6.4, "rows": (24, 28), "door": 7.6, "stairs": (), "only": ("fl", "nl")}],
                "cuts": [
                    # (Right: 107 and 109 either side, 108 up behind; 110,
                    # 111 and 112 the same.)
                    {"q": "fr", "rows": (0, 13), "a": _CHA_OUT, "b": _CHA_IN},
                    {"q": "fr", "rows": (13, 17), "a": [(50.2, C(10.5)), (61.4, C(5.2))], "b": _CHA_IN},
                    {"q": "nr", "rows": (0, 13), "a": _CHA_IN, "b": _CHA_OUT},
                    {"q": "nr", "rows": (13, 17), "a": _CHA_IN, "b": [(50.2, C(10.5)), (61.4, C(5.2))]},
                    # (Left: only between 101 and 103, 102 on its own block.)
                    {"q": "fl", "rows": (0, 4), "a": [(13.32, E(23.6)), (48.28, C(5.2)), (54.2, C(5.0))], "b": [(13.32, C(80)), (24.2, C(64))]},
                    {"q": "fl", "rows": (4, 14), "a": [(13.32, E(23.6)), (48.28, C(5.2)), (54.2, C(5.0))], "b": [(24.2, C(41.3)), (54.2, C(18.5))]},
                ],
                "pens": [
                    {"from": S(18.56), "to": S(-17.6), "rows": (21, 24), "only": ("nl",), "wall": "plaster", "lip": 1.4},
                    {"from": S(15.68), "to": S(-21.28), "rows": (21, 24), "only": ("fl",), "wall": "plaster", "lip": 1.4},
                    {"from": S(54.4), "to": S(67.2), "rows": (22, 24), "wall": "plaster", "lip": 1.4},
                    {"from": C(55), "to": C(9), "rows": (22, 24), "wall": "plaster", "lip": 1.4},
                    {"from": E(19.2), "to": E(-19.2), "rows": (22, 24), "only": ("fl", "fr"), "wall": "plaster", "lip": 1.4},
                ],
            },
            # The tables' chairs, in three tiers.
            {
                "span": _CHA_LOGE_SPAN, "front": 85.48, "rows": 3, "rd": 5.52, "z0": 28.44, "rise": (1.9, 0.0), "kind": "dark", "seatW": 2.3,
                "foot": 19.52, "wall": "plaster", "mats": ("slab", "riserL", "concreteL"), "handrails": False,
                "aisles": [s[1] for s in _CHA_LOGE], "handrails": False,
            },
            # The 200s' front rows, down by the board.
            {
                "span": _CHA_SUITES, "front": 102.52, "rows": 2, "rd": 2.68, "z0": 58.4, "rise": (1.7, 0.0), "kind": "upper", "foot": 57.96, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "handrails": False,
                "aisles": [("S", 0, 115.0), ("S", 40.0, 115.0), ("S", 74.8, 115.0), ("C", 81.3, 115.0), ("C", 64, 115.0), ("C", 59, 115.8), ("C", 7.3, 115.8), ("E", 38.0, 119.0), E(0)],
            },
            # 216-218, over the right end's one board.
            {
                "span": _CHA_OPEN, "front": 92.92, "rows": 6, "rd": 2.2, "z0": 46.75, "rise": (1.6, 0.0), "kind": "upper", "foot": 46.46, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "aisles": [("E", 21.6, 99.0), ("E", 49.6, 99.0)],
            },
            # The 200s: 22 rows along the sides, fewer round the corners, 12
            # over the left end.
            {
                "span": ("ring",), "front": 110.2, "rd": 2.67, "z0": 63.0, "rows": 22, "seatW": 1.8, "rise": (_CHA_UP["rise"], 0.0), "kind": "upper",
                "foot": 63.0, "mats": ("slab", "riserL", "concreteL"), "wall": None, "accent": "plaster", "wayMat": "plaster", "endMat": "tunnelLight",
                "aisles": [("S", 0, 131.0), ("S", 40.0, 131.0), ("S", 74.8, 131.0), ("C", 81.3, 119.0), ("C", 64, 119.0), ("C", 59, 115.8), ("C", 7.3, 115.8), ("E", 38.0, 119.0), E(0)],
                "gaps": [("end", C(6.2), "right")],
                "short": [(("corner", C(60), C(83)), 18), (("corner", C(5), C(60), "fl", "nl"), 16), (("corner", C(5), C(60), "fr", "nr"), 13), (("end", C(5), "left"), 12)],
                "ways": [
                    {"at": [S(0)], "w": 9.6, "rows": (0, 5), "door": 9.4, "stairs": (-1, 1), "stairW": 2.72},
                    {"at": [S(40.0), S(74.8), ("C", 81.3, 115.8), ("C", 64, 115.8), ("C", 59, 115.8), ("C", 7.3, 115.8)], "w": 6.08, "rows": (0, 5), "door": 9.4, "stairs": (-1, 1), "stairW": 2.72},
                    {"at": [E(0)], "w": 8.8, "rows": (0, 5), "door": 9.4, "stairs": (-1, 1), "stairW": 2.72, "only": ("fl", "nl")},
                    {"at": [("E", 38.0, 116.6)], "w": 6.08, "rows": (0, 5), "door": 9.4, "stairs": (-1, 1), "stairW": 2.72, "only": ("fl", "nl")},
                ],
                "pens": [
                    {"from": ("S", 9.6, 112.6), "to": ("S", 30.4, 112.6), "rows": (0, 2), "wall": "plaster", "lip": 0.6},
                    {"from": ("S", 52.8, 112.6), "to": ("S", 67.2, 112.6), "rows": (0, 2), "wall": "plaster", "lip": 0.6},
                    {"from": ("C", 78, 112.6), "to": ("C", 70, 112.6), "rows": (0, 2), "wall": "plaster", "lip": 0.6},
                    {"from": ("C", 54, 112.6), "to": ("C", 12, 112.6), "rows": (0, 2), "wall": "plaster", "lip": 0.6},
                    {"from": ("E", 30.4, 112.6), "to": ("E", 8.8, 112.6), "rows": (0, 2), "wall": "plaster", "lip": 0.6, "only": ("fl", "nl")},
                ],
            },
        ],
        "rooms": [
            {"span": _CHA_SUITES, "D": (94.6, 107.8), "ceilD": 101.64, "z": (47.09, 56.3), "every": 13.84, "rows": 2, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 3.0},
            # (The bar behind the right end's seats: its row of screens.)
            {"span": ("end", C(8), "right"), "D": (139.8, 150.2), "z": (57.5, 68.76), "every": 13.6, "rows": 0, "mats": ("fascia", "suiteWall", None), "lights": 3, "lit": 3.0},
        ],
        "strips": [
            # The walk behind the lower bowl, its lit ways out, the wall up
            # to the tables.
            {"span": _CHA_LOGE_SPAN, "mat": "slab", "pts": [(82.44, 19.7), (85.48, 19.7)]},
            *({"span": ("at", s, w), "mat": "concourse", "pts": [(85.4, 19.7), (85.4, 25.45)]} for s, w in ((S(60.8), 5.6), (S(40.0), 9.6))),
            # The tables: a dark front and top to each tier.
            *(
                {"span": _CHA_LOGE_SPAN, "mat": m, "pts": [(D + a, z + b) for a, b in p], "gaps": _CHA_LOGE}
                for D, z in ((85.56, 28.44), (91.0, 30.34), (96.52, 32.23))
                for m, p in (("fascia", [(0.0, 0.0), (0.0, 2.9)]), ("woodDark", [(0.0, 2.9), (2.0, 2.9)]), ("black", [(2.0, 2.9), (2.0, 2.6)]))
            ),
            # Behind them, under the board: a warm lit wall and its soffit.
            {"span": _CHA_LOGE_SPAN, "mat": "suiteWall", "pts": [(103.24, 32.12), (103.24, 43.5)]},
            {"span": ("ring",), "mat": "suiteCeil", "pts": [(115.0, 43.5), (94.36, 43.5)], "n": 3},
            {"span": ("from", "nl", C(83), "fl", C(83)), "mat": "suiteWall", "pts": [(114.2, 33.27), (114.2, 43.5)], "gaps": [("end", E(11.2), "left")]},
            {"span": ("end", E(11.2), "left"), "mat": "slab", "pts": [(82.44, 19.7), (107.0, 19.7)], "n": 2},
            {"span": ("end", E(11.2), "left"), "mat": "plaster", "pts": [(107.0, 19.7), (107.0, 43.5)], "n": 2},
            # The first ribbon board.
            {"span": _CHA_SUITES, "mat": "ribbon", "pts": [(94.16, 45.0), (94.16, 47.0)]},
            {"span": _CHA_SUITES, "mat": "fascia", "pts": [(94.36, 43.5), (94.16, 43.5), (94.16, 45.0)]},
            {"span": _CHA_SUITES, "mat": "fascia", "pts": [(94.16, 47.0), (94.16, 47.26), (94.6, 47.26), (94.6, 45.95)]},
            # The second.
            {"span": _CHA_SUITES, "mat": "ribbon", "pts": [(101.68, 56.7), (101.68, 59.5)]},
            {"span": _CHA_SUITES, "mat": "fascia", "pts": [(101.88, 56.3), (101.68, 56.3), (101.68, 56.7)]},
            {"span": _CHA_SUITES, "mat": "fascia", "pts": [(101.68, 59.5), (101.68, 59.8), (102.44, 59.8), (102.44, 58.53)]},
            # The walk along the front of the 200s, its parapet.
            {"span": _CHA_SUITES, "mat": "plaster", "pts": [(107.88, 60.1), (107.88, 64.36), (108.28, 64.36), (108.28, 63.0)], "rail": None},
            {"span": ("ring",), "mat": "slab", "pts": [(107.88, 63.0), (110.2, 63.0)], "gaps": [("end", C(6.2), "right")]},
            # The right end's board, under 216-218.
            {"span": _CHA_OPEN, "mat": "ribbon", "pts": [(91.0, 45.1), (91.0, 47.9)]},
            {"span": _CHA_OPEN, "mat": "plaster", "pts": [(94.36, 43.3), (92.92, 43.9), (91.0, 44.9), (91.0, 45.1)]},
            {"span": _CHA_OPEN, "mat": "fascia", "pts": [(91.0, 47.9), (91.0, 48.2), (92.92, 48.2), (92.92, 46.75)]},
            # (Up to the walk either side of the open end.)
            {"span": _CHA_OPEN, "mat": "plaster", "pts": [(106.12, 55.5), (106.12, 63.0), (110.2, 63.0)], "gaps": [("end", C(6.2), "right")]},
            # The bar behind them: its floor, its counter, the lit room at the
            # back, the wall over it in the team's blue, its white uprights.
            {"span": ("end", C(6.2), "right"), "mat": "concrete", "pts": [(106.12, 55.5), (106.12, 57.5), (150.2, 57.5)], "n": 4},
            {"span": ("end", C(9), "right"), "mat": "woodDark", "pts": [(139.0, 57.5), (139.0, 61.2), (141.4, 61.2)]},
            {"span": ("end", C(6.2), "right"), "mat": "fascia", "pts": [(147.0, 67.79), (147.0, 73.6)]},
            {"span": ("end", C(6.2), "right"), "mat": "trim", "pts": [(147.0, 73.6), (147.0, 111.14)], "n": 3},
            # Behind the 200s: a dark wall, a soffit out over the last rows.
            *(
                {"span": sp, "mat": "plaster", "pts": [(_CHA_UP["front"] + n * _CHA_UP["rd"], _cha_z(n - 1)), (_CHA_UP["front"] + n * _CHA_UP["rd"], 111.3)], "n": 2}
                for n, sp in ((22, ("side", C(83))), (18, ("corner", C(60), C(83))), (16, ("corner", C(5), C(60), "fl", "nl")), (13, ("corner", C(6.2), C(60), "fr", "nr")), (12, ("end", C(5), "left")))
            ),
            {"span": ("ring",), "mat": "black", "pts": [(169.08, 111.46), (137.88, 111.3), (137.88, 113.34)], "n": 3},
            # The ways out to the floor: the floor on in, a lit way under the
            # rows behind.
            {"span": ("corner", C(6), C(84), "fr", "nr"), "mat": "tunnelFloor", "pts": [(13.32, 0.02), (64.6, 0.02)], "n": 4},
            {"span": ("corner", C(5), C(84), "fl"), "mat": "tunnelFloor", "pts": [(13.32, 0.02), (55.8, 0.02)], "n": 4},
            {"span": ("corner", C(16), C(36), "fr", "nr"), "mat": "concourse", "pts": [(50.6, 0.0), (50.6, 6.57)]},
            {"span": ("corner", C(7), C(16), "fl"), "mat": "concourse", "pts": [(53.48, 0.0), (53.48, 6.57)]},
        ],
        "lamps": [
            {"at": [("E", v, 135.8) for v in (9.6, 28.8, 48.0)], "D": 135.8, "z": 87.98, "lit": 3.0, "only": ("fr", "nr")},
        ],
        "posts": [
            {"at": [("E", 21.12, 147.0), ("E", 57.6, 147.0)], "D": 146.52, "z": (57.5, 111.14), "half": (1.1, 0.9), "mat": "panel", "only": ("fr", "nr")},
            {"at": [S(13.6), S(41.6), S(68.8), C(72), C(32), C(10), E(0), E(20.8)], "D": 96.2, "z": (35.57, 43.5), "half": (1.2, 1.2), "mat": "column", "only": ("fr", "nr")},
            {"at": [S(13.6), S(41.6), S(68.8)], "D": 96.2, "z": (35.57, 43.5), "half": (1.2, 1.2), "mat": "column", "only": ("fl", "nl")},
            {"at": [C(75), C(32), E(16.0)], "D": 111.8, "z": (33.27, 43.5), "half": (1.2, 1.2), "mat": "column", "only": ("fl", "nl")},
        ],
        "walls": [
            # The 200s' ends over the open one, and where they step in.
            {"at": C(6.2), "only": ("fr", "nr"), "mat": "plaster", "pts": [(106.12, 55.5), (146.84, 55.5), (146.84, 111.3), (144.92, 111.3), (144.92, _cha_z(13) + 1.0), (110.2, _cha_z(0) + 1.4), (106.12, 61.88)]},
            {"at": C(83), "mat": "plaster", "pts": [(158.28, _cha_z(18)), (169.0, _cha_z(22)), (169.0, 111.3), (158.28, 111.3)]},
            {"at": C(60), "only": ("fl", "nl"), "mat": "plaster", "pts": [(152.92, _cha_z(16)), (158.28, _cha_z(18)), (158.28, 111.3), (152.92, 111.3)]},
            {"at": C(60), "only": ("fr", "nr"), "mat": "plaster", "pts": [(144.92, _cha_z(13)), (158.28, _cha_z(18)), (158.28, 111.3), (144.92, 111.3)]},
            {"at": C(5), "only": ("fl", "nl"), "mat": "plaster", "pts": [(142.28, _cha_z(12)), (152.92, _cha_z(16)), (152.92, 111.3), (142.28, 111.3)]},
            {"at": C(34), "only": ("fr", "nr"), "mat": "plaster", "pts": [(91.0, 44.6), (107.88, 44.6), (107.88, 60.18), (102.44, 60.18), (91.0, 48.2)]},
        ],
        "slants": [
            # (The white front over the bar, an arch.)
            *(
                {"from": (("E", 7.2 * i, 146.68), 146.68), "to": (("E", 7.2 * (i + 1), 146.68), 146.68), "z": tuple((72.2 - 5.1 * (t / 8.0) ** 2, 78.4 - 4.8 * (t / 8.0) ** 2) for t in (i, i + 1)), "mat": "panel", "only": ("fr", "nr")}
                for i in range(8)
            ),
            *(w for q in ("fr", "nr") for w in _cha_side(q, _CHA_IN, 13.32, 61.4, 1.6, 13.8) + _cha_side(q, _CHA_OUT, 19.0, 50.68, 2.4, 9.4)),
            *_cha_side("fl", [(13.32, E(23.6)), (48.28, C(5.2)), (54.2, C(5.0))], 13.32, 53.64, 1.6, 11.6),
            *_cha_side("fl", [(24.2, C(41.3)), (53.64, C(18.7))], 24.84, 53.64, 5.2, 11.6),
        ],
        "blocks": [
            # Rows of chairs on the floor behind each basket, from behind the
            # game's own two back to the first of the stands; along the sides
            # there is room for the game's only, as in the photos.
            {"at": (-12.1, 25.0), "face": 0, "w": 45.6, "rows": 3, "pitch": 2.85, "aisles": (0.0,), "aisleW": 6.0},
            {"at": (106.1, 25.0), "face": 180, "w": 45.6, "rows": 3, "pitch": 2.85, "aisles": (0.0,), "aisleW": 6.0},
        ],
    },
}
ARENAS["charlotte"] = CHARLOTTE

# ---- MADISON SQUARE GARDEN (the Knicks'), as rebuilt for 2013-14 ----
# Measured in its seat viewer's pictures (each camera solved from the court's
# own lines): a true oval, every row the same distance out from the one in
# front; one deck of 100s all round, down to the floor along the sides and
# over the floor's own rows behind the baskets; a ring of suites over it; the
# 200s, tall along the sides, a few rows at the ends under the lounges (right)
# and the 400s (left); two bridges of seats hung from the roof over the sides,
# one run with the left end; a round ceiling of wood panels like a fan.
# Its stations: the way out from the floor, degrees from a side's middle.
# (Its own seat viewer draws the building a fifth wider than it is round the
# court, and higher over the 100s: every height and depth here is from five
# real game photos solved together - the court's lines and the board's
# published screens the ruler - and only the plan's shape from the viewer.)
A = lambda v: ("A", v)
_NYK_LOW = {"front": 27.0, "rd": 2.6, "z0": 3.4, "rise": 1.124}
_NYK_UP = {"front": 97.2, "rd": 2.5, "z0": 44.3, "rise": 1.333}


def _nyk_z(dk, rows):
    # The tread of a deck's row (its last's, past the last).
    return dk["z0"] + dk["rise"] * rows


def _nyk_bridge():
    # The bridges' fronts: straight over each side, round the left end with
    # its rows.
    xa, ya, r = -3.0, 92.0, 103.7
    t = math.asin(ya / r)
    n = 14
    arc = [(xa - r * math.cos(t - 2 * t * i / n), 25.0 - r * math.sin(t - 2 * t * i / n)) for i in range(n + 1)]
    return [(141.0, 25.0 - ya), (93.0, 25.0 - ya), (45.0, 25.0 - ya), (-2.6, 25.0 - ya), *arc, (-2.6, 25.0 + ya), (45.0, 25.0 + ya), (93.0, 25.0 + ya), (141.0, 25.0 + ya)]


# The right end's lounges, each run further in lower than the last: (from, to,
# its front's foot, its board's top (None: no board), its white band's top).
_NYK_LOUNGE = [
    ((68.5, 90.0), 50.6, 53.1, 53.1, 63.4, 66.7),
    ((54.0, 68.5), 50.6, 53.1, 56.2, 66.3, 69.6),
    ((40.0, 54.0), 55.9, None, 59.0, 69.2, 72.4),
    ((28.6, 40.0), 58.7, None, 61.8, 72.2, 75.5),
]


def _nyk_right(a, b):
    # The same run either side of the right end's middle.
    if b == 90.0:
        return [("end", A(a), "right")]
    return [("corner", A(a), A(b), "fr", "nr")]


# How many rows the 200s have, round from each side's middle: (from, to, rows)
# at the right end and at the left.
_NYK_200 = {
    "r": [(18.3, 29.0, 17), (29.0, 37.0, 3), (37.0, 48.0, 2), (48.0, 55.0, 5), (55.0, 64.0, 4), (64.0, 90.0, 1)],
    "l": [(18.3, 22.5, 17), (22.5, 37.0, 13), (37.0, 90.0, 3)],
}


def _nyk_runs(side):
    q = ("fr", "nr") if side == "r" else ("fl", "nl")
    return [(("end", A(a), "right" if side == "r" else "left") if b == 90.0 else ("corner", A(a), A(b), *q), n, (a, b)) for a, b, n in _NYK_200[side]]


_NYK_RUNS = _nyk_runs("r") + _nyk_runs("l")
_nyk_back = lambda n: _NYK_UP["front"] + n * _NYK_UP["rd"]
_NYK_4 = ("end", A(37.0), "left")

NEW_YORK = {
    "SIDE_BACK": 26.98,
    "END_BACK": 46.39,
    "OVAL": {"side": 178.23, "end": 41.866},
    "WALL": "plain",
    "SEAT": "#1b2230",
    "SUITE_WALL": "#8f5a34",
    "CREAM": "#cbbfa8",
    "BRICK": "#86725f",
    "PANEL": "#a5836f",
    "SLAB": "#5f5851",
    "RISER_L": "#4b4640",
    "STEPS": "#8f785a",
    "WOOD_LIGHT": "#bd9279",
    "CEIL": "#82665a",
    "CATWALK_Z": 63.5,
    "ROOF_Z": 90.0,
    "FAN": {
        "n": 48,
        "hub": 68.5,
        "wood": [(18.0, 70.2), (33.0, 71.0), (51.0, 72.2), (63.0, 73.4), (75.0, 74.6), (90.0, 76.8), (104.0, 79.2), (115.0, 81.0), (130.0, 83.4), (134.0, 83.4)],
        "plain": [(134.0, 81.6), (150.0, 80.2), (167.0, 79.0), (196.0, 78.0)],
        "joints": [51.0, 75.0, 104.0],
        "lit": (115.0, 130.0),
        "lights": [139.0, 147.0, 157.0],
        "banners": 73.5,
        "bannersBack": 31.0,
        "power": 1.2,
    },
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 12.0, "ribbons": [(40.9, 40.9), (50.6, 53.1)], "upper": (103.1, 53.5), "top": (147.6, 70.0)},
        "aisleW": 3.4,
        "hung": [
            {
                "line": _nyk_bridge(), "side": 1,
                # (Its underside climbs with its rows, as deep as the walk behind them.)
                "sect": [
                    ("panel", [(0.0, 62.7), (22.0, 67.6)]),
                    ("panel", [(0.0, 62.7), (0.0, 66.8), (0.6, 66.8), (0.6, 63.8)]),
                    ("tread", [(0.6, 63.8), (3.6, 63.8), (3.6, 65.3), (6.6, 65.3), (6.6, 66.8), (10.0, 66.8), (10.0, 68.3), (22.0, 68.3), (22.0, 67.6)]),
                ],
                "ends": ("panel", [(0.0, 62.7), (0.0, 66.8), (3.6, 66.8), (6.6, 69.6), (10.0, 71.0), (22.0, 71.0), (22.0, 67.6)]),
                "rows": [(2.5, 63.8), (5.5, 65.3), (8.5, 66.8)], "seatW": 1.8, "rail": [(0.3, 66.8, 0.7)],
                "hangers": {"at": (0.3, 21.6), "every": 24.0, "z": 66.8},
            },
        ],
        "decks": [
            # The 100s: along the sides from the floor, behind the baskets
            # from over the last of the floor's own rows.
            {
                "span": ("ring",), "front": 27.0, "rows": 22, "rd": 2.6, "z0": 3.4, "rise": (1.124, 0.0), "seatW": 1.7,
                "wall": "black", "lip": 0.4, "cap": "black", "mats": ("tread", "riserL", "concreteL"), "accent": "slab",
                "late": [(("end", A(23.0)), 6), (("corner", A(14.8), A(23.0)), 2)],
                "aisles": [
                    {"at": [(28.8, A(5.0)), (69.2, A(3.6)), (84.2, A(3.4))], "only": ("fl", "fr")},
                    {"at": [(28.8, A(5.0)), (69.2, A(3.6)), (84.2, A(3.4))], "only": ("nl", "nr"), "rows": (6, 22)},
                    [(28.8, A(14.2)), (69.2, A(13.1)), (84.2, A(12.8))],
                    {"at": A(21.8), "rows": (2, 22)},
                    {"at": A(50.0), "rows": (6, 22)},
                    {"at": A(75.0), "rows": (6, 22)},
                ],
                "ways": [
                    {"at": [A(3.6), A(13.05), A(21.8), A(50.0), A(75.0)], "w": 3.6, "rows": (17, 20), "door": 7.2, "h0": 0.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.6},
                    {"at": [A(0.0)], "w": 6.0, "rows": (1, 5), "door": 7.2, "stairs": (), "only": ("fl", "fr")},
                    {"at": [A(16.2)], "w": 4.5, "rows": (2, 5), "door": 7.2, "stairs": (), "only": ("fr",)},
                    {"at": [A(3.0), A(9.3)], "w": 4.5, "rows": (3, 6), "door": 7.2, "h0": 0.5, "h1": 0.9, "stairs": (-1, 1), "stairW": 2.6, "only": ("nl", "nr")},
                    {"at": [A(12.9)], "w": 4.5, "rows": (0, 4), "door": 7.2, "stairs": (), "only": ("nl", "nr")},
                ],
                "pens": [
                    {"from": A(52.0), "to": A(73.0), "rows": (20, 22), "only": ("fr", "nr"), "wall": "slab", "lip": 1.4},
                    {"from": A(15.0), "to": A(20.0), "rows": (20, 22), "only": ("fr",), "wall": "slab", "lip": 1.4},
                    {"from": A(7.0), "to": A(11.5), "rows": (20, 22), "only": ("fl",), "wall": "slab", "lip": 1.4},
                ],
            },
            # The 200s.
            {
                "span": ("ring",), "front": 97.2, "rows": 20, "rd": 2.5, "z0": 44.3, "rise": (1.333, 0.0), "kind": "upper", "seatW": 1.7,
                "foot": 43.4, "wall": "slab", "mats": ("tread", "riserL", "concreteL"), "accent": "slab",
                "short": [(sp, n) for sp, n, _ in _NYK_RUNS],
                "aisles": [
                    A(3.6), [(100.4, A(11.5)), (136.7, A(10.8))], A(18.0),
                    {"at": A(31.3), "only": ("fl", "nl")}, {"at": A(50.0), "only": ("fl", "nl")}, {"at": A(69.7), "only": ("fl", "nl")}, {"at": A(90.0), "only": ("fl",)},
                    {"at": A(31.0), "only": ("fr", "nr")}, {"at": A(49.0), "only": ("fr", "nr")}, {"at": A(63.0), "only": ("fr", "nr")},
                ],
                "ways": [
                    {"at": [A(3.6), A(11.3), A(18.0)], "w": 5.0, "rows": (3, 8), "door": 7.6, "stairs": (-1, 1), "stairW": 2.8},
                    {"at": [A(31.3)], "w": 5.0, "rows": (3, 8), "door": 7.6, "stairs": (-1, 1), "stairW": 2.8, "only": ("fl", "nl")},
                ],
                "pens": [{"from": A(76.5), "to": A(83.0), "rows": (1, 3), "only": ("fl", "nl"), "wall": "slab", "lip": 1.0}],
            },
            # The 400s, over the left end.
            {
                "span": _NYK_4, "front": 104.0, "rows": 6, "rd": 2.5, "z0": 53.3, "rise": (1.333, 0.0), "kind": "upper", "seatW": 1.7,
                "foot": 52.8, "wall": None, "mats": ("tread", "riserL", "concreteL"), "handrails": False,
                "aisles": [A(40.0), A(56.5), A(73.5), {"at": A(90.0), "only": ("fl",)}],
            },
        ],
        "rooms": [
            # The suites, lit orange.
            {"span": ("ring",), "D": (86.6, 95.0), "z": (31.5, 40.6), "every": 13.2, "rows": 1, "step": 0.0, "ceilD": 90.5, "mats": ("suiteWall", "suiteWall", None), "floor": "suiteFloor", "ceil": "suiteWall", "lights": 2, "lit": 0.3, "glow": ("glowWarm", "glowCool")},
            # The lounges over the right end, each behind two rows.
            *(
                {"span": sp, "D": (95.6, 110.4), "z": (z0, zc), "every": 17.2, "rows": 2, "step": 0.9, "mats": ("fascia", "woodDark", "black"), "floor": "concrete", "ceil": "black", "lights": 2, "lit": 0.5, "counter": False}
                for (a, b), f0, _, w1, g0, g1 in _NYK_LOUNGE
                for z0, zc in ((w1 - 0.8, g0), (g1 - 0.8, min(79.5, g1 + 9.0)))
                for sp in _nyk_right(a, b)
            ),
        ],
        "strips": [
            # The 100s' back wall, up to the suites' parapet.
            {"span": ("ring",), "mat": "slab", "pts": [(84.1, 27.0), (86.2, 27.0)]},
            {"span": ("ring",), "mat": "slab", "pts": [(86.2, 27.0), (86.2, 33.8), (86.6, 33.8), (86.6, 31.5)]},
            # Behind the baskets: the ledge under the 100s' front.
            {"span": ("end", A(47.0)), "mat": "slab", "pts": [(36.7, 8.6), (42.6, 8.6)]},
            {"span": ("corner", A(23.0), A(90.0)), "mat": "tunnelFloor", "pts": [(27.0, 0.02), (42.6, 0.02)]},
            {"span": ("corner", A(31.0), A(46.0)), "mat": "black", "pts": [(42.4, 0.02), (42.4, 7.5)]},
            # The white front over the suites (a board round the left end).
            {"span": ("ring",), "mat": "panel", "pts": [(95.0, 40.6), (90.5, 40.6)]},
            {"span": ("from", "nl", A(49.0), "fl", A(49.0)), "mat": "panel", "pts": [(90.5, 40.6), (90.9, 41.5), (92.0, 43.4)], "gaps": [("end", A(49.0), "left")]},
            {"span": ("from", "fl", A(49.0), "nl", A(49.0)), "mat": "panel", "pts": [(90.5, 40.6), (90.9, 41.5), (92.0, 43.4)]},
            {"span": ("end", A(49.0), "left"), "mat": "ribbon", "pts": [(90.5, 40.7), (91.2, 43.3)]},
            {"span": ("ring",), "mat": "slab", "pts": [(92.0, 43.4), (97.2, 43.4)]},
            # The 400s' front, a board along its middle; the wall under it
            # and behind them, its three openings.
            {"span": _NYK_4, "mat": "panel", "pts": [(103.1, 53.5), (103.1, 56.0), (103.6, 56.0), (103.6, 53.3)], "gaps": [("end", A(49.0), "left")]},
            {"span": ("end", A(49.0), "left"), "mat": "ribbon", "pts": [(103.1, 53.5), (103.1, 56.0)]},
            {"span": ("end", A(49.0), "left"), "mat": "fascia", "pts": [(103.1, 56.0), (103.6, 56.0), (103.6, 53.3)]},
            {"span": _NYK_4, "mat": "black", "pts": [(103.1, 53.5), (120.4, 53.5)]},
            {"span": _NYK_4, "mat": "brick", "pts": [(119.0, 60.3), (119.0, 77.9)], "gaps": [("corner", A(74.0), A(79.0), "fl", "nl"), ("at", A(90.0), 14.0, "fl")]},
            *({"span": sp, "mat": m, "pts": p} for sp in (("corner", A(74.0), A(79.0), "fl", "nl"), ("at", A(90.0), 14.0, "fl")) for m, p in (("brick", [(119.0, 60.3), (119.0, 61.8)]), ("black", [(120.4, 61.8), (120.4, 66.9)]), ("brick", [(119.0, 66.9), (119.0, 77.9)]))),
            # Behind each run of the 200s: a wall up to what is over it.
            *(
                {"span": sp, "mat": "slab" if n < 4 else "brick", "pts": [(_nyk_back(n), _nyk_z(_NYK_UP, n - 1)), (_nyk_back(n), 78.6 if n > 12 else 53.5 if sp[-1] in ("left",) else 50.6 if a >= 54.0 else 55.9 if a >= 40.0 else 58.7)]}
                for sp, n, (a, b) in _NYK_RUNS
            ),
            {"span": ("side", A(18.3)), "mat": "brick", "pts": [(147.2, 68.2), (147.2, 79.0)]},
            # The lounges' fronts and soffits.
            *(
                {"span": sp, "mat": m, "pts": p}
                for (a, b), f0, f1, w1, g0, g1 in _NYK_LOUNGE
                for sp in _nyk_right(a, b)
                for m, p in (
                    ("black", [(95.4, f0), (112.2, f0)]),
                    *((("ribbon", [(95.4, f0), (95.4, f1)]),) if f1 else ()),
                    *((("panel", [(95.4, f1 or f0), (95.4, w1)]),) if w1 > (f1 or f0) else ()),
                    ("fascia", [(95.4, w1), (95.6, w1), (95.6, w1 - 2.6)]),
                    ("black", [(95.4, g0), (110.4, g0)]),
                    ("panel", [(95.4, g0), (95.4, g1)]),
                    ("fascia", [(95.4, g1), (95.6, g1), (95.6, g1 - 2.6)]),
                    ("black", [(95.4, min(79.5, g1 + 9.0)), (95.4, 81.5)]),
                )
            ),
        ],
        "posts": [
            {"at": [A(53.0), A(64.0), A(74.5), A(85.5)], "D": 103.7, "z": (46.1, 53.5), "half": (0.8, 0.8), "mat": "cream", "only": ("fl", "nl")},
        ],
        "walls": [
            # The 100s' ends over the floor's corners.
            {"at": A(23.0), "mat": "slab", "pts": [(32.2, 0.0), (42.6, 0.0), (42.6, 10.6), (32.2, 6.8)]},
            # Where the 200s step down in rows, and against the lounges.
            {"at": A(18.3), "mat": "brick", "pts": [(139.7, _nyk_z(_NYK_UP, 16)), (147.2, _nyk_z(_NYK_UP, 19)), (147.2, 78.6), (139.7, 78.6)]},
            {"at": A(22.5), "only": ("fl", "nl"), "mat": "brick", "pts": [(129.7, _nyk_z(_NYK_UP, 12)), (139.7, _nyk_z(_NYK_UP, 16)), (139.7, 78.6), (129.7, 78.6)]},
            {"at": A(37.0), "only": ("fl", "nl"), "mat": "brick", "pts": [(104.0, 46.8), (129.7, _nyk_z(_NYK_UP, 12)), (129.7, 78.6), (119.0, 78.6), (119.0, 61.8), (103.1, 56.0), (103.1, 46.8)]},
            {"at": A(28.8), "only": ("fr", "nr"), "mat": "brick", "pts": [(95.4, 55.7), (104.7, 47.6), (139.7, _nyk_z(_NYK_UP, 16)), (139.7, 78.6), (95.4, 81.5)]},
            *({"at": A(v), "only": ("fr", "nr"), "mat": "panel", "pts": [(95.4, a), (110.4, a), (110.4, b), (95.4, b)]} for v, a, b in ((40.0, 55.9, 58.7), (54.0, 50.6, 55.9), (40.0, 69.2, 72.2), (54.0, 66.3, 69.2), (68.5, 63.4, 66.3))),
        ],
        "blocks": [
            # The floor's own rows: along the sides (behind the benches and
            # the first rows, the game's own) and behind the baskets, up to
            # the 100s' front, cut to its curve.
            {"at": (47.0, 65.0), "face": 270, "w": 106.0, "rows": 4, "pitch": 2.8, "z0": 0.45, "rise": 0.48, "aisles": (-19.0, 19.0), "aisleW": 3.2, "within": 25.0, "side": "slab"},
            {"at": (47.0, -15.0), "face": 90, "w": 106.0, "rows": 4, "pitch": 2.8, "z0": 0.45, "rise": 0.48, "aisles": (-19.0, 19.0), "aisleW": 3.2, "within": 25.0, "side": "slab"},
            {"at": (111.0, 24.5), "face": 180, "w": 74.5, "rows": 15, "pitch": 2.75, "rise": 0.56, "aisles": (-20.6, 0.0, 20.6), "aisleW": 3.4, "within": 36.7, "open": [((0, 2), -5.0, 5.0)], "side": "slab"},
            {"at": (-17.0, 24.5), "face": 0, "w": 74.5, "rows": 15, "pitch": 2.75, "rise": 0.56, "aisles": (-20.6, 0.0, 20.6), "aisleW": 3.4, "within": 36.7, "open": [((0, 2), -5.0, 5.0)], "side": "slab"},
        ],
    },
}
ARENAS["newyork"] = NEW_YORK


def arena_spec(key):
    if not key:
        return {}
    if key not in ARENAS:
        raise SystemExit(f"no arena {key!r} (arenas.py has {', '.join(sorted(ARENAS))})")
    return ARENAS[key]

# CRYPTO.COM ARENA, Los Angeles (its boards of 2022 and 2024), measured
# (2026-12-22) off its seat views, whose places are known exactly, and checked
# for size against five real game photos solved together and the makers' own
# figures for its boards. 101-103 are the scorer's table's side (the far one
# here), 208-210 the right end, 215-217 under the lounge the left one.
#   A stadium's shape: two sides 115 ft long and a half circle at each end,
# every row and ring round the same two points. One lower bowl of 17 rows, the
# ends' starting over a wall, a way out to the floor cut deep into three of its
# corners (108's is whole); behind a walk 9 more rows, purple along the sides
# and round to the corners, black at the ends; three rings of suites open in
# front, a ribbon board under each of the upper two and one over them; a lounge
# in place of the first ring round the left end, its front in gold branches;
# the 300s, 14 rows on the far side, 11 on the near one, stepping down to 6 at
# the ends, their front rows cut away for terraces; a pale wall behind, concrete
# columns, the dark over it.
#   (Its stations round an end: degrees from the way the end faces, as all
# C's; an aisle every 18.)
_LAX_UP = {"front": 116.05, "rd": 2.72, "z0": 70.98, "rise": 2.0}
_LAX_LOUNGE = C(39)
_LAX_SUITES = ("from", "fl", _LAX_LOUNGE, "nl", _LAX_LOUNGE)


def _lax_z(rows):
    return _LAX_UP["z0"] + rows * _LAX_UP["rise"]


def _lax_back(rows):
    return _LAX_UP["front"] + rows * _LAX_UP["rd"]


# How many rows the 300s have, round it, and how high the wall behind them is.
_LAX_300 = [
    (("side", C(64), "far"), 14, 107.0),
    (("side", C(64), "near"), 11, 101.0),
    (("corner", C(51.4), C(64)), 11, 101.0),
    (("corner", C(39), C(51.4)), 9, 97.5),
    (("corner", C(26), C(39)), 7, 93.5),
    (("end", C(26)), 6, 93.5),
]
# The way out to the floor in each corner that has one: from, to.
_LAX_WAYS = {"fl": (51.5, 61.5), "fr": (52.5, 63.0), "nl": (38.6, 50.0)}


def _lax_frame(at, w, top):
    """One of the lounge's branches of lit gold: from station C(at) on for w
    degrees, no higher than top."""
    z = lambda t: min(top, 40.8 + 12.0 * t)
    bars = [
        # (from, to: across it; each one's foot and top at its two ends) - a
        # bar along the top bent down into a crossbar on three pointed legs.
        ((0.0, 0.5), ((0.91, 0.97), (0.89, 1.0))),
        ((0.5, 0.55), ((0.89, 1.0), (0.8, 0.99))),
        ((0.55, 0.61), ((0.8, 0.99), (0.64, 0.77))),
        ((0.61, 0.68), ((0.42, 0.77), (0.41, 0.58))),
        ((0.68, 0.84), ((0.41, 0.58), (0.46, 0.58))),
        ((0.84, 0.89), ((0.46, 0.58), (0.36, 0.58))),
        ((0.89, 1.0), ((0.36, 0.58), (0.07, 0.12))),
        ((0.23, 0.61), ((0.41, 0.47), (0.42, 0.48))),
        ((0.53, 0.585), ((0.38, 0.42), (0.04, 0.42))),
        ((0.585, 0.61), ((0.04, 0.42), (0.05, 0.42))),
        ((0.61, 0.68), ((0.05, 0.42), (0.38, 0.42))),
        ((0.03, 0.08), ((0.7, 0.73), (0.52, 0.735))),
        ((0.08, 0.13), ((0.52, 0.735), (0.28, 0.49))),
        ((0.13, 0.17), ((0.28, 0.49), (0.06, 0.47))),
        ((0.17, 0.19), ((0.06, 0.47), (0.07, 0.46))),
        ((0.19, 0.23), ((0.07, 0.46), (0.38, 0.46))),
    ]
    return [
        {"from": (C(at + w * a), 107.6), "to": (C(at + w * b), 107.6), "z": ((z(f0), z(t0)), (z(f1), z(t1))), "mat": "glowGold", "only": ("fl", "nl")}
        for (a, b), ((f0, t0), (f1, t1)) in bars
    ]


_LAX_AISLES = [S(20), C(90), C(72), C(54), C(36), C(18), C(0)]
LOS_ANGELES = {
    "SIDE_BACK": 21.1,
    "END_BACK": 56.5,
    "RC": 46.0,
    "WALL": "plain",
    # (The 300s' and the sides' second deck; all the rest is black.)
    "SEAT": "#2b2152",
    "PLASTER": "#77757a",
    "PANEL": "#c9c6bf",
    "TRIM": "#c98a1e",
    "COLUMN": "#8d8a84",
    "SUITE_WALL": "#5a4a3c",
    "SLAB": "#4c4a4c",
    "RISER_L": "#3c3b3d",
    "STEPS": "#8a8782",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 60.0,
    "TRUSS_PANEL": 18.0,
    "ROOF_Z": 152.0,
    "FLOOR_RING": True,
    # (Banners: between the two end boards.)
    "BANNERS_BACK": 112.0,
    "BANNERS_END": 207.0,
    "BANNERS_LONG": 130.0,
    "DECKS": {
        "at": {"ribbon": 108.5, "ribbons": [(50.2, 52.8), (60.5, 63.1)], "upper": (111.2, 70.5), "top": (154.1, 97.0)},
        "aisleW": 4.0,
        "decks": [
            # The lower bowl's sides, round to the ways out (and to the near
            # right corner's own rows).
            *(
                {
                    "span": span, "front": 21.1, "rows": 17, "rd": 2.75, "z0": 1.5, "rises": [(1, 0.72), (6, 0.8), (9, 0.95), (13, 1.1)], "rise": (1.1, 0.0), "seatW": 1.9, "kind": "dark",
                    "mats": ("slab", "riserL", "concreteL"), "wall": "plaster", "aisles": [S(20), C(90), {"at": C(72), "only": ("fl", "fr", "nl")}, {"at": C(54), "only": ("fl", "fr", "nl"), "rows": (11, 17)}],
                    "cuts": cuts,
                }
                for span, cuts in (
                    (("from", "fl", C(51.5), "fr", C(52.5)), [{"q": "fl", "rows": (0, 11), "a": [(21.1, C(51.5))], "b": [(21.1, C(61.5))]}, {"q": "fr", "rows": (0, 11), "a": [(21.1, C(63))], "b": [(21.1, C(52.5))]}]),
                    (("from", "nr", C(72), "nl", C(38.6)), [{"q": "nl", "rows": (0, 11), "a": [(21.1, C(50))], "b": [(21.1, C(38.6))]}]),
                )
            ),
            # Its ends, over a wall.
            *(
                {
                    "span": span, "front": 23.7, "rows": 15, "rd": 2.9, "z0": 5.8, "rises": [(1, 0.55), (9, 0.75), (13, 0.9)], "rise": (0.9, 0.0), "seatW": 1.9, "kind": "dark",
                    "mats": ("slab", "riserL", "concreteL"), "wall": "black", "lip": 0.3, "cap": "slab",
                    "aisles": [{"at": C(54), "only": ("nr",), "rows": (10, 15)}, {"at": C(36)}, {"at": C(18), "rows": (10, 15)}, C(0)],
                }
                for span in (("from", "fr", C(52.5), "nr", C(72)), ("from", "nl", C(38.6), "fl", C(51.5)))
            ),
            # The row of tables behind it.
            {
                "span": ("ring",), "front": 71.2, "rows": 1, "rd": 3.4, "z0": 17.0, "rise": (0.0, 0.0), "kind": "dark", "seatW": 2.3, "foot": 16.9, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "handrails": False, "aisles": _LAX_AISLES,
            },
            # The second deck: purple along the sides and round to the
            # corners, black at the ends.
            {
                "span": ("ring",), "front": 78.07, "rows": 9, "rd": 2.83, "z0": 21.28, "rise": (1.13, 0.0), "kind": "upper", "seatW": 1.95,
                "kinds": [(("end", C(49.5)), 0, 8, "dark")],
                "foot": 16.9, "wall": "trim", "lip": 1.5, "cap": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "aisles": [*({"at": s, "rows": (6, 9)} for s in _LAX_AISLES), C(62), C(49.5)],
                "ways": [
                    {"at": [S(20), C(72), C(36), C(18)], "w": 9.0, "rows": (0, 6), "foot": 16.9, "door": 8.0, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8},
                    {"at": [C(90), C(54)], "w": 5.0, "rows": (0, 6), "foot": 16.9, "door": 8.0, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8},
                    {"at": [C(0)], "w": 15.5, "rows": (0, 6), "foot": 16.9, "door": 8.0, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8},
                ],
            },
            # The 300s.
            {
                "span": ("ring",), "front": _LAX_UP["front"], "rows": 14, "rd": _LAX_UP["rd"], "z0": _LAX_UP["z0"], "rise": (_LAX_UP["rise"], 0.0), "kind": "upper", "seatW": 1.95,
                "foot": 69.0, "wall": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "short": [(sp, n) for sp, n, _ in _LAX_300 if n < 14],
                "aisles": [
                    *({"at": S(v), "only": q} for v, q in ((22, ("fl", "fr")), (30, ("nl", "nr")))),
                    C(88.5), C(76.5), C(61.5), C(50), C(37), C(26.5), C(12.8), C(0),
                ],
                "ways": [
                    {"at": [C(50), C(37)], "w": 5.0, "rows": (1, 5), "door": 7.6, "h0": 1.2, "h1": 1.2, "stairs": (-1, 1), "stairW": 2.8},
                    {"at": [C(0)], "w": 9.0, "rows": (1, 5), "door": 7.6, "h0": 1.2, "h1": 1.2, "stairs": (-1, 1), "stairW": 2.8},
                ],
                "pens": [
                    {"from": S(25), "to": S(57), "rows": (0, 4), "only": ("fl", "fr"), "wall": "plaster", "lip": 1.0},
                    {"from": S(27.5), "to": S(-27.5), "rows": (0, 5), "only": ("nl",), "wall": "plaster", "lip": 1.0},
                    {"from": C(74.5), "to": C(63), "rows": (0, 4), "wall": "plaster", "lip": 1.0},
                    {"from": C(48), "to": C(39), "rows": (0, 4), "only": ("nl", "nr"), "wall": "plaster", "lip": 1.0},
                    {"from": C(25), "to": C(14), "rows": (0, 4), "wall": "plaster", "lip": 1.0},
                ],
            },
        ],
        "rooms": [
            # The suites, three rings of them (the first not at the lounge).
            *(
                {"span": sp, "D": (109.0, 126.0), "z": z, "every": 18.0, "rows": 2, "step": 0.5, "mats": ("fascia", "suiteWall", "column"), "ceil": "fascia", "lights": 3, "lit": 0.8}
                for sp, z in ((_LAX_SUITES, (40.0, 49.7)), (("ring",), (50.6, 60.0)), (("ring",), (60.9, 69.6)))
            ),
            # The lounge.
            {"span": ("end", _LAX_LOUNGE, "left"), "D": (109.0, 134.0), "z": (40.0, 50.0), "every": 30.0, "rows": 0, "mats": ("fascia", "suiteWall", "column"), "ceil": "fascia", "lights": 4, "lit": 0.8},
        ],
        "strips": [
            # The walk behind the lower bowl.
            {"span": ("ring",), "mat": "slab", "pts": [(67.85, 16.9), (71.2, 16.9)]},
            {"span": ("from", "fl", C(51.5), "fr", C(52.5)), "mat": "riserL", "pts": [(67.85, 15.7), (67.85, 16.9)]},
            {"span": ("from", "nr", C(72), "nl", C(38.6)), "mat": "riserL", "pts": [(67.85, 15.7), (67.85, 16.9)]},
            *({"span": sp, "mat": "riserL", "pts": [(67.2, 14.9), (67.2, 16.9), (67.85, 16.9)]} for sp in (("from", "fr", C(52.5), "nr", C(72)), ("from", "nl", C(38.6), "fl", C(51.5)))),
            {"span": ("ring",), "mat": "slab", "pts": [(74.6, 16.9), (78.07, 16.9)]},
            # The tables: a pale front, a dark top.
            *({"span": ("ring",), "mat": m, "pts": p, "gaps": [("at", s, 4.6) for s in _LAX_AISLES]} for m, p in (("plaster", [(70.4, 16.9), (70.4, 19.5)]), ("woodDark", [(70.4, 19.5), (72.0, 19.5)]), ("black", [(72.0, 19.5), (72.0, 19.2)]))),
            # Behind the second deck: a dark wall, and over it the front of
            # what is above, gold at the ends.
            {"span": ("ring",), "mat": "fascia", "pts": [(103.54, 30.3), (103.54, 35.6), (107.6, 35.6)]},
            {"span": ("end", C(42)), "mat": "trim", "pts": [(107.6, 35.6), (107.6, 40.6)]},
            {"span": ("side", C(42)), "mat": "fascia", "pts": [(107.6, 35.6), (107.6, 40.6)]},
            {"span": ("ring",), "mat": "slab", "pts": [(107.6, 40.6), (109.0, 40.6), (109.0, 39.0)]},
            # The ribbon boards, a slab behind each.
            *(
                {"span": sp, "mat": m, "pts": p}
                for sp, D, z in ((_LAX_SUITES, 108.5, 50.2), (("ring",), 108.5, 60.5), (("ring",), 111.2, 70.5))
                for m, p in (("fascia", [(114.0, z - 0.6), (D, z - 0.6), (D, z)]), ("ribbon", [(D, z), (D, z + 2.6)]), ("fascia", [(D, z + 2.6), (D, z + 2.9), (D + 0.6, z + 2.9), (D + 0.6, z)]))
            ),
            # (Over the lounge: where the first board isn't.)
            {"span": ("end", _LAX_LOUNGE, "left"), "mat": "fascia", "pts": [(114.0, 49.6), (108.5, 49.6), (108.5, 52.8), (109.1, 52.8), (109.1, 50.2)]},
            # The walk along the front of the 300s.
            {"span": ("ring",), "mat": "slab", "pts": [(111.8, 70.9), (116.05, 70.9)]},
            # Behind them: a pale wall, a ledge, the dark.
            *(
                {"span": sp, "mat": m, "pts": p, "n": k}
                for sp, n, top in _LAX_300
                for m, p, k in (("plaster", [(_lax_back(n), _lax_z(n - 1)), (_lax_back(n), top), (_lax_back(n) + 0.8, top)], 2), ("black", [(_lax_back(n) + 0.8, top), (_lax_back(n) + 7.0, top), (_lax_back(n) + 7.0, 152.0)], 2))
            ),
            # The ways out: the floor on in, a lit way under the rows behind.
            *(
                {"span": ("corner", C(a), C(b), q), "mat": m, "pts": p}
                for q, (a, b) in _LAX_WAYS.items()
                for m, p in (("tunnelFloor", [(21.1, 0.02), (62.0, 0.02)]), ("suiteCeil", [(51.35, 8.4), (62.0, 8.4)]), ("concourse", [(62.0, 0.0), (62.0, 8.4)]), ("fascia", [(51.35, 8.4), (51.35, 11.0)]))
            ),
        ],
        "walls": [
            # The sides of the ways out, up over the rows beside them.
            *(
                {"at": C(v), "only": (q,), "mat": "plaster", "pts": [(D0, 0.0), (62.0, 0.0), (62.0, 8.4), (51.35, z1), (D0, z0)]}
                for q, side, end in (("fl", 61.5, 51.5), ("fr", 63.0, 52.5), ("nl", 50.0, 38.6))
                for v, D0, z0, z1 in ((side, 21.1, 3.0, 11.4), (end, 23.7, 7.4, 12.6))
            ),
            # Where the near right corner's rows start over their wall.
            {"at": C(72), "only": ("nr",), "mat": "slab", "pts": [(21.1, 0.0), (23.7, 0.0), (23.7, 6.2), (46.9, 10.9), (67.2, 15.0), (67.2, 13.0), (21.1, 1.0)]},
            # Where the 300s step down in rows.
            *(
                {"at": C(v), "only": q, "mat": "plaster", "pts": [(_lax_back(n0), _lax_z(n0 - 1)), (_lax_back(n1), _lax_z(n1 - 1)), (_lax_back(n1), top), (_lax_back(n0), top)]}
                for v, n0, n1, top, q in ((64, 11, 14, 107.0, ("fl", "fr")), (51.4, 9, 11, 101.0, ("fl", "fr", "nl", "nr")), (39, 7, 9, 97.5, ("fl", "fr", "nl", "nr")), (26, 6, 7, 93.5, ("fl", "fr", "nl", "nr")))
            ),
        ],
        "slants": [
            *(b for at, top in ((14.8, 53.0), (22.8, 53.0), (30.8, 53.0), (38.8, 49.6)) for b in _lax_frame(at, 7.4, top)),
        ],
        "posts": [
            # The columns in the dark over the wall.
            *(
                {"at": at, "D": _lax_back(n) + 5.5, "z": (top, 150.0), "half": (1.3, 1.0), "mat": "column", "only": q}
                for at, n, top, q in (
                    ([S(12), S(36)], 14, 107.0, ("fl", "fr")),
                    ([S(12), S(36)], 11, 101.0, ("nl", "nr")),
                    ([C(89), C(76)], 14, 107.0, ("fl", "fr")),
                    ([C(89), C(76)], 11, 101.0, ("nl", "nr")),
                    ([C(63), C(53)], 11, 101.0, ("fl", "fr", "nl", "nr")),
                    ([C(42.5)], 9, 97.5, ("fl", "fr", "nl", "nr")),
                    ([C(33)], 7, 93.5, ("fl", "fr", "nl", "nr")),
                    ([C(24), C(14.5), C(5)], 6, 93.5, ("fl", "fr", "nl", "nr")),
                )
            ),
        ],
        "blocks": [
            # Chairs on the floor: two rows along each side, twelve behind each
            # basket, back to the ends' wall.
            {"at": (47.0, 64.6), "face": 270, "w": 114.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-20.0, 20.0), "aisleW": 3.6},
            {"at": (47.0, -14.6), "face": 90, "w": 114.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-20.0, 20.0), "aisleW": 3.6},
            {"at": (112.5, 24.5), "face": 180, "w": 71.0, "rows": 13, "pitch": 3.0, "rise": 0.3, "aisles": (-21.5, -1.0, 20.5), "aisleW": 3.6, "within": 22.4, "side": "slab"},
            {"at": (-18.5, 24.5), "face": 0, "w": 71.0, "rows": 13, "pitch": 3.0, "rise": 0.3, "aisles": (-20.5, 1.0, 21.5), "aisleW": 3.6, "within": 22.4, "side": "slab"},
        ],
    },
}
ARENAS["losangeles"] = LOS_ANGELES


# CHASE CENTER, San Francisco (as it was in 2025-26), measured (2026-12-22) off
# its seat views, whose places are known exactly: every row, aisle, way in and
# board solved from two or more of them against the court's lines. Six real
# game photos solved the same way agree with the views' plan to about 3 ft in
# 100, and say its heights are drawn 1/6 too tall: each height here is the
# photos' (_GSW_K times the views').
#   101-106 are the scorer's table's side (the far one here), 107-112 the
# right end, 119-129 the left one. One lower bowl: 5 rows on wheels round the
# floor, 4 deep ones cut by the ways in behind a walk, 16 more; its four
# corners open to the floor, blue inside, a lit board over each. A ribbon
# board and the suites round three sides; over them along the sides the
# theater boxes, a lit wall behind each, and round the right end's corners
# seven rows in their place; the upper bowl, 17 rows, its ways in at the feet
# of its aisles.
#   The left end's own: its lower rows run on back under a low ceiling (125 to
# 129), a board along its edge, and over it, in place of the upper bowl, a bar
# on three steps, its fronts of copper wood; a smooth dark wall leans in from
# each side of the opening.
_GSW_K = 0.86
_GSW_BANK = {"front": 118.0, "rd": 2.92, "z0": 71.0, "rise": 1.6}


def _gsw_z(rows):
    return _GSW_BANK["z0"] + rows * _GSW_BANK["rise"]


def _gsw_st(x, y):
    # A place on the plan (far left quarter) as a station and a distance out.
    dx, dy = -1.0 - x, 9.0 - y
    return (C(math.degrees(math.atan2(dy, dx))), math.hypot(dx, dy) - 9.0)


def _gsw_wall(pts, mat, only=("fl", "nl")):
    # An upright along [(x, y, foot, top), ...].
    return [{"from": _gsw_st(xa, ya), "to": _gsw_st(xb, yb), "z": ((fa, ta), (fb, tb)), "mat": mat, "only": only} for (xa, ya, fa, ta), (xb, yb, fb, tb) in zip(pts, pts[1:])]


_GSW_RING = ("from", "fl", C(46), "nl", C(46))
_GSW_BOOTHS = (("from", "fl", S(54), "fl", S(19)), ("from", "fl", S(9), "fr", S(19)))
_GSW_LEFT = ("end", C(20.5), "left")
# (The theater boxes: 17 a side, 11.9 ft each; where their lamps are.)
_GSW_SCONCES = [S(t) if t <= 48 else C(90 - math.degrees((t - 48) / 110.8)) for t in (max(0.0, j * 11.9 + e) for j in range(9) for e in (-2.1, 2.1)) if t]
_GSW_VOMS = [C(87.5), C(73), C(54.5), C(35), C(17)]
GOLDEN_STATE = {
    "SIDE_BACK": 15.0,
    "END_BACK": 25.0,
    "RC": 24.0,
    "WALL": "plain",
    "SEAT": "#1b2030",
    "PLASTER": "#504e52",
    "PANEL": "#b9ab97",
    "TRIM": "#1d3f8f",
    "COLUMN": "#8b8078",
    "SUITE_WALL": "#5d5048",
    "SLAB": "#8d8c8a",
    "RISER_L": "#7f7e7c",
    "STEPS": "#a3a19d",
    "WOOD": "#5e4138",
    "WOOD_LIGHT": "#8d7363",
    "WOOD_DARK": "#2a211d",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 30.0,
    "TRUSS_PANEL": 15.0,
    "ROOF_Z": 132.0,
    "FLOOR_RING": True,
    # (Banners: its retired numbers hang over the right end.)
    "BANNERS_BACK": 112.0,
    "BANNERS_END": 182.0,
    "BANNERS_LONG": 80.0,
    "DECKS": {
        "at": {"ribbon": 95.0, "ribbons": [(39.2, 42.4), (52.2, 55.8)], "upper": (117.0, 71.0), "top": (167.6, 97.0)},
        "aisleW": 4.0,
        "decks": [
            # The rows on wheels: along the sides, behind the baskets.
            {
                "span": ("side", C(51)), "front": 15.0, "rows": 5, "rd": 2.75, "z0": 1.3, "rise": (0.92, 0.0), "seatW": 1.8, "kind": "dark",
                "mats": ("fascia", "fascia", "slab"), "wall": "fascia", "aisles": [S(0), S(42)], "ends": [(0, "fascia", 0.6)],
            },
            {
                "span": ("end", C(28)), "front": 15.0, "rows": 5, "rd": 2.75, "z0": 1.3, "rise": (0.92, 0.0), "seatW": 1.8, "kind": "dark",
                "mats": ("fascia", "fascia", "slab"), "wall": "fascia", "aisles": [E(0), C(16)], "ends": [(0, "trim", 0.6)],
            },
            # The four deep ones, the ways in between them.
            {
                "span": ("ring",), "front": 30.6, "rows": 4, "rd": 3.68, "z0": 6.7, "rise": (1.2, 0.0), "seatW": 1.95, "kind": "lower",
                "foot": 0.0, "wall": "slab", "lip": 0.0, "mats": ("slab", "slab", "concreteL"), "accent": "slab", "handrails": False,
                "gaps": [("corner", C(28), C(46))], "aisles": [S(0), C(50), E(0), C(16)],
                "ways": [
                    {"at": [S(25)], "w": 11.4, "rows": (0, 4), "door": 7.6, "h0": 2.8, "h1": 3.0, "sign": 0.3, "exit": False, "stairs": (-1, 1), "stairW": 3.6},
                    {"at": [C(69.7)], "w": 5.7, "rows": (0, 4), "door": 7.6, "h0": 2.8, "h1": 3.0, "sign": 0.3, "exit": False, "stairs": (-1, 1), "stairW": 3.2},
                ],
            },
            # The rest of the lower bowl (three rows more at the left end).
            {
                "span": ("ring",), "front": 45.3, "rows": 19, "rd": 2.9, "z0": 11.95, "rise": (0.81, 0.0), "seatW": 1.95, "kind": "lower",
                "foot": 10.2, "wall": "plaster", "lip": 1.2, "cap": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "slab",
                "short": [(("from", "fl", C(20), "nl", C(20)), 16)],
                "aisles": [S(0), S(42.5), C(68.5), {"at": C(48), "rows": (4, 16)}, C(36), C(17), E(0)],
                "ways": [{"at": [S(0), S(42.5), C(69)], "w": 6.0, "rows": (13, 16), "door": 7.6, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8, "only": ("nl", "nr")}],
                "pens": [{"from": S(38.5), "to": S(4), "rows": (13, 16), "only": ("nl", "nr"), "wall": "fascia", "lip": 1.0}],
            },
            # 125 to 129, on back under the ceiling, 127 back of the rest.
            {
                "span": ("end", C(18), "left"), "edge": [(103.0, C(31)), (118.0, C(26)), (133.0, C(21.5)), (166.0, C(17))],
                "front": 103.0, "rows": 20, "rd": 3.05, "z0": 36.5, "rise": (0.74, 0.0), "seatW": 1.95, "kind": "upper",
                "foot": 26.0, "wall": "plaster", "lip": 1.0, "cap": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "plaster", "ends": [(0, "plaster", 1.2)],
                "aisles": [C(2), C(18)], "late": [(("end", C(1.2), "left"), 6)],
            },
            # Round the right end's corners and the ends of the left one's:
            # seven rows over their own ribbon board.
            *(
                {
                    "span": sp, "front": 99.5, "rows": 7, "rd": 2.42, "z0": 53.6, "rise": (2.05, 0.0), "seatW": 1.95, "kind": "upper",
                    "foot": 51.0, "wall": "slab", "lip": 0.6, "mats": ("slab", "riserL", "concreteL"), "aisles": a, "short": [(("end", E(11.2), "right"), 5)],
                }
                for sp, a in (((("from", "fr", C(63), "nr", C(63))), [C(54.5), C(35.5), C(17), E(13.3)]), (("corner", C(62), C(37), "fl", "nl"), [C(56), C(45)]))
            ),
            # The rows along the sides, over the theater boxes.
            {
                "span": ("side", C(63)), "front": 111.2, "rows": 2, "rd": 3.4, "z0": 65.8, "rise": (1.7, 0.0), "seatW": 1.95, "kind": "upper",
                "foot": 65.5, "wall": None, "mats": ("slab", "riserL", "concreteL"), "handrails": False, "aisles": [S(10), S(57), C(72)],
            },
            # The upper bowl.
            {
                "span": ("from", "fl", C(45.5), "nl", C(45.5)), "front": _GSW_BANK["front"], "rows": 17, "rd": _GSW_BANK["rd"], "z0": _GSW_BANK["z0"], "rise": (_GSW_BANK["rise"], 0.0), "seatW": 1.95, "kind": "upper",
                "foot": 66.0, "wall": "slab", "lip": 1.4, "cap": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "slab",
                "late": [(("end", E(16.5), "right"), 5)],
                "aisles": [S(9.5), *_GSW_VOMS, {"at": E(19.5), "only": ("fr", "nr")}],
                "ways": [
                    {"at": [S(0)], "w": 9.0, "rows": (1, 5), "door": 7.6, "h0": 1.6, "h1": 1.8, "stairs": (-1, 1), "stairW": 3.0},
                    {"at": [C(v) for v in (90, 75.5, 57, 37.5, 19.5)], "w": 9.0, "rows": (1, 5), "door": 7.6, "h0": 1.6, "h1": 1.8, "stairs": (-1, 1), "stairW": 3.0},
                ],
            },
        ],
        "rooms": [
            # The suites.
            {"span": _GSW_RING, "D": (96.4, 112.0), "z": (40.8, 50.6), "every": 24.0, "rows": 2, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.5, "ceil": "fascia", "lights": 4, "lit": 0.8},
            *({"span": sp, "D": (93.4, 98.9), "z": (31.4, 37.2), "every": 17.0, "rows": 0, "mats": ("plaster", "panel", "slab"), "postW": 0.35, "ceil": "fascia", "counter": False, "lights": 2, "lit": 0.6} for sp in _GSW_BOOTHS),
            # The theater boxes, lit walls behind them.
            {"span": ("side", C(62.5)), "D": (101.8, 111.0), "ceilD": 108.4, "z": (53.0, 62.8), "every": 12.0, "rows": 2, "step": 0.6, "mats": ("fascia", "panel", "black"), "postW": 0.9, "ceil": "fascia", "counter": False, "lights": 3, "lit": 1.6},
        ],
        "strips": [
            # The walk behind the rows on wheels, and the rail's glass.
            *({"span": sp, "mat": m, "pts": p} for sp in (("side", C(46)), ("end", C(28))) for m, p in (("fascia", [(28.75, 4.98), (28.75, 6.7)]), ("slab", [(28.75, 6.7), (30.6, 6.7)]))),
            # The boards over the corners' ways out and the ways in.
            {"span": ("corner", C(29), C(45.4)), "mat": "ribbon", "pts": [(43.6, 10.3), (43.6, 12.5)]},
            {"span": ("corner", C(28), C(46)), "mat": "slab", "pts": [(44.0, 10.0), (43.5, 10.0), (43.5, 10.3)]},
            {"span": ("corner", C(28), C(46)), "mat": "slab", "pts": [(43.5, 12.5), (43.5, 12.9), (45.3, 12.9)]},
            {"span": ("at", S(25), 4.6), "mat": "ribbon", "pts": [(45.1, 14.35), (45.1, 16.2)]},
            {"span": ("at", C(69.7), 2.2), "mat": "ribbon", "pts": [(45.1, 14.35), (45.1, 16.2)]},
            # The corners' ways out: the floor on in, a dark way under the rows.
            {"span": ("corner", C(28), C(46)), "mat": "tunnelFloor", "pts": [(15.0, 0.02), (62.0, 0.02)], "n": 2},
            {"span": ("corner", C(28), C(46)), "mat": "black", "pts": [(43.6, 10.2), (62.0, 10.2)], "n": 2},
            {"span": ("corner", C(28), C(46)), "mat": "black", "pts": [(62.0, 0.0), (62.0, 10.2)]},
            # Behind the lower bowl: a walk, dark clubs to the suites' floor.
            {"span": _GSW_RING, "mat": "slab", "pts": [(91.7, 24.1), (99.0, 24.1)]},
            {"span": ("from", "fl", C(20), "fl", C(46)), "mat": "slab", "pts": [(91.7, 24.1), (120.0, 24.1)]},
            {"span": ("from", "nl", C(46), "nl", C(20)), "mat": "slab", "pts": [(91.7, 24.1), (120.0, 24.1)]},
            {"span": ("side", C(60)), "mat": "plaster", "pts": [(99.0, 24.1), (99.0, 38.6)]},
            *({"span": sp, "mat": "black", "pts": [(99.0, 24.1), (99.0, 38.6)]} for sp in (("from", "fr", C(60), "nr", C(60)), ("corner", C(60), C(46), "fl", "nl"))),
            # The far side's broadcast booths: a wall up behind the last row,
            # lit windows over it.
            *({"span": sp, "mat": m, "pts": p} for sp in _GSW_BOOTHS for m, p in (("plaster", [(93.4, 24.1), (93.4, 31.4), (94.0, 31.4)]), ("plaster", [(93.4, 37.2), (93.4, 38.6), (95.0, 38.6)]))),
            {"span": _GSW_RING, "mat": "fascia", "pts": [(99.0, 38.6), (95.0, 38.6), (95.0, 39.2)]},
            # The first ribbon board.
            {"span": _GSW_RING, "mat": "ribbon", "pts": [(95.0, 39.2), (95.0, 42.4)]},
            {"span": _GSW_RING, "mat": "fascia", "pts": [(95.0, 42.4), (95.0, 42.7), (95.6, 42.7), (95.6, 39.6), (96.4, 39.6)]},
            # The suites' half walls of pale wood.
            {"span": _GSW_RING, "mat": "woodLight", "pts": [(102.3, 40.8), (102.3, 44.2), (102.7, 44.2)]},
            # The second: along the sides, lower round the corners.
            *(
                {"span": sp, "mat": m, "pts": p}
                for sp, D, z0, z1 in ((("side", C(63)), 100.6, 51.6, 55.2), (("from", "fr", C(61.5), "nr", C(61.5)), 98.6, 50.6, 53.4), (("corner", C(61), C(41), "fl", "nl"), 98.6, 50.6, 53.4))
                for m, p in (("fascia", [(112.0, z0 - 0.4), (D, z0 - 0.4), (D, z0)]), ("ribbon", [(D, z0), (D, z1)]), ("fascia", [(D, z1), (D, z1 + 0.25), (D + 0.8, z1 + 0.25), (D + 0.8, z0)]))
            ),
            # Over the theater boxes: a dark front, the walk on top.
            {"span": ("side", C(63)), "mat": "fascia", "pts": [(111.0, 62.8), (109.6, 62.8), (109.6, 65.4)]},
            {"span": ("side", C(63)), "mat": "slab", "pts": [(109.6, 65.4), (109.6, 66.4), (110.1, 66.4), (110.1, 65.8), (111.2, 65.8)]},
            # The walks in front of the upper bowl.
            {"span": ("side", C(63)), "mat": "slab", "pts": [(118.0, 67.5), (118.0, 66.0)]},
            {"span": ("from", "fr", C(63), "nr", C(63)), "mat": "slab", "pts": [(116.4, 65.9), (118.0, 65.9)]},
            {"span": ("corner", C(63), C(45), "fl", "nl"), "mat": "slab", "pts": [(116.4, 65.9), (118.0, 65.9)]},
            # The upper bowl's middle at the right end: a floor behind five rows, a
            # dark wall, the rest of its rows over that.
            {"span": ("end", E(11.2), "right"), "mat": "slab", "pts": [(111.6, 61.8), (111.6, 67.4), (112.0, 67.4), (112.0, 66.0), (116.4, 66.0)]},
            {"span": ("end", E(16.5), "right"), "mat": "slab", "pts": [(116.4, 66.0), (118.6, 66.0)]},
            {"span": ("end", E(16.5), "right"), "mat": "panel", "pts": [(118.6, 66.0), (118.6, 78.0), (132.6, 78.0)]},
            {"span": ("end", E(16.5), "right"), "mat": "slab", "pts": [(132.6, 77.4), (132.2, 77.4), (132.2, 80.4), (132.6, 80.4), (132.6, 79.0)]},
            # Behind the upper bowl: a walk, the wall.
            {"span": ("from", "fl", C(45.5), "nl", C(45.5)), "mat": "slab", "pts": [(167.6, 96.7), (171.0, 96.7)]},
            {"span": ("from", "fl", C(45.5), "nl", C(45.5)), "mat": "plaster", "pts": [(171.0, 96.7), (171.0, 114.0)], "n": 2},
            {"span": ("ring",), "mat": "black", "pts": [(171.0, 114.0), (171.0, 132.0)]},
            {"span": ("from", "nl", C(45.5), "fl", C(45.5)), "mat": "plaster", "pts": [(171.0, 60.0), (171.0, 114.0)], "n": 2},
            # The floor behind 201 and 225.
            *(
                {"span": ("corner", C(a), C(45.5), "fl", "nl"), "mat": "slab", "pts": [(D0, 65.9), (D1, 65.9)]}
                for a, D0, D1 in ((33, 116.4, 122.0), (28, 122.0, 134.0), (24.5, 134.0, 148.0), (21, 148.0, 171.0))
            ),
            # The left end: the back wall under the bar, the ceiling, its
            # board, the dark over it.
            {"span": ("end", C(24), "left"), "mat": "plaster", "pts": [(165.0, 50.0), (165.0, 66.0)]},
            {"span": _GSW_LEFT, "mat": "plaster", "pts": [(165.0, 65.8), (143.6, 65.8)], "n": 2},
            {"span": _GSW_LEFT, "mat": "ribbon", "pts": [(143.5, 66.0), (143.5, 69.8)]},
            {"span": _GSW_LEFT, "mat": "fascia", "pts": [(143.6, 65.8), (143.5, 66.0)]},
            {"span": _GSW_LEFT, "mat": "fascia", "pts": [(143.5, 69.8), (144.2, 69.8), (144.2, 73.8)]},
            # 127's front, its board.
            {"span": ("end", C(1.2), "left"), "mat": "plaster", "pts": [(103.0, 26.0), (103.0, 37.5), (103.5, 37.5), (103.5, 36.5)]},
            {"span": ("end", C(1.2), "left"), "mat": "slab", "pts": [(103.5, 36.5), (120.8, 36.5)]},
            {"span": ("end", C(1.2), "left"), "mat": "ribbon", "pts": [(120.6, 38.0), (120.6, 41.6)]},
            # The corners beside it: a dark wall in the shade of the slope.
            {"span": ("corner", C(29), C(46), "fl", "nl"), "mat": "fascia", "pts": [(120.0, 24.1), (120.0, 50.0)]},
        ],
        "walls": [
            # Down the sides of the corners' ways out: the ends' blue.
            *(
                {"at": C(v), "mat": m, "pts": [(D0, 0.0), (62.0, 0.0), (62.0, 10.2), (45.3, 13.6), (30.6, 8.8), (28.75, 7.6), (D0, 3.0)]}
                for v, D0, m in ((45.75, 28.75, "fascia"), (28.25, 15.0, "trim"))
            ),
            # Where the theater boxes end: a pale wall down past the rows.
            {"at": C(63), "mat": "slab", "pts": [(98.6, 50.4), (111.5, 50.4), (118.0, 66.0), (118.0, 68.6), (109.6, 66.6), (100.0, 56.0)]},
            # The upper bowl's ends, the suites'.
            {"at": C(45.5), "only": ("fl", "nl"), "mat": "plaster", "pts": [(118.0, 65.9), (171.0, 65.9), (171.0, 99.0), (167.6, 98.4), (118.0, 72.6)]},
            {"at": C(46), "only": ("fl", "nl"), "mat": "plaster", "pts": [(95.0, 38.6), (120.0, 38.6), (120.0, 51.0), (98.6, 51.0), (95.0, 42.7)]},
            {"at": C(46), "only": ("fl", "nl"), "mat": "plaster", "pts": [(99.0, 24.1), (120.0, 24.1), (120.0, 38.6), (99.0, 38.6)]},
        ],
        "slants": [
            # The smooth walls leaning in either side of the opening.
            *_gsw_wall([(-78.4, -58.6, 50.2, 53.8), (-107.4, -54.7, 48.4, 68.2), (-127.0, -51.5, 48.4, 68.2), (-150.0, -46.9, 49.4, 66.0), (-172.0, -42.4, 55.0, 66.0)], "plaster"),
        ],
        "hung": [
            # The bar: three steps of copper wood, a row of seats behind the
            # first two, a round stand out over its front either side.
            {"line": [(-143.8, 117.0), (-143.8, -67.0)], "side": -1, "sect": [("wood", [(0.0, 73.4), (0.0, 78.6), (0.6, 78.6)]), ("fascia", [(26.0, 73.4), (0.0, 73.4)]), ("fascia", [(0.6, 78.6), (0.6, 74.2), (9.6, 74.2)])], "rows": [(4.0, 74.2)], "kind": "dark"},
            *({"line": [(-153.4, y1), (-153.4, y0)], "side": -1, "sect": [("wood", [(0.0, 74.2), (0.0, 82.4), (0.6, 82.4)]), ("fascia", [(0.6, 82.4), (0.6, 78.4), (8.4, 78.4)])], "rows": [(4.0, 78.4)], "kind": "dark"} for y0, y1 in ((-64.0, 21.0), (29.0, 114.0))),
            {"line": [(-161.8, 112.0), (-161.8, -62.0)], "side": -1, "sect": [("wood", [(0.0, 78.4), (0.0, 86.0), (0.6, 86.0)]), ("fascia", [(0.6, 86.0), (0.6, 82.2), (14.0, 82.2)])]},
            *({"line": [(-149.0 + 7.6 * math.cos(math.radians(t)), y - 7.6 * math.sin(math.radians(t))) for t in range(-90, 91, 30)], "side": -1, "sect": [("wood", [(0.0, 73.2), (0.0, 82.8), (0.6, 82.8), (0.6, 79.0)]), ("fascia", [(7.0, 73.2), (0.0, 73.2)])]} for y in (-14.0, 64.0)),
        ],
        "posts": [
            # Its lamps in pairs along the wall; the dark legs under it.
            {"at": [E(v) for v in (3.4, 5.2, 9.6, 11.4)], "D": 118.5, "z": (69.0, 70.8), "half": (0.7, 0.1), "mat": "black", "only": ("fr", "nr")},
            {"at": [E(2), *(C(v) for v in (1.5, 3, 6.5, 8, 11.5, 13, 16.5, 18))], "D": 170.4, "z": (90.0, 91.6), "half": (0.45, 0.2), "mat": "glowWarm", "only": ("fl", "nl")},
            # The columns behind the lower bowl.
            {"at": [S(12), S(36), C(86), C(73.5), C(61)], "D": 97.0, "z": (24.1, 38.6), "half": (1.2, 0.6), "mat": "column", "only": ("nl", "nr")},
            {"at": [C(86), C(73.5), C(61)], "D": 97.0, "z": (24.1, 38.6), "half": (1.2, 0.6), "mat": "column", "only": ("fl", "fr")},
            {"at": [C(v) for v in (48, 36, 24, 12)], "D": 97.0, "z": (24.1, 38.6), "half": (1.2, 0.6), "mat": "column", "only": ("fr", "nr")},
            # The theater boxes' lamps, two to a box.
            {"at": _GSW_SCONCES, "D": 110.7, "z": (58.4, 59.7), "half": (0.32, 0.15), "mat": "glowWarm"},
            {"at": [E(12), C(12)], "D": 158.0, "z": (48.0, 66.0), "half": (0.8, 0.8), "mat": "black", "only": ("fl", "nl")},
        ],
        "blocks": [
            # Chairs on the floor: two rows along each side, one behind each
            # basket.
            {"at": (47.0, 58.6), "face": 270, "w": 104.0, "rows": 2, "pitch": 2.75, "z0": 0.3, "rise": 0.35, "aisles": (-20.0, 20.0), "aisleW": 3.6},
            {"at": (47.0, -8.6), "face": 90, "w": 104.0, "rows": 2, "pitch": 2.75, "z0": 0.3, "rise": 0.35, "aisles": (-20.0, 20.0), "aisleW": 3.6},
        ],
    },
}
ARENAS["goldenstate"] = GOLDEN_STATE


# KASEYA CENTER, Miami (its center board and corner boards of 2024), measured
# (2026-12-22) off its seat views, whose places are known exactly, and checked
# for size on a photo from a game in it. 105-108 are the scorer's table's side
# (the far one here), 101 and 124 the left end, 112-114 the right one.
#   Every row and ring round the same four points, 73 ft along the floor and
# 36 across from its middle: the ends' rows come on down between them to 17 ft
# from the baseline, 33 of them in one slope; the sides' start lower and are a
# wall under the ends' where they meet; three rows of the sides' over a cross
# aisle, between the ways in. Seats red low down and gold over them, the line
# between them in flames; the pulled-out rows in front black. A row of loges
# and the suites along the sides, a dark lounge open round the ends, a ribbon
# board over them all the way round; the 300s up the sides, a few rows of them
# on round the ends under the 400s, which hang out over them with a ribbon
# board of their own. A dark wall behind, a deep black grid of steel over it.
_MIA_UP = {"front": 91.7, "rd": 2.61, "z0": 53.8, "rise": 1.8}
_MIA_400 = {"front": 89.3, "rd": 2.75, "z0": 66.7, "rise": 1.78}
_mia_z = lambda u, n: u["z0"] + n * u["rise"]
_mia_back = lambda u, n: u["front"] + n * u["rd"]
_MIA_END = C(62)  # where the ends' rows meet the sides'
_MIA_400_END = C(66.5)
# How many rows the 300s have along the sides, and the 400s round the ends:
# (from, to, rows), fewer the further from the middle.
_MIA_300_N = [(C(66.5), C(77), 10), (C(77), S(71), 13), (S(71), S(35.5), 18), (S(35.5), S(0), 21)]
_MIA_400_N = [(C(66.5), C(51.5), 10), (C(51.5), C(33), 11), (C(33), C(17), 13), (C(17), E(35), 15), (E(35), E(0), 16)]


def _mia_edges(runs, up):
    """The wall behind a deck whose rows step down away from its middle, the
    dark over it, and the bits of wall across the steps."""
    strips, walls = [], []
    for i, (a, b, n) in enumerate(runs):
        d, z = _mia_back(up, n), _mia_z(up, n - 1)
        sp = ("corner", a, b)
        strips.append({"span": sp, "mat": "slab", "pts": [(d, z), (d, z + 3.2), (d + 0.5, z + 3.2)]})
        strips.append({"span": sp, "mat": "black", "n": 2, "pts": [(d + 0.5, z + 3.2), (d + 0.5, z - 6.0), (d + 16.0, z - 6.0), (d + 16.0, 134.0)]})
        if i + 1 < len(runs):
            m = runs[i + 1][2]
            d1, z1 = _mia_back(up, m), _mia_z(up, m - 1)
            walls.append({"at": b, "mat": "slab", "pts": [(d, z - 2.0), (d1, z1 - 2.0), (d1, z1 + 3.2), (d, z + 3.2)]})
    return strips, walls


_MIA_300_S, _MIA_300_W = _mia_edges(_MIA_300_N, _MIA_UP)
_MIA_400_S, _MIA_400_W = _mia_edges(_MIA_400_N, _MIA_400)
# Where the gold seats are: (quarter, station, from row, to row), read off the
# seat views seat by seat.
_MIA_SIDE_GOLD = [
    ("fl", S(65.9), 8, 21), ("fl", S(60.8), 9, 21), ("fl", S(55.7), 11, 21), ("fl", S(50.6), 11, 21), ("fl", S(45.5), 13, 21), ("fl", S(40.4), 15, 21),
    ("fl", S(30.2), 16, 21), ("fl", S(25.1), 16, 21), ("fl", S(20), 15, 21), ("fl", S(14.9), 12, 21), ("fl", S(9.8), 10, 21), ("fl", S(4.7), 8, 21),
    ("fr", S(5.5), 8, 21), ("fr", S(10.6), 9, 21), ("fr", S(15.7), 9, 21), ("fr", S(20.8), 9, 21), ("fr", S(25.9), 9, 21), ("fr", S(31), 7, 21),
    ("fr", S(41.2), 0, 21), ("fr", S(46.3), 0, 20), ("fr", S(51.4), 8, 19), ("fr", S(56.5), 9, 20), ("fr", S(61.6), 10, 21), ("fr", S(66.7), 11, 21),
    ("fl", C(68), 7, 21), ("fr", C(68), 13, 21), ("nl", S(65.9), 12, 21), ("nl", S(60.8), 13, 21), ("nl", S(55.7), 13, 21), ("nl", S(50.6), 13, 21),
    ("nl", S(45.5), 14, 21), ("nl", S(40.4), 14, 21), ("nl", S(30.2), 14, 21), ("nl", S(25.1), 13, 21), ("nl", S(20), 13, 21), ("nl", S(14.9), 12, 21),
    ("nl", S(9.8), 11, 21), ("nl", S(4.7), 11, 21), ("nr", S(5.5), 10, 21), ("nr", S(10.6), 9, 21), ("nr", S(15.7), 8, 21), ("nr", S(20.8), 0, 20),
    ("nr", S(25.9), 8, 18), ("nr", S(31), 8, 18), ("nr", S(41.2), 9, 17), ("nr", S(46.3), 9, 17), ("nr", S(51.4), 9, 17), ("nr", S(56.5), 10, 17),
    ("nr", S(61.6), 10, 18), ("nr", S(66.7), 10, 18), ("nl", C(68), 10, 21), ("nr", C(68), 11, 20),
]
_MIA_OVER_GOLD = [
    ("fl", S(60.8), 0, 3), ("fl", S(50.6), 0, 4), ("fl", S(20), 0, 4), ("fl", S(9.8), 0, 4), ("fr", S(10.6), 0, 4), ("fr", S(20.8), 0, 4),
    ("fr", S(51.4), 1, 2), ("fr", S(61.6), 0, 2), ("fl", C(68), 0, 3), ("fr", C(68), 0, 4), ("nl", S(60.8), 0, 4), ("nl", S(50.6), 0, 4),
    ("nl", S(20), 0, 4), ("nl", S(9.8), 0, 2), ("nr", S(10.6), 0, 2), ("nr", S(20.8), 1, 2), ("nr", S(51.4), 1, 2), ("nr", S(61.6), 1, 2),
    ("nl", C(68), 0, 4), ("nr", C(68), 1, 2),
]
_MIA_END_GOLD = [
    ("fl", E(32), 16, 26), ("fl", E(25.5), 19, 28), ("fl", E(19), 20, 26), ("fl", E(12.5), 19, 24), ("fl", E(6), 18, 24), ("nl", E(7), 16, 25),
    ("nl", E(13.5), 14, 28), ("nl", E(20), 15, 28), ("nl", E(26.5), 16, 33), ("fl", C(6), 15, 29), ("fl", C(18), 16, 30), ("fl", C(30), 18, 28),
    ("fl", C(42), 14, 30), ("fl", C(55), 13, 33), ("nl", C(6), 18, 28), ("nl", C(18), 20, 28), ("nl", C(30), 21, 28), ("nl", C(42), 18, 28),
    ("nl", C(55), 16, 30), ("fr", E(32), 22, 26), ("fr", E(25.5), 22, 26), ("fr", E(19), 23, 27), ("fr", E(12.5), 24, 27), ("fr", E(6), 23, 27),
    ("nr", E(7), 20, 27), ("nr", E(13.5), 17, 27), ("nr", E(20), 13, 27), ("nr", E(26.5), 14, 27), ("fr", C(6), 22, 26), ("fr", C(18), 13, 27),
    ("fr", C(30), 0, 28), ("fr", C(42), 0, 28), ("fr", C(55), 13, 28), ("nr", C(6), 17, 24), ("nr", C(18), 18, 26), ("nr", C(30), 20, 27),
    ("nr", C(42), 20, 28), ("nr", C(55), 20, 29),
]
_MIA_VOM = {"door": 8.0, "h0": 1.4, "h1": 1.4, "lit": "glowWarm", "stairs": (-1, 1), "stairW": 2.8}
MIAMI = {
    "SIDE_BACK": 17.5,
    "END_BACK": 32.9,
    "RC": 6.5,
    "WALL": "plain",
    "SEAT": "#a81218",
    "SEAT_THIRD": "#c4610f",
    "PLASTER": "#8f887c",
    "PANEL": "#a49d90",
    "TRIM": "#7d1118",
    "COLUMN": "#5b4636",
    "SUITE_WALL": "#5a4a3c",
    "SLAB": "#7f7a70",
    "RISER_L": "#6f6a62",
    "STEPS": "#97928a",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 34.0,
    "TRUSS_PANEL": 17.0,
    "ROOF_Z": 136.0,
    # (The titles' banners low over the right end, the rest over the far side.)
    "BANNERS_END": 150.0,
    "BANNERS_LONG": 128.0,
    "BANNERS_END_Z": 87.0,
    "BANNERS_BACK": 74.0,
    "CATWALK": (-26.0, 120.0, -78.0, 128.0),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 103.0,
    "LAMP_LONG": 6.5,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 87.5, "ribbons": [(50.0, 52.5), (64.3, 67.0)], "upper": (89.3, 66.7), "top": (146.6, 92.0)},
        "bends": True,
        "aisleW": 3.6,
        "decks": [
            # The sides' lower rows, the last of them along the cross aisle.
            {
                "span": ("side", _MIA_END), "front": 17.5, "rows": 21, "rd": 2.75, "z0": 2.7, "rises": [(1, 1.0), (4, 1.15), (7, 1.25), (10, 1.35), (14, 1.43)], "seatW": 1.75,
                "kinds": [(("ring",), 0, 8, "dark")],
                "paint": [("third", _MIA_SIDE_GOLD)],
                "mats": ("slab", "riserL", "concreteL"), "stepMats": [(9, "trim", "trim")], "wall": "black", "ends": [(17.5, "slab", 2.0)], "accent": "slab",
                "aisles": [S(71), S(35.5), {"at": S(8.5), "rows": (0, 8)}, {"at": S(0), "rows": (7, 21)}],
                "ways": [{"at": [S(20.5)], "w": 5.0, "rows": (0, 6), "foot": 0.05, "door": 7.0, "sign": 2.3, "lip": 0.5, "h0": 0.3, "h1": 0.3, "stairs": (), "lit": "glowWarm"}],
            },
            # Its rows over the cross aisle, between the ways in.
            {
                "span": ("side", _MIA_END), "front": 75.25, "rows": 4, "rd": 2.8, "z0": 28.9, "rise": (1.55, 0.0), "seatW": 1.75, "foot": 27.6, "paint": [("third", _MIA_OVER_GOLD)],
                "mats": ("slab", "riserL", "concreteL"), "stepMats": [(0, "trim", "trim")], "wall": "slab", "lip": 0.3, "accent": "panel",
                "ways": [{**_MIA_VOM, "at": [S(35.5), S(0)], "w": 9.5, "rows": (0, 4), "foot": 27.65, "lip": 3.6, "sign": 2.4}, {**_MIA_VOM, "at": [S(71)], "w": 7.5, "rows": (0, 4), "foot": 27.65, "lip": 3.6, "sign": 2.4}, {**_MIA_VOM, "at": [C(66)], "w": 7.0, "rows": (0, 4), "foot": 27.65, "lip": 3.6, "sign": 2.4, "stairs": ()}],
            },
            # The ends, in one slope: on the floor between the corners, and
            # from over the corners' ways out on, round to the sides'.
            {
                "span": ("end", _MIA_END), "edge": [(1.6, E(36)), (32.5, E(36)), (32.51, _MIA_END)], "front": 1.6, "rows": 33, "rd": 2.816, "z0": 2.9, "rises": [(1, 0.9), (10, 0.98), (18, 1.06), (27, 1.55)], "seatW": 1.75,
                "kinds": [(("ring",), 0, 13, "dark")],
                "paint": [("third", _MIA_END_GOLD)],
                "mats": ("slab", "riserL", "concreteL"), "stepMats": [(14, "trim", "trim")], "wall": "slab", "ends": [(1.6, "slab", 2.0)], "accent": "panel",
                "late": [(("at", E(29.5), 7.6, "nl", "nr"), 4)],
                "aisles": [{"at": E(0), "rows": (0, 26)}, {"at": E(35), "only": ("fl", "fr"), "rows": (0, 26)}, {"at": E(35), "only": ("nl", "nr"), "rows": (14, 26)}, {"at": C(37), "rows": (11, 24)}],
                "ways": [
                    {"at": [E(29.5)], "only": ("nl", "nr"), "w": 15.0, "rows": (4, 13), "foot": 0.05, "door": 11.0, "sign": 3.6, "lip": 0.6, "h0": 0.6, "h1": 0.6, "stairs": (), "lit": "glowWarm"},
                    {**_MIA_VOM, "at": [E(0), E(35)], "w": 5.5, "rows": (26, 31), "lip": 1.6, "sign": 1.9},
                    {**_MIA_VOM, "at": [C(37)], "w": 5.0, "rows": (24, 31), "lip": 1.2, "sign": 1.6},
                ],
            },
            # The loges along the sides, over their wall.
            {
                "span": ("side", _MIA_END), "front": 87.9, "rows": 2, "rd": 3.6, "z0": 39.1, "rise": (1.6, 0.0), "kind": "upper", "seatW": 1.75, "foot": 33.5,
                "mats": ("slab", "slab", "concreteL"), "wall": "plaster", "lip": 2.2, "cap": "plaster", "handrails": False,
            },
            # The 300s, up the sides.
            {
                "span": ("side", _MIA_400_END), "front": _MIA_UP["front"], "rows": 21, "rd": _MIA_UP["rd"], "z0": _MIA_UP["z0"], "rise": (_MIA_UP["rise"], 0.0), "kind": "upper", "seatW": 1.75,
                "foot": 50.0, "wall": "slab", "mats": ("slab", "riserL", "concreteL"), "accent": "panel",
                "short": [(("corner", a, b), n) for a, b, n in _MIA_300_N[:-1]],
                "aisles": [S(71), S(35.5), S(0), C(77)],
                "ways": [
                    {**_MIA_VOM, "at": [S(0), S(71)], "w": 11.0, "rows": (1, 6)},
                    {**_MIA_VOM, "at": [S(35.5), C(77)], "w": 5.0, "rows": (1, 6), "lit": None},
                ],
            },
            # A few rows of them on round the ends, under the 400s.
            {
                "span": ("end", _MIA_400_END), "front": _MIA_UP["front"], "rows": 5, "rd": _MIA_UP["rd"], "z0": _MIA_UP["z0"], "rise": (1.5, 0.0), "kind": "upper", "seatW": 1.75,
                "foot": 50.0, "wall": "slab", "mats": ("slab", "riserL", "concreteL"), "handrails": False,
                "aisles": [E(0), E(35), C(16), C(34), C(52)],
            },
            # The 400s, over the ends.
            {
                "span": ("end", _MIA_400_END), "front": _MIA_400["front"], "rows": 16, "rd": _MIA_400["rd"], "z0": _MIA_400["z0"], "rise": (_MIA_400["rise"], 0.0), "kind": "upper", "seatW": 1.75,
                "foot": 64.0, "wall": "slab", "ends": [(80.0, "slab", 2.6)], "mats": ("slab", "riserL", "concreteL"), "accent": "panel",
                "short": [(("corner", a, b), n) for a, b, n in _MIA_400_N[:-1]],
                "aisles": [E(0), E(36), C(15), C(33), C(53)],
                "ways": [{**_MIA_VOM, "at": [E(0), E(36), C(15), C(33), C(53)], "w": 5.0, "rows": (1, 6), "lit": None}],
            },
        ],
        "rooms": [
            # The suites, behind the loges.
            {"span": ("side", _MIA_END), "D": (95.1, 111.0), "z": (41.0, 49.6), "every": 21.0, "rows": 0, "mats": ("panel", "suiteWall", "column"), "ceil": "fascia", "lights": 3, "lit": 0.7},
            # The lounge round each end.
            {"span": ("end", _MIA_END), "D": (97.5, 118.0), "z": (41.0, 49.6), "every": 24.0, "rows": 0, "mats": ("fascia", "suiteWall", "column"), "ceil": "fascia", "lights": 2, "lit": 0.45},
        ],
        "strips": [
            # The way along between the sides' rows.
            {"span": ("side", _MIA_END), "mat": "riserL", "pts": [(75.2, 27.6), (75.25, 27.6)]},
            # Over the sides' last rows, and the ends': the wall, its top.
            {"span": ("side", _MIA_END), "mat": "plaster", "pts": [(86.45, 33.5), (86.45, 36.6), (87.9, 36.6)]},
            {"span": ("end", _MIA_END), "mat": "plaster", "pts": [(94.53, 37.2), (94.53, 43.4), (95.6, 43.4)]},
            {"span": ("end", _MIA_END), "mat": "woodDark", "pts": [(95.6, 43.4), (97.5, 43.4), (97.5, 41.0)]},
            # The ribbon boards, a slab behind each and under what is over it.
            *(
                {"span": sp, "mat": m, "pts": p}
                for sp, D, z, h, back in ((("ring",), 87.5, 50.0, 2.5, 112.0), (("end", _MIA_400_END), 87.6, 64.3, 2.7, 112.0))
                for m, p in (("fascia", [(back, z - 0.5), (D, z - 0.5), (D, z)]), ("ribbon", [(D, z), (D, z + h)]), ("fascia", [(D, z + h), (D, z + h + 0.3), (D + 0.6, z + h + 0.3)]))
            ),
            {"span": ("side", _MIA_400_END), "mat": "slab", "pts": [(88.1, 52.8), (91.7, 52.8)]},
            {"span": ("end", _MIA_400_END), "mat": "slab", "pts": [(88.1, 52.8), (91.7, 52.8)]},
            # Behind the ends' few rows: the dark.
            {"span": ("end", _MIA_400_END), "mat": "black", "pts": [(104.75, 59.8), (108.0, 59.8), (108.0, 63.8)]},
            *_MIA_300_S,
            *_MIA_400_S,
            # Over the ways out at the corners: a lit board, a dark door.
            {"span": ("corner", C(4), C(62)), "mat": "slab", "pts": [(30.0, 0.0), (30.0, 14.6), (30.6, 14.6), (30.6, 12.0), (32.6, 12.0)]},
            *({"span": ("corner", C(20), C(46)), "mat": m, "pts": p} for m, p in (("glowWarm", [(29.9, 11.4), (29.9, 14.4)]), ("black", [(29.9, 0.0), (29.9, 9.0)]))),
        ],
        "walls": [
            *_MIA_300_W,
            *_MIA_400_W,
            # Beside the near corners' ways in for trucks, in front of them.
            *({"at": E(v), "only": ("nl", "nr"), "mat": "slab", "pts": [(1.6, 0.0), (12.9, 0.0), (12.9, 7.4), (1.6, 3.6)]} for v in (21.9,)),
        ],
        "blocks": [
            # Chairs on the floor along each side and behind each basket.
            {"at": (47.0, 63.8), "face": 270, "w": 138.0, "rows": 1, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-35.5, -20.5, 20.5, 35.5), "aisleW": 4.5},
            {"at": (47.0, -13.8), "face": 90, "w": 138.0, "rows": 1, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-35.5, -20.5, 20.5, 35.5), "aisleW": 4.5},
        ],
    },
}
ARENAS["miami"] = MIAMI


# PHILADELPHIA'S (the Wells Fargo Center, Xfinity Mobile Arena since 2025; its
# seats black since 2020), measured (2026-12-23) off its seat views, whose
# places are known exactly: every row, aisle, way in and board solved from two
# or more of them against the court's lines. A real game photo of a full house,
# solved the same way, agrees with their plan to 2 ft in 100 and says their
# heights are drawn 1/20 too tall: each height here is the photo's.
#   A hockey building: everything runs round a rink's 200 x 85 ft, one shape
# from the floor to the roof. 101-112 are the scorer's table's side's half (the
# far one here), 107 the left end, 119 the right one. One lower bowl, 28 rows
# along the sides; its corners open to the floor under a slab, the ends' rows
# between them over a wall (black, as are the floor's others), low ones first; behind each basket a bank of
# seats out on the floor. Ways in all round two thirds up it, club seats over a
# ledge round the ends in place of its last rows. Two ribbon boards, a ring of
# suites between them; the upper deck, 15 rows, one all the way round; over its
# back rows a white parapet and an open gallery, dark steel over that (these
# from five real photos, their cameras solved: the views draw them too far in).
def _phi_z(r):
    # The lower bowl's rows along the sides.
    return 1.2 + 0.99 * r + 0.0055 * r * (r - 1)


_PHI_LOW = {"rd": 2.793, "seatW": 1.85, "kind": "lower", "mats": ("concreteL", "riserL", "concreteL"), "accent": "slab"}
_PHI_FRONT = 21.2  # its first row's
_PHI_ENDS = ("from", "fr", C(50), "nr", C(50)), ("from", "nl", C(50), "fl", C(50))
_PHI_WAY = {"w": 7.0, "door": 6.6, "h0": 2.6, "h1": 2.6, "sign": 2.2, "lip": 0.8, "exit": False, "stairs": (-1, 1), "stairW": 3.4}


PHILADELPHIA = {
    "SIDE_BACK": 17.5,
    "END_BACK": 53.0,
    "RC": 28.0,
    "WALL": "plain",
    "SEAT": "#1c1d20",
    "PLASTER": "#77757a",
    "PANEL": "#d9d6d0",
    "TRIM": "#1d4fa0",
    "COLUMN": "#6f6d70",
    "SUITE_WALL": "#4d4846",
    "SLAB": "#bdb9b0",
    "RISER_L": "#9b9995",
    "STEPS": "#b9b7b1",
    "ROOF_Z": 135.0,
    # (Four long rows of court lights, two over each side.)
    "CATWALK": [(-62.0, 156.0, -23.0, 73.0), (-62.0, 156.0, -78.0, 128.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 98.5,
    # (The banners across the left end: the titles' back over its stands, the
    # retired numbers' in over the basket.)
    "BANNERS_END": -75.0,
    "BANNERS_END_Z": 103.5,
    "BANNERS_NEXT": -14.0,
    "BANNERS_LONG": 108.0,
    "FLOOR_RING": True,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 48.0,
    "TRUSS_PANEL": 17.0,
    "DECKS": {
        "bends": True,
        "at": {"ribbon": 89.0, "ribbons": [(39.5, 42.6), (50.6, 53.8)], "upper": (91.7, 52.3), "top": (130.7, 79.6)},
        "aisleW": 3.6,
        "decks": [
            # Along the sides, down to the floor.
            {
                **_PHI_LOW, "span": ("side", C(62)), "edge": [(21.2, C(62)), (26.8, C(66)), (49.1, C(69))], "front": _PHI_FRONT, "rows": 10, "z0": _phi_z(0), "rise": (0.99, 0.011),
                "foot": 0.0, "wall": "slab", "ends": [(0, "black", 0.4)], "aisles": [S(15.5), S(54), C(71)],
                "ways": [{**_PHI_WAY, "at": [S(41.5)], "w": 5.0, "rows": (0, 6), "foot": 0.0, "door": 6.4, "sign": 0.6, "stairs": (), "only": ("fl", "fr")}],
            },
            # The ends' low rows, over their wall.
            {
                **_PHI_LOW, "span": ("end", C(54)), "edge": [(21.2, C(54)), (49.1, C(51))], "front": _PHI_FRONT, "rows": 10, "z0": 6.65, "rise": (0.36, 0.0),
                "foot": 0.0, "wall": "slab", "rail": 3.0, "ends": [(0, "fascia", 0.4)], "aisles": [[(21.2, E(9.6)), (49.1, E(14.4))], C(50)],
            },
            # The rest of it, all the way round.
            {
                **_PHI_LOW, "span": ("ring",), "front": _PHI_FRONT + 10 * 2.793, "rows": 18, "z0": _phi_z(10), "rise": (1.1, 0.011),
                "foot": 9.6, "wall": "riserL", "short": [(sp, 14) for sp in _PHI_ENDS],
                "aisles": [S(15.5), S(54), C(71), C(49.5), C(26), C(3)],
                "ways": [{**_PHI_WAY, "at": [S(15.5), S(54), C(70), C(49.5), C(26), C(3)], "rows": (8, 14)}],
                "pens": [{"from": S(48), "to": S(21), "rows": (8, 14), "only": ("fr", "nl", "nr"), "wall": "slab", "lip": 1.0}],
            },
            # Over the ends' last rows: a ledge, two rows of club seats.
            *({**_PHI_LOW, "span": sp, "front": 88.9, "rows": 2, "rd": 2.7, "z0": 29.3, "rise": (1.4, 0.0), "foot": 27.0, "wall": "slab", "lip": 1.1, "cap": "slab", "handrails": False, "aisles": [C(38), C(14)]} for sp in _PHI_ENDS),
            # The upper deck.
            {
                "span": ("ring",), "front": 91.7, "rows": 15, "rd": 2.6, "z0": 52.3, "rise": (1.95, 0.0), "seatW": 1.85, "kind": "upper",
                "foot": 52.0, "wall": "slab", "mats": ("concreteL", "riserL", "concreteL"), "accent": "slab",
                "aisles": [{"at": st, "rows": (5, 15)} for st in (S(15), S(51), C(77), C(65), C(52.5), C(38.5), C(25), C(13), E(0))],
                "ways": [{"at": [S(15), S(51), C(77), C(65), C(52.5), C(38.5), C(25), C(13), E(0)], "w": 6.4, "rows": (2, 6), "door": 6.8, "h0": 2.6, "h1": 2.6, "sign": 2.2, "lip": 0.8, "exit": False, "stairs": (-1, 1), "stairW": 3.0}],
            },
        ],
        "rooms": [
            # The suites, two rows of seats in front of each.
            {"span": ("ring",), "D": (90.2, 108.0), "z": (42.0, 50.0), "every": 14.0, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.3, "ceil": "fascia", "lights": 2, "lit": 0.7},
            # The gallery over the upper deck.
            {"span": ("ring",), "D": (119.0, 136.0), "z": (86.2, 100.0), "every": 28.0, "rows": 0, "mats": ("panel", "panel", "panel"), "postW": 0.7, "ceil": "panel", "counter": False, "lights": 2, "lit": 1.0},
        ],
        "strips": [
            # The low wall behind the floor seats.
            {"span": ("side", C(62)), "mat": "fascia", "pts": [(20.0, 0.0), (20.0, 2.6), (20.4, 2.6), (20.4, 1.2), (21.2, 1.2)], "gaps": [("at", S(41.5), 2.5, "fl", "fr")]},
            # The ends' wall, black, the walk on it.
            {"span": ("end", C(54)), "mat": "fascia", "pts": [(18.4, 0.0), (18.4, 5.9), (18.8, 5.9)]},
            {"span": ("end", C(54)), "mat": "slab", "pts": [(18.8, 5.9), (21.2, 5.9)]},
            # The corners' ways out: the floor on in, a slab over it.
            {"span": ("corner", C(50.6), C(69.4)), "mat": "tunnelFloor", "pts": [(17.5, 0.02), (64.0, 0.02)], "n": 2},
            {"span": ("corner", C(50.6), C(69.4)), "mat": "slab", "pts": [(49.2, 9.6), (44.5, 9.6), (44.5, 10.4), (49.2, 10.4)]},
            {"span": ("corner", C(50.6), C(69.4)), "mat": "black", "pts": [(49.2, 9.6), (64.0, 9.6), (64.0, 0.0)]},
            # Behind the lower bowl: a walk, dark, a soffit over it.
            {"span": ("ring",), "mat": "plaster", "pts": [(99.4, 32.6), (112.0, 32.6)], "n": 2},
            {"span": ("ring",), "mat": "black", "pts": [(112.0, 32.6), (112.0, 39.2)]},
            {"span": ("ring",), "mat": "plaster", "pts": [(112.0, 39.2), (89.0, 39.2)], "n": 3},
            # The two ribbon boards, the slabs they are on.
            {"span": ("ring",), "mat": "ribbon", "pts": [(89.0, 39.5), (89.0, 42.6)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(89.0, 39.2), (89.0, 39.5)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(89.0, 42.6), (89.0, 42.9), (89.6, 42.9), (89.6, 40.6), (90.2, 40.6)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(108.0, 50.0), (89.0, 50.0), (89.0, 50.6)], "n": 2},
            {"span": ("ring",), "mat": "ribbon", "pts": [(89.0, 50.6), (89.0, 53.8)]},
            {"span": ("ring",), "mat": "slab", "pts": [(89.0, 53.8), (89.0, 54.0), (89.6, 54.0), (89.6, 52.3), (91.7, 52.3)]},
            # Behind the upper deck: its wall, the soffit out over its last
            # rows, the parapet.
            {"span": ("ring",), "mat": "plaster", "pts": [(130.7, 79.4), (131.8, 79.4), (131.8, 84.4)]},
            {"span": ("ring",), "mat": "plaster", "pts": [(131.8, 84.4), (118.0, 84.3)], "n": 2},
            {"span": ("ring",), "mat": "slab", "pts": [(118.0, 84.3), (118.0, 90.3), (119.0, 90.3), (119.0, 86.2)]},
            # The boards on it, along the left half's sides.
            *({"span": sp, "mat": m, "pts": p} for sp in (("from", "fl", C(76), "fl", S(14)), ("from", "nl", S(14), "nl", C(76))) for m, p in (("ribbon", [(117.6, 85.4), (117.6, 89.2)]), ("fascia", [(118.0, 85.2), (117.6, 85.4)]), ("fascia", [(117.6, 89.2), (118.0, 89.4)]))),
            # Over the gallery: its edge, the dark.
            {"span": ("ring",), "mat": "slab", "pts": [(119.0, 100.0), (117.8, 100.0), (117.8, 102.6), (119.0, 102.6)]},
            {"span": ("ring",), "mat": "black", "pts": [(119.0, 102.6), (126.0, 102.6), (126.0, 135.0)]},
        ],
        "posts": [
            # The pillars under the suites.
            {"at": [S(7), S(21), S(35), S(49), S(63), *(C(v) for v in (83, 74, 65, 56, 47, 38, 29, 20, 11, 2))], "D": 103.0, "z": (32.6, 39.2), "half": (1.6, 0.9), "mat": "column"},
        ],
        "blocks": [
            # Chairs on the floor: four rows along each side; a bank behind
            # each basket, on back into the rows over the wall.
            {"at": (47.0, 58.6), "face": 270, "w": 118.0, "rows": 4, "pitch": 2.8, "z0": 0.3, "rise": 0.24, "aisles": (-42.0, -15.5, 15.5, 42.0), "aisleW": 3.6},
            {"at": (47.0, -8.6), "face": 90, "w": 118.0, "rows": 4, "pitch": 2.8, "z0": 0.3, "rise": 0.24, "aisles": (-42.0, -15.5, 15.5, 42.0), "aisleW": 3.6},
            *({"at": (47.0 + s * 60.6, 25.0), "face": 180 if s > 0 else 0, "w": 49.4, "rows": 14, "pitch": 2.86, "z0": 0.35, "rise": 0.36, "aisles": (0.0,), "aisleW": 4.0, "kind": "lower"} for s in (-1, 1)),
        ],
    },
}
ARENAS["philadelphia"] = PHILADELPHIA


# UNITED CENTER, Chicago (its board of 2019, its top level as it was rebuilt for
# 2025), measured (2026-12-22) off its seat views, whose places are known
# exactly, and checked for size against four real photos solved together with
# its three ribbon boards: the views are the right size across and a tenth too
# tall, so every height here is taken down by it. 101 and 122 are the scorer's
# table's side (the far one here), 106 and 309 the right end, 111 and 112 the
# near side, under the press box.
#   A stadium's shape: every row and ring round the same two half circles, the
# middles of them 154 ft apart along the court and 38 across. A lower bowl of 18
# rows, a way out to the floor cut into each of its corners and a landing for
# wheelchairs over it; a ring of suites; the 200s, 8 rows; a second ring of
# suites; the 300s, 15 rows - 10 on the near side, the press box in the place of
# the rest; and over their last rows a top level hung out all the way round,
# its ceiling turned down at its front in a ring of pale slanted panels. A
# ribbon board along the front of each of the upper three. Sand-colored concrete,
# black steel over it all.
_CHI_LOW = {"front": 17.3, "rd": 2.98, "z0": 2.65, "rise": (0.85, 0.016)}
_CHI_MID = {"front": 82.0, "rd": 2.75, "z0": 31.5, "rise": 1.57}
_CHI_UP = {"front": 109.8, "rd": 2.82, "z0": 57.0, "rise": 1.72}
_CHI_BACK = _CHI_UP["front"] + 15 * _CHI_UP["rd"]
_CHI_TOP = _CHI_UP["z0"] + 14 * _CHI_UP["rise"]
# The near side's 300s: how many rows, how far out and how high behind them.
_CHI_PRESS = ("side", C(75), "near")
_CHI_PD = _CHI_UP["front"] + 10 * _CHI_UP["rd"]
_CHI_PZ = _CHI_UP["z0"] + 9 * _CHI_UP["rise"]
# The ways out to the floor, a corner each: from the first to the second along
# the path.
_CHI_WAYS = {"fl": (55.0, 70.0), "fr": (70.0, 55.0), "nr": (55.0, 70.0), "nl": (70.0, 55.0)}
_CHI_SIDES = [("from", "fl", C(70), "fr", C(70)), ("from", "nr", C(70), "nl", C(70))]
# The building's name along the top board's line, a sign at each end in the
# board's place, a little to the far side (the signs themselves are the
# board's: see scoreboard.py).
_CHI_SIGNS = [("from", "nl", E(6), "fl", C(10.2)), ("from", "fr", C(10.2), "nr", E(6))]
_CHI_200 = [S(0), S(36), S(73), C(77), C(62), C(46.2), C(29.9), C(16), E(17)]
_CHI_300 = [S(0), S(36), S(73), C(76.8), C(60.8), C(14.7), E(18)]
# The slanted panels' joints, the dark square in each one's middle between.
_CHI_JOINTS = [S(15.4), S(46), *(C(v) for v in (90, 73.4, 56.8, 40.2, 23.6, 7)), E(0)]
_CHI_SQUARES = [S(0), S(30.7), S(61.4), *(C(v) for v in (81.7, 65.1, 48.5, 31.9, 15.3)), E(16)]


def _chi_panels():
    """The slanted panels, with the dark joints and squares let into them (not
    laid on them: they'd shade the panels round them), and the ceiling behind,
    all of them in the same lengths so that they meet."""
    a, b = (116.5, 102.0), (107.0, 112.0)
    at = lambda f: (a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f)
    joints = [("at", s, 0.5) for s in _CHI_JOINTS]
    squares = [("at", s, 2.6) for s in _CHI_SQUARES]
    out = []
    for pts, joint, square in (
        ([(134.8, 103.0), a], "panel", "panel"),
        ([a, at(0.32)], "black", "panel"),
        ([at(0.32), at(0.68)], "black", "black"),
        ([at(0.68), b], "black", "panel"),
    ):
        out.append({"span": ("ring",), "mat": "panel", "pts": pts, "gaps": joints + squares})
        out += [{"span": sp, "mat": m, "pts": pts} for sps, m in ((joints, joint), (squares, square)) for sp in sps]
    return out


CHICAGO = {
    "SIDE_BACK": 17.3,
    "END_BACK": 53.3,
    "RC": 23.3,
    "WALL": "plain",
    "SEAT": "#5a1218",
    "PLASTER": "#9c8a73",
    "PANEL": "#ddd8d2",
    "TRIM": "#b3101f",
    "COLUMN": "#cfcac2",
    "SUITE_WALL": "#a58c6c",
    "SLAB": "#857d72",
    "RISER_L": "#766b5f",
    "STEPS": "#958976",
    "CREAM": "#a08d75",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 60.0,
    "TRUSS_PANEL": 24.0,
    "ROOF_Z": 156.0,
    "CATWALK_Z": 108.0,
    "FLOOR_RING": True,
    # (Banners: across the left end, in over its floor seats, where two photos
    # have them.)
    "BANNERS_BACK": 92.0,
    "BANNERS_END": -49.0,
    "BANNERS_LONG": 150.0,
    "DECKS": {
        "at": {"ribbon": 80.8, "ribbons": [(30.4, 32.8), (54.6, 57.2)], "upper": (109.8, 57.0), "top": (_CHI_BACK, _CHI_TOP)},
        "aisleW": 4.0,
        "decks": [
            # The lower bowl.
            {
                "span": ("ring",), "front": _CHI_LOW["front"], "rows": 18, "rd": _CHI_LOW["rd"], "z0": _CHI_LOW["z0"], "rise": _CHI_LOW["rise"], "seatW": 1.9, "kind": "lower",
                "mats": ("slab", "riserL", "concreteL"), "wall": "slab", "accent": "plaster",
                "aisles": [*({"at": s, "rows": (0, 11)} for s in (S(0), S(34.3), S(68.6), C(28.5), E(12.5))), {"at": C(46), "rows": (15, 18)}],
                "ways": [
                    {"at": [S(0), S(34.3), S(68.6), E(12.5)], "w": 5.5, "rows": (11, 17), "door": 7.2, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 3.0},
                    {"at": [C(61.5)], "w": 5.5, "rows": (11, 17), "door": 7.2, "h0": 1.6, "h1": 1.6, "stairs": (-1,), "stairW": 3.0},
                    {"at": [C(28.5)], "w": 5.5, "rows": (11, 17), "door": 7.2, "h0": 1.6, "h1": 1.6, "stairs": (1,), "stairW": 3.0},
                ],
                "pens": [
                    {"from": C(58.6), "to": C(31.4), "rows": (11, 15), "wall": "plaster", "lip": 0.6},
                    {"from": C(70), "to": C(55), "rows": (6, 8), "wall": "panel", "lip": 0.5},
                ],
                "cuts": [{"q": q, "rows": (0, 6), "a": [(17.3, C(a))], "b": [(17.3, C(b))]} for q, (a, b) in _CHI_WAYS.items()],
            },
            # The 200s.
            {
                "span": ("ring",), "front": _CHI_MID["front"], "rows": 8, "rd": _CHI_MID["rd"], "z0": _CHI_MID["z0"], "rise": (_CHI_MID["rise"], 0.0), "kind": "upper", "seatW": 1.95,
                "foot": 31.3, "wall": None, "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "aisles": [{"at": s, "rows": (0, 3)} for s in _CHI_200],
                "ways": [{"at": _CHI_200, "w": 5.5, "rows": (3, 8), "door": 7.4, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8}],
            },
            # The 300s.
            {
                "span": ("ring",), "front": _CHI_UP["front"], "rows": 15, "rd": _CHI_UP["rd"], "z0": _CHI_UP["z0"], "rise": (_CHI_UP["rise"], 0.0), "kind": "upper", "seatW": 1.95,
                "foot": 56.8, "wall": None, "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "short": [(_CHI_PRESS, 10)],
                "aisles": [*({"at": s, "rows": (7, 15)} for s in _CHI_300), {"at": C(46), "rows": (0, 15)}, {"at": C(27.7), "rows": (0, 15)}],
                "ways": [
                    {"at": _CHI_300, "w": 5.5, "rows": (1, 7), "door": 7.4, "h0": 1.6, "h1": 1.6, "stairs": (-1, 1), "stairW": 2.8},
                    {"at": [C(41.5), C(32)], "w": 13.0, "rows": (1, 6), "door": 7.4, "h0": 1.6, "h1": 1.6, "stairs": ()},
                ],
                "pens": [{"from": C(44.4), "to": C(29.2), "rows": (6, 8), "wall": "plaster", "lip": 0.6}],
            },
            # The top level's one row, behind its rail.
            {
                "span": ("ring",), "front": 131.6, "rows": 1, "rd": 3.2, "z0": 93.7, "rise": (0.0, 0.0), "kind": "dark", "seatW": 2.1, "foot": 93.6, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "handrails": False, "aisles": _CHI_JOINTS,
            },
        ],
        "rooms": [
            # The suites, two rings of them.
            {"span": ("ring",), "D": (71.4, 91.0), "z": (22.2, 30.0), "every": 17.0, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.5, "ceilD": 82.0},
            {"span": ("ring",), "D": (105.4, 122.0), "z": (46.4, 54.2), "every": 17.0, "rows": 1, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.5, "ceilD": 109.0},
            # The press box, open in front.
            {"span": _CHI_PRESS, "D": (_CHI_PD + 0.8, 157.0), "z": (76.4, 90.6), "every": 34.0, "rows": 0, "mats": ("panel", "plaster", "column"), "ceil": "cream", "lights": 2, "lit": 0.25, "counter": False},
            # The top level's.
            {"span": ("ring",), "D": (134.8, 152.0), "z": (93.8, 103.0), "every": 22.0, "rows": 0, "mats": ("panel", "suiteWall", "column"), "ceil": "cream", "lights": 2, "lit": 0.6},
        ],
        "strips": [
            # In front of the lower bowl: a low wall, red along its top, open
            # at each aisle; round the corners a white rail.
            *(
                {"span": sp, "mat": m, "pts": p, "gaps": [("at", s, 2.0) for s in (S(0), S(34.3), S(68.6))]}
                for sp in _CHI_SIDES
                for m, p in (("slab", [(17.2, 0.0), (17.2, 3.7)]), ("trim", [(17.2, 3.7), (17.7, 3.7)]), ("slab", [(17.7, 3.7), (17.7, 2.6)]))
            ),
            {"span": ("corner", C(33), C(55)), "mat": "slab", "pts": [(17.25, 2.6), (17.3, 2.66)], "rail": 3.0, "railMat": "alum"},
            # Behind the lower bowl: the suites' front.
            {"span": ("ring",), "mat": "riserL", "pts": [(70.95, 19.0), (70.95, 22.6), (70.4, 22.6)]},
            {"span": ("ring",), "mat": "slab", "pts": [(70.4, 22.6), (70.4, 24.1), (71.3, 24.1), (71.3, 20.8)]},
            # Behind the 200s: the second ring's.
            {"span": ("ring",), "mat": "riserL", "pts": [(104.05, 42.4), (104.05, 46.0), (104.6, 46.0)]},
            {"span": ("ring",), "mat": "slab", "pts": [(104.6, 46.0), (104.6, 47.8), (105.4, 47.8), (105.4, 45.6)]},
            # The boards along the front of the two decks, a rail over each.
            *(
                {"span": ("ring",), "mat": m, "pts": p, **more}
                for D, z, back, zt in ((80.8, 30.4, 82.0, 31.5), (108.2, 54.6, 109.8, 57.0))
                for m, p, more in (
                    ("cream", [(back + 1.0, z - 0.4), (D, z - 0.4), (D, z)], {}),
                    ("ribbon", [(D, z), (D, z + 2.6)], {}),
                    ("fascia", [(D, z + 2.6), (D, z + 2.8), (D + 0.7, z + 2.8), (D + 0.7, zt), (back, zt)], {}),
                )
            ),
            # Behind the 300s: a wall up to the level over them, the underside
            # of that.
            *(
                {"span": sp, "mat": "plaster", "pts": [(_CHI_BACK, _CHI_TOP - 0.2), (_CHI_BACK, 90.6)], "n": 2}
                for sp in (("side", C(75), "far"), ("end", C(75)))
            ),
            # (Its lamps clear of where its light is worked out.)
            {"span": ("ring",), "mat": "cream", "pts": [(130.0, 90.6), (157.0, 90.6)], "n": 4},
            *({"span": ("at", s, 0.45), "mat": "suiteLight", "pts": [(D, 90.55), (D + 0.9, 90.55)]} for s in _CHI_JOINTS + _CHI_SQUARES for D in (139.7, 146.4)),
            # The press box's front, its desks in steps.
            {"span": _CHI_PRESS, "mat": "panel", "pts": [(_CHI_PD, _CHI_PZ), (_CHI_PD, 77.8), (_CHI_PD + 0.8, 77.8), (_CHI_PD + 0.8, 76.4)]},
            *(
                {"span": _CHI_PRESS, "mat": m, "pts": p}
                for D, z in ((143.5, 78.0), (148.5, 80.4))
                for m, p in (("panel", [(D, 76.4), (D, z + 2.4)]), ("black", [(D, z + 2.4), (D + 1.6, z + 2.4)]), ("slab", [(D + 1.6, z), (D + 5.0, z)]))
            ),
            # The top level's front: its board, a low pale wall over it in
            # lengths, a lamp between them.
            {"span": ("ring",), "mat": "ribbon", "pts": [(130.0, 90.9), (130.0, 93.5)], "gaps": _CHI_SIGNS},
            *({"span": sp, "mat": "black", "pts": [(130.0, 90.9), (130.0, 93.5)]} for sp in _CHI_SIGNS),
            {"span": ("ring",), "mat": "fascia", "pts": [(130.0, 90.6), (130.0, 90.9)]},
            {"span": ("ring",), "mat": "slab", "pts": [(130.0, 93.5), (134.8, 93.6)]},
            {"span": ("ring",), "mat": "panel", "pts": [(130.7, 93.5), (130.7, 95.9), (131.3, 95.9), (131.3, 93.6)], "gaps": [("at", s, 2.4) for s in _CHI_JOINTS]},
            *({"span": ("at", s, 0.35), "mat": "suiteLight", "pts": [(130.6, 94.0), (130.6, 94.7)]} for s in _CHI_JOINTS),
            # Its ceiling, turned down and in at its front: the slanted
            # panels.
            *_chi_panels(),
            {"span": ("ring",), "mat": "black", "pts": [(107.0, 112.0), (107.0, 113.0), (118.0, 117.0), (118.0, 156.0)]},
            # The ways out: the floor on in, a lit way under the rows behind.
            *(
                {"span": ("corner", C(55), C(70)), "mat": m, "pts": p}
                for m, p in (("tunnelFloor", [(17.3, 0.02), (52.0, 0.02)]), ("suiteCeil", [(35.2, 6.6), (52.0, 6.6)]), ("concourse", [(52.0, 0.0), (52.0, 6.6)]), ("panel", [(35.2, 6.6), (35.2, 8.6), (35.7, 8.6), (35.7, 7.0)]))
            ),
        ],
        "walls": [
            # The sides of the ways out, up over the rows beside them.
            {"at": C(55), "mat": "slab", "pts": [(17.3, 0.0), (52.0, 0.0), (52.0, 6.6), (35.2, 8.6), (17.3, 3.0)]},
            {"at": C(70), "mat": "slab", "pts": [(17.3, 0.0), (52.0, 0.0), (52.0, 6.6), (35.2, 8.6), (17.3, 3.0)]},
            # The ends of the press box.
            {"at": C(75), "only": ("nl", "nr"), "mat": "plaster", "pts": [(_CHI_PD, _CHI_PZ), (_CHI_BACK, _CHI_TOP), (157.0, _CHI_TOP), (157.0, 90.6), (_CHI_PD, 90.6)]},
        ],
        "slants": [
            # White rails along the ways out and round the landings over them.
            *({"from": (C(v), 17.3), "to": (C(v), 35.2), "z": ((2.9, 3.0), (8.5, 8.6)), "mat": "slab", "rail": 3.0, "railMat": "alum"} for v in (55, 70)),
        ],
        "blocks": [
            # Chairs on the floor: two rows along each side; behind each
            # basket twelve, the first four black, the rest the stands' own.
            {"at": (47.0, 61.9), "face": 270, "w": 122.0, "rows": 2, "pitch": 2.65, "z0": 0.45, "rise": 0.45, "aisles": (-34.3, 0.0, 34.3), "aisleW": 3.6, "mats": ("panel", "slab")},
            {"at": (47.0, -11.9), "face": 90, "w": 122.0, "rows": 2, "pitch": 2.65, "z0": 0.45, "rise": 0.45, "aisles": (-34.3, 0.0, 34.3), "aisleW": 3.6, "mats": ("panel", "slab")},
            *(
                {"at": (x, 25.0), "face": f, "w": 62.0, "rows": n, "pitch": 2.8, "z0": z, "rise": 0.2, "aisles": (-12.5, 12.5), "aisleW": 4.6, "kind": kd, "mats": m, "rail": (3.0, "alum") if kd == "lower" else None}
                for f, xs in ((180, (113.0, 124.2)), (0, (-19.0, -30.2)))
                for x, n, z, kd, m in ((xs[0], 4, 0.35, "dark", ("panel", "slab")), (xs[1], 8, 1.15, "lower", ("slab", "riserL")))
            ),
        ],
    },
}
ARENAS["chicago"] = CHICAGO


# AMERICAN AIRLINES CENTER, Dallas (as it was in 2025-26), measured
# (2026-12-23) off its seat views, whose places are known exactly, and off
# three real photos solved from their own courts' and rinks' lines: the views
# are drawn about 1/16 too wide and 1/5 too tall (_dal and _dal_z put them
# right; the ribbon boards' heights are the photos').
#   118 and 119 are the scorer's table's side (the far one here), 101 and 124
# the right end, 112 and 113 the left one. The lower bowl's sides come down to
# the floor; its ends are up on a wall, higher at the left end's corners
# (black curtains under them), a block of rows on wheels between them behind
# each basket. A ribbon board and the suites all the way round, a second board
# over them; the 200s along the sides, a row of boxes behind them, and round
# the right end; two more rings of suites round the left one. The third board
# is on the front of the 300s, higher along the sides than round the right
# end: a few rows, a pale wall the ways in come through, the rest over it, and
# round the ends one bank. Pale walls behind, higher blocks let into them; dark
# green steel under white barrels of roof.
def _dal(x, y):
    # A place in the seat views (feet from the court's middle, out along it and
    # across it) as (D, station).
    dx, dy = 0.937 * x - 70.0, 0.937 * y - 15.0
    if dx <= 0:
        return dy - 10.0, S(dx + 70.0)
    if dy <= 0:
        return dx - 10.0, E(dy + 15.0)
    return math.hypot(dx, dy) - 10.0, C(math.degrees(math.atan2(dy, dx)))


def _dal_z(z):
    # A height in the views as the real one: the photos' boards, and between.
    pts = [(0.0, 0.0), (24.3, 19.6), (38.5, 29.9), (50.5, 39.1), (79.0, 64.3), (200.0, 165.0)]
    for (a, za), (b, zb) in zip(pts, pts[1:]):
        if z <= b:
            return za + (zb - za) * (z - a) / (b - a)
    return pts[-1][1]


_DAL_MATS = ("slab", "riserL", "concreteL")
_DAL_300 = {"front": 130.0, "rd": 2.75, "z0": 80.8, "rise": 1.45}  # the sides', over their wall
_DAL_END = {"front": 98.0, "rd": 2.75, "z0": 57.4, "rise": 1.4}  # the right end's bank
_DAL_LEFT = {"front": 104.4, "rd": 2.75, "z0": 65.3, "rise": 1.2}  # the left end's
_dal_up = lambda u, n: u["z0"] + n * u["rise"]
_dal_out = lambda u, n: u["front"] + n * u["rd"]
_DAL_STEP = C(53.5)  # where the ends' 300s meet the sides'
_DAL_200 = C(57)  # where the right end's 200s meet the sides'
_DAL_SUITES = C(53)  # and the left end's suites
_DAL_DEEP = C(74)  # how far round the sides' upper rows go all the way back
_DAL_SIDE = lambda st: ("from", "fl", st, "fr", st), lambda st: ("from", "nr", st, "nl", st)
_DAL_VOM = {"door": 7.6, "h0": 1.2, "h1": 1.2, "stairs": (-1, 1), "stairW": 2.8, "lit": "glowWarm"}
_DAL_TRUCK = ("corner", C(43), C(75), "fl", "nl")


def _dal_slope(only, near_, far_):
    # The wall under the sides' upper rows drops to each way in through it, a
    # stair up behind it: the pale slope of its front, its rail.
    return {"from": (near_, 127.4), "to": (far_, 127.4), "z": ((70.6, 73.0), (70.6, 80.6)), "mat": "panel", "only": only, "rail": 2.6}


DALLAS = {
    "SIDE_BACK": 20.4,
    "END_BACK": 53.4,
    "RC": 30.4,
    "WALL": "plain",
    "SEAT": "#1c1d20",
    "PLASTER": "#b3b1ab",
    "PANEL": "#bfbdb6",
    "TRIM": "#1c2a5e",
    "COLUMN": "#a3a099",
    "SUITE_WALL": "#8a7458",
    "SLAB": "#8f8d88",
    "RISER_L": "#6e6c69",
    "STEPS": "#6b6965",
    "STEEL": "#1d2a27",
    "CEIL": "#a6a6a3",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 42.0,
    "TRUSS_PANEL": 17.0,
    "TRUSS_RUN": (-139.0, 233.0),
    "ROOF_Z": 158.0,
    "ROOF_ARCH": (12.0, 16.0),
    "CEILING": "vaults",
    "VAULTS": 1,
    "VAULT_RISE": 6.0,
    "FLOOR_RING": True,
    "BANNERS_BACK": 53.0,
    "CATWALK": (-25.0, 119.0, -36.5, 86.5),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 111.0,
    "DECKS": {
        "at": {"ribbon": 81.5, "ribbons": [(28.75, 31.05), (37.9, 40.3)], "upper": (111.8, 66.0), "top": (163.0, 97.0)},
        "bends": True,
        "aisleW": 3.8,
        "decks": [
            # The lower bowl's sides.
            {
                "span": ("side", C(79)), "edge": [(20.4, C(79.5)), (70.0, C(74.0))], "front": 20.4, "rows": 18, "rd": 2.75, "z0": 3.0, "rises": [(1, 0.92), (9, 1.0), (14, 1.06)], "seatW": 1.8, "kind": "dark",
                "mats": _DAL_MATS, "wall": "slab", "ends": [(20.4, "slab", 0.6)], "accent": "slab",
                "aisles": [S(0), S(31.2), S(62.4)],
                "ways": [{"at": [S(0)], "only": ("fl", "fr"), "w": 6.4, "rows": (0, 6), "foot": 0.05, "door": 7.4, "sign": 1.9, "lip": 0.7, "h0": 1.6, "h1": 1.0, "stairs": (-1, 1), "stairW": 3.0, "lit": "glowCool"}],
            },
            # Its ends, up on their wall (the left one's between the ways out
            # at its corners).
            *(
                {
                    "span": sp, **({"edge": e} if e else {}), "front": f, "rows": n, "rd": 2.69, "z0": round(9.9 + (17 - n) * 0.65, 2), "rise": (0.65, 0.0), "seatW": 1.8, "kind": "dark",
                    "foot": round(8.6 + (17 - n) * 0.65, 2), "wall": "panel", "lip": 0.5, "cap": "slab", "mats": _DAL_MATS, "ends": [(20.0, "panel", 0.7)], "accent": "slab",
                    "aisles": [E(0), [(20.8, C(24)), (66.0, C(19.5))], C(45.5)], "rail": 2.6,
                }
                for sp, e, f, n in (
                    (("end", C(78), "right"), [(20.8, C(78.5)), (66.0, C(73.3))], 20.8, 17),
                    (("end", C(56), "left"), None, 20.8, 17),
                    (("corner", C(56), C(73.6), "fl", "nl"), None, 36.94, 11),
                )
            ),
            # The rows and the platforms behind the sides' walk.
            *(
                {"span": sp, "front": f, "rows": n, "rd": 2.45, "z0": z, "rise": (0.95, 0.0), "seatW": 1.8, "kind": "dark", "foot": 20.4, "wall": w, "lip": 0.2, "mats": _DAL_MATS, "handrails": False, "rail": r}
                for sp, f, n, z, w, r in (
                    *((sp, 71.6, 4, 21.2, "riserL", 0) for sp in (("from", "fl", S(26), "fl", S(6.5)), ("from", "fr", S(37), "fr", S(56)), ("from", "nr", S(57), "nr", S(38)), ("from", "nl", S(38), "nl", S(57)), ("from", "nr", C(75), "nr", S(68)), ("from", "nl", S(68), "nl", C(75)))),
                    *((sp, 74.05, 2, 23.6, "black", 2.6) for sp in (("from", "fl", S(60), "fl", S(36)), ("from", "fl", C(75), "fl", S(68)), ("from", "fr", S(68), "fr", C(75)))),
                )
            ),
            # The 200s, along the sides (cameras in place of a block of them
            # on the near one).
            *(
                {
                    "span": sp, "front": 87.2, "rows": 8, "rd": 2.7, "z0": 42.2, "rise": (1.26, 0.0), "seatW": 1.8, "kind": "upper",
                    "foot": 40.3, "wall": "slab", "mats": _DAL_MATS, "accent": "panel", "ends": [(87.0, "panel", 1.6)],
                    "aisles": [{"at": s, "rows": (0, 2)} for s in (S(0), S(32.9), S(67.5), C(72))],
                    "ways": [{**_DAL_VOM, "at": [S(0), S(32.9), S(67.5), C(72)], "w": 4.6, "rows": (2, 8), "door": 7.0, "lip": 0.4, "sign": 1.4}],
                    **({"pens": [{"from": S(4.5), "to": S(28.5), "rows": (2, 8), "only": ("nr",), "wall": "panel", "lip": 1.0}]} if sp[1] == "nr" else {}),
                }
                for sp in (("from", "fl", _DAL_SUITES, "fr", _DAL_200), ("from", "nr", _DAL_200, "nl", _DAL_SUITES))
            ),
            # And round the right end.
            {
                "span": ("end", _DAL_200, "right"), "front": 87.2, "rows": 8, "rd": 2.75, "z0": 42.2, "rise": (1.42, 0.0), "seatW": 1.8, "kind": "upper",
                "foot": 40.3, "wall": "slab", "mats": _DAL_MATS, "ends": [(87.0, "slab", 1.6)],
                "aisles": [E(12.5), C(18.5), C(34), C(51)],
            },
            # The 300s' front rows along the sides.
            *(
                {
                    "span": sp, "front": 115.4, "rows": 4, "rd": 2.75, "z0": 67.0, "rise": (1.25, 0.0), "seatW": 1.8, "kind": "upper",
                    "foot": 65.9, "wall": None, "mats": _DAL_MATS, "ends": [(110.0, "panel", 1.6)], "handrails": False,
                    "aisles": [S(0), S(32.9), S(67.5), C(72.5), C(61.5)],
                    **({"pens": [{"from": S(28.0), "to": S(3.5), "rows": (1, 4), "only": ("nl", "nr"), "wall": "panel", "lip": 1.0}]} if sp[1] == "nr" else {"pens": [{"from": S(3.5), "to": S(28.0), "rows": (1, 4), "only": ("fr",), "wall": "panel", "lip": 1.0}]}),
                }
                for sp in (f(_DAL_STEP) for f in _DAL_SIDE)
            ),
            # The rest of them, over the wall: all the way back along the
            # middle, seven rows on round to the ends.
            *(
                {
                    "span": sp, "front": _DAL_300["front"], "rows": n, "rd": _DAL_300["rd"], "z0": _DAL_300["z0"], "rise": (_DAL_300["rise"], 0.0), "seatW": 1.8, "kind": "upper",
                    "foot": 70.6, "wall": "panel", "lip": 0.6, "cap": "slab", "mats": _DAL_MATS, "accent": "panel",
                    "short": [(("corner", _DAL_DEEP, _DAL_STEP), 7)],
                    "aisles": [S(14.5), S(50), {"at": C(84.5)}, C(66.5)],
                    "ways": [{**_DAL_VOM, "at": [S(32.9), S(67.5), C(72.5), C(61.5)], "w": 6.4, "rows": (0, 4), "foot": 70.65, "door": 8.0, "lip": 0.9, "sign": 1.8, "stairs": ()}],
                }
                for sp, n in zip((f(_DAL_STEP) for f in _DAL_SIDE), (12, 11))
            ),
            # The right end's bank, and the left one's; past the last of their
            # ways in only the front rows, and a block over the wall.
            *(
                {
                    "span": ("end", _DAL_STEP, side), "front": u["front"], "rows": n, "rd": u["rd"], "z0": u["z0"], "rise": (u["rise"], 0.0), "seatW": 1.8, "kind": "upper",
                    "foot": f, "wall": "slab", "mats": _DAL_MATS, "accent": "panel", "ends": [(90.0, "panel", 1.6)],
                    "short": [(("corner", C(30.5), _DAL_STEP, *q), m)],
                    "aisles": [E(16), C(15), C(31.5), C(48.5)],
                    "ways": [{**_DAL_VOM, "at": [E(16), C(15)], "w": 5.0, "rows": (m, m + 4), "stairs": (-1, 1)}],
                }
                for side, q, u, n, m, f in (("right", ("fr", "nr"), _DAL_END, 14, 9, 55.4), ("left", ("fl", "nl"), _DAL_LEFT, 10, 5, 63.6))
            ),
            *(
                {
                    "span": ("corner", C(32.6), C(39.6), *q), "front": f, "rows": n, "rd": 2.75, "z0": z, "rise": (1.45, 0.0), "seatW": 1.8, "kind": "upper",
                    "foot": z - 8.6, "wall": "panel", "lip": 0.6, "cap": "slab", "mats": _DAL_MATS, "handrails": False,
                }
                for q, f, n, z in ((("fr", "nr"), 126.5, 6, 78.6), (("fl", "nl"), 122.0, 6, 80.0))
            ),
        ],
        "rooms": [
            # The suites under the 200s, all the way round, seats out in front.
            {"span": ("ring",), "D": (82.6, 99.0), "ceilD": 84.4, "z": (31.8, 37.4), "every": 14.0, "rows": 2, "step": 0.4, "mats": ("panel", "suiteWall", "column"), "ceil": "fascia", "lights": 2, "lit": 0.6},
            # The boxes behind the 200s.
            *({"span": f(C(58)), "D": (109.4, 121.0), "ceilD": 112.4, "z": (56.4, 62.0), "every": 14.0, "rows": 1, "step": 0.3, "mats": ("fascia", "suiteWall", "column"), "ceil": "fascia", "lights": 2, "lit": 0.5} for f in _DAL_SIDE),
            # The dark walk behind the right end's.
            {"span": ("end", _DAL_200, "right"), "D": (110.4, 122.0), "ceilD": 98.0, "z": (53.6, 55.0), "every": 34.0, "rows": 0, "mats": ("column", "suiteWall", "column"), "counter": False, "ceil": "fascia", "lights": 3, "lit": 0.4},
            # The left end's two rings of suites.
            *({"span": ("end", _DAL_SUITES, "left"), "D": (D, 104.0), "z": z, "every": 14.0, "rows": 2, "step": 0.6, "mats": ("panel", "suiteWall", "column"), "ceil": "fascia", "lights": 2, "lit": 0.8} for D, z in ((85.6, (41.6, 49.4)), (90.6, (52.2, 60.6)))),
        ],
        "strips": [
            # The walk behind the lower bowl, its wall, dark doors in it.
            {"span": ("ring",), "mat": "slab", "pts": [(66.4, 20.4), (81.6, 20.4)]},
            *({"span": f(C(74)), "mat": "slab", "pts": [(69.85, 19.8), (69.85, 20.4)]} for f in _DAL_SIDE),
            {"span": ("ring",), "mat": "panel", "pts": [(81.6, 20.4), (81.6, 28.4)]},
            *({"span": ("at", s, 2.6, *q), "mat": "black", "pts": [(81.45, 20.5), (81.45, 27.6)]} for s, q in ((S(0), ("fl",)), (S(31.2), ()), (S(62.4), ()), (E(0), ()), (C(20.5), ()), (C(73), ()))),
            # The black curtains under the ends' rows.
            {"span": ("end", C(78), "right"), "mat": "black", "pts": [(22.0, 0.0), (22.0, 8.6), (20.8, 8.6)], "n": 1},
            {"span": ("end", C(56), "left"), "mat": "black", "pts": [(22.0, 0.0), (22.0, 8.6), (20.8, 8.6)], "n": 1},
            {"span": ("corner", C(56), C(79), "fl", "nl"), "mat": "black", "pts": [(38.4, 0.0), (38.4, 12.5), (36.9, 12.5)]},
            {"span": ("corner", C(56), C(79), "fl", "nl"), "mat": "tunnelFloor", "pts": [(20.4, 0.02), (38.4, 0.02)]},
            # The ribbon boards, a slab behind each.
            *(
                {"span": sp, "mat": m, "pts": p}
                for sp, D, z, h, back in (
                    (("ring",), 81.4, 28.75, 2.3, 99.0),
                    (("ring",), 83.4, 37.9, 2.4, 99.0),
                    (_DAL_SIDE[0](_DAL_STEP), 111.8, 62.6, 3.3, 121.0),
                    (_DAL_SIDE[1](_DAL_STEP), 111.8, 62.6, 3.3, 121.0),
                    (("end", _DAL_STEP, "right"), 96.4, 53.2, 2.9, 122.0),
                    (("end", _DAL_STEP, "left"), 102.4, 61.2, 3.0, 106.0),
                )
                for m, p in (("fascia", [(back, z - 0.5), (D, z - 0.5), (D, z)]), ("ribbon", [(D, z), (D, z + h)]), ("slab", [(D, z + h), (D, z + h + 0.3), (D + 0.6, z + h + 0.3), (D + 0.6, z)]))
            ),
            # The walks along the fronts over them.
            *({"span": f(_DAL_STEP), "mat": "slab", "pts": [(112.4, 65.9), (115.4, 65.9), (115.4, 67.0)]} for f in _DAL_SIDE),
            *({"span": f(C(55)), "mat": "slab", "pts": [(84.0, 40.3), (87.2, 40.3)]} for f in _DAL_SIDE),
            {"span": ("end", _DAL_200, "right"), "mat": "slab", "pts": [(84.0, 40.3), (87.2, 40.3)]},
            {"span": ("end", _DAL_STEP, "right"), "mat": "slab", "pts": [(97.0, 55.9), (98.0, 55.9)]},
            {"span": ("end", _DAL_STEP, "left"), "mat": "slab", "pts": [(103.0, 64.1), (104.4, 64.1)]},
            # Behind the sides' 200s: the pale wall up to the boxes.
            *({"span": f(C(57.5)), "mat": "panel", "pts": [(108.8, 51.0), (108.8, 58.0), (109.4, 58.0), (109.4, 56.0)]} for f in _DAL_SIDE),
            # The left end's pale front between its suites.
            {"span": ("end", _DAL_SUITES, "left"), "mat": "panel", "pts": [(104.0, 49.4), (89.6, 49.4), (89.6, 52.6), (90.2, 52.6), (90.2, 51.0)]},
            {"span": ("end", _DAL_SUITES, "left"), "mat": "slab", "pts": [(84.0, 40.3), (85.6, 40.3)]},
            # The walk behind the 300s' front rows, along the wall.
            *({"span": f(_DAL_STEP), "mat": "slab", "pts": [(126.4, 70.6), (130.0, 70.6)]} for f in _DAL_SIDE),
        ],
        "walls": [],
        "boxes": [],
        "slants": [
            # The sides' upper wall, down to each way in.
            *(_dal_slope(("fl", "fr", "nl", "nr"), a, b) for a, b in ((S(29.0), S(17.0)), (S(37.0), S(47.6)), (S(63.6), S(52.4)))),
        ],
        "blocks": [
            # Chairs on the floor: two rows along each side, three behind each
            # basket and the rows on wheels behind them.
            {"at": (47.0, 64.0), "face": 270, "w": 122.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-31.2, 0.0, 31.2), "aisleW": 3.6},
            {"at": (47.0, -14.0), "face": 90, "w": 122.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-31.2, 0.0, 31.2), "aisleW": 3.6},
            *(
                b
                for x, f, s in ((47.0 + 57.6, 180, 1), (47.0 - 57.6, 0, -1))
                for b in (
                    {"at": (x, 25.0), "face": f, "w": 51.0, "rows": 3, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (0.0,), "aisleW": 3.0},
                    {"at": (x + s * 9.4, 25.0), "face": f, "w": 58.0, "rows": 12, "pitch": 2.78, "z0": 2.7, "rise": 0.58, "aisles": (-20.5, 0.0, 20.5), "aisleW": 3.6, "within": 20.7, "side": "fascia"},
                )
            ),
        ],
    },
}


def _dal_walls():
    # What closes the 300s: the pale wall behind their last rows under a flat
    # ledge, and the wall up from its edge to the roof - straight along each
    # side and each end, whatever curves under it.
    k = DALLAS["DECKS"]
    top = 154.0
    d7, z7 = _dal_out(_DAL_300, 7), _dal_up(_DAL_300, 6)
    for side, n in (("far", 12), ("near", 11)):
        d, z = _dal_out(_DAL_300, n), _dal_up(_DAL_300, n - 1)
        k["strips"].append({"span": ("side", _DAL_DEEP, side), "mat": "plaster", "n": 3, "pts": [(d, z), (170.0, z), (170.0, 110.0)]})
        q = ("fl", "fr") if side == "far" else ("nl", "nr")
        # (Where the wall comes in from there: across the rows.)
        k["walls"].append({"at": C(73.8), "only": q, "mat": "plaster", "pts": [(d7, z7 - 1.0), (d, z - 1.0), (170.0, z - 1.0), (170.0, 110.0), (d7, 110.0)]})
        edge, back = (-129.7, -171.0) if side == "far" else (179.7, 221.0)
        out = -0.4 if side == "far" else 0.4
        k["boxes"] += [
            {"x": (-57.0, 151.0), "y": tuple(sorted((edge, back))), "z": (110.0, 110.5), "mat": "panel"},
            *({"x": (a, b), "y": tuple(sorted((edge, edge + out))), "z": (110.0, top), "mat": "plaster"} for a, b in ((-74.0, 6.7), (6.7, 87.3), (87.3, 168.0))),
        ]
        if side == "far":
            # (The dark windows in it.)
            k["boxes"] += [{"x": x, "y": (-129.7, -129.2), "z": (112.0, 117.6), "mat": "black"} for x in ((-50.3, -39.1), (-32.0, -20.6), (43.8, 61.4), (112.7, 122.7), (131.7, 141.0))]
    k["strips"].append({"span": ("corner", _DAL_DEEP, C(53)), "mat": "plaster", "n": 3, "pts": [(d7, z7), (d7 + 1.5, z7), (d7 + 1.5, top)]})
    for q, u, m, n, f, z in ((("fr", "nr"), _DAL_END, 9, 14, 126.5, 78.6), (("fl", "nl"), _DAL_LEFT, 5, 10, 122.0, 80.0)):
        dm, zm = _dal_out(u, m), _dal_up(u, m - 1)
        dn, zn = _dal_out(u, n), _dal_up(u, n - 1)
        db, zb = f + 6 * 2.75, z + 5 * 1.45
        right = q[0] == "fr"
        x = lambda v: v if right else 94.0 - v
        # The ends' back wall and its ledge, the board's wall over it; the
        # corners' wall behind the block over their rows, a gap either side.
        k["strips"] += [
            {"span": ("end", C(30.5), "right" if right else "left"), "mat": "plaster", "n": 3, "pts": [(dn, zn), (dn + 1.5, zn), (dn + 1.5, 90.4)]},
            {"span": ("corner", C(30.5), C(32.4), *q), "mat": "black", "pts": [(dm, zm), (db + 1.0, zm)]},
            {"span": ("corner", C(30.8), C(32.3), *q), "mat": "black", "pts": [(f, zm), (f, zm + 7.8)]},
            {"span": ("corner", C(30.8), C(32.4), *q), "mat": "panel", "pts": [(f - 0.05, zm + 7.8), (f - 0.05, z + 0.6), (db + 1.0, z + 0.6)]},
            {"span": ("corner", C(32.4), C(39.8), *q), "mat": "slab", "pts": [(dm, zm), (f, zm)]},
            {"span": ("corner", C(39.8), _DAL_STEP, *q), "mat": "slab", "pts": [(dm, zm), (db + 1.0, zm)]},
            {"span": ("corner", C(30.5), _DAL_STEP, *q), "mat": "plaster", "n": 3, "pts": [(db + 1.0, zm), (db + 1.0, top)]},
        ]
        k["boxes"] += [
            {"x": tuple(sorted((x(233.0), x(270.0)))), "y": (-62.0, 112.0), "z": (90.4, 90.9), "mat": "panel"},
            *({"x": tuple(sorted((x(233.0), x(233.4)))), "y": (a, b), "z": (90.4, top), "mat": "plaster"} for a, b in ((-66.0, -4.0), (-4.0, 54.0), (54.0, 116.0))),
        ]
        k["walls"] += [
            {"at": C(30.6), "only": q, "mat": "panel", "pts": [(dm, zm - 1.0), (db + 1.0, zm - 1.0), (db + 1.0, zn + 3.0), (dn, zn + 2.0), (dm, zm + 2.0)]},
            *({"at": C(v), "only": q, "mat": "panel", "pts": [(f, zm), (db, zm), (db, zb + 2.0), (f, z + 1.6)]} for v in (32.45, 39.75)),
            # Where the sides' rows over the wall end: the wall under them,
            # the one behind.
            {"at": _DAL_STEP, "only": q, "mat": "panel", "pts": [(_DAL_300["front"], 60.0), (d7 + 1.5, 60.0), (d7 + 1.5, z7 + 2.4), (_DAL_300["front"], _DAL_300["z0"] + 1.6)]},
            {"at": C(53.3), "only": q, "mat": "plaster", "pts": [(db + 1.0, z7), (d7 + 1.5, z7), (d7 + 1.5, top), (db + 1.0, top)]},
            # And the step in the 300s' front.
            {"at": C(53.4), "only": q, "mat": "panel", "pts": [(u["front"] - 2.0, 52.0), (130.0, 52.0), (130.0, 71.6), (111.8, 66.2), (u["front"] - 2.0, 60.0)]},
        ]
    k["walls"].append({"at": C(57), "only": ("fr", "nr"), "mat": "panel", "pts": [(87.2, 40.3), (122.0, 40.3), (122.0, 62.6), (109.4, 62.6), (108.8, 58.0), (87.2, 44.5)]})
    k["walls"].append({"at": C(53), "only": ("fl", "nl"), "mat": "panel", "pts": [(84.4, 40.3), (122.0, 40.3), (122.0, 62.6), (102.4, 62.6), (90.0, 52.6), (84.4, 44.5)]})


_dal_walls()
ARENAS["dallas"] = DALLAS
# BALL ARENA, Denver (the Pepsi Center until 2020; its center board of 2013),
# measured (2026-12-23) off its seat views, whose places are known exactly,
# laid out flat by flat; three real photos solved together with its ribbon
# boards agree with their plan and say the views stand taller from the first
# ribbon up: every height over it here is the photos'.
#   No round corner anywhere: four flats to each, 18 degrees from one to the
# next, every row and ring keeping them. One lower bowl, black seats, the floor's
# chairs before it; at each corner a way out to the floor as wide as its flat. A
# ring of suites, the first ribbon board, four rows with more suites behind; over
# them the second board in eight lengths. The upper deck by turns comes down low
# or stands back over a gray wall, stairs down both ways from its aisles, a
# platform for wheelchairs before it; along the near side, where the cameras are,
# it's cut short before the press box. Its ceiling comes in over the top rows, two
# rows of lamps in it.
_DEN_LOW = {"front": 19.2, "rd": 2.75}
_DEN_UP = {"front": 112.5, "rd": 2.68, "z0": 62.0, "rise": 1.72}
# (The bends, from the side's to the end's.)
_DEN_B = [C(v) for v in (86.61, 66.26, 44.14, 27.18, 3.39)]
_DEN_BACK = _DEN_UP["front"] + 12 * _DEN_UP["rd"]
_DEN_CEIL = 89.6


def _den_up(rows):
    # How far out, how high so many rows of the upper deck reach.
    return _DEN_UP["front"] + rows * _DEN_UP["rd"], _DEN_UP["z0"] + (rows - 1) * _DEN_UP["rise"]


# Where the upper deck stands back over its wall: from, to, in every quarter.
_DEN_WALLS = [("corner", S(20.4), ("S", 80.8, 114.0)), ("corner", ("C", 84.69, 114.0, -2.2), ("C", 46.23, 114.0, 2.2)), ("corner", ("C", 42.49, 114.0, -2.2), ("C", 5.56, 114.0, 2.2)), ("end", E(18.0))]
# Its aisles, those that end in stairs down one way (which: 1 toward the side)
# and those that go down both.
_DEN_ONE = [(S(18.2), -1), (("S", 83.0, 114.0), 1), (("C", 84.69, 114.0), -1), (("C", 46.23, 114.0), 1), (("C", 42.49, 114.0), -1), (("C", 5.56, 114.0), 1), (E(20.2), -1)]
_DEN_BOTH = [S(55.0), _DEN_B[1], _DEN_B[3]]
# The ways in through the wall, the walk down through the front rows by each.
_DEN_DOORS = [S(35.4), S(73.0), ("C", 77.06, 114.0), ("C", 55.93, 114.0), ("C", 36.57, 114.0), ("C", 15.32, 114.0), E(5.4)]
_DEN_FRONT = [S(35.6), S(73.0), ("C", 77.06, 106.0), ("C", 55.93, 106.0), ("C", 36.57, 106.0), ("C", 15.32, 106.0), E(9.6)]
_DEN_WALK = 57.3


def _den_stairs():
    """The upper deck's stairs along its wall, down to the walk: steps a foot
    or so long, each a tread and its face."""
    out = []

    def flight(st, way, z, first):
        n = 7
        base = st if len(st) > 2 else (*st, 114.0)
        # (An end's feet go on from its middle the other way.)
        for j in range(n):
            a, b = first + 0.8 * j, first + 0.8 * (j + 1)
            zt = _DEN_WALK + (z - _DEN_WALK) * (n - 1 - j) / n
            if zt - _DEN_WALK < 0.05:
                continue
            sts = [(*base, way * v) for v in (a, b)]
            if way < 0:
                sts.reverse()
            for m, pts in (("riserL", [(112.7, _DEN_WALK), (112.7, zt)]), ("concreteL", [(112.7, zt), (115.2, zt)])):
                out.append({"span": ("corner", *sts), "mat": m, "pts": pts})

    for st, way in _DEN_ONE:
        flight(st, way, 62.0, 2.0)
    for st in _DEN_BOTH:
        out += [{"span": ("corner", (*(st if len(st) > 2 else (*st, 114.0)), a), (*(st if len(st) > 2 else (*st, 114.0)), b)), "mat": m, "pts": p} for a, b in ((-2.0, 0.0), (0.0, 2.0)) for m, p in (("riserL", [(112.7, _DEN_WALK), (112.7, 63.0)]), ("concreteL", [(112.7, 63.0), (115.2, 63.0)]))]
        for way in (-1, 1):
            flight(st, way, 63.0, 2.0)
    return out


def _den_floor_end(sg):
    # Behind a basket: three rows of chairs by the court, a walk, then a low
    # bank of them on back to the stands, turned with them at each side.
    f = 0 if sg < 0 else 180
    x = lambda b: -b if sg < 0 else 94.0 + b
    return [
        {"at": (x(13.6), 25.0), "face": f, "w": 54.0, "rows": 3, "pitch": 3.1, "aisles": (0.0,), "aisleW": 4.0},
        {"at": (x(31.6), 25.0), "face": f, "w": 47.0, "rows": 8, "pitch": 2.85, "z0": 0.12, "rise": 0.12, "aisles": (0.0,), "aisleW": 5.6, "mats": ("riserL", "black")},
        *(
            {"at": (x(35.6), 25.0 + s * 29.6), "face": (-s * 26) if sg < 0 else (180 + s * 26), "w": 15.0, "rows": 6, "pitch": 2.85, "z0": 0.46, "rise": 0.12, "within": 18.6}
            for s in (-1, 1)
        ),
    ]


def _den_dots(D, z):
    # Lamps in the ceiling, two to each place round it.
    st = [S(12), S(36), S(60), S(82), *(C(v) for v in (82, 70, 58, 47, 36, 25, 14)), E(6), E(22)]
    return [{"span": ("at", s, 0.42), "mat": "suiteLight", "pts": [(D, z), (D + 0.84, z)]} for s in st]


DENVER = {
    "SIDE_BACK": _DEN_LOW["front"],
    "END_BACK": 54.6,
    "RC": 10.0,
    "FACETS": [(76.25, 44.2), (85.24, 41.28), (93.55, 35.24), (98.19, 28.86), (101.6, 18.36)],
    "WALL": "plain",
    "SEAT": "#1a1b1e",
    "TRIM": "#1d3a6b",
    "PLASTER": "#575759",
    "PANEL": "#6c6b69",
    "COLUMN": "#5d5a56",
    "SUITE_WALL": "#6e5a45",
    "SLAB": "#66645f",
    "RISER_L": "#4a4946",
    "STEPS": "#74726c",
    "CREAM": "#77736c",
    "ROOF_Z": 131.0,
    "TRUSS_PANEL": 20.0,
    "TRUSS_HUBS": {"x": 39.0, "pitch": 13.0, "r": 10.0, "spokes": 10, "rings": [38.0, 74.0, 112.0], "tie": (80.0, 91.0)},
    # (Four long rows of court lights, two over each side.)
    "CATWALK": [(-34.0, 128.0, -52.0, 102.0), (-46.0, 140.0, -68.0, 118.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 110.0,
    # (Banners: curved round the ends, under the trusses' outer ring - two
    # photos, their cameras solved, have them there.)
    "BANNERS_BACK": 62.0,
    "BANNERS_END": 194.5,
    "BANNERS_END_Z": 111.5,
    "BANNERS_LONG": 208.0,
    "BANNERS_ROUND": 108.5,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 82.7, "ribbons": [(34.6, 37.2), (51.9, 54.4)], "upper": (102.4, 54.4), "top": _den_up(12)},
        "aisleW": 4.6,
        "decks": [
            # The lower bowl.
            {
                "span": ("ring",), "front": _DEN_LOW["front"], "rows": 22, "rd": _DEN_LOW["rd"], "z0": 1.2, "rises": [(1, 0.95), (5, 1.05), (10, 1.17), (13, 1.27)], "rise": (1.27, 0.0), "seatW": 1.95, "kind": "lower",
                "mats": ("slab", "riserL", "concreteL"), "wall": "slab", "accent": "plaster",
                "aisles": [
                    S(0), S(36), S(72),
                    {"at": ("C", 56.14, 60.0), "rows": (7, 22), "only": ("fl", "fr", "nr")},
                    {"at": ("C", 56.14, 60.0), "rows": (10, 22), "only": ("nl",)},
                    _DEN_B[3], {"at": _DEN_B[4], "rows": (8, 22)}, E(0),
                ],
                # The four ways out to the floor, each under its flat.
                "cuts": [
                    *({"q": q, "rows": (0, 7), "a": [(19.2, a)], "b": [(19.2, b)]} for q, a, b in (("fl", _DEN_B[2], _DEN_B[1]), ("fr", _DEN_B[1], _DEN_B[2]), ("nr", _DEN_B[2], _DEN_B[1]))),
                    {"q": "nl", "rows": (0, 10), "a": [(19.2, _DEN_B[1])], "b": [(19.2, _DEN_B[2])]},
                ],
                "late": [(("corner", _DEN_B[1], S(74.4), "fr"), 4)],
                # Places for wheelchairs, behind the rows of each corner and
                # of one of the far side's middle sections.
                "pens": [
                    {"from": S(74.6), "to": ("C", 58.5, 75.0), "rows": (20, 22), "wall": "plaster", "lip": 0.5, "z": 25.8},
                    {"from": S(2.6), "to": S(33.5), "rows": (20, 22), "wall": "plaster", "lip": 0.5, "z": 25.8, "only": ("fr",)},
                ],
            },
            # The four rows over the first ribbon board.
            {
                "span": ("ring",), "front": 84.2, "rows": 4, "rd": 2.8, "z0": 37.5, "rise": (1.45, 0.0), "kind": "upper", "seatW": 2.0, "foot": 36.0, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "aisles": [S(0), S(36), S(72), ("C", 75.55, 90.0), ("C", 55.49, 90.0), ("C", 35.92, 90.0), ("C", 15.32, 90.0), E(11.0)],
                "pens": [
                    {"from": S(2.4), "to": S(13), "rows": (0, 2), "wall": "panel", "lip": 0.4, "z": 41.0, "only": ("nr", "fl")},
                ],
            },
            # The upper deck's three front rows, on every other length of it one
            # with a platform behind it.
            {
                "span": ("ring",), "front": 102.4, "rows": 3, "rd": 2.75, "z0": 52.9, "rise": (1.6, 0.0), "kind": "upper", "seatW": 1.95, "foot": 52.0, "wall": None,
                "mats": ("slab", "riserL", "concreteL"), "accent": "plaster",
                "aisles": [S(0), *_DEN_FRONT],
                "pens": [
                    {"from": S(38.0), "to": S(70.6), "rows": (1, 3), "wall": "plaster", "lip": 0.4, "z": _DEN_WALK},
                    {"from": ("C", 77.06, 106.0, -2.4), "to": ("C", 55.93, 106.0, 2.4), "rows": (1, 3), "wall": "plaster", "lip": 0.4, "z": _DEN_WALK},
                    {"from": ("C", 36.57, 106.0, -2.4), "to": ("C", 15.32, 106.0, 2.4), "rows": (1, 3), "wall": "plaster", "lip": 0.4, "z": _DEN_WALK},
                ],
            },
            # The upper deck.
            {
                "span": ("ring",), "front": _DEN_UP["front"], "rows": 12, "rd": _DEN_UP["rd"], "z0": _DEN_UP["z0"], "rise": (_DEN_UP["rise"], 0.0), "kind": "upper", "seatW": 1.95, "foot": _DEN_WALK,
                "mats": ("slab", "riserL", "concreteL"), "wall": "plaster", "lip": 1.6, "accent": "plaster", "wayMat": "plaster",
                "late": [(sp, 1) for sp in _DEN_WALLS],
                "short": [(("side", S(50.0), "near"), 8), (("corner", S(50.0), _DEN_B[0], "nl"), 7), (("corner", S(50.0), _DEN_B[0], "nr"), 7), (("corner", ("C", 46.23, 125.0), _DEN_B[0], "nr"), 8)],
                "aisles": [*(st for st, _ in _DEN_ONE), *({"at": st, "rows": (1, 12)} for st in _DEN_BOTH)],
                "ways": [{"at": [S(0)], "w": 5.4, "rows": (0, 2), "door": 7.0, "stairs": ()}],
            },
        ],
        "rooms": [
            # The suites, two rings of them; the press box along the near side.
            {"span": ("ring",), "D": (80.6, 99.0), "z": (26.6, 33.8), "every": 18.0, "rows": 2, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.6, "ceilD": 86.0},
            {"span": ("ring",), "D": (96.0, 112.0), "z": (43.0, 50.9), "every": 18.0, "rows": 2, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.6, "ceilD": 103.0},
            {"span": ("side", S(80.0), "near"), "D": (135.0, 146.0), "z": (80.5, _DEN_CEIL - 0.6), "every": 30.0, "rows": 0, "mats": ("plaster", "plaster", "column"), "lights": 2, "lit": 0.5, "counter": False},
        ],
        "strips": [
            # In front of the chairs along each side: a low black wall, open at
            # each aisle.
            *(
                {"span": ("side", S(66.0)), "mat": m, "pts": p, "gaps": [("at", s, 2.5) for s in (S(0), S(36))]}
                for m, p in (("black", [(10.2, 0.0), (10.2, 2.5)]), ("fascia", [(10.2, 2.5), (10.7, 2.5), (10.7, 0.3)]))
            ),
            # Behind the lower bowl: the suites' front.
            {"span": ("ring",), "mat": "plaster", "pts": [(79.7, 24.6), (79.7, 28.4), (80.3, 28.4), (80.3, 26.6)]},
            # The first board, right round.
            {"span": ("ring",), "mat": "plaster", "pts": [(84.5, 33.8), (82.7, 34.3), (82.7, 34.6)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(82.7, 34.6), (82.7, 37.2)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(82.7, 37.2), (82.7, 37.5), (83.2, 37.5), (83.2, 36.6), (84.2, 36.6)]},
            # Behind the rows over it: the next suites' front.
            {"span": ("ring",), "mat": "panel", "pts": [(95.4, 41.8), (95.4, 44.9), (96.0, 44.9), (96.0, 43.0)]},
            # The second, in eight lengths; the slab's plain front between.
            *(
                {"span": sp, "mat": m, "pts": [(99.7, 51.9), (99.7, 54.4)]}
                for m, sps in (("ribbon", (("side", S(35.5)), ("corner", _DEN_B[1], _DEN_B[3]), ("end", E(28.0)))), ("panel", (("corner", S(35.5), _DEN_B[1]), ("corner", _DEN_B[3], E(28.0)))))
                for sp in sps
            ),
            {"span": ("ring",), "mat": "plaster", "pts": [(103.0, 50.9), (99.7, 51.6), (99.7, 51.9)]},
            {"span": ("ring",), "mat": "slab", "pts": [(99.7, 54.4), (100.4, 54.4), (100.4, 52.9), (102.4, 52.9)], "rail": 1.2},
            # The walk behind the front rows, the ways in, each with its light on.
            {"span": ("ring",), "mat": "slab", "pts": [(110.6, _DEN_WALK), (115.2, _DEN_WALK)], "gaps": [("at", S(0), 2.7)]},
            *({"span": ("corner", *((*(s if len(s) > 2 else (*s, 114.0)), v) for v in (-2.2, 2.2))), "mat": m, "pts": p} for s in _DEN_DOORS for m, p in (("concourse", [(115.05, _DEN_WALK), (115.05, 63.9)]), ("plaster", [(115.05, 63.9), (114.9, 64.1)]))),
            *_den_stairs(),
            # Behind the top rows: the wall, the pillars' beam, the ceiling out
            # over them; round over it the dark up to the roof.
            *(
                {"span": sp, "mat": "plaster", "pts": [(_DEN_BACK, _den_up(12)[1] - 0.2), (_DEN_BACK, _DEN_CEIL)], "n": 2}
                for sp in (("side", ("S", 88.0, 140.0), "far"), ("corner", _DEN_B[0], E(0), "fl", "fr", "nl"), ("corner", ("C", 46.23, 125.0), E(0), "nr"))
            ),
            {"span": ("from", "nr", ("C", 46.23, 125.0), "nr", _DEN_B[0]), "mat": "plaster", "pts": [(134.4, _den_up(8)[1] - 0.2), (134.4, _DEN_CEIL)], "n": 2},
            {"span": ("side", S(50.0), "near"), "mat": "plaster", "pts": [(134.4, _den_up(8)[1] - 0.2), (134.4, 81.8), (135.0, 81.8), (135.0, 80.5)]},
            *({"span": ("corner", S(50.0), _DEN_B[0], q), "mat": "plaster", "pts": [(131.7, _den_up(7)[1] - 0.2), (131.7, 81.8), (135.0, 81.8), (135.0, 80.5)]} for q in ("nl", "nr")),
            {"span": ("ring",), "mat": "cream", "pts": [(_DEN_BACK + 1.5, _DEN_CEIL), (132.0, 91.6), (118.0, 94.0)]},
            {"span": ("ring",), "mat": "plaster", "pts": [(118.0, 94.0), (118.0, 95.4)]},
            {"span": ("ring",), "mat": "black", "pts": [(118.0, 95.4), (140.0, 97.0), (150.0, 131.0)], "n": 2},
            *_den_dots(121.5, 93.35),
            *_den_dots(128.0, 92.2),
            # The ways out to the floor: the floor on in, under the rows.
            *(
                {"span": ("corner", _DEN_B[2], _DEN_B[1]), "mat": m, "pts": p}
                for m, p in (("tunnelFloor", [(19.2, 0.02), (56.0, 0.02)]), ("concourse", [(56.0, 0.0), (56.0, 8.6)]))
            ),
            *(
                {"span": ("corner", _DEN_B[2], _DEN_B[1], *qs), "mat": m, "pts": p}
                for qs, D, z in ((("fl", "fr", "nr"), 38.4, 8.4), (("nl",), 46.7, 11.8))
                for m, p in (("suiteCeil", [(D, z - 1.4), (56.0, 8.0)]), ("ribbon", [(D, z - 1.4), (D, z + 0.2)]), ("black", [(D, z + 0.2), (D, z + 1.0), (D + 0.5, z + 1.0), (D + 0.5, z - 0.6)]))
            ),
        ],
        "walls": [
            *({"at": b, "only": qs, "mat": "slab", "pts": [(19.2, 0.0), (56.0, 0.0), (56.0, z), (D, z), (19.2, 3.2)]} for b in _DEN_B[1:3] for qs, D, z in ((("fl", "fr", "nr"), 38.4, 9.2), (("nl",), 46.7, 12.6))),
            # Where the near side's rows are cut short.
            {"at": ("C", 46.23, 125.0), "only": ("nr",), "mat": "plaster", "pts": [_den_up(8), (_DEN_BACK, _den_up(12)[1]), (_DEN_BACK, _DEN_CEIL), (134.4, _DEN_CEIL)]},
            {"at": _DEN_B[0], "only": ("nl", "nr"), "mat": "plaster", "pts": [_den_up(7), (_DEN_BACK, _den_up(12)[1]), (_DEN_BACK, _DEN_CEIL), (131.7, _DEN_CEIL)]},
        ],
        "posts": [
            {"at": [S(18), S(54), ("S", 88, 143.0), _DEN_B[1], ("C", 46.23, 143.0), _DEN_B[3], ("C", 5.56, 143.0)], "D": 143.6, "z": (_den_up(12)[1], _DEN_CEIL), "half": (1.1, 1.1), "mat": "column", "only": ("fl", "fr")},
            {"at": [_DEN_B[3], ("C", 5.56, 143.0)], "D": 143.6, "z": (_den_up(12)[1], _DEN_CEIL), "half": (1.1, 1.1), "mat": "column", "only": ("nl", "nr")},
        ],
        "boxes": [
            # The low black fronts of the banks behind the baskets.
            *({"x": (a, a + 0.4), "y": ys, "z": (0.0, 2.6), "mat": "black"} for a in (-31.5, 125.1) for ys in ((1.6, 22.0), (28.0, 48.4))),
        ],
        "blocks": [
            *_den_floor_end(-1),
            *_den_floor_end(1),
            # Chairs along each side, on low steps up to the stands.
            *({"at": (47.0, 25.0 + s * 35.4), "face": f, "w": 149.0, "rows": 3, "pitch": 2.92, "z0": 0.25, "rise": 0.25, "aisles": (-72.0, -36.0, 0.0, 36.0, 72.0), "aisleW": 5.0, "mats": ("riserL", "black")} for s, f in ((1, 270), (-1, 90))),
        ],
    },
}
ARENAS["denver"] = DENVER

# ---- MORTGAGE MATCHUP CENTER, Phoenix (as rebuilt in 2020) ----
# Its size off three photos solved together (a wide one of the whole building
# empty, a fan's from the other corner, one out of a suite): both ribbon
# boards ran through all three, 2026-12-23. The rows, aisles, ways in and
# floor chairs off its own seat views, which are right across to 2% and a
# tenth too tall over the first deck.
#   An octagon: each side and end straight, a flat cut square across each
# corner, every row and ring behind the first the same (FACETS). One lower
# bowl of 29 rows, ways in cut in over the 19th; two rings of suites, a
# ribbon board under the front of each; one upper deck of 12, its front rows
# in from the suites. Its own: a bar on the open floor in both left corners
# in place of the back rows, a tier of tables over the left end, a dark
# terrace in place of the lower suites round the right one.
_PHX_MATS = ("slab", "riserL", "concreteL")
_PHX_LOW = {"front": 23.0, "rd": 3.2, "z0": 1.5}
_PHX_UP = {"front": 106.8, "rd": 3.9, "z0": 59.6, "rise": 2.55, "rows": 12}
_PHX_BACK = _PHX_UP["front"] + _PHX_UP["rows"] * _PHX_UP["rd"]
_PHX_TOP = _PHX_UP["z0"] + (_PHX_UP["rows"] - 1) * _PHX_UP["rise"]
_PHX_BEND_S, _PHX_BEND_E = C(82.1), C(7.9)  # where a corner's flat meets the side's, the end's
_PHX_DARK = ("from", "fr", C(45), "nr", C(45))  # the terrace round the right end
_PHX_LIT = ("from", "nr", C(45), "fr", C(45))
_PHX_BARS = ("corner", _PHX_BEND_S, _PHX_BEND_E, "fl", "nl")
_PHX_VOM = {"w": 5.4, "door": 7.4, "stairs": (-1, 1), "stairW": 3.0, "sign": 1.5, "lip": 0.4}
_PHX_OUT = {"rows": (0, 7), "foot": 0.05, "door": 7.2, "sign": 2.0, "signMat": "glowCool", "lip": 0.8, "h0": 1.6, "h1": 1.0, "stairs": (), "exit": False}
# (The back wall's piers: out from its face, the wall cut round each.)
_PHX_PIERS = [("S", 0.0, _PHX_BACK), ("S", 37.0, _PHX_BACK), ("S", 74.0, _PHX_BACK), ("C", 80.9, _PHX_BACK), ("C", 45.0, _PHX_BACK), ("C", 9.1, _PHX_BACK), ("E", 32.0, _PHX_BACK)]
PHOENIX = {
    "SIDE_BACK": 23.0,
    "END_BACK": 34.0,
    "RC": 6.0,
    "FACETS": [(65.1, 48.0), (81.0, 32.1)],
    "WALL": "plain",
    "SEAT": "#17181b",
    "SLAB": "#8d8c89",
    "RISER_L": "#5b5a58",
    "STEPS": "#74665e",
    "PLASTER": "#45454b",
    "PANEL": "#8f8a81",
    "COLUMN": "#a59c8a",
    "SUITE_WALL": "#b09d7e",
    "WOOD_DARK": "#4b2318",
    "TRIM": "#251a4a",
    "STEEL": "#2a2147",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 34.0,
    "TRUSS_PANEL": 17.0,
    "TRUSS_RUN": (-137.0, 231.0),
    "ROOF_Z": 126.0,
    "CATWALK_Z": 102.0,
    "FLOOR_RING": True,
    "BANNERS_BACK": 72.0,
    "DECKS": {
        "at": {"ribbon": 105.1, "ribbons": [(43.9, 46.8), (55.1, 58.2)], "upper": (105.1, 58.5), "top": (_PHX_BACK, _PHX_TOP)},
        "aisleW": 3.8,
        "railMat": "alum",
        "decks": [
            # The lower bowl.
            {
                "span": ("ring",), **_PHX_LOW, "rows": 29, "rises": [(1, 1.03), (19, 1.28)], "rise": (1.03, 0.0), "seatW": 1.68, "kind": "dark",
                "foot": 0.0, "mats": _PHX_MATS, "wall": "slab", "accent": "plaster", "wayMat": "plaster", "rail": 2.8,
                "short": [(_PHX_BARS, 17), (("end", _PHX_BEND_E, "left"), 18)],
                "aisles": [S(21.1), S(54.0), _PHX_BEND_S, C(45), _PHX_BEND_E, E(21.1)],
                "ways": [
                    {**_PHX_OUT, "at": [S(37.7)], "w": 6.4, "only": ("fl", "nl")},
                    {**_PHX_OUT, "at": [S(41.2)], "w": 6.4, "only": ("fr", "nr")},
                    {**_PHX_OUT, "at": [E(0)], "w": 9.0},
                    {**_PHX_VOM, "at": [S(21.1), S(54.0), ("S", 86.5, 94.0)], "rows": (19, 26)},
                    {**_PHX_VOM, "at": [C(45), E(21.1), ("E", 52.5, 94.0)], "rows": (19, 26), "only": ("fr", "nr")},
                ],
                "pens": [
                    {"from": S(27.0), "to": S(48.0), "rows": (19, 21), "wall": "plaster", "lip": 1.4},
                    {"from": S(15.0), "to": S(-15.0), "rows": (19, 21), "only": ("fl", "nl"), "wall": "plaster", "lip": 1.4},
                    {"from": ("C", 74.5, 86.0), "to": ("C", 80.6, 86.0), "rows": (19, 21), "only": ("fr", "nr"), "wall": "plaster", "lip": 1.4},
                    {"from": ("C", 15.5, 86.0), "to": ("C", 9.4, 86.0), "rows": (19, 21), "only": ("fr", "nr"), "wall": "plaster", "lip": 1.4},
                ],
            },
            # The tier of tables' chairs over the left end.
            {
                "span": ("end", _PHX_BEND_E, "left"), "front": 87.0, "rows": 4, "rd": 4.6, "z0": 21.6, "rise": (1.6, 0.0), "seatW": 2.5, "kind": "dark",
                "foot": 19.0, "wall": "fascia", "lip": 0.4, "mats": _PHX_MATS, "accent": "plaster", "wayMat": "plaster", "handrails": False, "rail": 2.4,
                "aisles": [E(21.1)], "ends": [(80.0, "plaster", 1.6)],
            },
            # The upper deck.
            {
                "span": ("ring",), "front": _PHX_UP["front"], "rows": _PHX_UP["rows"], "rd": _PHX_UP["rd"], "z0": _PHX_UP["z0"], "rise": (_PHX_UP["rise"], 0.0), "seatW": 1.68, "kind": "upper",
                "foot": 58.5, "mats": _PHX_MATS, "wall": None, "accent": "plaster", "wayMat": "plaster", "rail": 2.8,
                "aisles": [S(21.5), S(54.0), ("S", 94.4, 112.0), ("C", 80.3, 130.0), C(45), ("C", 9.7, 130.0), ("E", 60.4, 112.0), E(21.5)],
                "ways": [
                    {**_PHX_VOM, "at": [S(21.5), S(54.0), C(45), E(21.5)], "rows": (0, 4)},
                    {**_PHX_VOM, "at": [("S", 99.4, 112.0), ("E", 65.8, 112.0)], "rows": (0, 4), "stairs": ()},
                ],
                "pens": [
                    {"from": S(60.0), "to": S(90.0), "rows": (0, 3), "wall": "plaster", "lip": 1.2},
                    {"from": S(15.0), "to": S(-15.0), "rows": (0, 3), "only": ("fl", "nl"), "wall": "plaster", "lip": 1.2},
                    {"from": E(14.5), "to": E(-14.5), "rows": (0, 3), "only": ("fl", "fr"), "wall": "plaster", "lip": 1.2},
                ],
            },
        ],
        "rooms": [
            # The suites, two rows of seats out in front of each.
            {"span": _PHX_LIT, "D": (116.3, 134.0), "ceilD": 110.0, "z": (36.6, 43.4), "every": 14.5, "rows": 2, "step": 0.5, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.5},
            {"span": ("ring",), "D": (110.9, 130.0), "ceilD": 105.9, "z": (47.4, 54.7), "every": 14.5, "rows": 2, "step": 0.5, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.5},
            # The terrace round the right end: a dark room, a row at its rail.
            {"span": _PHX_DARK, "D": (116.3, 134.0), "ceilD": 110.0, "z": (37.6, 43.4), "every": 29.0, "rows": 1, "mats": ("fascia", "fascia", "column"), "ceil": "fascia", "lights": 4, "lit": 0.5},
            # The bars in the left corners.
            {"span": ("corner", C(80.5), C(9.5), "fl", "nl"), "D": (82.5, 117.0), "ceilD": 112.5, "z": (19.0, 32.6), "every": 30.0, "rows": 0, "floor": "tunnelFloor", "mats": ("fascia", "woodDark", None), "ceil": "fascia", "lights": 4, "lit": 2.6},
        ],
        "strips": [
            # The wall in front of the lower suites, over the last row.
            {"span": _PHX_LIT, "mat": "panel", "pts": [(115.75, 33.4), (115.75, 37.3), (116.3, 37.3), (116.3, 35.6)]},
            {"span": _PHX_DARK, "mat": "panel", "pts": [(115.75, 33.4), (115.75, 37.3)]},
            {"span": _PHX_DARK, "mat": "fascia", "pts": [(115.75, 37.3), (115.75, 39.6), (116.3, 39.6), (116.3, 37.6)]},
            # Each ribbon board, a slab behind it.
            *(
                {"span": ("ring",), "mat": m, "pts": p}
                for D, z, h, back, zu in ((109.3, 43.9, 2.9, 110.9, 46.4), (105.1, 55.1, 3.1, 106.5, 59.6))
                for m, p in (("fascia", [(D + 0.9, z - 0.5), (D, z - 0.5), (D, z)]), ("ribbon", [(D, z), (D, z + h)]), ("fascia", [(D, z + h), (D, z + h + 0.3), (back, z + h + 0.3), (back, zu)]))
            ),
            # The bars: the counter along the back of the rows in front, a
            # lit front to it, their black head.
            {"span": _PHX_BARS, "mat": "slab", "pts": [(77.4, 18.0), (77.4, 19.0), (82.5, 19.0)]},
            {"span": _PHX_BARS, "mat": "column", "pts": [(78.4, 19.0), (78.4, 22.4), (80.2, 22.4)], "rail": None},
            {"span": _PHX_BARS, "mat": "fascia", "pts": [(80.2, 22.4), (80.2, 19.0)]},
            {"span": _PHX_BARS, "mat": "black", "pts": [(112.6, 32.6), (112.6, 36.9), (115.75, 36.9)]},
            # The walk under the left end's tables, their back.
            {"span": ("end", _PHX_BEND_E, "left"), "mat": "slab", "pts": [(80.6, 18.4), (80.6, 19.0), (87.0, 19.0)]},
            {"span": ("end", _PHX_BEND_E, "left"), "mat": "fascia", "pts": [(105.4, 26.9), (105.4, 30.2)]},
            {"span": ("end", _PHX_BEND_E, "left"), "mat": "slab", "pts": [(105.4, 30.2), (115.75, 30.2)], "n": 2},
            {"span": ("end", _PHX_BEND_E, "left"), "mat": "plaster", "pts": [(115.7, 30.2), (115.7, 33.4)]},
            # Behind the upper deck: a dark wall, a band of concrete round it.
            *(
                {"span": ("ring",), "mat": m, "pts": [(_PHX_BACK, a), (_PHX_BACK, b)], "gaps": [("at", s, 1.0) for s in _PHX_PIERS]}
                for m, a, b in (("plaster", _PHX_TOP, 92.6), ("riserL", 92.6, 95.2), ("plaster", 95.2, 103.0), ("plaster", 103.0, 112.0))
            ),
        ],
        "posts": [
            {"at": _PHX_PIERS, "D": _PHX_BACK - 0.1, "z": (_PHX_TOP, 112.0), "half": (1.0, 0.7), "mat": "riserL"},
            # The columns between the tables and the club behind them.
            {"at": [E(14.5), E(43.0)], "D": 113.0, "z": (30.2, 43.4), "half": (0.9, 0.9), "mat": "woodDark", "only": ("fl", "nl")},
        ],
        "walls": [
            # Where the back rows end beside the bars and the left end.
            {"at": _PHX_BEND_S, "only": ("fl", "nl"), "mat": "plaster", "pts": [(77.4, 18.4), (117.0, 18.4), (117.0, 36.9), (112.6, 36.9), (83.0, 23.2), (77.4, 20.4)]},
            {"at": _PHX_BEND_E, "only": ("fl", "nl"), "mat": "plaster", "pts": [(77.4, 18.4), (117.0, 18.4), (117.0, 36.9), (105.4, 31.4), (87.0, 24.0), (77.4, 20.4)]},
        ],
        "slants": [],
        "boxes": [],
        "blocks": [
            # Chairs on the floor: three rows along the near side in three
            # blocks, two behind the benches either side of the table, four
            # behind each basket, a few turned in at each corner.
            *({"at": (x, 62.2), "face": 270, "w": w, "rows": 3, "pitch": 3.0} for x, w in ((10.0, 28.0), (47.5, 33.0), (85.0, 27.0))),
            *({"at": (x, -14.0), "face": 90, "w": w, "rows": 2, "pitch": 3.0} for x, w in ((3.0, 16.0), (23.0, 14.0), (69.5, 15.0), (90.5, 17.0))),
            *({"at": (x, y), "face": f, "w": 22.0, "rows": 4, "pitch": 3.2} for x, f in ((-16.6, 0), (110.6, 180)) for y in (11.6, 39.2)),
            *({"at": (47.0 + sx * 61.5, 25.0 + sy * 30.5), "face": f, "w": 12.0, "rows": 3, "pitch": 3.0} for sx, sy, f in ((-1, -1, 45), (1, -1, 135), (1, 1, 225), (-1, 1, 315))),
        ],
    },
}
ARENAS["phoenix"] = PHOENIX


# SAN ANTONIO - Frost Bank Center (2002; SBC and AT&T Center before). Its plan
# (2026-12-23) from its own seat views, laid flat deck by deck, and its size
# from five photographs of it solved together against the court's lines: the
# views draw it too low and too wide over the lower rows. 101/128 are to the
# left, the scorer's table's side (105-109) the far one.
#   Eight sides: every corner one flat at 45 degrees (FACETS), each row and
# ring behind keeping it. Along the sides ten rows, a row of boxes on a ledge,
# six rows, a wall, five more under the suites; round each end one bank of 23
# from the floor up, with two or three rows on a ledge behind it. The right
# end's corners have boxes over a wall with a board on it; the left's run on
# up as the sides do. Over them one ring of suites, the ribbon board, the
# 200s: 18 rows all round but at the ends - the left one's middle stops short
# of a platform, the right one is open through to a hall behind.
F = lambda v, D=60.0: ("F", v, D)  # noqa: E731
_SA_MATS = ("slab", "riserL", "concreteL")
_SA_BANK = {"front": 16.0, "rows": 23, "rd": 2.6, "z0": 0.8, "rises": [(1, 0.7), (10, 1.28)]}
_SA_UP = {"front": 97.0, "rd": 2.75, "z0": 52.9, "rise": 1.93}
_sa_up = lambda n: _SA_UP["z0"] + n * _SA_UP["rise"]  # noqa: E731
_sa_out = lambda n: _SA_UP["front"] + n * _SA_UP["rd"]  # noqa: E731
_SA_WALK = 24.4  # the walk behind the lower rows, all the way round
_SA_MID = F(27.6, 76.0)  # where the sides' rows over the boxes stop on the flats
_SA_SIDES = lambda l, r: (("from", "fl", l, "fr", r), ("from", "nr", r, "nl", l))  # noqa: E731
_SA_ROUND = _SA_SIDES(F(-38.0, 88.0), F(33.6, 88.0))  # the rows under the suites
_SA_VOM = {"door": 7.4, "sign": 1.5, "lip": 0.9, "signMat": "tv", "stairs": (-1, 1), "stairW": 2.8}
_SA_PARTY = ("corner", F(-33.5, 113.0), F(-1.5, 113.0), "fl", "nl")  # the left corners' open rooms
_SA_BOX_WAYS = (F(-33.0, 80.0), F(-2.0, 80.0), F(28.5, 80.0))
_SA_GRILL = [("from", "nl", E(43, 100.0), "nl", E(22, 100.0)), ("from", "fl", E(22, 100.0), "fl", E(43, 100.0))]
_SA_OPEN = ("end", E(51, 120.0), "right")
_SA_STAGE = ("end", E(55, 120.0), "left")
_SA_BEHIND = lambda v, side: ("end", E(v, 97.0), side)  # noqa: E731

SAN_ANTONIO = {
    "SIDE_BACK": 21.0,
    "END_BACK": 30.0,
    "RC": 12.0,
    "FACETS": [(58.0, 46.0), (77.0, 27.0)],
    "WALL": "plain",
    "SEAT": "#1b1c1f",
    "PLASTER": "#8f8b84",
    "PANEL": "#c9c7c2",
    "TRIM": "#8f9396",
    "COLUMN": "#b9b5ac",
    "SUITE_WALL": "#a58a66",
    "SLAB": "#77746f",
    "RISER_L": "#4f4d4a",
    "STEPS": "#63605c",
    "BRICK": "#4b3a33",
    "STEEL": "#26282c",
    "CEIL": "#74767b",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 60.0,
    "TRUSS_PANEL": 18.0,
    "ROOF_Z": 141.0,
    "FLOOR_RING": True,
    "CATWALK": (-14.0, 108.0, -24.0, 74.0),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 112.0,
    # (Where its own hang: titles over the left end, retired numbers along the
    # far side - lines crossed from two solved photos.)
    "BANNERS_BACK": 43.0,
    "BANNERS_Z": 99.0,
    "BANNERS_END": -75.0,
    "BANNERS_END_Z": 91.0,
    "BANNERS_LONG": 90.0,
    "DECKS": {
        "at": {"ribbon": 96.0, "ribbons": [(40.0, 42.0), (51.9, 55.4)], "upper": (97.0, 52.9), "top": (146.5, 85.7)},
        "bends": True,
        "aisleW": 3.8,
        "decks": [
            # The sides' ten rows.
            {
                "span": ("side", S(57.4)), "edge": [(20.2, S(57.6, 20.2)), (46.7, S(68.55, 46.7))], "front": 20.2, "rows": 10, "rd": 2.65, "z0": 0.8, "rise": (0.7, 0.0), "seatW": 1.9, "kind": "dark",
                "mats": _SA_MATS, "wall": "slab", "accent": "slab",
                "aisles": [S(17.3), [(20.2, S(54.2, 20.2)), (46.7, S(65.0, 46.7))]],
            },
            # The boxes on their ledge.
            {
                "span": ("side", S(62.0)), "front": 49.6, "rows": 1, "rd": 4.6, "z0": 10.95, "rise": (0.0, 0.0), "seatW": 2.0, "kind": "dark",
                "foot": 10.9, "wall": None, "mats": _SA_MATS, "handrails": False,
                "gaps": [("at", S(17.3), 4.4), ("at", S(41.0), 2.4)],
            },
            # The rows over them, on round the left corners' far halves.
            *(
                {
                    "span": sp, "front": 60.2, "rows": 6, "rd": 2.6, "z0": 14.4, "rise": (1.6, 0.0), "seatW": 1.9, "kind": "dark",
                    "foot": 10.9, "wall": "panel", "lip": 0.5, "rail": 2.4, "mats": _SA_MATS, "accent": "plaster", "wayMat": "plaster",
                    "aisles": [S(0), S(28.8), S(54.5), [(60.2, S(72.0, 60.2)), (75.8, S(78.6, 75.8))]],
                    "ways": [{**_SA_VOM, "at": [S(17.3), S(65.5)], "w": 5.0, "rows": (0, 5), "foot": 10.95, "stairs": ()}],
                }
                for sp in _SA_SIDES(_SA_MID, _SA_MID)
            ),
            # The five under the suites.
            *(
                {
                    "span": sp, "front": 80.0, "rows": 5, "rd": 2.6, "z0": 30.2, "rise": (1.3, 0.0), "seatW": 1.9, "kind": "dark",
                    "foot": _SA_WALK, "wall": "panel", "lip": 0.7, "rail": 2.4, "mats": _SA_MATS, "accent": "plaster", "wayMat": "plaster",
                    "aisles": [S(18.6), S(39.2), S(77.0), F(-13.0, 88.0), F(14.0, 88.0)],
                    "ways": [
                        {**_SA_VOM, "at": [S(24.8), S(54.3)], "w": 5.6, "rows": (0, 3), "foot": _SA_WALK, "stairs": ()},
                        {**_SA_VOM, "at": [F(-27.0, 84.0), F(0.0, 84.0), F(27.0, 84.0)], "only": ("fl", "nl"), "w": 6.0, "rows": (0, 3), "foot": _SA_WALK, "stairs": ()},
                    ],
                }
                for sp in _SA_ROUND
            ),
            # The ends' bank, corner to corner.
            *(
                {
                    **_SA_BANK, "span": ("from", a, F(36.1, 76.0), b, F(36.1, 76.0)), "seatW": 1.9, "kind": "dark",
                    "mats": _SA_MATS, "wall": "slab", "accent": "slab", "wayMat": "plaster", "endMat": "tunnelLight",
                    "short": [(("corner", F(27.6, 76.0), F(36.4, 76.0), a, b), 14)],
                    "aisles": [
                        {"at": E(0), "rows": (12, 23)}, E(25), [(16.0, F(-13.0, 16.0)), (75.8, F(-35.0, 75.8))],
                        [(16.0, F(1.6, 16.0)), (75.8, F(-3.6, 75.8))], [(16.0, F(10.0, 16.0)), (52.0, F(23.0, 52.0))],
                    ],
                    "ways": [
                        {"at": [E(0)], "w": 9.6, "rows": (0, 11), "foot": 0.05, "door": 8.0, "sign": 1.4, "signMat": "tv", "lip": 1.6, "h0": 2.4, "stairs": ()},
                        *([{**_SA_VOM, "at": [F(-4.0, 66.0)], "w": 6.0, "rows": (15, 20), "stairs": ()}] if a == "nl" else []),
                    ],
                }
                for a, b in (("fr", "nr"), ("nl", "fl"))
            ),
            # The rows on the ledge behind it, at each end.
            *(
                {
                    "span": ("end", F(-38.4, 88.0), side), "front": f, "rows": n, "rd": 2.8, "z0": z, "rise": (1.2, 0.0), "seatW": 2.0, "kind": "dark",
                    "foot": _SA_WALK, "wall": "panel", "lip": 0.6, "rail": 2.4, "mats": _SA_MATS, "accent": "plaster", "wayMat": "plaster", "handrails": False,
                    "aisles": [E(14.0), E(42.0)],
                    "ways": [{**_SA_VOM, "at": [E(0), E(27)] if side == "right" else [E(27)], "w": 5.0, "rows": (0, n), "foot": _SA_WALK, "door": 7.0, "sign": 1.0, "stairs": ()}],
                    "gaps": [("end", E(9), "left")] if side == "left" else [],
                }
                for side, f, n, z in (("right", 81.0, 3, 29.2), ("left", 83.6, 2, 32.0))
            ),
            # The right corners' boxes, over their wall and its board.
            {
                "span": ("corner", F(-38.0, 88.0), F(33.2, 88.0), "fr", "nr"), "front": 80.6, "rows": 4, "rd": 2.95, "z0": 34.4, "rise": (1.25, 0.0), "seatW": 2.0, "kind": "dark",
                "foot": 34.0, "wall": None, "mats": _SA_MATS, "accent": "plaster", "wayMat": "plaster", "handrails": False,
                "aisles": [F(-19.0, 80.0), F(14.0, 80.0)],
                "ways": [{**_SA_VOM, "at": list(_SA_BOX_WAYS), "w": 5.0, "rows": (0, 2), "foot": _SA_WALK, "door": 8.0, "sign": 1.2, "stairs": ()}],
            },
            # The 200s.
            {
                "span": ("ring",), **_SA_UP, "rows": 18, "rise": (_SA_UP["rise"], 0.0), "seatW": 1.9, "kind": "upper",
                "foot": 52.9, "wall": None, "mats": _SA_MATS, "accent": "plaster", "wayMat": "plaster",
                "gaps": [_SA_OPEN],
                "short": [(_SA_STAGE, 13)],
                "late": [(_SA_PARTY, 6), *((g, 6) for g in _SA_GRILL)],
                "aisles": [
                    S(17.3), S(50.0), S(83.0), F(36.7, 120.0), {"at": F(6.0, 120.0), "only": ("fl", "nl")}, {"at": F(-41.8, 120.0), "only": ("fl", "nl")},
                    {"at": F(2.0, 120.0), "only": ("fr", "nr")}, {"at": F(-35.0, 120.0), "only": ("fr", "nr")},
                    {"at": E(57.6), "only": ("fl", "nl")}, {"at": E(19.8), "only": ("fl", "nl"), "rows": (0, 6)}, {"at": E(45.4), "only": ("fl", "nl"), "rows": (0, 6)},
                    {"at": E(51.0), "only": ("fl", "nl"), "rows": (6, 13)}, {"at": E(17.0), "only": ("fl", "nl"), "rows": (6, 13)},
                ],
                "ways": [
                    {**_SA_VOM, "at": [S(17.3), S(50.0), S(83.0), F(36.7, 102.0)], "w": 6.0, "rows": (0, 4), "door": 7.6, "signMat": "fascia"},
                    {**_SA_VOM, "at": [F(6.0, 102.0)], "only": ("fl", "nl"), "w": 6.0, "rows": (0, 4), "door": 7.6, "signMat": "fascia"},
                    {**_SA_VOM, "at": [F(2.0, 102.0), F(-35.0, 102.0)], "only": ("fr", "nr"), "w": 6.0, "rows": (0, 4), "door": 7.6, "signMat": "fascia"},
                ],
                "pens": [
                    {"from": S(56.5, 100.0), "to": S(76.0, 100.0), "rows": (0, 3), "only": ("fr", "nr"), "wall": "plaster", "lip": 0.7},
                    {"from": F(32.0, 100.0), "to": F(7.0, 100.0), "rows": (0, 3), "only": ("fr", "nr"), "wall": "plaster", "lip": 0.7},
                    {"from": F(-3.0, 100.0), "to": F(-30.0, 100.0), "rows": (0, 3), "only": ("fr", "nr"), "wall": "plaster", "lip": 0.7},
                ],
            },
            # The chairs along the front of the open end.
            {
                "span": ("end", E(49), "right"), "front": 97.0, "rows": 2, "rd": 3.0, "z0": 52.9, "rise": (0.6, 0.0), "seatW": 1.9, "kind": "upper",
                "foot": 52.9, "wall": None, "mats": _SA_MATS, "aisles": [E(17), E(49)], "handrails": False,
            },
        ],
        "rooms": [
            # The suites, all the way round.
            *(
                {"span": sp, "D": (93.4, 110.0), "ceilD": 96.4, "z": (42.2, 50.8), "every": 13.0, "rows": 1, "step": 0.6, "mats": ("panel", "suiteWall", "column"), "ceil": "fascia", "lights": 3, "lit": 1.4}
                for sp in (("from", "fl", S(6.5), "nr", S(6.5)), ("from", "nr", S(5.0), "fl", S(8.0)))
            ),
            # The left corners' party rooms, the kitchens at its end.
            {"span": _SA_PARTY, "D": (101.5, 126.0), "ceilD": 113.6, "z": (52.95, 62.0), "every": 16.0, "rows": 1, "mats": ("plaster", "suiteWall", None), "lights": 3, "lit": 2.0},
            *({"span": g, "D": (103.0, 122.0), "ceilD": 113.6, "z": (52.95, 62.0), "every": 21.0, "rows": 0, "mats": ("fascia", "brick", None), "lights": 3, "lit": 0.8} for g in _SA_GRILL),
            # The hall behind the open end: its bar.
            {"span": _SA_BEHIND(45, "right"), "D": (150.0, 168.0), "z": (52.95, 64.0), "every": 24.0, "rows": 0, "mats": ("fascia", "suiteWall", "column"), "ceil": "fascia", "lights": 4, "lit": 1.6},
        ],
        "strips": [
            # The boxes' ledge.
            {"span": ("side", S(63.0)), "mat": "panel", "pts": [(46.7, 7.0), (46.7, 11.9), (47.1, 11.9), (47.1, 10.9)], "gaps": [("at", S(17.3), 2.2)], "rail": 1.6},
            *({"span": sp, "mat": "panel", "pts": [(46.7, 7.0), (46.7, 10.9)], "gaps": [("at", S(17.3), 2.2)]} for sp in _SA_SIDES(F(24.0, 47.0), F(24.0, 47.0))),
            {"span": ("at", S(17.3), 2.2), "mat": "concreteL", "pts": [(46.0, 7.1), (50.6, 10.9)]},
            *({"span": sp, "mat": "slab", "pts": [(50.6, 10.9), (60.2, 10.9)]} for sp in _SA_SIDES(F(20.0, 47.0), F(20.0, 47.0))),
            *({"span": sp, "mat": "slab", "pts": [(46.7, 10.9), (50.6, 10.9)], "gaps": [("at", S(17.3), 2.2)]} for sp in _SA_SIDES(F(20.0, 47.0), F(20.0, 47.0))),
            # The walk behind the lower rows.
            {"span": ("ring",), "mat": "slab", "pts": [(75.8, 21.5), (75.8, _SA_WALK), (80.7, _SA_WALK)]},
            # The right corners' wall and its board.
            *(
                {"span": ("corner", F(-38.0, 88.0), F(33.2, 88.0), "fr", "nr"), "mat": m, "pts": p, "gaps": [("at", s, 2.1, "fr", "nr") for s in _SA_BOX_WAYS]}
                for m, p in (("panel", [(80.0, _SA_WALK), (80.0, 32.6)]), ("ribbon", [(80.0, 32.6), (80.0, 35.8)]), ("slab", [(80.0, 35.8), (80.6, 35.8), (80.6, 34.4)]))
            ),
            # Behind the rows: the pale wall up to the suites; the left end's
            # board in front of it.
            {"span": ("ring",), "mat": "panel", "pts": [(93.0, 34.6), (93.0, 43.2), (93.4, 43.2), (93.4, 41.0)], "gaps": [("end", E(50), "left")]},
            *({"span": ("end", E(50), "left"), "mat": m, "pts": p} for m, p in (("panel", [(89.2, 32.4), (89.2, 40.0)]), ("ribbon", [(89.2, 40.0), (89.2, 42.0)]), ("slab", [(89.2, 42.0), (93.4, 42.0)]))),
            # (The left corners' ledge meets the end's: the crack between.)
            {"span": ("corner", F(-40.0, 80.0), F(-35.0, 80.0), "fl", "nl"), "mat": "panel", "pts": [(80.4, _SA_WALK), (80.4, 31.2), (83.0, 31.2)]},
            # The left end's way out to the concourse, in the gap in its ledge:
            # a wall each side of a tall opening, the light behind.
            {"span": ("end", E(9), "left"), "mat": "slab", "pts": [(80.7, _SA_WALK), (87.0, _SA_WALK)]},
            *({"span": sp, "mat": "panel", "pts": [(87.0, _SA_WALK), (87.0, 32.4), (89.2, 32.4)]} for sp in (("from", "nl", E(9, 87.0), "nl", E(5, 87.0)), ("from", "fl", E(5, 87.0), "fl", E(9, 87.0)))),
            *({"span": ("end", E(5, 87.0), "left"), "mat": m, "pts": p} for m, p in (("tunnelFloor", [(87.0, _SA_WALK), (99.0, _SA_WALK)]), ("suiteCeil", [(87.0, 32.4), (99.0, 32.4)]), ("concourse", [(99.0, _SA_WALK), (99.0, 32.4)]))),
            {"span": ("end", F(-35.5, 88.0), "right"), "mat": "slab", "pts": [(89.4, 31.6), (89.4, 32.7), (93.0, 32.7), (93.0, 34.7)]},
            # The ribbon board.
            {"span": ("ring",), "mat": "fascia", "pts": [(110.0, 50.8), (96.4, 50.8), (96.0, 51.3), (96.0, 51.9)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(96.0, 51.9), (96.0, 55.4)]},
            {"span": ("ring",), "mat": "slab", "pts": [(96.0, 55.4), (96.0, 55.7), (96.6, 55.7), (96.6, 52.9), (97.0, 52.9)]},
            # The party rooms' own boards, the kitchens' dark ones.
            *(
                {"span": g, "mat": m, "pts": p}
                for g, b in ((_SA_PARTY, "ribbon"), *((g, "fascia") for g in _SA_GRILL))
                for m, p in (("plaster", [(113.5, 62.0), (113.3, 62.0), (113.3, 62.3)]), (b, [(113.3, 62.3), (113.3, 64.7)]), ("plaster", [(113.3, 64.7), (113.3, 65.2), (113.9, 65.2), (113.9, 64.5)]))
            ),
            *({"span": g, "mat": "slab", "pts": [(97.0, 52.92), (124.0, 52.92)]} for g in (_SA_PARTY, *_SA_GRILL)),
            # Behind the 200s: a dark wall, the pale soffit in over the last
            # rows.
            *(
                {"span": ("ring",), "mat": m, "pts": p, "n": n, "gaps": [_SA_BEHIND(48, "right"), ("end", E(55, 140.0), "left")]}
                for m, p, n in (("mullion", [(_sa_out(18), 85.0), (_sa_out(18), 91.5)], 1), ("plaster", [(_sa_out(18), 91.5), (127.5, 97.0)], 3), ("steel", [(127.5, 97.0), (127.5, 98.6), (130.0, 98.6)], 1), ("fascia", [(130.0, 98.6), (152.0, 112.0)], 2))
            ),
            # The left end's platform: the pictures along its front, a line of
            # light over them, the dark room behind.
            {"span": ("end", E(55, 133.0), "left"), "mat": "panel", "pts": [(_sa_out(13), 76.0), (_sa_out(13), 83.6)]},
            {"span": ("end", E(55, 133.0), "left"), "mat": "glowCool", "pts": [(_sa_out(13), 83.6), (_sa_out(13), 84.2)]},
            {"span": ("end", E(55, 133.0), "left"), "mat": "slab", "pts": [(_sa_out(13), 84.2), (133.4, 84.2), (133.4, 81.0), (158.0, 81.0)], "n": 2},
            {"span": ("end", E(55, 133.0), "left"), "mat": "fascia", "pts": [(158.0, 81.0), (158.0, 112.0)], "n": 3},
            # The open end: its floor, the wall over the bar with its windows.
            {"span": _SA_BEHIND(51, "right"), "mat": "slab", "pts": [(97.0, 52.88), (150.0, 52.88)], "n": 5},
            {"span": _SA_BEHIND(51, "right"), "mat": "fascia", "pts": [(150.0, 64.0), (150.0, 75.0)]},
            {"span": _SA_BEHIND(51, "right"), "mat": "mullion", "pts": [(150.0, 75.0), (150.0, 86.0)]},
            {"span": _SA_BEHIND(51, "right"), "mat": "fascia", "pts": [(150.0, 86.0), (150.0, 112.0)], "n": 3},
        ],
        "walls": [
            # Down each side of the open end and of the platform.
            {"at": E(50.2), "only": ("fr", "nr"), "mat": "brick", "pts": [(97.0, 52.9), (150.0, 52.9), (150.0, 91.5), (146.5, 90.0), (97.0, 55.6)]},
            {"at": E(50.2), "only": ("fr", "nr"), "mat": "fascia", "pts": [(146.5, 91.5), (150.0, 91.5), (150.0, 112.0), (130.0, 98.6), (127.5, 97.0)]},
            {"at": E(54.8), "only": ("fl", "nl"), "mat": "fascia", "pts": [(_sa_out(12), 75.0), (158.0, 75.0), (158.0, 112.0), (146.5, 104.0), (_sa_out(13), 80.5)]},
            # Between the bank and the rows over the boxes.
            {"at": F(27.6, 76.0), "mat": "panel", "pts": [(52.4, 10.9), (75.8, 21.5), (75.8, 26.6), (52.4, 15.2)]},
            {"at": E(5, 87.0), "only": ("fl", "nl"), "mat": "tunnelWall", "pts": [(87.0, _SA_WALK), (99.0, _SA_WALK), (99.0, 32.4), (87.0, 32.4)]},
            {"at": E(9, 87.0), "only": ("fl", "nl"), "mat": "panel", "pts": [(83.6, _SA_WALK), (89.2, _SA_WALK), (89.2, 33.4), (83.6, 32.0)]},
            # The ends of the rows on the ledges, where they meet the corners'.
            {"at": F(-38.7, 88.0), "only": ("fr", "nr"), "mat": "panel", "pts": [(80.0, _SA_WALK), (93.0, _SA_WALK), (93.0, 39.6), (80.0, 36.0)]},
            {"at": F(-38.2, 88.0), "only": ("fl", "nl"), "mat": "panel", "pts": [(80.0, _SA_WALK), (93.0, _SA_WALK), (93.0, 37.4), (80.0, 31.4)]},
            # Between the boxes.
            *({"at": S(s), "mat": "panel", "pts": [(47.1, 10.9), (55.0, 10.9), (55.0, 13.9), (47.1, 13.4)]} for s in (0.0, 13.0, 21.6, 32.0, 38.7, 43.2, 52.6, 62.8)),
        ],
        "posts": [
            # The windows' frames.
            {"at": [E(v, 149.8) for v in (0.0, 11.0, 22.0, 33.0, 44.0, 55.0)], "only": ("fr", "nr"), "D": 149.8, "z": (74.6, 86.4), "half": (0.5, 0.3), "mat": "column"},
        ],
        "boxes": [],
        "slants": [
            # The left corners' low wall across the bank, down from the way in.
            {"from": (F(-0.8, 66.0), 66.0), "to": (F(21.0, 52.0), 52.0), "z": ((18.0, 23.0), (12.0, 15.4)), "mat": "panel", "only": ("fl", "nl"), "rail": 2.4},
        ],
        "blocks": [
            # Chairs on the floor: two rows along each side, behind each
            # basket and across the corners.
            {"at": (47.0, 63.4), "face": 270, "w": 98.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-17.3, 17.3), "aisleW": 3.6},
            {"at": (47.0, -13.4), "face": 90, "w": 98.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (-17.3, 17.3), "aisleW": 3.6},
            *(
                {"at": (47.0 + s * 58.4, 25.0), "face": f, "w": 40.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35, "aisles": (0.0,), "aisleW": 10.0}
                for s, f in ((1, 180), (-1, 0))
            ),
            *(
                {"at": (47.0 + sx * 57.2, 25.0 + sy * 26.2), "face": f, "w": 13.0, "rows": 2, "pitch": 3.0, "z0": 0.35, "rise": 0.35}
                for sx, sy, f in ((1, -1, 135), (1, 1, 225), (-1, 1, 315), (-1, -1, 45))
            ),
        ],
    },
}


ARENAS["sanantonio"] = SAN_ANTONIO


# SCOTIABANK ARENA, Toronto (its center board of 2015), measured (2026-12-23)
# off its seat views, laid out flat by flat; five real photos solved together
# with its two ribbon boards agree with their plan to 1% (948 ft round, 950 by
# the arena's own guide) and say the views stand taller than it does: every
# height here is the photos'. The scorer's table's side is the far one, the
# press gondola the near one.
#   No round corner: four flats to each, every row and ring keeping them. One
# lower bowl, black seats, gold over them, red at the top; behind the baskets
# a steep stand pulled out over it, its own walls, a way out to the floor at
# each corner between the two. A ring of open suites, a ribbon board right
# round over them; eighteen rows of slate blue up the sides and round the
# corners to the suites at each end, three floors of them at the left, two at
# the right, a second board under them; along both sides a long gondola hung
# from the roof over the top rows.
def _TOR(ft, D=89.1):
    return ("R", ft, D)


_TOR_LOW = {"front": 15.2, "rd": 2.82}
_TOR_RISES = [(1, 1.04), (5, 0.99), (16, 1.147)]
_TOR_UP = {"front": 90.5, "rd": 3.36, "z0": 48.8, "rise": 2.1}
_TOR_BACK = _TOR_UP["front"] + 18 * _TOR_UP["rd"]
_TOR_TOP = _TOR_UP["z0"] + 17 * _TOR_UP["rise"]
_TOR_MATS = ("slab", "riserL", "concreteL")
# Where the sides' rows end beside the pulled-out stand's, and where the ends'
# start: the edge between the two.
_TOR_SEAM = [(52.0, _TOR(115.5, 52.0)), (62.0, _TOR(123.0, 62.0)), (71.6, _TOR(131.5, 71.6)), (94.2, _TOR(151.6, 94.2))]
_TOR_BOX = _TOR(174.0, 98.0)  # the ends' suites' two corners
_TOR_BARE = _TOR(150.0, 98.2)  # the right end's open middle, no suites in it
_TOR_VOM = {"w": 4.6, "door": 7.0, "stairs": (-1, 1), "stairW": 3.0, "sign": 1.6, "h0": 2.6, "h1": 2.6}
_TOR_LIT = ("from", "nr", _TOR_BARE, "fr", _TOR_BARE)
_TOR_OPEN = ("from", "fr", _TOR_BARE, "nr", _TOR_BARE)


def _tor_stand(sg):
    # The pulled-out stand behind a basket, a few chairs on the floor before it.
    f = 0 if sg < 0 else 180
    x = lambda b: -b if sg < 0 else 94.0 + b
    return [
        {
            "at": (x(16.6), 25.0), "face": f, "rows": 23, "z0": 1.0, "aisleW": 4.0, "mats": ("slab", "black"),
            "bent": {
                "front": [(0.0, 0.0), (20.0, 0.0), (64.0, -4.5)], "back": [(0.0, 64.9), (19.2, 64.9), (64.0, 46.4)],
                "rises": [(1, 0.42), (10, 0.76), (18, 0.95)],
                "edge": [(0, 36.0), (11, 36.5), (12, 45.0), (17, 53.5), (23, 60.0)],
                "aisles": [[(0, 0.0)], [(0, 24.0), (23, 33.5)]],
                "kinds": [(0, "dark"), (18, "third")], "side": "fascia", "rail": (3.0, "steel"),
            },
        },
        *({"at": (x(9.6), 25.0 + s * 13.0), "face": f, "w": 16.0, "rows": 2, "pitch": 3.0} for s in (-1, 1)),
    ]


def _tor_gondola(s, booth):
    # A gondola along one side (+1 the near one): its front, its underside, the
    # chairs at its counter, its white walls, the navy eave over it; the near
    # one's left end closed in, with windows.
    y = 25.0 + s * 130.0
    side = 1 if s > 0 else -1
    navy, white = "trim", "tanEdge"
    x0 = -36.0 if booth else -70.0
    ends = [(0.0, 84.2), (0.0, 87.6), (2.4, 92.5), (0.6, 98.6), (3.6, 108.0), (17.0, 108.0), (17.0, 82.0), (1.2, 82.0)]
    out = [
        {
            "line": [(x0, y), (164.0, y)], "side": side,
            "sect": [
                (navy, [(0.0, 84.2), (0.0, 87.6), (0.6, 87.6), (0.6, 85.0)]),
                (white, [(0.0, 84.2), (1.2, 82.0), (17.0, 82.0)]),
                ("fascia", [(0.6, 85.0), (9.0, 85.0), (9.0, 86.4), (16.0, 86.4)]),
                (white, [(16.0, 86.4), (16.0, 96.5), (0.6, 98.6)]),
                (navy, [(0.6, 98.6), (3.6, 108.0)]),
                ("fascia", [(3.6, 108.0), (17.0, 108.0), (17.0, 82.0)]),
            ],
            "ends": (navy, ends), "rows": [(4.6, 85.0)], "kind": "dark",
            "fins": {"every": 18.0, "mat": white, "pts": [(0.7, 87.6), (2.6, 92.5), (0.7, 98.5), (15.9, 96.4), (15.9, 86.4), (0.7, 85.1)]},
            "hangers": {"at": (3.6, 16.6), "every": 33.0, "z": 108.0, "top": 121.0},
        }
    ]
    if booth:
        out.append(
            {
                "line": [(-70.0, y), (x0, y)], "side": side,
                "sect": [
                    (navy, [(0.0, 84.2), (0.0, 90.6)]), ("concourse", [(0.0, 90.6), (0.0, 95.4)]), (navy, [(0.0, 95.4), (0.6, 98.6), (3.6, 108.0)]),
                    (white, [(0.0, 84.2), (1.2, 82.0), (17.0, 82.0)]), ("fascia", [(3.6, 108.0), (17.0, 108.0), (17.0, 82.0)]),
                ],
                "ends": (navy, ends),
            }
        )
    return out


def _tor_floor(side, z, zc, front, ribbon=None):
    # One floor of an end's suites: its slab's front, its rooms.
    sp = ("end", _TOR_BOX, side)
    zb, zt = front
    out = [{"span": sp, "mat": "fascia", "pts": [(100.0, zb - 0.3), (98.0, zb - 0.3), (98.0, zb)]}]
    out.append({"span": sp, "mat": "ribbon" if ribbon else "panel", "pts": [(98.0, zb), (98.0, zt)]})
    out.append({"span": sp, "mat": "fascia", "pts": [(98.0, zt), (98.6, zt), (98.6, z - 1.2)]})
    room = {"span": sp, "D": (98.6, 118.0), "ceilD": 98.6, "z": (z, zc), "every": 14.5, "rows": 2, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "ceil": "cream", "lights": 3, "lit": 1.5}
    return out, room


_TOR_FLOORS = [
    _tor_floor("left", 65.6, 71.6, (63.0, 66.4), True),
    _tor_floor("left", 75.2, 82.4, (71.9, 76.4)),
    _tor_floor("left", 86.0, 94.6, (82.7, 87.2)),
    _tor_floor("right", 66.6, 79.2, (64.0, 67.3), True),
    _tor_floor("right", 83.8, 94.6, (79.5, 84.6)),
]

# The pale ceiling that hangs over each end's suites, creased, a flat piece of
# it out over each corner's top rows: in quads, each laid in six (the near
# side's light is its corners' alone).
def _tor_sky():
    c1, c2, c3, c4 = (-85.0, 140.0, 104.0), (-103.0, 118.0, 104.0), (-111.0, 88.0, 104.0), (-113.0, 25.0, 104.0)
    b1, b2, b3 = (-124.0, 152.0, 104.0), (-150.0, 100.0, 104.0), (-150.0, 25.0, 104.0)
    f1, f2, f3 = (-86.0, 118.0, 107.0), (-86.0, 88.0, 108.5), (-86.0, 25.0, 109.0)
    quads = [
        ((-68.5, 154.0, 104.0), (-90.5, 192.0, 104.0), b1, c1), (c1, b1, b1, c2), (c2, b1, b2, c3), (c3, b2, b3, c4),
        (c1, c2, c2, f1), (c2, c3, f2, f1), (c3, c4, f3, f2),
    ]
    out = []
    for a, b, c, d in quads:
        at = lambda u, v: tuple((p * (1 - u) + q * u) * (1 - v) + (s_ * (1 - u) + r * u) * v for p, q, r, s_ in zip(a, b, c, d))
        for i in range(3):
            for j in range(2):
                pts = [at(u / 3, v / 2) for u, v in ((i, j), (i + 1, j), (i + 1, j + 1), (i, j + 1))]
                pts = [p for k, p in enumerate(pts) if p != pts[k - 1]]
                if len(pts) > 2:
                    out += [
                        {"mat": "tanEdge", "pts": [(47.0 + e * (x - 47.0), 25.0 + s * (y - 25.0), z) for x, y, z in pts]}
                        for e in (1, -1)
                        for s in (1, -1)
                    ]
    return out


TORONTO = {
    "SIDE_BACK": 15.2,
    "END_BACK": 44.9,
    "RC": 8.0,
    "FACETS": [(70.03, 40.2), (74.4, 39.43), (78.25, 37.62), (81.6, 34.91), (83.5, 32.36), (91.9, 11.91)],
    "WALL": "plain",
    "SEAT": "#6d1f2b",
    "SEAT_THIRD": "#b98a45",
    "SEAT_UPPER": "#3c4f5e",
    "TRIM": "#1b2a54",
    "SLAB": "#8a8780",
    "RISER_L": "#6b6863",
    "STEPS": "#8f8a7c",
    "PLASTER": "#34353a",
    "PANEL": "#55565b",
    "COLUMN": "#4a4a4e",
    "SUITE_WALL": "#cbb894",
    "CREAM": "#c9bda6",
    "TAN_EDGE": "#c9cbce",
    "STEEL": "#7f8583",
    "ROOF_Z": 122.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 34.0,
    "TRUSS_PANEL": 17.0,
    "TRUSS_RUN": (-123.0, 217.0),
    "CATWALK": (-62.0, 156.0, -74.0, 124.0),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 104.0,
    "FLOOR_RING": True,
    # (The roof lit up more than most; the ends' pale ceilings from in front.)
    "ROOF_WASH": 1.6,
    "WASHES": [
        ((47.0 + e * (-78.0 - 47.0), 25.0 + dy, 96.0), (47.0 + e * (-100.0 - 47.0), 25.0 + dy * 1.05, 106.0), (44.0, 4.0), 5000.0)
        for e in (1, -1)
        for dy in (-104.0, -52.0, 0.0, 52.0, 104.0)
    ],
    "BANNERS_BACK": 82.0,
    "DECKS": {
        "at": {"ribbon": 89.1, "ribbons": [(46.9, 49.9), (63.0, 66.4)], "upper": (89.1, 49.9), "top": (_TOR_BACK, _TOR_TOP)},
        "aisleW": 3.8,
        "bends": True,
        "railMat": "alum",
        "decks": [
            # The lower bowl along the sides and round the corners.
            {
                "span": ("side", _TOR(147.5)), **_TOR_LOW, "rows": 28, "z0": 1.4, "rises": _TOR_RISES, "rise": (1.0, 0.0), "seatW": 1.75, "kind": "lower",
                "kinds": [(("side", _TOR(200.0)), 0, 9, "dark"), (("side", _TOR(200.0)), 10, 19, "third"), (("side", _TOR(106.0)), 20, 23, "third"), (("side", S(22.0)), 10, 12, "dark")],
                "edge": [(15.2, _TOR(78.0, 15.2)), (31.9, _TOR(87.7, 31.9)), (32.2, _TOR(96.8, 32.2)), (38.0, _TOR(104.3, 38.0)), (45.0, _TOR(109.8, 45.0)), *_TOR_SEAM],
                "ends": [(0.0, "slab", 0.8)],
                "mats": _TOR_MATS, "wall": "black", "lip": 2.3, "cap": "black", "jut": ("slab", 0.6), "accent": "slab", "wayMat": "slab",
                "aisles": [
                    {"at": S(22.2), "rows": (8, 28)}, S(66.0), {"at": _TOR(108.0), "rows": (8, 28)},
                ],
                "ways": [
                    {**_TOR_VOM, "at": [S(22.2), S(66.0), _TOR(108.0)], "rows": (20, 25), "lip": 1.7},
                    {**_TOR_VOM, "at": [S(0)], "w": 6.4, "rows": (3, 7), "lip": 1.0, "door": 7.0},
                    {**_TOR_VOM, "at": [S(44.8)], "w": 3.6, "rows": (1, 6), "lip": 1.0, "door": 7.0, "stairs": (-1,), "stairW": 2.6},
                    # (The way in to the corner's platform.)
                    {**_TOR_VOM, "at": [_TOR(128.0)], "w": 4.4, "rows": (20, 24), "lip": 2.4, "stairs": (), "only": ("fl", "nr")},
                ],
                "pens": [{"from": _TOR(72.0), "to": _TOR(146.0), "rows": (17, 20), "wall": "slab", "lip": 0.8, "only": ("fl", "nr")}],
            },
            # Behind the baskets: what is over the pulled-out rows.
            {
                "span": ("end", _TOR(147.5)), "front": 51.86, "rd": 2.82, "rows": 15, "z0": 16.8, "rises": [(1, 0.99), (3, 1.147)], "rise": (1.0, 0.0), "seatW": 1.75, "kind": "lower", "foot": 9.0,
                "edge": _TOR_SEAM, "ends": [(0.0, "slab", 0.8)],
                "mats": _TOR_MATS, "wall": "slab", "accent": "slab", "wayMat": "slab",
                "aisles": [E(0), [(52.0, _TOR(188.0)), (70.0, _TOR(193.0)), (94.0, _TOR(193.5))], {"at": _TOR(153.0), "rows": (3, 15)}],
                "ways": [{**_TOR_VOM, "at": [E(0), _TOR(193.5), _TOR(153.0)], "rows": (7, 12), "lip": 1.7}],
                "pens": [{"from": _TOR(150.0), "to": _TOR(162.0), "rows": (4, 7), "wall": "slab", "lip": 0.8, "only": ("fl", "nr")}],
            },
            # The upper deck: eighteen rows, a few on round each end.
            {
                "span": ("ring",), **{k: v for k, v in _TOR_UP.items() if k != "rise"}, "rows": 18, "rise": (_TOR_UP["rise"], 0.0), "seatW": 1.75, "kind": "upper", "foot": 47.4,
                "mats": _TOR_MATS, "wall": None, "accent": "slab", "wayMat": "slab",
                "short": [
                    (("end", _TOR(166.0, 90.5), "left"), 3), (("end", _TOR(152.6, 90.5), "right"), 6),
                    (("corner", _TOR(149.5, 90.5), _TOR(152.6, 90.5), "fr", "nr"), 8), (("corner", _TOR(146.4, 90.5), _TOR(149.5, 90.5), "fr", "nr"), 12),
                ],
                "aisles": [
                    S(22.2), S(66.0), {"at": _TOR(106.0), "only": ("fl", "nl")}, {"at": _TOR(147.0), "only": ("fl", "nl")}, {"at": _TOR(182.5), "only": ("fl", "nl")},
                    {"at": _TOR(101.5), "only": ("fr", "nr")}, {"at": _TOR(136.5), "only": ("fr", "nr")}, {"at": _TOR(177.0), "only": ("fr", "nr")}, E(0),
                ],
                "ways": [
                    {**_TOR_VOM, "at": sts, "rows": (2, 6), "door": 7.4, "sign": 3.0, "lip": 3.2, "only": qs}
                    for sts, qs in (([S(22.2), S(66.0), _TOR(106.0), _TOR(147.0)], ("fl", "nl")), ([S(22.2), S(66.0), _TOR(101.5), _TOR(136.5)], ("fr", "nr")))
                ]
                + [{**_TOR_VOM, "at": [_TOR(177.0), E(0)], "rows": (2, 6), "door": 7.4, "sign": 1.6, "lip": 0.4, "h1": 1.0, "only": ("fr", "nr")}],
                "pens": [
                    {"from": S(15.0), "to": S(-15.0), "rows": (1, 4), "wall": "slab", "lip": 0.8, "only": ("nr",)},
                    {"from": _TOR(78.0), "to": _TOR(96.5), "rows": (1, 4), "wall": "slab", "lip": 0.8, "only": ("fl",)},
                ],
            },
        ],
        "rooms": [
            # The suites right round but for the right end's middle, a dark room
            # open to its rows; the left end's lounge, over its three.
            {"span": _TOR_LIT, "D": (98.8, 117.0), "ceilD": 98.8, "z": (38.6, 45.6), "every": 14.5, "rows": 2, "step": 0.9, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.6},
            {"span": _TOR_OPEN, "D": (98.2, 117.0), "ceilD": 96.0, "z": (31.0, 45.6), "every": 30.0, "rows": 0, "mats": ("fascia", "fascia", "column"), "ceil": "fascia", "lights": 3, "lit": 0.7},
            {"span": ("end", _TOR_BOX, "left"), "D": (100.6, 118.0), "ceilD": 100.0, "z": (55.1, 62.6), "every": 24.0, "rows": 0, "mats": ("fascia", "woodDark", "column"), "ceil": "fascia", "lights": 3, "lit": 0.7},
            *(room for _, room in _TOR_FLOORS),
        ],
        "strips": [
            # The walk behind the lower bowl's last row, its back wall; the
            # suites' gray front over it.
            {"span": ("ring",), "mat": "slab", "pts": [(94.2, 31.0), (98.4, 31.0)]},
            {"span": _TOR_LIT, "mat": "plaster", "pts": [(98.4, 31.0), (98.4, 35.6), (98.2, 35.6)]},
            {"span": _TOR_LIT, "mat": "panel", "pts": [(98.2, 35.6), (98.2, 38.9), (98.8, 38.9), (98.8, 36.8)], "ends": "panel"},
            # The ribbon board, right round, the slab behind it.
            {"span": ("ring",), "mat": "fascia", "pts": [(98.8, 45.6), (89.9, 46.4), (89.1, 46.4), (89.1, 46.9)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(89.1, 46.9), (89.1, 49.9)]},
            {"span": ("ring",), "mat": "slab", "pts": [(89.1, 49.9), (89.1, 50.2), (89.7, 50.2), (89.7, 48.8), (90.6, 48.8)], "rail": None},
            # The ends' floors of suites, a ribbon board under the lowest.
            *(s for strips, _ in _TOR_FLOORS for s in strips),
            *({"span": ("end", _TOR_BOX, side), "mat": m, "pts": p} for side in ("left", "right") for m, p in (("panel", [(98.6, 94.6), (98.0, 94.6), (98.0, 98.0), (118.0, 100.0)]),)),
            {"span": ("end", _TOR_BOX, "right"), "mat": "fascia", "pts": [(110.7, 59.3), (110.7, 63.7), (100.0, 63.7)]},
            # Behind the top rows: a dark wall, a beam round it, the dark over it.
            *(
                {"span": sp, "mat": m, "pts": p, "n": 3 if m == "plaster" else 1}
                for sp in (("side", _TOR(230.0, 151.0), "far"), ("side", _TOR(230.0, 151.0), "near"))
                for m, p in (("plaster", [(_TOR_BACK, _TOR_TOP), (_TOR_BACK, 94.6)]), ("slab", [(_TOR_BACK, 94.6), (_TOR_BACK - 0.8, 94.6), (_TOR_BACK - 0.8, 97.6), (_TOR_BACK, 97.6)]))
            ),
            {"span": ("ring",), "mat": "black", "pts": [(_TOR_BACK, 97.6), (_TOR_BACK, 122.0)], "n": 2},
            # The ways out to the floor, on in under the corners' rows.
            {"span": ("corner", _TOR(76.0, 15.2), _TOR(98.0, 32.0)), "mat": "tunnelFloor", "pts": [(15.2, 0.02), (52.0, 0.02)]},
            {"span": ("corner", _TOR(85.0, 32.0), _TOR(99.0, 32.0)), "mat": "concourse", "pts": [(52.0, 0.0), (52.0, 7.6)]},
            {"span": ("corner", _TOR(87.7, 32.0), _TOR(96.8, 32.0)), "mat": "suiteCeil", "pts": [(32.2, 7.0), (52.0, 7.0)]},
            {"span": ("corner", _TOR(87.7, 32.0), _TOR(96.8, 32.0)), "mat": "panel", "pts": [(32.0, 7.0), (32.0, 9.6), (32.6, 9.6), (32.6, 8.2)]},
        ],
        "walls": [
            # The suites' blocks' sides at the left end.
            {"at": _TOR(174.0, 98.0), "only": ("fl", "nl"), "mat": "plaster", "pts": [(98.0, 53.0), (151.0, 84.0), (151.0, 98.0), (98.0, 98.0)]},
        ],
        "slants": [
            {"from": (_TOR(174.0, 98.0), 98.0), "to": (_TOR(197.8, 151.0), 151.0), "only": ("fr", "nr"), "mat": "plaster", "z": ((53.0, 98.0), (84.0, 98.0))},
        ],
        "panels": _tor_sky(),
        "hung": [*_tor_gondola(1, True), *_tor_gondola(-1, False)],
        "blocks": [
            *_tor_stand(-1),
            *_tor_stand(1),
            # Chairs along each side, before the drape at the foot of the bowl.
            *({"at": (47.0, 25.0 + s * 33.6), "face": f, "w": 118.0, "rows": 2, "pitch": 3.0, "z0": 0.3, "rise": 0.35, "aisles": (-22.0, 22.0), "aisleW": 3.6, "kind": "third"} for s, f in ((1, 270), (-1, 90))),
        ],
    },
}
ARENAS["toronto"] = TORONTO


# FISERV FORUM, Milwaukee (2018-), measured (2026-12-23) off its seat views,
# whose places are known exactly, laid out flat by flat; two real photos solved
# off the court agree with the views' plan and heights up to the lower bowl's
# last rows, and say the views stand taller over them: every height there is the
# photos'.
#   Three flats to each corner, 22.5 degrees from one to the next. One lower
# bowl of black seats in four stands: each side's comes down to the floor, each
# end's starts on a wall behind the floor's seats and stands higher, the two
# meeting along a line up each corner, a stair down either side of it and a way
# out to the floor under it. Over the sides a ring of suites on a white slab;
# round the right end, lower, its lofts with a ribbon board of their own; at the
# left end the rows run on up to a few boxes right under the upper deck. A
# ribbon board all round, the upper deck in four pieces between the corners'
# towers - at the right end's, a suite and a board in each - and over its last
# rows a white band all round with the concourse open behind it.
def _facet_c(facets, rc, i, ft=0.0):
    """The C of bend i of a corner of flats (0 the side's end), or of so many
    feet from it toward the side along the front."""
    v = [(0.0, facets[0][1]), *facets, (facets[-1][0], 0.0)]
    way = [math.atan2(a[1] - b[1], b[0] - a[0]) for a, b in zip(v, v[1:])]
    th = [b - a for a, b in zip(way, way[1:])]
    trim = [rc * math.tan(t / 2) for t in th]
    ln = [math.dist(a, b) for a, b in zip(facets, facets[1:])]
    u, at_ = 0.0, []
    for j, t in enumerate(th):
        at_.append(u + rc * t / 2)
        u += rc * t + (ln[j] - trim[j] - trim[j + 1] if j < len(ln) else 0.0)
    b = at_[i]
    if ft:
        b -= rc * th[i] / 2 + max(0.0, abs(ft) - trim[i]) if ft > 0 else -(rc * th[i] / 2 + max(0.0, abs(ft) - trim[i]))
    return 90.0 * (1.0 - b / u)


_MIL_FACETS = [(57.8, 35.5), (74.7, 28.5), (81.9, 21.3), (87.2, 8.5)]
_MIL_B = [_facet_c(_MIL_FACETS, 10.0, i) for i in range(4)]
# (Where each end's stand starts, out past the line up the corner.)
_MIL_X = C(_facet_c(_MIL_FACETS, 10.0, 1, 16.0))
_MIL_M = 12.0  # that line: so far from the corner's first bend, on the side's flat
_MIL_LOW = {"front": 10.5, "rd": 2.75, "z0": 1.0, "rises": [(1, 0.85), (6, 1.05), (11, 1.2), (16, 1.25), (22, 1.1)]}
_MIL_END = {"front": 18.6, "rd": 2.82, "z0": 5.4, "rises": [(1, 1.2), (9, 1.15), (14, 1.35)]}
_MIL_UP = {"front": 103.0, "rd": 3.12, "z0": 52.6, "rise": 1.93}


def _mil_b(i, ft, D=0.0):
    # So many feet from bend i toward the side, at D.
    return ("C", _MIL_B[i], D, ft)


def _mil_z(dk, D):
    # The tread at D.
    z = dk["z0"]
    for r in range(1, int((D - dk["front"]) / dk["rd"] + 1e-6) + 1):
        z += [h for r0, h in dk["rises"] if r0 <= r][-1]
    return z


_MIL_WAY = _mil_z(_MIL_LOW, _MIL_LOW["front"] + 14 * _MIL_LOW["rd"] + 0.1) + 7.2  # the top of a side's way in


def _mil_up(rows):
    # How far back, how high so many rows of the upper deck reach.
    return _MIL_UP["front"] + rows * _MIL_UP["rd"], _MIL_UP["z0"] + (rows - 1) * _MIL_UP["rise"]


def _mil_cut(q, rows, side, end, **more):
    # No rows in quarter q between two lines, the one toward the side first
    # here whichever way the path goes.
    a, b = (side, end) if q in ("fr", "nl") else (end, side)
    return {"q": q, "rows": rows, "a": a, "b": b, **more}


_MIL_ENDS = lambda D0, D1, st: [(D0, st), (D1, st)]
_MIL_SIDES_ROUND = [("from", "fl", C(_MIL_B[1]), "fr", C(_MIL_B[1])), ("from", "nr", C(_MIL_B[1]), "nl", C(_MIL_B[1]))]
_MIL_RIGHT = ("from", "fr", C(_MIL_B[1]), "nr", C(_MIL_B[1]))
# All round but the right end.
_MIL_LEFT_ROUND = ("from", "nr", C(_MIL_B[1]), "fr", C(_MIL_B[1]))
_MIL_LEFT = ("from", "nl", C(_MIL_B[1]), "fl", C(_MIL_B[1]))
_MIL_LEFT_IN = ("from", "nl", C(_MIL_B[2]), "fl", C(_MIL_B[2]))
# The upper deck's towers at the right: from the side's pier to the other's.
_MIL_TOWER = 25.0


def _mil_low(which):
    """One side's lower stand, or one end's."""
    if which in ("far", "near"):
        qs = ("fl", "fr") if which == "far" else ("nr", "nl")
        n = 26 if which == "far" else 23
        back = _MIL_LOW["front"] + n * _MIL_LOW["rd"]
        return {
            "span": ("from", qs[0], C(_MIL_B[1]), qs[1], C(_MIL_B[1])), **_MIL_LOW, "rows": n, "seatW": 1.95, "kind": "lower",
            "mats": ("slab", "riserL", "concreteL"), "wall": "black", "accent": "panel", "wayMat": "panel", "lip": 0.3,
            "aisles": [
                {"at": S(20.8), "rows": (0, 14)},
                [(10.5, _mil_b(0, 8.0, 10.5)), (back, _mil_b(0, 9.0, back))],
                [(10.5, _mil_b(1, _MIL_M + 2.9, 10.5)), (back, _mil_b(1, _MIL_M + 2.9, back))],
            ],
            "cuts": [_mil_cut(q, (0, n), _MIL_ENDS(10.5, back, _mil_b(1, _MIL_M + 0.05)), _MIL_ENDS(10.5, back, C(_MIL_B[1]))) for q in qs],
            "short": [(("side", S(18.0), "far"), 24)] if which == "far" else [],
            # The ways in, a trench down through the rows.
            "ways": [{"at": [S(20.8)], "w": 5.6, "rows": (14, 20), "door": 7.2, "h0": 1.6, "h1": 1.8, "stairs": (), "exit": False}],
        }
    qs = ("fr", "nr") if which == "right" else ("nl", "fl")
    n = 22 if which == "right" else 26
    f, back = _MIL_END["front"], _MIL_END["front"] + n * _MIL_END["rd"]
    out = {
        "span": ("from", qs[0], _MIL_X, qs[1], _MIL_X), **_MIL_END, "rows": n, "seatW": 1.95, "kind": "lower",
        "mats": ("slab", "riserL", "concreteL"), "wall": "panel", "accent": "panel", "wayMat": "panel", "lip": 0.4,
        "aisles": [
            {"at": [(f, _mil_b(3, 0.5, f)), (back, _mil_b(3, 0.5, back))], "rows": (0, 20)},
            {"at": [(f, _mil_b(2, 5.0, f)), (back, _mil_b(2, 5.0, back))], "rows": (0, 20)},
            *({"at": [(f, _mil_b(1, _MIL_M - 2.9, f)), (back, _mil_b(1, _MIL_M - 2.9, back))], "rows": (7, n), "only": (q,)} for q in qs),
        ],
        "cuts": [
            *(_mil_cut(q, (0, n), _MIL_ENDS(f, back, _MIL_X), _MIL_ENDS(f, back, _mil_b(1, _MIL_M - 0.05))) for q in qs),
            # The way out to the floor at the corner: under these rows, its
            # mouth their wall's.
            *(
                _mil_cut(q, (0, 7), _MIL_ENDS(f, back, _MIL_X), _MIL_ENDS(f, 38.34, _mil_b(2, 7.8)), open=9.0)
                for q in qs
            ),
        ],
    }
    if which == "right":
        out["short"] = [(("end", E(16.0), "right"), 20), *((("corner", C(_MIL_B[2]), _MIL_X, q), 20) for q in qs)]
    else:
        out["ways"] = [{"at": [("C", _MIL_B[3], 82.0, 0.5), ("C", _MIL_B[2], 82.0, 5.0)], "w": 5.0, "rows": (20, 26), "door": 7.0, "h0": 1.6, "h1": 1.6, "stairs": (), "exit": True}]
    return out


def _mil_upper():
    """The upper deck: its cuts at the corners, a low front all round."""
    f, (back, _) = _MIL_UP["front"], _mil_up(13)
    side = lambda ft: [(f, _mil_b(1, ft))]
    return {
        "span": ("ring",), "front": f, "rows": 13, "rd": _MIL_UP["rd"], "z0": _MIL_UP["z0"], "rise": (_MIL_UP["rise"], 0.0), "kind": "upper", "seatW": 1.95, "foot": 50.9,
        "mats": ("slab", "riserL", "concreteL"), "wall": "plaster", "lip": 1.4, "accent": "panel",
        "aisles": [
            S(21.5), S(64.5), ("C", _MIL_B[1], 103.0, 28.9), E(21.0),
            {"at": ("C", _MIL_B[2], 103.0, 6.0), "only": ("fl", "nl")}, {"at": ("C", _MIL_B[3], 103.0, 21.0), "only": ("fl", "nl")},
            {"at": ("C", _MIL_B[2], 103.0, -9.5), "only": ("fr", "nr")},
        ],
        "cuts": [
            *(_mil_cut(q, (0, 13), side(1.6), side(-1.6)) for q in ("fl", "nl")),
            *(_mil_cut(q, (0, 2), side(1.6), side(-1.6)) for q in ("fr", "nr")),
            *(_mil_cut(q, (2, 13), side(1.6), side(-_MIL_TOWER - 1.0)) for q in ("fr", "nr")),
        ],
        "short": [
            (("side", S(76.0), "far"), 12), (("corner", S(76.0), C(_MIL_B[1]), "fl", "fr"), 12),
            (("from", "fr", C(_MIL_B[1]), "nr", C(_MIL_B[1])), 11),
            (("side", ("S", 18.4, 135.0), "far"), 9), (("end", ("E", 17.9, 135.0), "left"), 9), (("end", ("E", 17.9, 135.0), "right"), 8),
            (("corner", ("C", _MIL_B[1], 135.0, 26.0), C(_MIL_B[1]), "nl", "nr"), 8),
        ],
    }


def _mil_platforms():
    # Places for wheelchairs in the upper deck where its rows stop short: a
    # white front, a floor, a rail.
    out = []
    for sp, n in ((("side", ("S", 18.4, 135.0), "far"), 9), (("end", ("E", 17.9, 135.0), "left"), 9), (("end", ("E", 17.9, 135.0), "right"), 8), (("corner", ("C", _MIL_B[1], 135.0, 26.0), ("C", _MIL_B[1], 103.0, 1.8), "nl", "nr"), 8)):
        d, z = _mil_up(n)
        out += [
            {"span": sp, "mat": "panel", "pts": [(d, z), (d, z + 4.6)], "ends": None},
            {"span": sp, "mat": "slab", "pts": [(d + 14.0, z + 4.4), (d, z + 4.4)], "rail": 3.0},
        ]
    return out


def _mil_corner_line():
    """The line up each corner where a side's rows and an end's meet: the wall
    under and between them, a rail on it."""
    out = []
    Ds = [10.5, 18.6, 29.9, 38.34, 55.0, 68.0, 80.0]
    for q in QUARTERS_:
        last = 80.0 if q[0] == "f" else 73.0
        for a, b in zip(Ds, Ds[1:]):
            if a >= last:
                break
            b = min(b, last)
            m = 38.34
            open_ = a < m - 0.1
            z0 = [0.0 if open_ else _mil_z(_MIL_LOW, D) - 0.4 for D in (a, b)]
            z1 = [_mil_z(_MIL_LOW, D) + 1.2 if open_ else _mil_z(_MIL_END, D) + 0.4 for D in (a, b)]
            out.append({"from": (_mil_b(1, _MIL_M, a), a), "to": (_mil_b(1, _MIL_M, b), b), "z": ((z0[0], z1[0]), (z0[1], z1[1])), "mat": "panel", "rail": 2.6, "only": (q,)})
        # In under the rows: the way's own walls.
        a = 38.34
        h = 9.0
        out.append({"from": (_mil_b(1, _MIL_M, a), a), "to": (_mil_b(1, _MIL_M, 60.0), 60.0), "z": (0.0, h), "mat": "tunnelWall", "only": (q,)})
        end = _mil_b(2, 7.8, a)
        out.append({"from": (end, a), "to": (_mil_b(2, 7.8, 60.0), 60.0), "z": (0.0, h), "mat": "tunnelWall", "only": (q,)})
        # And the end's rows' own wall beside its mouth.
        out.append({"from": (_mil_b(2, 7.8, 18.6), 18.6), "to": (end, a), "z": ((0.0, 6.4), (0.0, _mil_z(_MIL_END, a) + 0.4)), "mat": "panel", "rail": 2.6, "only": (q,)})
    return out


QUARTERS_ = ("fl", "fr", "nl", "nr")


def _mil_towers():
    """What stands between the upper deck's pieces at each corner: at the left
    a pier; at the right two, under and between them three rows, a wall, a lit
    board, a suite over it."""
    f = 103.0
    top = 100.0
    out = {"walls": [], "strips": [], "slants": []}
    side = lambda ft: ("C", _MIL_B[1], f, ft)
    prof = [(f + 0.3, 50.9), (160.0, 50.9), (160.0, top), (131.5, top), (131.5, 84.0), (118.0, 70.0), (112.0, 62.5), (f + 0.3, 54.8)]
    tall = [(110.0, 54.0), (160.0, 54.0), (160.0, top), (110.0, top)]
    for q in QUARTERS_:
        right = q[1] == "r"
        out["walls"].append({"at": side(1.6), "only": (q,), "mat": "plaster", "pts": prof})
        if not right:
            # (Its top slopes up and back to a wall as wide again.)
            out["walls"].append({"at": side(-1.6), "only": (q,), "mat": "plaster", "pts": prof})
            pier = [(131.5, top), (131.5, 84.0), (118.0, 70.0), (112.0, 62.5), (f + 0.3, 54.8), (f + 0.3, 50.9)]
            out["strips"].append({"span": ("corner", side(1.6), side(-1.6), q), "mat": "plaster", "pts": pier})
            out["strips"].append({"span": ("corner", side(-1.6), side(-10.0), q), "mat": "plaster", "pts": [(131.4, 83.6), (131.4, 70.0)]})
            out["walls"].append({"at": side(-10.0), "only": (q,), "mat": "plaster", "pts": [(131.4, 70.0), (145.0, 70.0), (145.0, 83.6), (131.4, 83.6)]})
            continue
        t = -_MIL_TOWER
        out["walls"] += [
            {"at": side(-1.6), "only": (q,), "mat": "plaster", "pts": [(f + 0.3, 50.9), (125.0, 50.9), (125.0, top), (112.0, top), (112.0, 62.5), (f + 0.3, 54.8)]},
            {"at": side(t - 1.0), "only": (q,), "mat": "plaster", "pts": tall},
            {"at": side(t), "only": (q,), "mat": "plaster", "pts": [(110.0, 54.0), (125.0, 54.0), (125.0, top), (110.0, top)]},
        ]
        mid = ("corner", side(-1.6), side(t), q)
        out["strips"] += [
            {"span": ("corner", side(1.6), side(-1.6), q), "mat": "plaster", "pts": [(112.0, top), (112.0, 62.5), (f + 0.3, 54.8), (f + 0.3, 50.9)]},
            {"span": ("corner", side(t), side(t - 1.0), q), "mat": "plaster", "pts": [(110.0, top), (110.0, 54.0)]},
            {"span": mid, "mat": "plaster", "pts": [(112.4, 54.0), (112.4, 67.6), (111.0, 67.6)]},
            {"span": mid, "mat": "ribbon", "pts": [(111.0, 67.6), (111.0, 72.4)]},
            {"span": mid, "mat": "plaster", "pts": [(111.0, 72.4), (111.0, 73.2), (111.6, 73.2), (111.6, 71.6)]},
            {"span": mid, "mat": "plaster", "pts": [(112.4, 84.6), (112.4, 90.4), (113.4, 90.4)]},
            {"span": mid, "mat": "black", "pts": [(121.0, 90.4), (121.0, top)]},
            {"span": mid, "mat": "slab", "pts": [(121.0, 90.2), (112.6, 90.2)], "rail": 3.2},
        ]
    return out


_MIL_T = _mil_towers()
_MIL_BAND = (83.4, 89.4)  # the white band over the upper deck's last rows


def _mil_dots(sts, D, z):
    return [{"span": ("at", s, 0.42), "mat": "suiteLight", "pts": [(D, z), (D + 0.84, z)]} for s in sts]


def _mil_floor_end(sg):
    # Behind a basket: two rows of chairs (the game's own are before them), a
    # walk, then eight low steps of them, pale, up to the stand's wall.
    f = 0 if sg < 0 else 180
    x = lambda b: -b if sg < 0 else 94.0 + b
    return [
        {"at": (x(12.6), 25.0), "face": f, "w": 50.0, "rows": 2, "pitch": 2.9, "aisles": (0.0,), "aisleW": 6.0},
        {"at": (x(23.6), 25.0), "face": f, "w": 56.0, "rows": 8, "pitch": 2.98, "z0": 0.6, "rise": 0.6, "aisles": (0.0,), "aisleW": 5.0, "within": 17.8, "mats": ("concreteL", "riserL")},
    ]


_MIL_IN = [S(0), S(32), S(66), ("C", _MIL_B[1], 134.0, 22.0), ("C", _MIL_B[2], 134.0, 2.0), ("C", _MIL_B[3], 134.0, 28.0), E(8.0)]
MILWAUKEE = {
    "SIDE_BACK": 10.5,
    "END_BACK": 40.2,
    "RC": 10.0,
    "FACETS": _MIL_FACETS,
    "WALL": "plain",
    "SEAT": "#17181b",
    "TRIM": "#00471b",
    "PLASTER": "#6f6b66",
    "PANEL": "#98958f",
    "COLUMN": "#77736d",
    "SLATS": "#8d8982",
    "SUITE_WALL": "#6e5a45",
    "SLAB": "#5f5d59",
    "RISER_L": "#3d3c3a",
    "STEPS": "#85827b",
    "CREAM": "#8b877f",
    "ROOF_Z": 122.0,
    "TRUSS_PANEL": 17.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 45.0,
    "CATWALK": (-26.0, 120.0, -34.0, 84.0),
    "CATWALK_Z": 94.0,
    # Banners over the left end first, then along the far side.
    "BANNERS_END": -90.0,
    "BANNERS_END_Z": 94.0,
    "BANNERS_LONG": 108.0,
    "BANNERS_BACK": 52.0,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 102.2, "ribbons": [(41.0, 43.6), (51.2, 53.8)], "upper": (103.0, 53.8), "top": _mil_up(13)},
        "bends": True,
        "aisleW": 4.6,
        "decks": [_mil_low("far"), _mil_low("near"), _mil_low("right"), _mil_low("left"), _mil_upper()],
        "rooms": [
            # The sides' suites, two rows of seats before each.
            *({"span": sp, "D": (89.0, 107.0), "z": (42.0, 50.4), "every": 13.5, "rows": 2, "step": 0.7, "mats": ("plaster", "suiteWall", "column"), "glow": ("tunnelLight",), "lights": 3, "lit": 1.4, "ceilD": 95.0} for sp in _MIL_SIDES_ROUND),
            # The right end's lofts: three rows stepping up.
            {"span": _MIL_RIGHT, "D": (83.0, 107.0), "z": (44.6, 50.4), "every": 15.0, "rows": 3, "step": 0.8, "mats": ("plaster", "suiteWall", "column"), "lights": 3, "lit": 1.4, "ceilD": 94.0},
            # The left end's few.
            {"span": _MIL_LEFT_IN, "D": (103.0, 118.0), "z": (43.6, 50.4), "every": 21.0, "rows": 1, "step": 0.6, "mats": ("plaster", "suiteWall", "column"), "lights": 3, "lit": 1.4, "ceilD": 103.6},
            # The suite in each of the right end's towers.
            {"span": ("corner", ("C", _MIL_B[1], 103.0, -1.6), ("C", _MIL_B[1], 103.0, -_MIL_TOWER), "fr", "nr"), "D": (111.6, 124.9), "z": (73.0, 84.6), "every": 30.0, "rows": 2, "step": 0.7, "mats": ("plaster", "plaster", None), "lights": 3, "lit": 1.6, "ceilD": 112.4},
        ],
        "strips": [
            # A rail along each side behind its first four rows, but at the stairs.
            *(
                {"span": ("from", p, _mil_b(1, _MIL_M + 5.4, 21.6), q, _mil_b(1, _MIL_M + 5.4, 21.6)), "mat": "panel", "pts": [(21.8, 4.45), (21.6, 4.45)], "rail": 2.7, "gaps": [("at", S(20.8), 2.6), ("at", _mil_b(0, 8.4, 21.6), 2.6)]}
                for p, q in (("fl", "fr"), ("nr", "nl"))
            ),
            # A small lit board over each side's ways in.
            *(
                {"span": ("at", S(20.8), 2.8), "mat": m, "pts": [(D, _MIL_WAY + a), (D, _MIL_WAY + b)]}
                for m, D, a, b in (("ribbon", 64.6, 0.2, 3.2), ("black", 64.9, 3.3, 0.0))
            ),
            # The suites' slab, its underside.
            *({"span": sp, "mat": "panel", "pts": [(88.2, 38.6), (87.8, 39.0), (88.4, 41.6), (89.0, 41.6), (89.0, 40.6)]} for sp in _MIL_SIDES_ROUND),
            *({"span": sp, "mat": "cream", "pts": [(98.0, 38.6), (88.2, 38.6)]} for sp in _MIL_SIDES_ROUND),
            # Behind the sides' last rows: a walk, its wall.
            {"span": _MIL_SIDES_ROUND[0], "mat": "slab", "pts": [(98.0, 29.4), (76.5, 29.4)], "rail": None},
            {"span": ("side", S(18.0), "far"), "mat": "panel", "pts": [(76.5, 26.4), (76.5, 29.8)]},
            {"span": ("side", S(18.0), "far"), "mat": "slab", "pts": [(77.0, 29.4), (76.6, 29.4)], "rail": 3.0},
            {"span": _MIL_SIDES_ROUND[0], "mat": "plaster", "pts": [(98.0, 29.4), (98.0, 38.6)]},
            {"span": _MIL_SIDES_ROUND[1], "mat": "slab", "pts": [(98.0, 26.2), (73.7, 26.2)]},
            {"span": _MIL_SIDES_ROUND[1], "mat": "plaster", "pts": [(98.0, 26.2), (98.0, 38.6)]},
            {"span": ("side", S(25.0), "near"), "mat": "panel", "pts": [(73.9, 25.6), (73.9, 31.8)], "ends": None},
            {"span": ("side", S(25.0), "near"), "mat": "slab", "pts": [(88.0, 31.6), (73.9, 31.6)], "rail": 3.0},
            {"span": ("side", S(25.0), "near"), "mat": "cream", "pts": [(88.0, 31.6), (88.0, 38.6)]},
            *_mil_dots([S(8), S(28), S(48), S(66), ("C", _MIL_B[0], 90.0, -18.0), ("C", _MIL_B[1], 90.0, 14.0)], 91.0, 38.5),
            # The lofts' board, what's under them.
            {"span": _MIL_RIGHT, "mat": "ribbon", "pts": [(81.8, 41.0), (81.8, 43.6)]},
            {"span": _MIL_RIGHT, "mat": "panel", "pts": [(81.8, 43.6), (81.8, 43.9), (82.4, 43.9), (82.4, 42.2), (83.0, 42.2)]},
            {"span": _MIL_RIGHT, "mat": "cream", "pts": [(92.0, 40.7), (81.8, 40.7), (81.8, 41.0)]},
            {"span": _MIL_RIGHT, "mat": "slab", "pts": [(92.0, 32.6), (75.0, 32.6)]},
            {"span": ("end", E(16.0), "right"), "mat": "panel", "pts": [(75.0, 29.6), (75.0, 33.0)]},
            {"span": ("end", E(16.0), "right"), "mat": "slab", "pts": [(75.6, 32.6), (75.1, 32.6)], "rail": 3.0},
            {"span": ("corner", ("C", _MIL_B[2], 75.0, 7.5), ("C", _MIL_B[1], 75.0, 8.0), "fr", "nr"), "mat": "slab", "pts": [(75.6, 32.6), (75.1, 32.6)], "rail": 3.0},
            {"span": _MIL_RIGHT, "mat": "slats", "pts": [(92.0, 32.6), (92.0, 40.7)]},
            # The left end's: its board right under the other, the rows' wall.
            {"span": _MIL_LEFT_IN, "mat": "ribbon", "pts": [(102.2, 40.2), (102.2, 43.6)]},
            {"span": _MIL_LEFT_IN, "mat": "panel", "pts": [(102.2, 43.6), (102.2, 44.0), (102.8, 44.0), (102.8, 42.6), (103.0, 42.6)]},
            {"span": _MIL_LEFT_IN, "mat": "cream", "pts": [(110.0, 39.9), (102.2, 39.9), (102.2, 40.2)]},
            {"span": _MIL_LEFT, "mat": "slab", "pts": [(110.0, 37.4), (91.9, 37.4)]},
            {"span": _MIL_LEFT_IN, "mat": "plaster", "pts": [(110.0, 37.4), (110.0, 39.9)]},
            {"span": ("corner", C(_MIL_B[1]), C(_MIL_B[2]), "fl", "nl"), "mat": "plaster", "pts": [(97.0, 37.4), (97.0, 50.6), (102.2, 50.8)]},
            # The ribbon board all round, but at the towers' piers.
            *(
                {"span": ("ring",), "mat": m, "pts": p, "gaps": [("at", ("C", _MIL_B[1], 102.2), 1.9)]}
                for m, p in (("ribbon", [(102.2, 51.2), (102.2, 53.8)]), ("panel", [(102.2, 53.8), (102.2, 54.1), (102.7, 54.1), (102.7, 53.0), (103.0, 53.0)]), ("panel", [(107.0, 50.4), (102.2, 50.9), (102.2, 51.2)]))
            ),
            {"span": ("at", ("C", _MIL_B[1], 102.2), 1.9), "mat": "plaster", "pts": [(103.0, 50.6), (102.2, 50.9), (102.2, 54.1), (103.4, 54.8)]},
            *_MIL_T["strips"],
            *_mil_platforms(),
            # Behind the last rows: the concourse, open under the band; the
            # band, its lit underside, the dark over it up to the roof.
            {"span": ("ring",), "mat": "slab", "pts": [(158.0, 74.8), (143.4, 74.8)], "gaps": [("from", "fr", C(_MIL_B[1]), "nr", C(_MIL_B[1]))]},
            {"span": _MIL_RIGHT, "mat": "slab", "pts": [(158.0, 72.2), (137.2, 72.2)]},
            {"span": ("ring",), "mat": "plaster", "pts": [(158.0, 72.0), (158.0, 84.6)], "n": 2},
            {"span": ("ring",), "mat": "cream", "pts": [(158.0, 84.6), (146.0, 84.4), (132.6, _MIL_BAND[0])]},
            {"span": ("ring",), "mat": "panel", "pts": [(132.6, _MIL_BAND[0]), (132.0, _MIL_BAND[0] + 0.5), (132.0, _MIL_BAND[1]), (133.0, _MIL_BAND[1])]},
            {"span": _MIL_LEFT_ROUND, "mat": "black", "pts": [(133.0, _MIL_BAND[1]), (134.5, 100.0), (150.0, 122.0)], "n": 2},
            # On top of the right end's band, open to the floor: a bar.
            {"span": _MIL_RIGHT, "mat": "slab", "pts": [(150.0, _MIL_BAND[1]), (133.0, _MIL_BAND[1])], "rail": 3.2},
            {"span": _MIL_RIGHT, "mat": "concourse", "pts": [(150.0, _MIL_BAND[1]), (150.0, 95.0)]},
            {"span": _MIL_RIGHT, "mat": "tunnelLight", "pts": [(150.0, 95.0), (150.0, 97.0)]},
            {"span": _MIL_RIGHT, "mat": "concourse", "pts": [(150.0, 97.0), (150.0, 101.0)]},
            {"span": _MIL_RIGHT, "mat": "black", "pts": [(150.0, 101.0), (134.0, 103.0), (150.0, 122.0)]},
            *_mil_dots([(k, v, d, f) for k, v, d, f in (("C", _MIL_B[1], 140.0, -12.0), ("C", _MIL_B[2], 140.0, 12.0), ("C", _MIL_B[2], 140.0, -20.0), ("C", _MIL_B[3], 140.0, 14.0))] + [E(12.0)], 141.0, 101.9),
            *_mil_dots(_MIL_IN, 138.0, 83.85),
            *_mil_dots([S(16), S(50), ("C", _MIL_B[1], 134.0, 38.0), ("C", _MIL_B[2], 134.0, -14.0), ("C", _MIL_B[3], 134.0, 10.0)], 150.0, 84.45),
            # The floor out to each end's wall, on in under its rows at the
            # corners; the ways' ceilings and lit ends.
            *({"span": ("from", *sp), "mat": "tunnelFloor", "pts": [(10.5, 0.02), (18.7, 0.02)]} for sp in (("fr", _MIL_X, "nr", _MIL_X), ("nl", _MIL_X, "fl", _MIL_X))),
            {"span": ("corner", _MIL_X, C(_MIL_B[2])), "mat": "tunnelFloor", "pts": [(18.7, 0.02), (60.0, 0.02)]},
            *(
                {"span": ("corner", _mil_b(1, _MIL_M, 36.0), C(_MIL_B[2])), "mat": m, "pts": p}
                for m, p in (("suiteCeil", [(38.6, 9.0), (60.0, 9.0)]), ("concourse", [(60.0, 0.0), (60.0, 9.0)]))
            ),
            # A lit board over each of them (photos of three of the four), the
            # wall beside it.
            *(
                {"span": ("corner", _mil_b(1, 1.6, 38.0), _mil_b(2, 8.0, 38.0)), "mat": m, "pts": p}
                for m, p in (("ribbon", [(37.6, 9.2), (37.6, 11.8)]), ("panel", [(37.6, 11.8), (37.6, 12.0), (38.3, 12.0)]), ("panel", [(38.3, 9.0), (37.6, 9.0), (37.6, 9.2)]))
            ),
            {"span": ("corner", _mil_b(1, _MIL_M, 38.3), _mil_b(1, 1.6, 38.3)), "mat": "plaster", "pts": [(38.3, 0.0), (38.3, 9.2)]},
        ],
        "walls": [
            *_MIL_T["walls"],
            # Where a side's suites end and the end's lofts or rows begin.
            {"at": C(_MIL_B[1]), "only": ("fr", "nr"), "mat": "plaster", "pts": [(81.8, 40.7), (107.0, 40.7), (107.0, 51.0), (101.0, 51.0), (94.0, 47.0), (81.8, 44.6)]},
            {"at": C(_MIL_B[1]), "only": ("fl", "nl"), "mat": "plaster", "pts": [(80.0, 27.0), (107.0, 27.0), (107.0, 51.0), (101.0, 51.0), (92.0, 45.0), (88.0, 42.4), (87.8, 33.0), (80.0, 32.4)]},
            {"at": C(_MIL_B[2]), "only": ("fl", "nl"), "mat": "plaster", "pts": [(97.0, 37.4), (118.0, 37.4), (118.0, 51.0), (97.0, 51.0)]},
        ],
        "slants": _mil_corner_line(),
        "posts": [
            {"at": [("C", _MIL_B[2], 140.0, 0.0), ("C", _MIL_B[3], 140.0, 0.0)], "D": 136.0, "z": (_MIL_BAND[1], 103.0), "half": (1.6, 1.2), "mat": "plaster", "only": ("fr", "nr")},
            {"at": [S(0), S(40), S(76), ("C", _MIL_B[1], 144.0, 22.0), ("C", _MIL_B[2], 144.0, 4.0), ("C", _MIL_B[2], 144.0, -28.0), E(26)], "D": 145.5, "z": (72.0, 84.5), "half": (1.1, 1.1), "mat": "column"},
            {"at": [S(28), S(56), ("C", _MIL_B[0], 91.0, -10.0)], "D": 90.8, "z": (26.0, 38.7), "half": (1.1, 1.1), "mat": "column"},
        ],
        "blocks": [*_mil_floor_end(-1), *_mil_floor_end(1)],
    },
}
ARENAS["milwaukee"] = MILWAUKEE

# OKLAHOMA CITY - Paycom Center (2002; Ford Center and Chesapeake Energy
# Arena before). Its plan (2026-12-23) from its own seat views, unrolled deck
# by deck onto the path round the floor; its size (the views draw it a seventh
# too big all over) from six photographs solved together against the court's
# lines - at which its corners come out a hockey rink's to the foot.
# Older than the building in two places, there the photographs win: the stands
# on wheels come right up behind the floor's chairs, the corners' ways out are
# narrower.
# 105-107 are the scorer's table's side, 114-117 the near one.
#   Round corners, everything alike all the way round: 19 rows from the
# floor, a rink's length of stands on wheels at each end in front of them, a
# way out to the floor at each corner with a board over it; a blue wall with
# white panels; eight rows of 200s, suites over them along the sides, open
# terraces at the ends; the ribbon board; fifteen rows of 300s, wheelchair
# platforms in every other section; white panels between blue posts behind.
C = lambda v: ("C", v)  # noqa: E731
_OK_MATS = ("slab", "riserL", "concreteL")
_OK_LOW = {"front": 20.4, "rd": 3.16, "z0": 0.35, "rises": [(1, 0.3), (2, 0.4), (3, 1.17)]}
_ok_low = lambda n: _OK_LOW["front"] + n * _OK_LOW["rd"]  # noqa: E731
_ok_lowz = lambda n: 1.05 + (n - 2) * 1.17  # noqa: E731  (the tread of row n)
_OK_WALK = 20.4  # the walk behind the lower rows
_OK_MID = {"front": 85.6, "rd": 2.98, "z0": 27.0, "rise": (1.12, 0.0)}
_ok_mid = lambda n: _OK_MID["front"] + n * _OK_MID["rd"]  # noqa: E731
_OK_UP = {"front": 113.6, "rd": 2.95, "z0": 55.9, "rise": (2.0, 0.0)}
_OK_BACK = 158.4
_OK_RISE = ("fl", "nr")  # the corners the path comes into off an end
_OK_FALL = ("fr", "nl")
# The 200s' ways in, their aisles; the lower rows' boards on the wall.
_OK_WAYS = (S(0), S(41.0), C(85.2), C(49.7), C(16.2), E(0))
_OK_STAIRS = (S(20.8), S(62.0), C(73.8), C(58.3), C(40.8), C(23.2), E(13.4))
_OK_BOARDS = (
    ("from", "fr", S(2.6), "fr", S(39.2)),
    ("from", "nl", S(2.6), "nl", S(39.2)),
    ("from", "nr", S(39.2), "nr", S(2.6)),
    ("corner", C(33.5), C(44.0)),
    ("corner", C(48.0), C(62.0)),
    ("from", "fr", C(12.0), "fr", E(2.6)),
    ("from", "nl", C(12.0), "nl", E(2.6)),
)
# Where the suites are, the ends' terraces.
_OK_SUITES = (("from", "fl", C(23.2), "fr", C(40.8)), ("from", "nr", C(40.8), "nl", C(23.2)))
_OK_LEFT, _OK_RIGHT = ("from", "nl", C(23.2), "fl", C(23.2)), ("from", "fr", C(23.2), "nr", C(23.2))
_OK_LOGE = ("corner", C(24.6), C(39.4), "fr", "nr")
_ok_tier = lambda span, D, z, gaps, mat: [  # noqa: E731  (a terrace: its front, its floor)
    {"span": span, "mat": mat, "pts": [(D, z - 2.6), (D, z + 2.7), (D + 0.7, z + 2.7), (D + 0.7, z)], "gaps": list(gaps)},
    {"span": span, "mat": "slab", "pts": [(D + 0.7, z), (D + 6.3, z)], "gaps": list(gaps)},
]
_OK_TIERS = [(_OK_LOGE, 85.2, 27.0, ()), (_OK_LOGE, 91.4, 29.8, ()), (_OK_LOGE, 97.6, 32.6, ()), (_OK_LOGE, 103.8, 35.4, ())]
_OK_TIERS += [(g, D, z, (("at", E(13.4), 2.4), ("at", E(0), 2.4))) for g in (_OK_LEFT, _OK_RIGHT) for D, z in ((100.6, 32.6), (106.0, 35.4))]
_OK_PRESS = ("from", "nr", C(52), "nl", C(48))  # the openings high on the near side

OKLAHOMA_CITY = {
    "SIDE_BACK": 17.5,
    "END_BACK": 53.3,
    "RC": 26.8,
    "WALL": "plain",
    "SEAT": "#17181c",
    "PLASTER": "#c4c5c4",
    "PANEL": "#35618f",
    "TRIM": "#8f9396",
    "COLUMN": "#35618f",
    "SUITE_WALL": "#b99a6a",
    "SLAB": "#7d7c79",
    "RISER_L": "#4a4a4b",
    "STEPS": "#8a8986",
    "CREAM": "#a9a8a4",
    "WOOD_LIGHT": "#b08e62",
    "BOX_FRONT": "#6a2320",
    "BRICK": "#4b3a33",
    "STEEL": "#3a3c42",
    "CEIL": "#5f6167",
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 42.0,
    "TRUSS_PANEL": 17.0,
    "ROOF_Z": 142.0,
    "ROOF_ARCH": (15.0, 19.0),
    "FLOOR_RING": True,
    "CATWALK": (-14.0, 108.0, -24.0, 74.0),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 112.0,
    # (Where its own hang: one row along the far side, from a solved photo.)
    "BANNERS_BACK": 42.5,
    "BANNERS_Z": 93.5,
    "DECKS": {
        "at": {"ribbon": 107.6, "ribbons": [(21.6, 24.8), (50.4, 54.5)], "upper": (113.6, 55.9), "top": (157.9, 85.9)},
        "bends": True,
        "aisleW": 3.8,
        "decks": [
            # The lower rows, all the way round: the ends' first six are the
            # stands on wheels', below.
            {
                "span": ("ring",), **_OK_LOW, "rows": 19, "seatW": 1.83, "kind": "dark",
                "mats": _OK_MATS, "stepMats": [(0, "cream", "cream"), (9, "concreteL", "riserL")], "wall": "mullion", "accent": "mullion", "wayMat": "mullion",
                "late": [(("end", C(45.5)), 6)],
                "short": [(b, 17) for b in _OK_BOARDS],
                "aisles": [S(0), S(42.3), [(20.4, C(68.0)), (52.0, C(77.5)), (80.0, C(80.5))], {"at": C(46.0), "rows": (10, 19)}, [(39.0, C(17.5)), (56.0, C(15.2)), (80.0, C(14.6))], E(0)],
                "ways": [{"at": [C(45.5)], "w": 10.5, "rows": (0, 9), "foot": 0.05, "door": 8.2, "sign": 3.2, "signMat": "ribbon", "lip": 1.4, "h0": 1.0, "h1": 1.2, "endMat": "suiteWall", "stairs": (), "exit": False}],
            },
            # The 200s.
            {
                "span": ("ring",), **_OK_MID, "rows": 8, "seatW": 1.83, "kind": "dark",
                "foot": 27.0, "wall": None, "mats": _OK_MATS, "accent": "panel", "wayMat": "panel",
                "gaps": [_OK_LOGE],
                "short": [(_OK_LEFT, 5), (_OK_RIGHT, 5)],
                "aisles": list(_OK_STAIRS),
                "ways": [{"at": list(_OK_WAYS), "w": 5.2, "rows": (0, 5), "foot": _OK_WALK, "door": 7.6, "sign": 1.2, "lip": 0.9, "signMat": "panel", "h0": 0.8, "stairs": ()}],
            },
            # The terraces' chairs.
            *(
                {
                    "span": g, "front": D + 2.4, "rows": 1, "rd": 3.4, "z0": z, "rise": (0.0, 0.0), "seatW": 2.1, "kind": "dark",
                    "wall": None, "mats": _OK_MATS, "handrails": False, "gaps": list(gaps),
                }
                for g, D, z, gaps in _OK_TIERS
            ),
            # The 300s.
            {
                "span": ("ring",), **_OK_UP, "rows": 15, "seatW": 1.83, "kind": "upper",
                "foot": 54.5, "wall": "slab", "mats": _OK_MATS, "accent": "slab", "wayMat": "slab",
                "aisles": [S(0), S(43.5), C(83.8), C(67.0), C(50.0), C(33.5), C(17.0), E(15.6)],
                "ways": [
                    {"at": st, "only": q, "w": 8.4, "rows": (0, 7), "foot": 54.5, "door": 7.6, "sign": 0.8, "signMat": "slab", "lip": 0.6, "stairs": ()}
                    for st, q in (
                        ([S(36.2), C(86.9), C(70.3), C(53.2), C(36.7), C(20.2), C(4.2)], _OK_RISE),
                        ([S(7.6), S(51.4), C(80.6), C(63.8), C(46.8), C(30.2), C(13.7), E(8.0)], _OK_FALL),
                    )
                ],
                "pens": [
                    *({"from": a, "to": b, "rows": (0, 3), "only": _OK_RISE, "wall": "slab", "lip": 0.6} for a, b in ((S(73.0), S(46.4)), (C(55.4), C(65.4)), (C(22.4), C(32.0)), (C(6.4), C(15.5)))),
                    *({"from": a, "to": b, "rows": (0, 3), "only": _OK_FALL, "wall": "slab", "lip": 0.6} for a, b in ((S(12.6), S(40.8)), (C(61.6), C(51.6)), (C(28.0), C(18.5)))),
                ],
            },
        ],
        "rooms": [
            # The suites.
            *({"span": g, "D": (109.8, 122.0), "ceilD": 109.8, "z": (38.2, 50.4), "every": 20.6, "rows": 1, "step": 0.0, "mats": ("plaster", "suiteWall", "plaster"), "lights": 3, "lit": 2.2} for g in _OK_SUITES),
            # Behind the ends' terraces: one long open room each.
            *({"span": g, "D": (112.4, 126.0), "ceilD": 109.8, "z": (35.4, 50.4), "every": 60.0, "rows": 0, "mats": ("suiteWall", "suiteWall", None), "lights": 6, "lamps": 3, "lit": 2.0} for g in (_OK_LEFT, ("from", "fr", C(40.8), "nr", C(40.8)))),
            # High on the near side: the press's.
            {"span": _OK_PRESS, "D": (_OK_BACK, 168.0), "z": (91.0, 98.4), "every": 41.0, "rows": 0, "mats": ("suiteWall", "suiteWall", "panel"), "lights": 3, "lamps": 2, "lit": 1.4},
        ],
        "strips": [
            # The walk behind the lower rows, the boards on the last ones'.
            {"span": ("ring",), "mat": "slab", "pts": [(80.44, _OK_WALK), (85.0, _OK_WALK)], "gaps": list(_OK_BOARDS)},
            *(
                {"span": g, "mat": m, "pts": p}
                for g in _OK_BOARDS
                for m, p in (("panel", [(_ok_low(17), _ok_lowz(16)), (_ok_low(17), 21.6)]), ("ribbon", [(_ok_low(17), 21.6), (_ok_low(17), 24.8)]), ("slab", [(_ok_low(17), 24.8), (_ok_low(17) + 0.5, 24.8), (_ok_low(17) + 0.5, 20.4), (84.6, 20.4)]))
            ),
            # The blue wall in front of the 200s, its white panels.
            *(
                {"span": ("ring",), "mat": m, "pts": p, "gaps": [("at", s, 2.6) for s in _OK_WAYS]}
                for m, p in (("panel", [(84.6, _OK_WALK), (84.6, 25.0)]), ("plaster", [(84.6, 25.0), (84.6, 28.0)]), ("panel", [(84.6, 28.0), (84.6, 29.3), (85.1, 29.3), (85.1, 27.0)]), ("slab", [(85.1, 27.0), (85.6, 27.0)]))
            ),
            *(t for g, D, z, gaps in _OK_TIERS for t in _ok_tier(g, D, z, gaps, "boxFront" if g is _OK_LOGE else "plaster")),
            # The suites' front, the dark ways through between them.
            *({"span": g, "mat": "panel", "pts": [(109.44, 34.4), (109.44, 41.0), (109.8, 41.0), (109.8, 38.2)], "gaps": [("at", s, 2.3) for s in _OK_STAIRS]} for g in _OK_SUITES),
            *({"span": ("at", s, 2.3), "mat": "mullion", "pts": [(109.44, 34.4), (109.44, 50.4)]} for s in (S(20.8), S(62.0), C(73.8), C(58.3))),
            # The ribbon board.
            {"span": ("ring",), "mat": "fascia", "pts": [(122.0, 50.4), (108.0, 50.4), (107.6, 50.4)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(107.6, 50.4), (107.6, 54.5)]},
            {"span": ("ring",), "mat": "slab", "pts": [(107.6, 54.5), (113.6, 54.5)], "rail": 2.6},
            # Behind the 300s: a blue wall, its white panels, the drapes over.
            {"span": ("ring",), "mat": "slab", "pts": [(157.85, 85.9), (_OK_BACK, 85.9)]},
            *(
                {"span": ("ring",), "mat": m, "pts": p, "gaps": g}
                for m, p, g in (
                    ("panel", [(_OK_BACK, 85.9), (_OK_BACK, 90.6)], []),
                    ("plaster", [(_OK_BACK, 90.6), (_OK_BACK, 102.0)], [_OK_PRESS]),
                    ("fascia", [(_OK_BACK, 102.0), (_OK_BACK, 108.8), (_OK_BACK - 3.0, 122.0)], []),
                )
            ),
            *({"span": _OK_PRESS, "mat": "panel", "pts": p} for p in ([(_OK_BACK, 90.6), (_OK_BACK, 91.0)], [(_OK_BACK, 98.4), (_OK_BACK, 102.0)])),
        ],
        "walls": [
            # Down the terraces' sides.
            *({"at": C(v), "only": ("fr", "nr"), "mat": "boxFront", "pts": [(85.1, 24.0), (109.8, 34.0), (109.8, 38.2), (85.1, 29.4)]} for v in (24.4, 39.6)),
        ],
        "posts": [
            {"at": [S(20.9), S(62.0), C(75.0), C(58.5), C(41.5), C(25.0), C(8.0), E(0)], "D": _OK_BACK - 0.6, "z": (85.0, 108.8), "half": (1.3, 0.6), "mat": "panel"},
            {"at": [E(0), E(13.4), C(8.0), C(23.2), C(32.0), C(40.8)], "only": ("fr", "nr"), "D": 111.6, "z": (35.4, 50.4), "half": (1.2, 1.0), "mat": "panel"},
            {"at": [E(0), E(13.4), C(8.0), C(23.2)], "only": ("fl", "nl"), "D": 111.6, "z": (35.4, 50.4), "half": (1.2, 1.0), "mat": "panel"},
        ],
        "boxes": [],
        "blocks": [
            # The stands on wheels at the ends.
            *(
                {"at": (47.0 + s * 73.6, 25.0), "face": f, "w": 72.0, "rows": 15, "pitch": 3.2, "z0": 0.6, "rise": 0.42, "aisles": (0.0, -28.0, 28.0), "aisleW": 3.6, "within": 39.2, "mats": ("cream", "cream")}
                for s, f in ((1, 180), (-1, 0))
            ),
            # Chairs on the floor: two rows along each side, four behind each
            # basket.
            *({"at": (47.0, y), "face": f, "w": 96.0, "rows": 2, "pitch": 3.1, "z0": 0.05, "rise": 0.0, "aisles": (0.0, -42.3, 42.3), "aisleW": 3.6} for y, f in ((63.0, 270), (-13.0, 90))),
            *({"at": (47.0 + s * 54.6, 25.0), "face": f, "w": 50.0, "rows": 4, "pitch": 3.0, "z0": 0.05, "rise": 0.35, "aisles": (0.0,), "aisleW": 9.0} for s, f in ((1, 180), (-1, 0))),
        ],
    },
}


ARENAS["oklahomacity"] = OKLAHOMA_CITY

# ---- Toyota Center (Houston) ----
# From the team's own seat tour's pictures (hundreds of real ones, each from a
# seat): ten of them placed against the court's lines, the rows laid flat from
# them, every edge crossed from two or more. The scorer's table's side is the
# far one, the press's the near one; the court's left end is the building's
# north.
#   One lower bowl, black seats: 24 rows up the sides and round the corners,
# more up behind the baskets, a wall down beside the aisle where the two meet,
# a way out to the floor under each corner's rows; behind each basket a stand
# pulled out on the floor. Two floors of open suites along the sides, the
# upper deck over them; behind the baskets it hangs lower, over a dark club.
# In each corner, between the two, a round pale column up to the roof.
_HOU_LOW = {"front": 16.9, "rd": 3.1}
_HOU_RISES = [(1, 0.72), (2, 0.85), (3, 0.95), (4, 1.07), (10, 1.17), (14, 1.25), (18, 1.28)]
_HOU_MATS = ("slab", "riserL", "concreteL")
_HOU_JOINT = C(44)  # where the sides' rows and the ends' meet
_HOU_LINTEL = 51.0  # the corners' first row over the way out
_HOU_UP = {"front": 117.0, "rd": 3.0, "z0": 67.2, "rise": 1.95}
_HOU_UPEND = {"front": 106.3, "rd": 3.0, "z0": 52.6, "rise": 1.95}
_HOU_SIDE = C(48.4)  # the end of the sides' upper deck
_HOU_END = C(40.4)  # and of the ends'
_HOU_SUITES = C(47.0)
_HOU_BAND = 1.95  # a ribbon board's height
_HOU_BOOTH = ("from", "nr", C(83.5), "nl", C(76.0))
_HOU_PRESS = ("from", "nl", S(30), "nl", C(76.0))


def _hou_low(r):
    # The sides' row r's floor (0 the first).
    z = 0.3
    for i in range(1, r + 1):
        z += [h for r0, h in _HOU_RISES if r0 <= i][-1]
    return z


def _hou_slab(sp, D, z0, z1, back):
    # A floor's front: dark, a ribbon board along it, the ledge of its glass.
    zb = (z0 + z1) / 2 - _HOU_BAND / 2
    return [
        {"span": sp, "mat": "fascia", "pts": [(back, z0), (D + 0.4, z0), (D, z0 + 0.4), (D, zb)]},
        {"span": sp, "mat": "ribbon", "pts": [(D, zb), (D, zb + _HOU_BAND)]},
        {"span": sp, "mat": "fascia", "pts": [(D, zb + _HOU_BAND), (D, z1)]},
        {"span": sp, "mat": "tanEdge", "pts": [(D, z1), (D, z1 + 0.15), (D + 0.4, z1 + 0.15), (D + 0.4, z1 - 1.6)]},
    ]


def _hou_stand(sg):
    # The stand on the floor behind a basket, two rows of chairs before it.
    f = 0 if sg < 0 else 180
    x = lambda b: -b if sg < 0 else 94.0 + b
    return [
        {"at": (x(17.3), 25.0), "face": f, "w": 57.0, "rows": 11, "pitch": 3.1, "z0": 0.7, "rise": 0.59, "aisles": (0.0,), "aisleW": 4.4, "mats": ("slab", "black"), "kind": "lower"},
        *({"at": (x(8.6), 25.0 + s * 16.5), "face": f, "w": 23.0, "rows": 2, "pitch": 3.0} for s in (-1, 1)),
    ]


_HOU_ROOF, _HOU_ARCH = 152.0, (9.0, 6.0)


def _hou_quilts():
    # The pale padded sheets hung under the roof between its trusses, and
    # standing on the walls: two at each end, four along each side.
    out = []
    zr = lambda x, y: _HOU_ROOF - 1.4 - _HOU_ARCH[0] * ((x - 47.0) / 190.0) ** 2 - _HOU_ARCH[1] * ((y - 25.0) / 160.0) ** 2
    for i in range(-5, 5):
        x0, x1 = 47.0 + 33.5 * i + 5.0, 47.0 + 33.5 * (i + 1) - 5.0
        for j in range(-4, 4):
            y0, y1 = 25.0 + 34.0 * j + 3.0, 25.0 + 34.0 * (j + 1) - 3.0
            if (abs(i + 0.5) > 4 and abs(j + 0.5) > 3) or (abs(i + 0.5) < 1 and abs(j + 0.5) < 1):
                continue
            ym = (y0 + y1) / 2
            for a, b in ((y0, ym), (ym, y1)):
                out.append({"mat": "ceiling", "pts": [(x0, a, zr(x0, a)), (x1, a, zr(x1, a)), (x1, b, zr(x1, b)), (x0, b, zr(x0, b))]})
    for e in (1, -1):
        x, y1 = 47.0 + e * 190.0, 25.0 + e * 176.0
        for z0, z1 in ((103.0, 118.0), (118.0, 134.0)):
            for y in (7.5, 42.5):
                out.append({"mat": "ceiling", "pts": [(x, y - 14.2, z0), (x, y + 14.2, z0), (x, y + 14.2, z1), (x, y - 14.2, z1)], "out": (-e, 0, 0)})
        for z0, z1 in ((112.0, 126.0), (126.0, 142.0)):
            for xm in (-13.0, 27.0, 67.0, 107.0):
                out.append({"mat": "ceiling", "pts": [(xm - 17.0, y1, z0), (xm + 17.0, y1, z0), (xm + 17.0, y1, z1), (xm - 17.0, y1, z1)], "out": (0, -e, 0)})
    return out


HOUSTON = {
    "SIDE_BACK": 16.9,
    "END_BACK": 35.9,
    "RC": 22.4,
    "WALL": "plain",
    "SEAT": "#17181b",
    "SLAB": "#7b7974",
    "RISER_L": "#6a6864",
    "STEPS": "#a09d95",
    "PLASTER": "#3a3c41",
    "PANEL": "#a3a5a6",
    "COLUMN": "#c4c5c4",
    "SUITE_WALL": "#978a78",
    "CREAM": "#cbc1b0",
    "TAN_EDGE": "#dcdcd8",
    "TRIM": "#14213c",
    "STEEL": "#59626a",
    "CEIL": "#b5ae9f",
    "ROOF_Z": _HOU_ROOF,
    "ROOF_ARCH": _HOU_ARCH,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 34.0,
    "TRUSS_PANEL": 17.0,
    "TRUSS_RUN": (-137.0, 231.0),
    "CATWALK": (-108.0, 202.0, -88.0, 138.0),
    "CATWALK_Z": 101.0,
    "FLOOR_RING": True,
    # (Where its own hang: over each end's upper deck, by the catwalk.)
    "BANNERS_BACK": 71.0,
    "BANNERS_END": 200.0,
    "BANNERS_NEXT": -106.0,
    "BANNERS_END_Z": 98.0,
    "BANNERS_LONG": 110.0,
    "DECKS": {
        "at": {"ribbon": 105.5, "ribbons": [(50.9, 52.9), (63.3, 65.3)], "upper": (117.0, 67.2), "top": (156.0, 92.5)},
        "bends": True,
        "aisleW": 3.6,
        "railMat": "tanEdge",
        "decks": [
            # The lower bowl along the sides, as far round as the aisle at 73.
            {
                "span": ("side", C(70.4)), **_HOU_LOW, "rows": 24, "z0": 0.3, "rises": _HOU_RISES, "rise": (1.0, 0.0), "seatW": 1.8, "kind": "lower",
                "mats": _HOU_MATS, "wall": "black", "lip": 0.0, "accent": "panel", "wayMat": "panel",
                "ends": [(0.0, "plaster", 0.6), (_HOU_LINTEL, "plaster", 0.0)],
                "late": [(("corner", C(85.4), C(70.4)), 5)],
                "aisles": [S(18), S(53), {"at": C(72.9), "rows": (5, 24)}],
                "ways": [{"at": [S(29.5)], "only": ("fl", "fr"), "w": 5.4, "rows": (0, 9), "foot": 0.05, "door": 7.2, "sign": 0.6, "signMat": "panel", "lip": 0.6, "h0": 2.6, "h1": 2.0, "stairs": (), "exit": False}],
            },
            # The corners' rows over the ways out.
            {
                "span": ("corner", C(70.4), _HOU_JOINT), "front": _HOU_LINTEL, "rd": 3.1, "rows": 13, "z0": _hou_low(11), "rises": [(1, 1.17), (3, 1.25), (7, 1.28)], "rise": (1.0, 0.0), "seatW": 1.8, "kind": "lower", "foot": 7.9,
                "mats": _HOU_MATS, "wall": "fascia", "lip": 1.0, "cap": "fascia", "accent": "panel",
                "aisles": [C(46.2)],
            },
            # (The left end's far one has its rows right down, the way out a
            # narrow one beside them.)
            {
                "span": ("corner", C(70.4), C(50.0), "fl"), "front": 32.4, "rd": 3.1, "rows": 6, "z0": _hou_low(5), "rises": [(1, 1.07), (5, 1.17)], "rise": (1.0, 0.0), "seatW": 1.8, "kind": "lower",
                "mats": _HOU_MATS, "wall": "black", "lip": 0.0,
            },
            # Behind the baskets: twelve rows closer together, sixteen over them.
            {
                "span": ("end", _HOU_JOINT), "front": 33.0, "rd": 2.6, "rows": 12, "z0": 7.1, "rises": [(1, 0.6), (6, 1.02)], "rise": (1.0, 0.0), "seatW": 1.8, "kind": "lower",
                "mats": _HOU_MATS, "wall": "black", "lip": 0.0, "ends": [(0.0, "panel", 1.6)], "edge": [(33.0, _HOU_JOINT)],
                "aisles": [E(0), C(11.8), C(41.8)],
            },
            {
                "span": ("end", _HOU_JOINT), "front": 64.2, "rd": 3.02, "rows": 16, "z0": 17.4, "rise": (1.3, 0.0), "seatW": 1.8, "kind": "lower", "foot": 16.3,
                "mats": _HOU_MATS, "wall": "riserL", "accent": "panel", "wayMat": "panel", "ends": [(0.0, "panel", 1.6)], "edge": [(64.2, _HOU_JOINT)],
                "aisles": [E(0), C(11.8), C(41.8)],
                "ways": [{"at": [E(0), C(11.8)], "w": 5.6, "rows": (11, 16), "door": 7.6, "sign": 1.0, "signMat": "panel", "lip": 1.0, "h0": 1.4, "h1": 3.6, "stairs": (-1, 1), "stairW": 2.6}],
            },
            # The upper deck, along the sides: nine rows on the far one,
            # thirteen on the near one, under the press's floor.
            *(
                {
                    "span": ("side", _HOU_SIDE, side), **{k: v for k, v in _HOU_UP.items() if k != "rise"}, "rows": rows, "rise": (_HOU_UP["rise"], 0.0), "seatW": 1.8, "kind": "upper", "foot": 66.0,
                    "mats": _HOU_MATS, "wall": None, "accent": "panel", "wayMat": "panel", "ends": [(0.0, "panel", 2.0)], "edge": [(117.0, _HOU_SIDE)],
                    "aisles": [S(0), S(32), C(88.0), C(72.6), C(59.6)],
                    "ways": ways, "pens": pens,
                }
                for side, rows, ways, pens in (
                    ("far", 9, [], [{"from": S(34.2), "to": C(89.6), "rows": (7, 9), "wall": "panel", "lip": 0.4}, {"from": C(57.7), "to": C(49.0), "rows": (7, 9), "wall": "panel", "lip": 0.4}]),
                    (
                        "near", 13,
                        [{"at": [S(0), S(32), C(88.0), C(72.6), C(59.6)], "w": 5.0, "rows": (9, 13), "door": 5.4, "sign": 0.6, "signMat": "fascia", "lip": 0.4, "h0": 1.4, "h1": 1.0, "stairs": (-1, 1), "stairW": 2.4, "exit": False}],
                        [{"from": C(71.0), "to": C(61.2), "rows": (8, 11), "wall": "panel", "lip": 0.6}],
                    ),
                )
            ),
            # And behind the baskets.
            {
                "span": ("end", _HOU_END), **{k: v for k, v in _HOU_UPEND.items() if k != "rise"}, "rows": 13, "rise": (_HOU_UPEND["rise"], 0.0), "seatW": 1.8, "kind": "upper", "foot": 45.0,
                "mats": _HOU_MATS, "wall": None, "accent": "panel", "ends": [(0.0, "panel", 2.0)], "edge": [(106.3, _HOU_END)],
                "aisles": [E(16), C(14.5), C(30.4), {"at": C(39.2), "rows": (0, 13)}],
            },
        ],
        "rooms": [
            # The two floors of suites.
            {"span": ("side", _HOU_SUITES), "D": (98.6, 118.0), "ceilD": 101.0, "z": (41.4, 50.1), "every": 13.8, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.8, "lights": 3, "lit": 1.7},
            {"span": ("side", C(47.8)), "D": (106.1, 124.0), "ceilD": 108.0, "z": (53.6, 62.3), "every": 13.8, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.8, "lights": 3, "lit": 1.7},
            # The club behind the sides' last rows, dark, gold lights over it.
            {"span": ("side", C(66.0)), "D": (100.0, 116.0), "ceilD": 99.0, "z": (28.6, 38.1), "every": 27.6, "rows": 0, "mats": ("fascia", "woodDark", None), "ceil": "fascia", "lights": 4, "lit": 1.1},
            # The one behind the baskets.
            {"span": ("end", C(40.4)), "D": (116.0, 146.0), "ceilD": 116.0, "z": (38.4, 48.0), "every": 30.0, "rows": 0, "mats": ("fascia", "woodDark", None), "ceil": "fascia", "lights": 4, "lit": 0.9},
            # The press's floor over the near side's last rows.
            {"span": _HOU_BOOTH, "D": (158.6, 173.0), "z": (100.4, 110.6), "every": 36.0, "rows": 0, "mats": ("cream", "cream", None), "ceil": "cream", "floor": "slab", "lights": 5, "lit": 1.6, "counter": False},
        ],
        "strips": [
            # The walk behind the sides' last row; the low glass before it.
            {"span": ("side", _HOU_JOINT), "mat": "slab", "pts": [(91.3, 28.6), (100.0, 28.6)]},
            {"span": ("side", _HOU_JOINT), "mat": "plaster", "pts": [(91.3, 26.6), (91.3, 30.2), (91.8, 30.2), (91.8, 28.6)], "rail": None, "gaps": [("side", S(16))]},
            {"span": ("side", C(66.0)), "mat": "fascia", "pts": [(94.6, 28.6), (94.6, 32.2), (96.4, 32.2), (96.4, 28.6)], "gaps": [("side", S(20)), *(("at", S(v), 2.0, "fl", "fr", "nl", "nr") for v in (53,))]},
            # The dark boxes on their platform behind each side's middle.
            {"span": ("side", S(16)), "mat": "plaster", "pts": [(91.3, 26.6), (91.3, 32.6)], "ends": "plaster"},
            {"span": ("side", S(16)), "mat": "fascia", "pts": [(91.3, 32.6), (91.3, 35.0), (91.8, 35.0), (91.8, 32.6), (100.0, 32.6)]},
            *({"span": ("from", q, S(a), q, S(b)), "mat": "tanEdge", "pts": [(91.5, 35.0), (91.5, 35.2)], "rail": 1.6} for q, a, b in (("fr", 12.4, 15.8), ("nl", 12.4, 15.8), ("fl", 15.8, 12.4), ("nr", 15.8, 12.4))),
            # The corners' pale wall, the sponsor's navy board on it.
            {"span": ("corner", C(66.0), _HOU_SUITES), "mat": "cream", "pts": [(100.0, 28.6), (100.0, 38.3)], "gaps": [("corner", C(51.6), C(48.6))]},
            {"span": ("corner", C(63.4), C(55.4)), "mat": "trim", "pts": [(99.4, 32.0), (99.4, 37.9)]},
            {"span": ("corner", C(51.6), C(48.6)), "mat": "concourse", "pts": [(108.0, 28.6), (108.0, 38.3)]},
            # The floors' fronts, a ribbon board along each: the lower suites',
            # the upper ones' on round as the ends' upper deck's, the sides'.
            *_hou_slab(("side", _HOU_SUITES), 98.0, 38.2, 41.4, 116.0),
            *_hou_slab(("side", C(47.8)), 105.5, 50.2, 53.4, 122.0),
            *_hou_slab(("side", _HOU_SIDE), 115.0, 62.4, 65.9, 126.0),
            {"span": ("side", _HOU_SIDE), "mat": "slab", "pts": [(115.4, 66.0), (117.0, 66.0), (117.0, 67.2)]},
            *_hou_slab(("end", _HOU_END), 104.5, 48.2, 52.2, 146.0),
            {"span": ("end", _HOU_END), "mat": "slab", "pts": [(104.9, 51.4), (106.3, 51.4), (106.3, 52.6)]},
            # The white wall behind the ends' last rows, a rail on it.
            *(
                {"span": ("end", _HOU_JOINT, side), "mat": m, "pts": [(112.52, 36.0), (112.52, 42.0), (113.3, 42.0), (113.3, 38.4)], "gaps": [("at", s, 2.8) for s in (E(0), C(11.8))]}
                for side, m in (("left", "plaster"), ("right", "tanEdge"))
            ),
            {"span": ("end", _HOU_JOINT), "mat": "slab", "pts": [(112.5, 38.4), (116.0, 38.4)]},
            # Behind the far side's last rows: the open concourse, its light.
            {"span": ("side", _HOU_SIDE, "far"), "mat": "slab", "pts": [(144.0, 83.0), (166.0, 83.0)]},
            {"span": ("side", _HOU_SIDE, "far"), "mat": "concourse", "pts": [(166.0, 83.0), (166.0, 89.4)], "n": 2},
            {"span": ("side", _HOU_SIDE, "far"), "mat": "cream", "pts": [(166.0, 89.4), (138.4, 88.9)], "n": 3},
            {"span": ("side", _HOU_SIDE, "far"), "mat": "tanEdge", "pts": [(138.4, 88.9), (138.0, 89.2), (141.0, 93.4)]},
            {"span": ("side", _HOU_SIDE, "far"), "mat": "plaster", "pts": [(141.0, 93.4), (166.0, 95.0)]},
            # The near side's: the press's floor's front, over the last row.
            {"span": ("side", _HOU_SIDE, "near"), "mat": "cream", "pts": [(172.0, 94.0), (157.6, 93.8), (157.6, 97.4), (157.6, 101.0), (158.4, 101.0), (158.4, 100.4)]},
            {"span": ("side", _HOU_SIDE, "near"), "mat": "slab", "pts": [(158.4, 100.4), (173.0, 100.4)]},
            {"span": ("side", _HOU_SIDE, "near"), "mat": "plaster", "pts": [(156.0, 90.6), (160.0, 90.6), (160.0, 94.0)]},
            {"span": ("side", _HOU_SIDE, "near"), "mat": "plaster", "pts": [(173.0, 100.4), (173.0, 112.0)], "gaps": [_HOU_BOOTH]},
            {"span": _HOU_PRESS, "mat": "cream", "pts": [(158.3, 100.4), (158.3, 105.6), (158.9, 105.6), (158.9, 100.4)]},
            {"span": _HOU_BOOTH, "mat": "cream", "pts": [(158.2, 110.6), (158.2, 112.6), (173.0, 113.0)], "ends": "cream"},
            # Behind the ends' upper deck: its walk, the wall, the pale ceiling
            # out over its last rows.
            {"span": ("end", _HOU_END), "mat": "slab", "pts": [(145.3, 76.2), (164.0, 76.2)]},
            # (The left end's open to its lit bar, but for the middle.)
            {"span": ("end", _HOU_END, "right"), "mat": "woodDark", "pts": [(164.0, 76.2), (164.0, 88.0)], "n": 2},
            {"span": ("end", E(16), "left"), "mat": "woodDark", "pts": [(150.0, 76.2), (150.0, 88.0)], "n": 2, "ends": "woodDark"},
            {"span": ("end", _HOU_END, "left"), "mat": "suiteWall", "pts": [(164.0, 76.2), (164.0, 80.0)]},
            {"span": ("end", _HOU_END, "left"), "mat": "concourse", "pts": [(164.0, 80.0), (164.0, 88.0)]},
            {"span": ("end", _HOU_END), "mat": "cream", "pts": [(164.0, 88.0), (149.0, 88.0), (135.0, 88.0), (121.0, 88.0)], "spots": 17.0},
            {"span": ("end", _HOU_END), "mat": "steel", "pts": [(121.0, 88.0), (121.0, 94.5), (121.0, 101.0)]},
            {"span": ("end", _HOU_END), "mat": "plaster", "pts": [(121.0, 101.0), (164.0, 103.0)]},
            # Behind the corners' columns: the dark stairs, a pale floor edge
            # at each level.
            {"span": ("corner", C(50.0), C(38.0)), "mat": "plaster", "pts": [(136.0, 28.6), (136.0, 94.0)], "n": 6},
            *({"span": ("corner", C(49.0), C(39.0)), "mat": "tanEdge", "pts": [(135.0, z), (131.0, z), (131.0, z + 3.4)]} for z in (48.0, 60.4, 74.0)),
            {"span": ("corner", C(48.0), _HOU_END), "mat": "slab", "pts": [(100.0, 37.0), (136.0, 37.0)]},
            {"span": ("corner", C(48.0), _HOU_END), "mat": "panel", "pts": [(100.0, 28.6), (100.0, 37.0)]},
            # On the floor: the lit boards before the stands behind the baskets,
            # the red one on the wall by the left end's far way out.
            {"span": ("end", E(19)), "mat": "ribbon", "pts": [(-2.0, 0.6), (-2.0, 3.5)], "gaps": [("at", E(0), 4.6)]},
            {"span": ("corner", C(35), C(21), "fl"), "mat": "trim", "pts": [(32.7, 0.9), (32.7, 6.9)]},
            # The ways out to the floor, on in under the corners' rows.
            {"span": ("corner", C(70.4), _HOU_JOINT), "mat": "tunnelFloor", "pts": [(33.0, 0.02), (74.0, 0.02)]},
            {"span": ("corner", C(90), C(0)), "mat": "tunnelFloor", "pts": [(16.8, 0.02), (33.4, 0.02)], "n": 2},
            {"span": ("corner", C(70.4), _HOU_JOINT), "mat": "suiteCeil", "pts": [(51.0, 7.9), (74.0, 7.9)]},
            {"span": ("corner", C(70.4), _HOU_JOINT), "mat": "tunnelWall", "pts": [(74.0, 0.0), (74.0, 7.9)], "gaps": [("corner", C(58.0), C(50.0))]},
            {"span": ("corner", C(58.0), C(50.0)), "mat": "concourse", "pts": [(74.0, 0.0), (74.0, 7.9)]},
        ],
        "columns": [
            {"at": [C(45.4)], "D": 124.0, "z": (37.0, 92.0), "r": (5.2, 6.2), "mat": "column", "seams": 11.0},
            {"at": [E(29), C(14.5)], "D": 147.5, "z": (76.2, 88.0), "r": 0.9, "mat": "cream", "n": 8},
        ],
        "walls": [
            {"at": C(50.0), "only": ("fl",), "mat": "black", "pts": [(32.4, 0.0), (51.0, 0.0), (51.0, 9.6), (32.4, 3.6)]},
            {"at": C(70.4), "mat": "fascia", "pts": [(33.0, 0.0), (74.0, 0.0), (74.0, 7.9), (51.0, 7.9), (48.0, 7.0), (33.0, 3.8)]},
            {"at": _HOU_JOINT, "mat": "fascia", "pts": [(33.0, 0.0), (74.0, 0.0), (74.0, 7.9), (33.0, 7.9)]},
        ],
        "panels": _hou_quilts(),
        "slants": [
            # The long rail between each side's rows and the corner's.
            *({"from": (C(86.0), a), "to": (C(86.0), b), "mat": "tanEdge", "z": ((za, za + 0.1), (zb, zb + 0.1)), "rail": 2.9} for a, za, b, zb in ((33.4, _hou_low(5), 60.0, _hou_low(14) - 0.6), (60.0, _hou_low(14) - 0.6, 90.0, _hou_low(23)))),
        ],
        "blocks": [
            *_hou_stand(-1),
            *_hou_stand(1),
            # Three rows of chairs along each side.
            *({"at": (47.0, 25.0 + s * 33.2), "face": f, "w": 110.0, "rows": 3, "pitch": 2.85, "z0": 0.02, "rise": 0.0, "aisles": (-18.0, 18.0), "aisleW": 3.6} for s, f in ((1, 270), (-1, 90))),
        ],
    },
}
ARENAS["houston"] = HOUSTON


# MINNESOTA - Target Center (1990; its seats, walls and scoreboard from the
# 2017 rebuild). Its plan (2026-12-23) from its own seat views, laid flat deck
# by deck; that they are the right size, from four photographs solved together
# against the court's lines and the ribbon board all the way round. 129-133 are
# the scorer's table's side, 109-113 the near one, 121 the left end, 101 the
# right.
#   Eight sides, every corner one flat at 45 degrees (FACETS), each row and
# ring behind keeping it. One lower bowl of 23 rows from a hockey rink's edge
# up, a rink's length of stands on wheels at each end in front of them with a
# walk through the middle; four ways in along each side, two at each end, one
# at each corner, each between two pale blocks under a white beam where the
# rows stop short; one ring of suites, the ribbon board; one upper deck of 22
# rows with its ways in the same way round, a lit board over each; pale panels
# between grey posts behind it, the press's long window over the far side.
_MIN_MATS = ("slab", "riserL", "concreteL")
_MIN_LOW = {"front": 20.9, "rd": 2.77, "z0": 6.4, "rises": [(1, 0.97), (6, 1.14), (9, 1.25), (12, 1.32), (15, 1.38), (18, 1.4)]}
_min_low = lambda n: _MIN_LOW["front"] + n * _MIN_LOW["rd"]  # noqa: E731
_MIN_UP = {"front": 88.9, "rd": 2.77, "z0": 50.0, "rise": (1.95, 0.0)}
_min_up = lambda n: _MIN_UP["front"] + n * _MIN_UP["rd"]  # noqa: E731
_min_upz = lambda n: 50.0 + n * 1.95  # noqa: E731
_MIN_WALK = 29.3  # the floor of the ways in to the lower bowl
_MIN_BACK = _min_up(22) + 0.3
_MIN_SEAT = {"seatW": 1.75, "mats": _MIN_MATS, "accent": "panel", "wayMat": "panel"}
_min_by = lambda k, v, a, b, D: ("from", "fr", (k, v + a, D), "fr", (k, v + b, D))  # noqa: E731
# (Each way in: its station, half how far its blocks and beam go, the quarters
# it is in; the ones with a row of wheelchairs up in front of them.)
_MIN_GATES = [
    (("S", 29.8, 78.0), 12.6, ("fl", "fr", "nl", "nr")),
    (("S", 89.0, 78.0), 11.9, ("fl", "fr", "nl", "nr")),
    (("E", 29.8, 78.0), 12.6, ("fr", "nr")),
    (("F", 0.0, 78.0), 10.4, ("fl", "fr", "nl", "nr")),
]
_MIN_PLAT = [(("S", 29.8, 71.0), 12.6, ("fr", "nl")), (("S", 89.0, 71.0), 11.9, ("fl", "fr", "nr")), (("E", 29.8, 71.0), 12.6, ("fr", "nr"))]
_MIN_BAR = ("end", ("E", 47.8, 78.0), "left")  # the bar behind the left end's rows
_MIN_CAMS = ("side", ("S", 12.4, 78.0), "near")  # the cameras' platform
_MIN_UPS = (("S", 29.9, 98.0), ("S", 89.6, 98.0), ("E", 29.9, 98.0), ("F", -30.0, 98.0), ("F", 30.0, 98.0))
_MIN_PRESS = ("side", ("S", 71.5, 142.0), "far")
_MIN_POSTS = [("S", 15.6, _MIN_BACK), ("S", 45.9, _MIN_BACK), ("S", 75.6, _MIN_BACK), ("S", 105.4, _MIN_BACK), ("E", 15.6, _MIN_BACK), ("E", 45.9, _MIN_BACK), ("F", 15.4, _MIN_BACK), ("F", -15.4, _MIN_BACK), ("F", 46.0, _MIN_BACK), ("F", -46.0, _MIN_BACK)]
_MIN_FLOOR = (  # what is on wheels and on the floor at each end (+1 the right one)
    lambda s, f, shape, aisles=([(0, 8.2)],): [
        {"at": (47.0 + s * 70.6, 25.0), "face": f, "w": 92.0, "rows": 11, "pitch": 2.77, "z0": 0.8, "aisleW": 3.6, "mats": ("cream", "riserL"), "bent": {**shape, "rises": [(1, 0.53)], "aisles": aisles, "kinds": [(0, "dark")], "side": "fascia", "rail": (3.0, "steel"), "mid": 6.2}},
        *({"at": (47.0 + s * 54.0, 25.0 + y * 17.6), "face": f, "w": 21.0, "rows": 4, "pitch": 2.9, "z0": 0.05, "rise": 0.0} for y in (-1, 1)),
    ]
)

MINNESOTA = {
    "SIDE_BACK": 20.9,
    "END_BACK": 53.9,
    "RC": 6.0,
    "FACETS": [(82.65, 45.9), (100.9, 27.65)],
    "WALL": "plain",
    "SEAT": "#1f242e",
    "PLASTER": "#8f8d88",
    "PANEL": "#6f6d69",
    "TRIM": "#27508c",
    "COLUMN": "#8d8c8a",
    "SUITE_WALL": "#dcc4a0",
    "SLAB": "#82817e",
    "RISER_L": "#5a5a5b",
    "STEPS": "#8d8c88",
    "CREAM": "#8b8a87",
    "WOOD_LIGHT": "#a5825c",
    "STEEL": "#2b2d32",
    "CEIL": "#5f6167",
    # (Each truss where it is, off the seat views' own roof laid flat.)
    "TRUSS_AT": (-133.0, -88.0, -40.0, 0.0, 40.0, 88.0, 133.0),
    "TRUSS_GRID": True,
    "TRUSS_GRID_AT": (-107.0, -78.0, -39.0, 0.0, 39.0, 78.0, 107.0),
    "TRUSS_PANEL": 19.5,
    "ROOF_Z": 128.5,
    "FLOOR_RING": True,
    # (Its lights: two rows along each side - from a solved photo.)
    "CATWALK": [(-45.0, 139.0, -47.0, 97.0), (-45.0, 139.0, -95.0, 145.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 109.0,
    # (Where its own hang: a row across over each end.)
    "BANNERS_END": -82.0,
    "BANNERS_NEXT": 176.0,
    "BANNERS_END_Z": 94.0,
    "BANNERS_LONG": 108.0,
    "BANNERS_BACK": 60.0,
    "DECKS": {
        "at": {"ribbon": 85.1, "ribbons": [(40.4, 40.4), (47.9, 50.1)], "upper": (88.9, 50.0), "top": (_min_up(22), _min_upz(21))},
        "bends": True,
        "aisleW": 4.0,
        "railMat": "steel",
        "decks": [
            # The lower bowl.
            {
                "span": ("ring",), **_MIN_LOW, **_MIN_SEAT, "rows": 23, "kind": "dark",
                "wall": "fascia", "foot": 0.0, "jut": ("panel", 0.0),
                "short": [
                    *((("at", st, h, *q), 19) for st, h, q in _MIN_GATES),
                    *((("at", st, h, *q), 17) for st, h, q in _MIN_PLAT),
                    (_MIN_BAR, 19), (("end", ("E", 12.4, 78.0), "left"), 17), (_MIN_CAMS, 19),
                ],
                "aisles": [
                    S(14.8), S(44.7), S(74.8), E(14.8),
                    {"at": F(0.0, 60.0), "rows": (4, 19)}, [(20.9, F(-10.6, 20.9)), (84.6, F(-37.0, 84.6))], [(20.9, F(9.6, 20.9)), (84.6, F(30.0, 84.6))],
                ],
                "ways": [{"at": [E(0)], "w": 12.4, "rows": (0, 4), "foot": 0.05, "door": 8.2, "sign": 2.0, "signMat": "tv", "lip": 0.9, "h0": 1.2, "stairs": (), "exit": False, "deep": 14.0}],
            },
            # The upper deck.
            {
                "span": ("ring",), **_MIN_UP, **_MIN_SEAT, "rows": 22, "kind": "upper",
                "foot": 50.0, "wall": "slab", "jut": ("fascia", 0.0), "rail": 2.4,
                "short": [(_MIN_PRESS, 19)],
                "late": [*((("at", st, 18.4), 3) for st in _MIN_UPS), *((("at", st, 10.3), 8) for st in _MIN_UPS)],
                "aisles": [
                    S(14.9), S(44.9), S(74.8), S(104.6), E(14.9), E(44.9), F(-14.8, 120.0), F(14.8, 120.0),
                    [(88.9, F(-39.0, 88.9)), (149.8, F(-64.2, 149.8))], [(88.9, F(39.0, 88.9)), (149.8, F(64.2, 149.8))],
                ],
            },
        ],
        "ports": [
            # The lower bowl's ways in.
            *(
                {
                    "at": [st], "only": q, "D": (73.5, 80.4, 92.0), "w": 14.2 if st[0] != "F" else 10.0, "z": (_MIN_WALK, 35.8), "half": h, "top": 38.2,
                    "roof": [(85.7, 38.2)], "blocks": [(7.1 if st[0] != "F" else 5.0, h, 73.52, 80.4, 27.9, 33.0)], "cheeks": [(80.4, 33.0, 38.2), (85.7, 33.0, 38.2)],
                    "rail": ("steel", 2.4), "mat": "plaster",
                }
                for st, h, q in _MIN_GATES
            ),
            # The upper deck's.
            {
                "at": list(_MIN_UPS), "D": (88.92, 98.2, 110.8), "w": 11.6, "z": (50.02, 56.4), "half": 10.3, "top": 60.9, "roof": [(111.1, 63.4)],
                "blocks": [(5.8, 10.3, 91.6, 98.2, 50.02, 53.6), (10.3, 18.4, 89.0, 97.2, 50.02, 55.84)], "cheeks": [(97.2, 55.0, 58.0), (98.2, 55.0, 60.9), (111.1, 63.4, 67.0)],
                "sign": (-10.0, 10.0, 58.4, 60.7), "chairs": 92.0, "mat": "plaster",
            },
        ],
        "rooms": [
            # The suites, all the way round.
            {"span": ("ring",), "D": (85.7, 104.0), "ceilD": 86.2, "z": (40.4, 47.4), "every": 14.4, "rows": 2, "step": 0.5, "mats": ("suiteWall", "suiteWall", "plaster"), "lights": 3, "lit": 5.0, "cove": 2.0},
            # The bar behind the left end.
            {"span": ("end", ("E", 37.8, 80.4), "left"), "D": (80.4, 96.0), "z": (_MIN_WALK, 37.0), "every": 25.2, "rows": 0, "mats": ("fascia", "woodDark", "plaster"), "ceil": "fascia", "lights": 4, "lit": 1.3},
        ],
        "strips": [
            # The wheelchairs' rows in front of the ways in.
            *({"span": ("at", st, h, *q), "mat": m, "pts": p} for st, h, q in _MIN_PLAT for m, p in (("plaster", [(_min_low(17), 25.0), (_min_low(17), _MIN_WALK + 0.5), (_min_low(17) + 0.4, _MIN_WALK + 0.5)]), ("slab", [(_min_low(17) + 0.4, _MIN_WALK), (_min_low(19) + 0.02, _MIN_WALK)]))),
            # Behind the last rows: the wall up to the suites, their front
            # beam, the bright line over it.
            {"span": ("ring",), "mat": "slab", "n": 3, "pts": [(84.6, 32.6), (84.6, 38.0), (85.7, 38.0)], "gaps": [*(("at", (st[0], st[1], 84.6), h, *q) for st, h, q in _MIN_GATES), ("end", ("E", 47.8, 84.6), "left"), ("side", ("S", 12.4, 84.6), "near")]},
            {"span": ("ring",), "mat": "slab", "pts": [(85.7, 38.0), (85.7, 40.0)]},
            {"span": ("ring",), "mat": "column", "pts": [(85.7, 40.0), (85.7, 40.7), (86.0, 40.7), (86.0, 40.4)]},
            # The ribbon board.
            {"span": ("ring",), "mat": "fascia", "pts": [(86.2, 47.4), (85.1, 47.4), (85.1, 47.9)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(85.1, 47.9), (85.1, 50.1)]},
            {"span": ("ring",), "mat": "slab", "pts": [(85.1, 50.1), (88.9, 50.0)]},
            # The cameras' platform over the near side's middle rows.
            {"span": _MIN_CAMS, "mat": "slab", "pts": [(73.5, 27.9), (73.5, 36.6), (85.7, 36.6), (85.7, 38.0)], "rail": None},
            # The bar: its counter, its floor, the white beam over it.
            {"span": _MIN_BAR, "mat": "slab", "pts": [(_min_low(19), 27.9), (_min_low(19), _MIN_WALK), (80.4, _MIN_WALK)]},
            {"span": ("end", ("E", 37.8, 78.0), "left"), "mat": "woodLight", "pts": [(74.2, _MIN_WALK), (74.2, 32.6), (76.0, 32.6)], "gaps": [("end", ("E", 12.4, 78.0), "left")]},
            {"span": _MIN_BAR, "mat": "plaster", "pts": [(80.4, 37.0), (80.4, 38.2), (85.7, 38.2)]},
            {"span": ("end", ("E", 12.4, 78.0), "left"), "mat": "plaster", "pts": [(_min_low(17), 25.0), (_min_low(17), _MIN_WALK + 0.5), (_min_low(17) + 0.4, _MIN_WALK + 0.5), (_min_low(17) + 0.4, _MIN_WALK), (_min_low(19), _MIN_WALK)]},
            *({"span": sp, "mat": "plaster", "pts": [(76.2, _MIN_WALK), (76.2, 38.2), (80.4, 38.2)]} for sp in (("from", "nl", ("E", 47.8, 78.0), "nl", ("E", 37.8, 78.0)), ("from", "fl", ("E", 37.8, 78.0), "fl", ("E", 47.8, 78.0)))),
            # Behind the upper deck: its pale panels, the dark over them.
            *(
                {"span": ("ring",), "mat": m, "pts": [(_MIN_BACK, a), (_MIN_BACK, b)], "gaps": [("at", s, 1.6) for s in _MIN_POSTS] + ([_MIN_PRESS] if m == "panel" else [])}
                for m, a, b in (("panel", _min_upz(21), 103.0), ("panel", 103.0, 114.5), ("fascia", 114.5, 128.0))
            ),
            # The press's window along the far side, set forward: under it,
            # its sill, the head over it, its roof; the panel up behind.
            *(
                {"span": _MIN_PRESS, "mat": m, "pts": p}
                for m, p in (("panel", [(_min_up(19), _min_upz(18)), (_min_up(19), 91.4)]), ("plaster", [(_min_up(19), 91.4), (_min_up(19), 94.2), (_min_up(19) + 0.6, 94.2)]), ("plaster", [(_min_up(19) + 0.6, 99.2), (_min_up(19), 99.2), (_min_up(19), 101.6), (147.0, 101.6)]), ("panel", [(147.0, 101.6), (147.0, 114.5)]))
            ),
        ],
        "walls": [
            {"at": ("S", 12.4, 78.0), "only": ("nl", "nr"), "mat": "slab", "pts": [(73.5, 27.0), (85.7, 33.0), (85.7, 36.6), (73.5, 36.6)]},
            {"at": ("E", 37.8, 78.0), "only": ("fl", "nl"), "mat": "plaster", "pts": [(76.2, _MIN_WALK), (80.4, _MIN_WALK), (80.4, 38.2), (76.2, 38.2)]},
        ],
        "posts": [
            {"at": _MIN_POSTS, "D": _MIN_BACK - 0.5, "z": (_min_upz(20), 114.5), "half": (1.6, 0.9), "mat": "plaster"},
        ],
        "slants": [],
        # (The low black wall behind the right basket's chairs.)
        "boxes": [{"x": (112.7, 113.0), "y": (y - 10.6, y + 10.6), "z": (0.0, 2.8), "mat": "fascia"} for y in (7.4, 42.6)],
        "blocks": [
            # The stands on wheels and the chairs behind each basket: the
            # left one's sides come round its corners, the right one's stop
            # at the ways off the floor there.
            *_MIN_FLOOR(1, 180, {"front": [(0.0, 0.0), (15.0, 0.0), (46.0, -31.0)], "back": [(0.0, 30.47), (27.6, 30.47), (58.0, 0.0)], "edge": [(0, 22.0), (2, 28.0), (11, 38.0)]}, ({"at": [(0, 8.2)], "way": 1}, {"at": [(0, 13.3)], "way": -1})),
            *_MIN_FLOOR(-1, 0, {"front": [(0.0, 0.0), (15.0, 0.0), (46.0, -31.0)], "back": [(0.0, 30.47), (27.6, 30.47), (58.0, 0.0)], "edge": [(0, 15.0), (1, 27.0), (2, 35.0), (11, 46.0)]}),
            # Three rows on low steps along each side.
            *({"at": (47.0, 25.0 + s * 37.6), "face": f, "w": 118.0, "rows": 3, "pitch": 2.7, "z0": 0.5, "rise": 0.5, "aisles": (-44.7, -14.8, 14.8, 44.7), "aisleW": 3.8, "mats": ("cream", "riserL")} for s, f in ((1, 270), (-1, 90))),
        ],
    },
}


ARENAS["minnesota"] = MINNESOTA


# INDIANA - Gainbridge Fieldhouse (opened November 1999, made over 2020-22):
# an octagon, one long flat across each corner, under a barrel roof whose
# green trusses run the length of the court and come down on piers in the
# ends' upper rows; tall windows over the last rows along both sides. Off 61
# seat views (their plan and heights agree with the maker's 1,000 ft of ribbon
# board and with two photos solved from the court's lines), the left end's
# terraces, the floor and the board off the photos (they are newer),
# 2026-12-23.
_IND_FACETS = [(60.9, 43.9), (76.9, 27.9)]
_IND_B = [_facet_c(_IND_FACETS, 10.0, i) for i in range(2)]
_IND_0, _IND_1 = C(_IND_B[0]), C(_IND_B[1])  # a corner's two bends: a side's end, an end's
_IND_LOW = {"front": 18.9, "rd": 2.88, "rows": 16, "z0": 1.8, "rises": [(1, 0.72), (6, 0.83), (11, 0.95)]}
_IND_MID = {"front": 64.9, "rd": 2.93, "rows": 12, "z0": 29.4, "rise": (1.075, 0.0)}
_IND_UP = {"front": 103.8, "rd": 2.936, "rows": 22, "z0": 62.1, "rise": (2.043, 0.0)}
_IND_MATS = ("slab", "riserL", "concreteL")
_IND_RING = ("from", "fl", _IND_1, "nl", _IND_1)  # all round but the left end
_IND_LEFT = ("from", "nl", _IND_1, "fl", _IND_1)
_IND_RIGHT = ("from", "fr", _IND_1, "nr", _IND_1)
_IND_BACK = _IND_UP["front"] + 22 * _IND_UP["rd"]
_IND_ENDB = _IND_UP["front"] + 11 * _IND_UP["rd"]


def _ind_b(i, ft, D):
    # So many feet from bend i toward the side, at D.
    return ("C", _IND_B[i], D, ft)


def _ind_z(dk, r):
    # Row r's tread.
    if "rise" in dk:
        return dk["z0"] + r * dk["rise"][0]
    return dk["z0"] + sum([h for r0, h in dk["rises"] if r0 <= j][-1] for j in range(1, r + 1))


def _ind_low():
    f, back = 18.9, 18.9 + 16 * 2.88
    way = {"door": 7.2, "sign": 2.0, "signMat": "ribbon", "lip": 0.5, "stairW": 3.4, "exit": False}
    return {
        "span": ("ring",), **_IND_LOW, "kind": "lower", "seatW": 1.75, "mats": _IND_MATS, "wall": "riserL", "accent": "panel", "wayMat": "panel", "lip": 0.2,
        "aisles": [
            {"at": S(18.8), "rows": (0, 4)}, {"at": S(18.8), "rows": (8, 16)},
            {"at": S(66.5), "rows": (8, 16), "only": ("fr", "nr")},
            {"at": [(f, _ind_b(0, 2.6, f)), (back, _ind_b(0, 2.6, back))], "rows": (0, 16), "only": ("fl", "nl")},
            {"at": [(f, _ind_b(0, 2.6, f)), (back, _ind_b(0, 2.6, back))], "rows": (0, 9), "only": ("fr", "nr")},
            {"at": E(18.5), "only": ("fr", "nr")},
            {"at": E(0), "only": ("fl", "nl")},
            {"at": [(f, _ind_b(1, -2.6, f)), (back, _ind_b(1, -2.6, back))], "only": ("fl", "nl")},
            {"at": F(13.0, 50.0), "rows": (4, 16), "only": ("fr", "nr")}, {"at": F(-10.6, 50.0), "rows": (5, 16), "only": ("fr", "nr")},
        ],
        "ways": [
            {"at": [S(18.8)], "w": 5.0, "rows": (4, 8), **way},
            # The big one at the right of each side, open from the floor.
            {"at": [S(49.3)], "w": 10.5, "rows": (0, 8), "only": ("fr", "nr"), "foot": 0.05, **{**way, "door": 9.0, "stairs": (), "h0": 1.6, "h1": 2.0}},
            {"at": [E(0)], "w": 11.5, "rows": (0, 7), "only": ("fr", "nr"), "foot": 0.05, **{**way, "door": 8.6, "stairs": (), "h0": 1.6, "h1": 2.0}},
        ],
        "pens": [
            {"from": S(33.0), "to": S(43.7), "rows": (0, 2), "only": ("fr", "nr"), "wall": "panel", "z": 3.2, "lip": 0.5},
            # A dark platform in the right end's last rows.
            {"from": E(8.0), "to": E(0.0), "rows": (11, 16), "only": ("fr", "nr"), "wall": "riserL", "z": _ind_z(_IND_LOW, 12), "lip": 0.5},
        ],
        # The left corners, open to the floor: rows go on over the way in.
        "cuts": [
            {"q": "fl", "rows": (0, 7), "a": [(f, _IND_1), (39.1, F(-6.0, 39.1))], "b": [(f, _IND_0), (39.1, F(7.0, 39.1))], "open": 9.0},
            {"q": "nl", "rows": (0, 11), "a": [(f, _IND_0), (50.6, F(12.0, 50.6))], "b": [(f, _IND_1), (50.6, F(-7.0, 50.6))], "open": 11.4},
        ],
    }


def _ind_mid():
    way = {"door": 7.0, "sign": 1.4, "signMat": "panel", "lip": 0.6, "stairW": 3.2, "exit": True}
    return {
        "span": _IND_RING, **_IND_MID, "kind": "bal", "seatW": 1.75, "mats": _IND_MATS, "wall": "panel", "accent": "panel", "wayMat": "panel", "foot": 27.6, "lip": 0.5, "rail": 1.6,
        "aisles": [
            S(55.0), {"at": S(19.0), "only": ("fl", "fr")}, {"at": S(23.5), "only": ("nl", "nr")},
            {"at": S(73.0), "rows": (8, 12), "only": ("fr", "nr")},
            {"at": [(64.9, _ind_b(0, 2.6, 64.9)), (100.0, _ind_b(0, 2.6, 100.0))], "only": ("fl", "nl")},
            {"at": [(64.9, _ind_b(1, 3.0, 64.9)), (100.0, _ind_b(1, 3.0, 100.0))], "only": ("fl", "nl")},
            {"at": F(0, 80.0), "only": ("fl", "nl")},
            {"at": F(-1.4, 82.0), "rows": (9, 12), "only": ("fr", "nr")},
            {"at": [(64.9, _ind_b(1, 2.6, 64.9)), (100.0, _ind_b(1, 2.6, 100.0))], "only": ("fr", "nr")},
            {"at": E(17.3), "rows": (0, 10), "only": ("fr", "nr")},
        ],
        "ways": [
            {"at": [F(-1.4, 82.0)], "w": 7.0, "rows": (3, 9), "only": ("fr", "nr"), **way},
            {"at": [E(44.0)], "w": 7.0, "rows": (1, 8), "only": ("fr", "nr"), **way},
        ],
        "pens": [
            {"from": S(60.5), "to": S(86.0), "rows": (0, 8), "only": ("fr", "nr"), "wall": "riserL", "lip": 0.8},
            {"from": S(21.0), "to": S(0.0), "rows": (0, 6), "only": ("nl", "nr"), "wall": "panel", "lip": 0.8},
        ],
        "gaps": [("end", E(14.9), "right")],
        "late": [(("corner", F(-7.0, 68.0), F(9.0, 68.0), "fr", "nr"), 2)],
        "short": [(_IND_RIGHT, 10)],
    }


def _ind_up():
    f = _IND_UP["front"]
    way = {"door": 7.2, "sign": 1.2, "signMat": "panel", "lip": 0.6, "stairW": 3.4, "exit": True}
    pen = {"rows": (1, 4), "wall": "panel", "lip": 0.6}
    return {
        "span": ("ring",), **_IND_UP, "kind": "upper", "seatW": 1.75, "mats": _IND_MATS, "wall": "panel", "accent": "panel", "wayMat": "panel", "foot": 61.9, "lip": 0.4, "rail": 2.2,
        "aisles": [
            *({"at": s, "rows": (6, 22)} for s in (S(0), S(44.0), S(93.0))),
            {"at": F(0, 114.0), "rows": (6, 22)}, {"at": F(37.5, 114.0), "rows": (6, 22)}, {"at": F(-37.5, 114.0), "rows": (6, 22)},
            {"at": E(0), "rows": (6, 11)}, {"at": E(45.0), "rows": (6, 11)},
            {"at": [(f, _ind_b(0, -2.6, f)), (_IND_BACK, _ind_b(0, -2.6, _IND_BACK))], "rows": (6, 22)},
        ],
        "ways": [
            {"at": [S(0), S(44.0), S(93.0)], "w": 6.0, "rows": (1, 6), **way},
            {"at": [E(0), E(45.0)], "w": 6.0, "rows": (1, 6), **way},
            {"at": [F(0, 114.0), F(37.5, 114.0), F(-37.5, 114.0)], "w": 6.0, "rows": (1, 6), **way},
        ],
        "pens": [
            {"from": S(6.5), "to": S(37.5), "only": ("fl", "nl", "nr"), **pen},
            {"from": E(6.5), "to": E(38.5), **pen},
            {"from": F(7.0, 111.0), "to": F(30.5, 111.0), "only": ("fl", "nl", "nr"), **pen},
            {"from": F(-30.5, 111.0), "to": F(-7.0, 111.0), "only": ("fl", "fr", "nr"), **pen},
        ],
        # A straight wall across each corner cuts its last rows, the ends' stop
        # under the roof.
        "short": [
            (("from", "fr", _IND_1, "nr", _IND_1), 11), (("from", "nl", _IND_1, "fl", _IND_1), 11),
            (("corner", S(70.0), _IND_0, "nl"), 20),
        ],
        "cuts": [
            {"q": q, "rows": (11, 22), **dict(zip(("a", "b") if q in ("fr", "nl") else ("b", "a"), ([(D, F(_ind_wall(D), D)) for D in (_IND_ENDB, 163.3, _IND_BACK)], [(_IND_ENDB, _IND_1), (_IND_BACK, _IND_1)])))}
            for q in QUARTERS_
        ],
    }


def _ind_wall(D):
    # Where the wall across a corner is, so far out: feet along its flat.
    return min(-57.3 + (D - 135.7) * 4.84, 68.0)


def _ind_corner_walls():
    out = []
    n = 9
    for q in QUARTERS_:
        for i in range(n):
            Da, Db = (135.7 + 27.6 * t / n for t in (i, i + 1))
            row = lambda D: _ind_z(_IND_UP, (D - _IND_UP["front"]) / _IND_UP["rd"])
            # (The roof over it, there.)
            up = lambda D: 158.0 - 70.0 * ((192.0 - (D - 135.7) / 27.6 * 75.0) / 190.0) ** 2
            for m, z in (("plaster", lambda D: (row(D) - 3.0, row(D) + 6.0)), ("black", lambda D: (row(D) + 6.0, up(D)))):
                a, b = z(Da), z(Db)
                if m == "black" and b[1] - b[0] < 0.5:
                    continue
                out.append({"from": (F(_ind_wall(Da), Da), Da), "to": (F(_ind_wall(Db), Db), Db), "z": ((a[0], max(a)), (b[0], max(b))), "mat": m, "only": (q,)})
    return out


def _ind_tunnels():
    """The two ways out to the floor at the left corners: their walls, on in
    under the rows, what's lit at their ends."""
    f = 18.9
    out = {"slants": [], "strips": []}
    for q, D, e, s, h in (("fl", 39.1, -6.0, 7.0, 9.0), ("nl", 50.6, -7.0, 12.0, 11.4)):
        n = 3
        for st0, v in ((_IND_1, e), (_IND_0, s)):
            for i in range(n):
                # (Along the cut's line, up with the rows beside it.)
                half = 0.4142 * (f - 18.9) + 11.3
                w = lambda t: (-half if v == e else half) + (v - (-half if v == e else half)) * t
                Da, Db = f + (D - f) * i / n, f + (D - f) * (i + 1) / n
                r = lambda D_: _ind_z(_IND_LOW, int((D_ - f) / 2.88 + 0.01)) + 1.6
                out["slants"].append({"from": (F(w(i / n), Da), Da), "to": (F(w((i + 1) / n), Db), Db), "z": ((0.0, r(Da)), (0.0, r(Db - 0.1))), "mat": "panel", "rail": 2.4, "only": (q,)})
            out["slants"].append({"from": (F(v, D), D), "to": (F(v, D + 22.0), D + 22.0), "z": (0.0, h), "mat": "tunnelWall", "only": (q,)})
        sp = ("corner", F(e, D), F(s, D), q)
        out["strips"] += [
            {"span": ("corner", _IND_1, _IND_0, q), "mat": "tunnelFloor", "pts": [(f, 0.02), (D, 0.02)]},
            {"span": sp, "mat": "tunnelFloor", "pts": [(D, 0.02), (D + 22.0, 0.02)]},
            {"span": sp, "mat": "suiteCeil", "pts": [(D, h), (D + 22.0, h)]},
            {"span": sp, "mat": "tunnelWall", "pts": [(D + 22.0, 0.0), (D + 22.0, h)]},
        ]
    return out


_IND_T = _ind_tunnels()
_IND_TIERS = [(92.0, 43.7), (98.0, 47.4), (104.0, 51.9)]  # the left end's table boxes: where each is, how high


def _ind_left():
    """The left end over the lower suites: three rows, a standing terrace, the
    bar behind it; over that the table boxes, step by step."""
    e = lambda a, D=80.0: ("end", E(a, D), "left")
    out = [
        {"span": _IND_LEFT, "mat": "slab", "pts": [(73.7, 31.2), (76.0, 31.2), (76.0, 33.4), (98.0, 33.4)]},
        {"span": _IND_LEFT, "mat": "panel", "pts": [(75.9, 31.0), (75.9, 33.6)]},
        {"span": _IND_LEFT, "mat": "slab", "pts": [(76.6, 33.4), (76.1, 33.4)], "rail": 3.4},
        # (A solid wall behind the near half's rows.)
        {"span": ("from", "nl", E(44.0, 74.0), "nl", E(2.0, 74.0)), "mat": "panel", "pts": [(73.9, 31.0), (73.9, 33.6), (74.4, 33.6), (74.4, 31.2)]},
        # The bar, its back wall lit, the slats beside it.
        {"span": _IND_LEFT, "mat": "cream", "pts": [(98.0, 33.4), (98.0, 41.6)]},
        {"span": _IND_LEFT, "mat": "cream", "pts": [(98.0, 41.6), (91.0, 41.6)]},
        {"span": _IND_LEFT, "mat": "concourse", "pts": [(97.9, 37.4), (97.9, 39.6)], "gaps": [("at", E(8.0, 98.0), 16.0, "fl")]},
        *(
            {"span": ("from", q, E(a, 90.0), q, E(b, 90.0)), "mat": m, "pts": p}
            for q, a, b in (("fl", 24.0, 50.0), ("nl", 52.0, 26.0))
            for m, p in (("panel", [(90.0, 33.4), (90.0, 36.8)]), ("counterTop", [(89.4, 36.8), (92.0, 36.8)]))
        ),
        {"span": ("from", "nl", E(5.0, 92.0), "fl", E(17.0, 92.0)), "mat": "boxFront", "pts": [(92.0, 33.4), (92.0, 41.6)]},
        # The boxes' slab.
        {"span": _IND_LEFT, "mat": "boxFront", "pts": [(91.4, 41.6), (91.4, 46.4), (92.0, 46.4), (92.0, 43.7)]},
        *({"span": e(54.0, D), "mat": "boxFront", "pts": [(D - 0.3, z0), (D - 0.3, z + 2.8), (D + 0.3, z + 2.8), (D + 0.3, z)], "gaps": [("at", E(v, D), 2.2, q) for q, v in (("fl", 38.0), ("fl", 12.0), ("nl", 12.0), ("nl", 38.0))]} for (_, z0), (D, z) in zip(_IND_TIERS, _IND_TIERS[1:])),
        {"span": _IND_LEFT, "mat": "slab", "pts": [(107.0, 51.9), (120.0, 51.9)]},
        {"span": _IND_LEFT, "mat": "suiteWall", "pts": [(120.0, 51.9), (120.0, 58.6)]},
        {"span": _IND_LEFT, "mat": "cream", "pts": [(120.0, 58.6), (102.0, 58.6)]},
    ]
    # Its stairs, each step's edge lit.
    for q, v in (("fl", 38.0), ("fl", 12.0), ("nl", 12.0), ("nl", 38.0)):
        for (_, za), (Db, zb) in zip(_IND_TIERS, _IND_TIERS[1:]):
            n = 5
            for i in range(n):
                D, z, dz = Db - 3.6 + 3.6 * i / n, za + (zb - za) * i / n, (zb - za) / n
                sp = ("at", E(v, Db), 2.0, q)
                out += [{"span": sp, "mat": "woodLight", "pts": [(D, z), (D, z + dz)]}, {"span": sp, "mat": "boxFront", "pts": [(D, z + dz), (D + 3.6 / n, z + dz)]}]
    return out


def _ind_floor():
    """The chairs on the floor: behind the baskets back to the fence, and two
    rows on steps along each side (the game's own are in front of them)."""
    mats = ("riserL", "riser")
    out = [
        {"at": (47.0, 59.2), "face": 270, "w": 108.0, "rows": 2, "pitch": 2.85, "z0": 0.9, "rise": 0.8, "aisles": (-18.8, 18.8), "aisleW": 3.6, "mats": mats},
        {"at": (47.0, -12.2), "face": 90, "w": 108.0, "rows": 2, "pitch": 2.7, "z0": 0.7, "rise": 0.7, "aisles": (-18.8, 18.8), "aisleW": 3.6, "mats": mats},
    ]
    for sg in (-1, 1):
        for y in (-15.4, 15.4):
            out.append({"at": (47.0 + sg * 59.4, 25.0 + y), "face": 0 if sg < 0 else 180, "w": 21.0, "rows": 4, "pitch": 2.9, "z0": 1.1, "rise": 0.3, "mats": mats})
    return out


def _ind_fence():
    """What stands along the front of the lower rows: a fence of gray panels
    along the sides and round the right end, open rails at the left's."""
    out = []
    for sp in (("fl", _IND_0, "fr", S(33.0)), ("fr", S(54.8), "fr", E(6.0)), ("nr", E(6.0), "nr", S(54.8)), ("nr", S(33.0), "nl", _IND_0)):
        sp = ("from", *sp)
        out += [
            {"span": sp, "mat": "steel", "pts": [(18.7, 1.7), (18.7, 4.5), (19.0, 4.5), (19.0, 1.9)]},
            {"span": sp, "mat": "riserL", "pts": [(18.66, 2.0), (18.66, 2.2)]},
        ]
    out.append({"span": ("end", E(27.9), "left"), "mat": "slab", "pts": [(19.0, 2.0), (18.9, 2.0)], "rail": 2.6})
    return out


INDIANA = {
    "SIDE_BACK": 18.9,
    "END_BACK": 29.9,
    "RC": 10.0,
    "FACETS": _IND_FACETS,
    "WALL": "plain",
    "SEAT": "#1b1c1f",
    "TRIM": "#002d62",
    "PLASTER": "#7d7972",
    "PANEL": "#8d8981",
    "COLUMN": "#857a6c",
    "SUITE_WALL": "#574f47",
    "BOX_FRONT": "#37383b",
    "BRICK": "#7d5a4a",
    "SLATS": "#6a5038",
    "WOOD_LIGHT": "#8f7152",
    "SLAB": "#5d5b57",
    "RISER_L": "#45443f",
    "STEPS": "#96928a",
    "CREAM": "#a89880",
    "GREEN": "#1f4a38",
    "STEEL": "#8b8a84",
    "CEIL": "#a9a79f",
    "ROOF_Z": 158.0,
    "ROOF_ARCH": (70.0, 0.0),
    "ROOF_WASH": 0.5,
    # Its trusses along the court, so far either side of the middle; the sails
    # between the purlins, out to `sails` from it and none over the board
    # (`open`: along, across); the windows (half as wide, how far out, their
    # sills).
    "VAULT": {"at": (22.7, 68.0, 113.5, 159.0), "depth": 10.5, "bay": 12.4, "sails": 124.0, "open": (24.8, 22.7), "end": 197.0, "feet": 178.0, "window": (112.0, 197.0, 108.4)},
    "CATWALK": [(-53.0, 147.0, -36.0, 86.0), (-53.0, 147.0, -87.0, 137.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 114.0,
    "CATWALK_MAT": "boxFront",
    "SPEAKERS": False,
    # The brick over the right end's rows, lit from up under its trusses.
    "WASHES": [((170.0, y, 98.0), (199.4, y, 43.0), (34.0, 3.0), 30000.0) for y in (-14.0, 64.0)],
    # Titles along the far side, the retired numbers along the near one.
    "BANNERS_BACK": 93.1,
    "BANNERS_Z": 108.4,
    "BANNERS_NEAR": True,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 64.6, "ribbons": [(25.6, 28.2), (59.2, 61.9)], "upper": (103.8, 61.9), "top": (_IND_BACK, _ind_z(_IND_UP, 21))},
        "bends": True,
        "aisleW": 4.0,
        "decks": [
            _ind_low(),
            _ind_mid(),
            _ind_up(),
            # One more row on the wall behind the sides' and the corners' middle deck.
            {"span": ("from", "fl", _IND_1, "fr", _IND_1), "front": 100.06, "rows": 1, "rd": 2.4, "z0": 45.4, "rise": (1.0, 0.0), "kind": "bal", "seatW": 1.75, "mats": _IND_MATS, "wall": "plaster", "foot": 41.0, "lip": 0.6, "handrails": False},
            {"span": ("from", "nr", _IND_1, "nl", _IND_1), "front": 100.06, "rows": 1, "rd": 2.4, "z0": 45.4, "rise": (1.0, 0.0), "kind": "bal", "seatW": 1.75, "mats": _IND_MATS, "wall": "plaster", "foot": 41.0, "lip": 0.6, "handrails": False},
            # The left end's rows, its table boxes' chairs.
            {"span": ("end", E(46.0, 70.0), "left"), "front": 64.9, "rows": 3, "rd": 2.93, "z0": 28.6, "rise": (0.9, 0.0), "kind": "bal", "seatW": 1.75, "mats": _IND_MATS, "wall": "panel", "foot": 27.6, "lip": 0.5, "rail": 1.8, "aisles": [E(2.0), E(30.0)], "handrails": False},
            {"span": ("end", E(53.0, 95.0), "left"), "front": 92.0, "rows": 3, "rd": 6.0, "z0": 43.7, "rises": [(1, 3.7), (2, 4.5)], "kind": "bal", "seatW": 2.1, "mats": ("slab", "boxFront", "slab"), "wall": "boxFront", "foot": 41.6, "gaps": [("at", E(v, 98.0), 2.2) for v in (12.0, 38.0)], "handrails": False},
        ],
        "rooms": [
            # The lower suites, open boxes of tables all the way round.
            {"span": ("ring",), "D": (65.6, 82.0), "z": (17.6, 25.2), "every": 14.0, "rows": 1, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 2, "lit": 0.6, "ceilD": 65.4},
            # The upper ones: over the sides and the corners, over the right end.
            *({"span": sp, "D": (103.0, 119.0), "z": (50.0, 58.6), "every": 13.0, "rows": 1, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 2, "lit": 1.0, "ceilD": 102.6} for sp in (("from", "fl", _IND_1, "fr", _IND_1), ("from", "nr", _IND_1, "nl", _IND_1))),
            {"span": _IND_RIGHT, "D": (98.6, 114.0), "z": (49.6, 58.6), "every": 10.2, "rows": 1, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 2, "lit": 1.0, "ceilD": 102.6},
        ],
        "strips": [
            # The lower suites' front, the slab over them and its boards.
            {"span": ("ring",), "mat": "panel", "pts": [(65.0, 14.0), (65.0, 19.1), (65.5, 19.1), (65.5, 17.0)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(64.6, 25.6), (64.6, 28.2)]},
            {"span": ("ring",), "mat": "panel", "pts": [(64.6, 28.2), (64.6, 28.5), (65.1, 28.5)]},
            {"span": ("ring",), "mat": "panel", "pts": [(66.0, 25.2), (64.6, 25.3), (64.6, 25.6)]},
            # The upper suites' white front; the ribbon board over them.
            *({"span": sp, "mat": "panel", "pts": [(102.4, 45.4), (102.4, 52.4), (102.9, 52.4), (102.9, 49.4)]} for sp in (("from", "fl", _IND_1, "fr", _IND_1), ("from", "nr", _IND_1, "nl", _IND_1))),
            {"span": ("ring",), "mat": "ribbon", "pts": [(102.0, 59.2), (102.0, 61.9)]},
            {"span": ("ring",), "mat": "panel", "pts": [(103.8, 58.6), (102.0, 58.9), (102.0, 59.2)]},
            {"span": ("ring",), "mat": "slab", "pts": [(102.0, 61.9), (103.9, 61.9)]},
            # The right end: brick over its rows, the suites' white front.
            {"span": _IND_RIGHT, "mat": "slab", "pts": [(94.0, 40.0), (94.6, 40.0)]},
            {"span": _IND_RIGHT, "mat": "brick", "pts": [(94.4, 39.8), (94.4, 46.6)]},
            {"span": _IND_RIGHT, "mat": "panel", "pts": [(94.4, 46.6), (94.2, 46.6), (94.2, 48.6), (94.7, 48.6), (94.7, 47.0), (98.0, 47.0), (98.0, 51.8), (98.5, 51.8), (98.5, 49.2)]},
            # Its club's white front among the rows.
            {"span": ("end", E(14.5, 70.0), "right"), "mat": "slab", "pts": [(64.9, 29.4), (85.0, 29.4)], "rail": None},
            {"span": ("end", E(14.5, 70.0), "right"), "mat": "panel", "pts": [(64.9, 27.6), (64.9, 30.2), (65.4, 30.2), (65.4, 29.4)]},
            {"span": ("end", E(14.5, 70.0), "right"), "mat": "cream", "pts": [(85.0, 29.4), (85.0, 37.0)]},
            {"span": ("end", E(12.0, 70.0), "right"), "mat": "concourse", "pts": [(84.9, 30.4), (84.9, 36.4)]},
            {"span": ("end", E(14.5, 70.0), "right"), "mat": "trim", "pts": [(84.9, 37.0), (84.6, 37.0), (84.6, 39.0)]},
            {"span": ("end", E(13.6, 70.0), "right"), "mat": "panel", "pts": [(70.0, 29.4), (70.0, 32.2), (70.4, 32.2), (70.4, 29.4)]},
            {"span": ("end", E(14.9, 70.0), "right"), "mat": "panel", "pts": [(85.0, 39.0), (84.6, 39.0), (84.6, 42.8), (94.4, 42.8)]},
            # Behind the upper rows: the sills under the windows, the ends' wall.
            *({"span": ("side", S(117.0), s), "mat": "plaster", "pts": [(_IND_BACK, 104.8), (_IND_BACK, 107.6), (172.0, 107.6), (172.0, 108.6)]} for s in ("far", "near")),
            *({"span": sp, "mat": "plaster", "pts": [(_IND_ENDB, _ind_z(_IND_UP, 10)), (_IND_ENDB, 89.0)]} for sp in (_IND_LEFT, _IND_RIGHT)),
            *_ind_left(),
            *_ind_fence(),
            *_IND_T["strips"],
        ],
        "walls": [
            *({"at": E(v, 80.0), "only": ("fr", "nr"), "mat": "panel", "pts": [(65.0, 27.6), (94.4, 27.6), (94.4, 42.8), (84.6, 42.8), (66.0, 32.6), (65.0, 32.0)]} for v in (14.5, 14.9)),
            # Where the middle deck ends at the left, and the brick at the right.
            {"at": _ind_b(1, 0.2, 80.0), "only": ("fl", "nl"), "mat": "panel", "pts": [(64.9, 27.6), (102.4, 27.6), (102.4, 49.4), (64.9, 32.4)]},
            {"at": _ind_b(1, -0.2, 80.0), "only": ("fl", "nl"), "mat": "plaster", "pts": [(64.9, 27.6), (102.4, 27.6), (102.4, 49.4), (64.9, 32.4)]},
            {"at": _IND_1, "only": ("fl", "nl"), "mat": "panel", "pts": [(102.4, 45.4), (120.0, 45.4), (120.0, 58.7), (102.4, 58.7)]},
            {"at": _IND_1, "only": ("fr", "nr"), "mat": "suiteWall", "pts": [(94.2, 46.0), (120.0, 46.0), (120.0, 58.7), (102.0, 58.7), (102.0, 52.4), (98.0, 51.8), (94.2, 48.6)]},
        ],
        "slants": [*_ind_corner_walls(), *_IND_T["slants"]],
        "lamps": [
            # The left end's bar, the table boxes over it; the right end's club.
            {"at": [E(9.0), E(26.0), E(43.0)], "D": 95.0, "z": 41.2, "lit": 4.0, "only": ("fl", "nl")},
            {"at": [E(14.0), E(40.0)], "D": 112.0, "z": 58.2, "lit": 2.0, "only": ("fl", "nl")},
            {"at": [E(7.0)], "D": 82.0, "z": 37.4, "lit": 4.0, "only": ("fr", "nr")},
        ],
        "posts": [
            {"at": [E(v, 91.5)], "D": 91.5, "z": (33.4, 41.6), "half": (0.36, 0.3), "mat": "slats", "only": (q,)}
            for q, v in [*(("nl", 0.7 + 1.4 * i) for i in range(3)), *(("fl", 0.7 + 1.4 * i) for i in range(12))]
        ] + [{"at": [_IND_0, _IND_1], "D": 66.2, "z": (17.0, 25.6), "half": (2.6, 1.0), "mat": "panel"}],
        "blocks": _ind_floor(),
        "boxes": [
            # The piers the trusses come down on, in the ends' upper rows.
            *(
                {"mat": "boxFront", "x": tuple(sorted((47.0 + s * a, 47.0 + s * b))), "y": (25.0 + y - 3.9, 25.0 + y + 3.9), "z": (62.0, z)}
                for s in (-1, 1)
                for y in (-68.0, -22.7, 22.7, 68.0)
                for a, b, z in ((176.8, 184.5, 84.6), (184.5, 193.8, 86.6))
            ),
        ],
    },
}
ARENAS["indiana"] = INDIANA


# STATE FARM ARENA (Atlanta; Philips Arena till 2018, its seats and suites
# rebuilt that year). Measured from the arena's own seat tour (a look round
# from every section's seats): 164 of its seats put right on the court's
# painted lines, then every deck, tower, board and roof beam from two seats or
# more; real game photos for its lights and what has changed since.
#   One bowl of black seats all the way round, 22 rows along the sides and 18
# on a wall behind the baskets, a stand on the floor before the right end's, a
# club sunk between two small ones before the left's. Over it nothing is the
# same twice: far, four wide rows of lounge seats under the upper deck; near,
# two floors of suites and a small deck under a wooden canopy; left, a club's
# tables in tiers; right, nine rows of seats. A tower with a screen in each far
# corner, wide screens over the near corners' suites.
_ATL_BOW = [(S(0), 0.0), (S(50), 0.0), (C(84), 1.3), (C(77), 3.7), (C(70), 6.3), (C(63), 8.7), (C(57), 10.3), (C(50), 11.5), (C(40), 11.5), (C(0), 11.5)]
_ATL_ENDBOW = [(E(0), 0.0), (C(8), 1.0), (C(16), 2.0), (C(90), 2.0)]
_ATL_MATS = ("tread", "riser", "concreteL")
_ATL_ROW = {"seatW": 1.625, "mats": _ATL_MATS, "accent": "slab", "endMat": "tunnelWall"}
_ATL_FAR = ("side", C(58), "far")  # the far side's upper deck
_ATL_FARMID = ("side", C(53), "far")  # its lounge, from tower to tower
_ATL_NEAR = ("side", C(75.5), "near")  # the near side's upper deck
_ATL_SUITES = ("side", C(45), "near")
_ATL_END = C(38.5)
_ATL_LIP = ("corner", C(47), C(29))


def _atl_low(r):
    # The sides' row r's floor (0 the first).
    return 2.15 + 0.86 * min(r, 4) + 1.0 * max(0, r - 4)


def _atl_slab(sp, D, z0, z1, back, bow=None, foot=0.0, under="fascia"):
    # A deck's front: a ribbon board along it, dark over it, its underside
    # back from there.
    b = {"bow": bow} if bow else {}
    return [
        *([{"span": sp, "mat": under, "pts": [(back, z0 - foot), (D + 0.3, z0 - foot), (D, z0)], **b}] if back else []),
        {"span": sp, "mat": "ribbon", "pts": [(D, z0), (D, z1)], **b},
        {"span": sp, "mat": "fascia", "pts": [(D, z1), (D, z1 + 0.5), (D + 0.5, z1 + 0.5), (D + 0.5, z1 - 1.0)], **b},
    ]


def _atl_trusses():
    # The deep trusses across each end, over the front of its hung floor: dark
    # sheets behind them, a pale band along those's top.
    out, box = [], []
    for x, s in ((-87.0, 1), (181.0, -1)):
        ys = [-125.0 + 15.0 * i for i in range(21)]
        for a, b in zip(ys[::2], ys[2::2]):
            for mat, z0, z1 in (("trim", 92.0, 107.0), ("plaster", 107.0, 117.0)):
                out.append({"mat": mat, "pts": [(x - 2.5 * s, a, z0), (x - 2.5 * s, b, z0), (x - 2.5 * s, b, z1), (x - 2.5 * s, a, z1)], "out": (s, 0, 0)})
        for i, (a, b) in enumerate(zip(ys, ys[1:])):
            z0, z1 = (93.0, 119.0) if i % 2 else (119.0, 93.0)
            out.append({"mat": "steel", "pts": [(x, a, z0 - 0.6), (x, b, z1 - 0.6), (x, b, z1 + 0.6), (x, a, z0 + 0.6)], "out": (s, 0, 0)})
            box.append({"mat": "steel", "x": (x - 0.4, x + 0.4), "y": (a - 0.4, a + 0.4), "z": (92.0, 120.0)})
            box.append({"mat": "steel", "x": (x - 0.7, x + 0.7), "y": (a, b), "z": (91.2, 92.6)})
    return out, box


_ATL_TRUSS = _atl_trusses()

ATLANTA = {
    "SIDE_BACK": 19.0,
    "END_BACK": 44.0,
    "RC": 40.0,
    "WALL": "plain",
    "WALL_H": 0.0,
    "SEAT": "#17181b",
    "SEAT_UPPER": "#17181b",
    "SEAT_THIRD": "#77756f",
    "SLAB": "#4d4b49",
    "RISER_L": "#55524e",
    "STEPS": "#6b6863",
    "PLASTER": "#77746f",
    "PANEL": "#8d8a86",
    "COLUMN": "#6c6965",
    "SUITE_WALL": "#ada297",
    "CREAM": "#d6cdbf",
    "TAN_EDGE": "#b6b7b7",
    "TRIM": "#26282d",
    "WOOD": "#62483a",
    "WOOD_DARK": "#35261e",
    "WOOD_LIGHT": "#9c7a58",
    "GOLD": "#c4a660",
    "STEEL": "#26272b",
    "CEIL": "#3a3734",
    "ROOF_Z": 134.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 45.0,
    "TRUSS_RUN": (-87.0, 181.0),
    "FLOOR_RING": True,
    # (The canopy's own light, up from the front of the rows under it.)
    "WASHES": [((47.0 + x, 25.0 + 118.0, 62.0), (47.0 + x, 25.0 + 124.0, 91.0), (30.0, 5.0), 3500.0) for x in (-52.0, -17.5, 17.5, 52.0)],
    "BANNERS_END": 181.0,
    "BANNERS_END_Z": 92.0,
    "DECKS": {
        "at": {"ribbon": 86.5, "ribbons": [(53.5, 55.7), (33.0, 35.2)], "upper": (97.2, 54.7), "top": (139.0, 84.0)},
        "bends": True,
        "aisleW": 3.4,
        "railMat": "tanEdge",
        "decks": [
            # The lower bowl along the sides, round to the way out at each
            # corner; the narrow ones by the middle.
            {
                "span": ("side", C(48.6)), **_ATL_ROW, "front": 20.9, "rd": 2.68, "rows": 22, "z0": 2.15, "rises": [(1, 0.86), (5, 1.0)], "rise": (1.0, 0.0), "kind": "lower",
                "wall": "slab", "lip": 0.0, "edge": [(20.9, C(48.6))],
                "aisles": [S(16.6), S(50.2), C(66.5)],
                "late": [(("corner", C(63.8), C(48.6)), 2)],
                "ways": [
                    {"at": [S(21.6)], "w": 5.2, "rows": (0, 7), "foot": 0.05, "door": 7.0, "sign": 1.0, "signMat": "fascia", "lip": 0.6, "h0": 0.3, "h1": 0.4, "rail": 3.0, "stairs": (1,), "stairW": 3.2, "exit": False},
                    {"at": [C(52.2)], "w": 7.4, "rows": (2, 9), "foot": 0.05, "door": 8.0, "sign": 1.0, "signMat": "fascia", "lip": 0.6, "h0": 0.3, "h1": 0.4, "rail": 3.0, "stairs": (), "exit": False},
                ],
            },
            # Behind the baskets, up on their wall.
            {
                "span": ("end", C(48.6)), **_ATL_ROW, "front": 30.5, "rd": 2.73, "rows": 18, "z0": 8.3, "rises": [(1, 0.78), (6, 0.82)], "rise": (1.0, 0.0), "kind": "lower",
                "wall": "slab", "lip": 0.3, "rail": 2.8, "edge": [(30.5, C(48.6))], "ends": [(0.0, "slab", 2.6)],
                "aisles": [E(0), C(25.0), C(46.4)],
            },
            # The far side's lounge: four rows, wide apart.
            {
                "span": _ATL_FARMID, **{**_ATL_ROW, "seatW": 2.6}, "front": 80.3, "rd": 3.5, "rows": 4, "z0": 33.3, "rise": (1.63, 0.0), "kind": "third",
                "wall": None, "aisles": [S(27), C(84)], "handrails": False,
            },
            # Its upper deck, and the steeper one behind its walk.
            {
                "span": _ATL_FAR, **_ATL_ROW, "bow": _ATL_BOW, "front": 97.2, "rd": 2.68, "rows": 10, "z0": 54.7, "rise": (1.87, 0.0), "kind": "upper",
                "wall": None, "aisles": [S(0), S(36.3), C(84), C(72)], "edge": [(97.2, C(57.5)), (139.0, C(61.5))],
            },
            {
                "span": _ATL_FAR, **_ATL_ROW, "bow": _ATL_BOW, "front": 126.0, "rd": 2.6, "rows": 5, "z0": 75.9, "rise": (2.05, 0.0), "kind": "upper", "foot": 71.5,
                "wall": "riserL", "aisles": [S(0), S(36.3), C(84), C(72)], "edge": [(97.2, C(57.5)), (139.0, C(61.5))], "handrails": False,
                "ways": [{"at": [S(18), S(54), C(77.5)], "w": 7.0, "rows": (0, 2), "foot": 71.5, "door": 6.6, "sign": 0.6, "signMat": "fascia", "lip": 0.4, "h0": 0.8, "h1": 0.8, "stairs": (-1, 1), "stairW": 2.8, "exit": False}],
            },
            # The near side's, under the canopy.
            {
                "span": _ATL_NEAR, **_ATL_ROW, "bow": _ATL_BOW, "front": 88.5, "rd": 2.7, "rows": 11, "z0": 56.3, "rise": (1.86, 0.0), "kind": "upper",
                "wall": None, "aisles": [S(15), S(51)], "edge": [(88.5, C(75.0)), (118.2, C(81.8))],
            },
            # The ends' upper decks, the left one a little higher and further
            # back.
            *(
                {
                    "span": ("end", _ATL_END, side), **_ATL_ROW, "bow": _ATL_ENDBOW, "front": D, "rd": 2.73, "rows": 12, "z0": z, "rise": (1.88, 0.0), "kind": "upper",
                    "wall": None, "aisles": [C(8.6), C(25.2)], "edge": [(D, _ATL_END), (D + 33, C(34.0))],
                }
                for side, D, z in (("right", 96.2, 49.2), ("left", 101.0, 51.3))
            ),
            # The right end's nine rows under it.
            {
                "span": ("end", C(39), "right"), **_ATL_ROW, "bow": _ATL_ENDBOW, "front": 82.5, "rd": 2.8, "rows": 9, "z0": 29.3, "rise": (1.475, 0.0), "kind": "upper",
                "wall": None, "aisles": [C(5.6), C(18.6), C(32.4)],
                "ways": [{"at": [C(12.0)], "w": 9.0, "rows": (1, 5), "foot": 29.3, "door": 6.2, "sign": 0.6, "signMat": "fascia", "lip": 0.4, "h0": 1.2, "h1": 2.0, "stairs": (), "exit": False}],
            },
            # The left end's club, its tables in tiers.
            {
                "span": ("end", C(40), "left"), **{**_ATL_ROW, "seatW": 2.4}, "front": 82.4, "rd": 5.1, "rows": 4, "z0": 29.9, "rise": (2.95, 0.0), "kind": "third",
                "wall": None, "aisles": [C(4.6), C(15.6), C(27.0)], "handrails": False,
            },
        ],
        "rooms": [
            # The concourse behind the lower bowl's walk, open to it all the
            # way round: warm lit walls between dark columns.
            *({"span": sp, "D": (90.0, 104.0), "z": (22.6, z), "every": 26.0, "rows": 0, "mats": ("cream", "cream", "black"), "postW": 2.2, "ceil": "cream", "lights": 4, "lamps": 3, "lit": lit, "cove": 0.2, "counter": False} for sp, z, lit in ((("side", C(45)), 32.3, 0.8), (("end", C(39.5), "left"), 28.6, 0.6), (("end", C(39.5), "right"), 27.8, 0.6))),
            # The suites' lower floor and its two rows out in front, the
            # upper one's.
            {"span": _ATL_SUITES, "D": (77.0, 101.0), "ceilD": 82.0, "z": (37.6, 44.4), "every": 12.2, "rows": 2, "step": 1.0, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.6, "lights": 2, "lit": 3.2, "kind": "third"},
            {"span": _ATL_SUITES, "D": (86.6, 104.0), "ceilD": 86.6, "z": (46.8, 53.4), "every": 13.6, "rows": 1, "step": 0.0, "mats": ("suiteWall", "suiteWall", "fascia"), "postW": 1.0, "lights": 3, "lit": 3.2, "kind": "third"},
            # The ones under the near corners' screens, and over them.
            {"span": ("corner", C(73), C(45.5), "nl", "nr"), "D": (92.0, 110.0), "z": (57.2, 64.4), "every": 13.6, "rows": 0, "mats": ("suiteWall", "suiteWall", "fascia"), "lights": 3, "lit": 2.8},
            {"span": ("corner", C(73), C(45.5), "nl", "nr"), "D": (97.5, 114.0), "z": (80.0, 89.6), "every": 17.0, "rows": 1, "mats": ("cream", "cream", "cream"), "postW": 1.6, "ceil": "cream", "lights": 3, "lit": 1.3, "counter": False},
            # The bars behind the far side's lounge and under the ends' decks.
            {"span": _ATL_FARMID, "D": (101.0, 120.0), "ceilD": 97.6, "z": (41.6, 52.8), "every": 27.0, "rows": 0, "mats": ("fascia", "wood", "column"), "ceil": "fascia", "lights": 4, "lamps": 2, "lit": 6.5},
            {"span": ("end", C(40), "left"), "D": (108.0, 126.0), "ceilD": 102.5, "z": (41.7, 50.6), "every": 27.0, "rows": 0, "mats": ("fascia", "wood", "column"), "ceil": "fascia", "lights": 4, "lamps": 2, "lit": 6.5},
            {"span": ("end", C(39), "right"), "D": (112.0, 130.0), "ceilD": 98.0, "z": (41.2, 48.6), "every": 27.0, "rows": 0, "mats": ("fascia", "wood", "column"), "ceil": "fascia", "lights": 3, "lit": 5.0},
            # The one behind the left end's last rows, gold in the dark.
            {"span": ("end", C(34), "left"), "D": (142.0, 160.0), "ceilD": 142.0, "z": (73.9, 90.0), "every": 24.0, "rows": 0, "mats": ("gold", "gold", "cream"), "ceil": "ceiling", "lights": 5, "lit": 1.5, "counter": False, "bow": _ATL_ENDBOW},
            # The far towers' top rooms, over their screens.
            {"span": ("corner", C(50.5), C(39.8), "fl", "fr"), "D": (100.0, 116.0), "z": (80.6, 88.2), "every": 24.0, "rows": 0, "mats": ("cream", "cream", None), "ceil": "cream", "lights": 6, "lit": 1.6, "counter": False},
        ],
        "strips": [
            # The walk behind the lower bowl, its rail of dark glass; the
            # corners' ribbon boards on it.
            {"span": ("ring",), "mat": "slab", "pts": [(79.8, 22.6), (101.0, 22.6)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(80.0, 21.4), (80.0, 25.4), (80.6, 25.4)], "gaps": [_ATL_LIP, ("side", S(14.4)), *(("at", s, 1.9, "fl", "fr", "nl", "nr") for s in (S(16.6), S(50.2), C(66.5), C(25), C(0)))], "rail": 1.7},
            {"span": ("side", S(14.4)), "mat": "black", "pts": [(80.0, 21.4), (80.0, 28.3), (80.6, 28.3), (80.6, 22.6)]},
            {"span": _ATL_LIP, "mat": "fascia", "pts": [(80.0, 21.4), (80.0, 25.6)]},
            {"span": _ATL_LIP, "mat": "ribbon", "pts": [(80.0, 25.6), (80.0, 28.4)]},
            {"span": _ATL_LIP, "mat": "fascia", "pts": [(80.0, 28.4), (80.6, 28.4), (80.6, 22.6)]},
            # The lounge's front and floor, the dark counter behind it.
            *_atl_slab(_ATL_FARMID, 79.2, 33.4, 35.6, 92.0, foot=0.6, under="cream"),
            {"span": _ATL_FARMID, "mat": "tread", "pts": [(79.7, 33.3), (80.3, 33.3)]},
            {"span": _ATL_FARMID, "mat": "fascia", "pts": [(94.3, 38.2), (94.3, 43.8), (95.6, 43.8), (95.6, 41.6)]},
            {"span": _ATL_FARMID, "mat": "slab", "pts": [(95.6, 41.6), (101.0, 41.6)]},
            *_atl_slab(_ATL_FAR, 96.6, 53.6, 55.8, 120.0, _ATL_BOW, 0.8),
            # Its walk between the two decks, the pale wall at the top.
            {"span": _ATL_FAR, "mat": "slab", "pts": [(124.0, 71.5), (126.0, 71.5)], "bow": _ATL_BOW},
            {"span": _ATL_FAR, "mat": "slab", "pts": [(139.0, 84.1), (143.0, 84.1)], "bow": _ATL_BOW},
            {"span": ("side", C(61.5), "far"), "mat": "plaster", "pts": [(143.0, 84.1), (143.0, 94.0), (143.0, 104.0)], "bow": _ATL_BOW},
            {"span": ("side", C(61.5), "far"), "mat": "concrete", "pts": [(143.0, 104.0), (143.0, 120.0), (143.0, 134.0)], "bow": _ATL_BOW},
            # The suites' fronts.
            *_atl_slab(_ATL_SUITES, 75.6, 32.8, 35.0, 92.0, foot=0.5, under="cream"),
            {"span": _ATL_SUITES, "mat": "slab", "pts": [(76.1, 35.5), (77.0, 35.6)]},
            {"span": _ATL_SUITES, "mat": "slab", "pts": [(82.0, 44.4), (85.0, 44.4), (85.0, 47.4), (85.6, 47.4), (86.6, 46.8)]},
            *_atl_slab(_ATL_SUITES, 86.3, 53.8, 55.9, 104.0, _ATL_BOW, 0.4),
            {"span": ("corner", C(75.0), C(45.5), "nl", "nr"), "mat": "slab", "pts": [(86.8, 56.3), (110.0, 56.3)]},
            # The canopy: wood over the front rows, pale behind it.
            {"span": ("side", C(70), "near"), "mat": "wood", "pts": [(84.9, 92.2), (98.8, 91.4), (112.7, 90.6)], "bow": _ATL_BOW, "spots": 12.0},
            {"span": ("side", C(70), "near"), "mat": "black", "pts": [(84.9, 92.2), (84.9, 95.0), (112.0, 97.0)], "bow": _ATL_BOW},
            {"span": ("side", C(80), "near"), "mat": "cream", "pts": [(112.7, 90.6), (120.0, 87.4), (128.0, 85.0)], "bow": _ATL_BOW, "spots": 24.0},
            {"span": ("side", C(81.8), "near"), "mat": "slab", "pts": [(118.2, 76.8), (136.0, 76.8)], "bow": _ATL_BOW},
            {"span": ("side", C(81.8), "near"), "mat": "plaster", "pts": [(136.0, 76.8), (136.0, 90.0)], "bow": _ATL_BOW},
            {"span": ("side", C(81.8), "near"), "mat": "cream", "pts": [(128.0, 85.0), (136.0, 86.0)], "bow": _ATL_BOW},
            # Behind it to the roof.
            {"span": ("side", C(45), "near"), "mat": "concrete", "pts": [(114.0, 89.6), (114.0, 112.0), (114.0, 134.0)], "n": 2, "bow": _ATL_BOW},
            # The left club's front, its tables' counters, the deck over it.
            {"span": ("end", C(40), "left"), "mat": "fascia", "pts": [(101.0, 29.0), (81.6, 29.0), (81.6, 32.4), (82.4, 32.4), (82.4, 29.9)]},
            *({"span": ("end", C(39.5), "left"), "mat": m, "pts": pts, "gaps": [("at", s, 1.9, "fl", "nl") for s in (C(4.6), C(15.6), C(27))]} for r in range(4) for m, pts in (("slab", [(83.4 + 5.1 * r, 29.9 + 2.95 * r), (83.4 + 5.1 * r, 32.7 + 2.95 * r)]), ("counterTop", [(83.4 + 5.1 * r, 32.7 + 2.95 * r), (85.4 + 5.1 * r, 32.7 + 2.95 * r)]))),
            {"span": ("end", C(40), "left"), "mat": "fascia", "pts": [(102.8, 38.7), (102.8, 44.4), (104.0, 44.4), (104.0, 41.7)]},
            {"span": ("end", C(40), "left"), "mat": "slab", "pts": [(104.0, 41.7), (108.0, 41.7)]},
            *_atl_slab(("end", _ATL_END, "left"), 100.4, 50.8, 53.0, 126.0, _ATL_ENDBOW, 0.2),
            # The right end's.
            {"span": ("end", C(39), "right"), "mat": "fascia", "pts": [(101.0, 28.0), (81.8, 28.0), (81.8, 30.6), (82.5, 30.6), (82.5, 29.3)], "bow": _ATL_ENDBOW, "rail": None},
            {"span": ("end", C(39), "right"), "mat": "slab", "pts": [(107.7, 41.2), (114.0, 41.2)], "bow": _ATL_ENDBOW},
            *_atl_slab(("end", _ATL_END, "right"), 95.6, 48.8, 51.0, 130.0, _ATL_ENDBOW, 0.2),
            # Behind the ends' last rows: the left one's walk and the dark
            # floor hung over it, the right one's dark wall and its own.
            {"span": ("end", C(34), "left"), "mat": "slab", "pts": [(133.8, 73.9), (144.0, 73.9)], "bow": _ATL_ENDBOW},
            {"span": ("end", C(34), "right"), "mat": "slab", "pts": [(129.0, 71.8), (138.0, 71.8)], "bow": _ATL_ENDBOW},
            {"span": ("end", C(34), "right"), "mat": "trim", "pts": [(138.0, 71.8), (138.0, 82.0), (138.0, 92.0)], "bow": _ATL_ENDBOW},
        ],
        "posts": [
            # The columns under the ends' decks and the far side's.
            {"at": [C(5.6), C(18.6), C(32.4)], "only": ("fr", "nr"), "D": 104.0, "z": (39.0, 48.8), "half": (1.1, 1.1), "mat": "plaster"},
            # The lamps on the far side's top wall.
            {"at": [S(0), S(18), S(36.3), S(54), C(84), C(77.5), C(72), C(66)], "only": ("fl", "fr"), "D": 142.6, "z": (90.0, 95.6), "half": (0.5, 0.3), "mat": "cream", "bow": _ATL_BOW},
        ],
        "slants": [
            # The far towers: their wooden drum, their sides, the pale walls
            # that turn from them to the decks beside them.
            *({"from": (a, 91.0), "to": (b, 91.0), "mat": "woodDark", "z": (33.0, 40.0), "only": ("fl", "fr")} for a, b in ((C(53.5), C(49)), (C(49), C(44.5)), (C(44.5), C(40)))),
            *({"from": (a, 90.8), "to": (b, 90.8), "mat": "black", "z": (40.0, 40.6), "only": ("fl", "fr"), "rail": 2.6} for a, b in ((C(53.5), C(49)), (C(49), C(44.5)), (C(44.5), C(40)))),
            {"from": (C(53.5), 91.0), "to": (C(53.5), 101.0), "mat": "woodDark", "z": (22.6, 40.0), "only": ("fl", "fr")},
            {"from": (C(40), 91.0), "to": (C(40), 101.0), "mat": "woodDark", "z": (22.6, 40.0), "only": ("fl", "fr")},
            {"from": (C(39.3), 98.6), "to": (C(39.3), 116.0), "mat": "wood", "z": (40.0, 88.6), "only": ("fl", "fr")},
            {"from": (C(51.2), 98.6), "to": (C(51.2), 116.0), "mat": "plaster", "z": (40.0, 88.6), "only": ("fl", "fr")},
            {"from": (C(51.2), 101.0), "to": (C(39.3), 101.0), "mat": "black", "z": (40.0, 81.0), "only": ("fl", "fr")},
            {"from": (C(51.2), 104.0), "to": (C(57.6), 126.0), "mat": "plaster", "z": (40.0, 92.0), "only": ("fl", "fr")},
            {"from": (C(57.6), 126.0), "to": (C(61.5), 153.0), "mat": "plaster", "z": ((52.0, 92.0), (70.0, 104.0)), "only": ("fl", "fr")},
            {"from": (C(39.0), 100.0), "to": (C(33.6), 136.0), "mat": "plaster", "z": (40.0, 92.0), "only": ("fl", "fr")},
            # The near corners': the pale wall beside the end's decks, the
            # wood between the screen and the upper rows.
            {"from": (C(44.8), 82.0), "to": (C(39.2), 100.0), "mat": "plaster", "z": (22.6, 91.0), "only": ("nl", "nr")},
            {"from": (C(39.2), 100.0), "to": (C(33.6), 136.0), "mat": "plaster", "z": (22.6, 91.0), "only": ("nl", "nr")},
            {"from": (C(45.3), 82.0), "to": (C(45.3), 114.0), "mat": "wood", "z": (22.6, 91.0), "only": ("nl", "nr")},
            {"from": (C(73.2), 93.6), "to": (C(81.9), 121.0), "mat": "wood", "z": (56.0, 80.4), "only": ("nl", "nr")},
            {"from": (C(73.2), 97.8), "to": (C(45.6), 97.8), "mat": "black", "z": (64.4, 80.0), "only": ()},
        ],
        "panels": [
            *_ATL_TRUSS[0],
            # The wooden floor round the court's dark border, under the chairs.
            *({"mat": "woodLight", "pts": [(x0, y0, 0.03), (x1, y0, 0.03), (x1, y1, 0.03), (x0, y1, 0.03)], "out": (0, 0, 1)} for x0, x1, y0, y1 in ((-27.5, -11.0, -7.5, 57.5), (105.0, 119.5, -7.5, 57.5), (-27.5, 119.5, -19.0, -7.5), (-27.5, 119.5, 57.5, 69.0))),
            # The club's wooden floor, its dark walls.
            {"mat": "woodLight", "pts": [(-24.0, 8.5, 0.05), (-24.0, 41.5, 0.05), (-55.0, 32.0, 0.05), (-55.0, 18.0, 0.05)], "out": (0, 0, 1)},
            # The floors hung over the ends, dark, from the trusses the
            # banners are on to the walls behind.
            *({"mat": "ceiling", "pts": [(x0, a, 91.6), (x1, a, 94.0), (x1, b, 94.0), (x0, b, 91.6)]} for x0, x1 in ((-87.0, -124.0), (-124.0, -166.0), (181.0, 218.0), (218.0, 260.0)) for a, b in ((-100.0, -55.0), (-55.0, -15.0), (-15.0, 25.0), (25.0, 65.0), (65.0, 105.0), (105.0, 150.0))),
        ],
        "blocks": [
            # The stand on the floor behind the right basket; the left's two,
            # the club between them.
            {"at": (119.6, 25.0), "face": 180, "w": 65.0, "rows": 11, "pitch": 2.73, "z0": 2.0, "rise": 0.63, "aisles": (-26.0, 0.0, 26.0), "aisleW": 3.6, "mats": ("tread", "riser"), "stepMat": "concreteL", "seatW": 1.625, "kind": "lower", "within": 30.4, "side": "black", "rail": (2.8, "tanEdge", 21.0)},
            {"at": (-27.9, 25.0), "face": 0, "w": 61.0, "rows": 11, "pitch": 2.73, "z0": 2.0, "rise": 0.63, "aisles": (-26.0, 26.0), "aisleW": 3.6, "mats": ("tread", "riser"), "stepMat": "concreteL", "seatW": 1.625, "kind": "lower", "within": 30.4, "side": "slab", "rail": (2.8, "tanEdge", 22.0), "mid": [(0.0, 15.0), (30.0, 6.6)]},
            # The chairs on the floor.
            *({"at": (94.0 + 10.6, 25.0 + s * 17.0), "face": 180, "w": 25.0, "rows": 4, "pitch": 3.05, "z0": 0.02, "rise": 0.26} for s in (-1, 1)),
            {"at": (-10.6, 41.0), "face": 0, "w": 24.0, "rows": 4, "pitch": 3.05, "z0": 0.02, "rise": 0.26},
            {"at": (-10.6, 5.0), "face": 0, "w": 17.0, "rows": 4, "pitch": 3.05, "z0": 0.02, "rise": 0.26},
            *({"at": (47.0, 25.0 + s * 33.4), "face": f, "w": 118.0, "rows": 4 if s > 0 else 3, "pitch": 3.05, "z0": 0.02, "rise": 0.26, "aisles": (-19.0, 19.0), "aisleW": 3.6} for s, f in ((1, 270), (-1, 90))),
        ],
        "boxes": _ATL_TRUSS[1],
        "rounds": [{"at": (-38.5, 25.0), "r": 6.0, "z": (0.05, 3.3), "mat": "fascia", "top": [("tanEdge", 5.9), ("black", 4.9)]}],
    },
}
ARENAS["atlanta"] = ATLANTA


# DETROIT - Little Caesars Arena (2017; its seats black since 2024's red ones
# went). Its plan (2026-12-23) from the team's own seat tour's pictures, 300 of
# them each placed against the court's lines to an inch or two: every ring,
# row, aisle and way in measured between them. The scorer's table's side is
# the far one; the court's left end is the lounge's, its right one the open
# bars'.
#   Six flats to a quarter (FACETS), 18 degrees from each to the next, every
# row and ring behind keeping them. One lower bowl of 23 to 27 rows, black
# seats and pale steps, the rows behind the baskets starting up on a wall and
# coming level with the sides' at the fourteenth, a way out to the floor cut
# down through three of the corners; a lounge and a ring of suites open at
# their fronts, a ribbon board along them, five rows over those (the right
# end's corners' run on down to the board), another board, the upper deck; red
# walls behind and between all of it. Over the upper deck's front rows a long
# red gondola down each side, bent as the stands are; over the floor a flat
# ceiling of dark steel meshes, lit blue from above.
_DET_LOW = {"front": 17.9, "rd": 2.77}
_DET_SIDE = [(1, 1.207), (7, 1.307), (14, 1.375), (19, 1.43)]  # its rows' rises
_DET_END = [(1, 0.72), (7, 0.855)]
_DET_MATS = ("slab", "riserL", "concreteL")
_DET_SEAT = {"seatW": 1.8, "mats": _DET_MATS, "accent": "panel", "wayMat": "panel"}


def _det_low(r):
    # The lower bowl's row r's floor (0 the first).
    z = 0.7
    for i in range(1, r + 1):
        z += [h for r0, h in _DET_SIDE if r0 <= i][-1]
    return z


_det_at = lambda r: _DET_LOW["front"] + r * _DET_LOW["rd"]  # noqa: E731
_DET_UP = {"front": 101.75, "rd": 2.733, "z0": 68.6, "rise": 2.13}
_det_up = lambda r: _DET_UP["front"] + r * _DET_UP["rd"]  # noqa: E731
_det_upz = lambda r: _DET_UP["z0"] + r * _DET_UP["rise"]  # noqa: E731
_DET_MID = {"front": 92.0, "rd": 2.875}
_DET_VOM = {"door": 7.0, "h0": 1.6, "h1": 1.6, "sign": 0.8, "signMat": "panel", "lip": 0.6, "stairs": (-1, 1), "stairW": 2.8, "exit": False}


def _R(v, D):
    return ("R", v, D)


# Where the sides' lower rows end and the ends' start: beside the way out to
# the floor in three of the corners, down a wall in the far left one.
_DET_SEAM = [
    (_det_at(0), {"fr": ("P", 78.5, 42.7), "nr": ("P", 78.5, 42.7), "nl": ("P", 85.4, 39.0), "fl": ("P", 84.0, 41.3)}),
    (36.0, {"fr": ("P", 90.0, 57.6), "nr": ("P", 90.0, 57.6), "nl": ("P", 91.8, 55.2), "fl": ("P", 92.4, 56.4)}),
    (_det_at(14), {"fr": ("P", 103.3, 75.2), "nr": ("P", 103.3, 75.2), "nl": ("P", 99.8, 77.0), "fl": ("P", 102.6, 74.0)}),
]
_DET_CUT = ("P", 90.8, 36.0), ("P", 107.9, 56.8)  # the far side of the right end's ways out
_DET_NL = [(20.0, ("P", 99.0, 31.0)), (37.0, ("P", 111.0, 39.5))]
_DET_AISLE3 = {"line": [(79.1, 45.2), (99.2, 105.2)]}
_DET_AISLE4 = {"line": [(92.0, 36.0), (139.4, 87.1)]}
_DET_AISLE5 = {"line": [(103.0, 24.8), (166.5, 45.6)]}


def _det_fall(D):
    # The ends' first rows' floor, so far out.
    r = max(0.0, (D - _det_at(0)) / _DET_LOW["rd"])
    return 6.82 + sum((0.855 if i >= 6 else 0.72) * max(0.0, min(1.0, r - i)) for i in range(13))


# The gondolas' front, from the middle of the floor (the far one's; the near
# one's the same the other way round), and what one is built of.
_DET_GONDOLA = [(-131.0, 88.2), (-101.9, 97.5), (-84.6, 100.9), (-63.4, 103.4), (-44.2, 105.0), (-20.7, 106.2), (0.0, 106.6), (20.7, 106.2), (44.2, 105.0), (63.4, 103.4), (84.6, 100.9), (101.9, 97.5), (131.0, 88.2)]


def _det_gondola(s):
    line = [(47.0 + x, 25.0 + s * y) for x, y in _DET_GONDOLA]
    side = 1 if s > 0 else -1
    red, white = "boxFront", "tanEdge"
    shape = [(0.0, 87.0), (0.8, 81.8), (12.3, 83.3), (21.0, 86.0), (21.0, 96.0), (17.0, 104.0), (4.6, 104.0), (4.6, 97.3), (4.2, 95.6), (1.0, 91.0)]
    out = [
        {
            "line": line, "side": side,
            "sect": [
                (red, [(0.0, 87.0), (0.8, 81.8), (12.3, 83.3), (21.0, 86.0), (21.0, 96.0)]),
                (red, [(0.0, 87.0), (0.5, 87.0), (0.5, 86.7)]),
                ("fascia", [(0.5, 86.7), (16.0, 86.7)]),
                (white, [(16.0, 86.7), (16.0, 95.6)]),
                (white, [(16.0, 95.6), (10.0, 95.6), (4.2, 95.6)]),
                (red, [(4.2, 95.6), (4.6, 97.3), (5.1, 97.3)]),
                ("fascia", [(5.1, 97.3), (17.0, 97.3), (17.0, 104.0)]),
                (red, [(21.0, 96.0), (17.0, 97.3)]),
            ],
            "ends": (red, shape), "rows": [(3.7, 86.7), (8.8, 97.3)], "kind": "dark", "seatW": 2.3,
            "rail": [(0.3, 87.0, 2.2), (4.7, 97.3, 3.0)],
            "fins": {"every": 14.0, "mat": white, "pts": [(6.0, 86.7), (6.0, 90.0), (15.9, 90.0), (15.9, 86.7)]},
            "hangers": {"at": (5.0, 16.6), "every": 34.0, "z": 97.3, "top": 112.0},
        }
    ]
    return out


# The ceiling's meshes: between its beams (feet along the court, and across),
# each lit down one side.
_DET_XS = (-90.8, -68.4, -46.4, -24.4, -2.2, 15.0, 31.6, 47.6, 63.6, 79.6, 96.0, 118.6, 140.6, 160.6, 181.4)
_DET_YS = tuple(25.0 + v for v in (-81.6, -70.6, -60.2, -49.8, -38.6, -29.4, -19.6, -9.8, 0.0, 9.8, 19.6, 29.4, 38.6, 49.8, 60.2, 70.6, 81.6))
_DET_LID = 100.9


def _det_ceiling():
    out = []
    for i, (xa, xb) in enumerate(zip(_DET_XS, _DET_XS[1:])):
        for ya, yb in zip(_DET_YS, _DET_YS[1:]):
            if 24.0 < (xa + xb) / 2 < 72.0 and -4.0 < (ya + yb) / 2 < 54.0:
                continue  # (the hole the scoreboard hangs through)
            x0, x1, y0, y1 = xa + 0.9, xb - 0.9, ya + 0.5, yb - 0.5
            xm, xn = x0 + (x1 - x0) * 0.36, (x0 + x1) / 2 + (x1 - x0) * 0.18
            for a, b, m in ((x0, xm, "ceiling"), (xm, xn - 0.25, "louvre"), (xn + 0.25, x1, "louvre")):
                out.append({"mat": m, "pts": [(a, y0, _DET_LID), (b, y0, _DET_LID), (b, y1, _DET_LID), (a, y1, _DET_LID)]})
    return out


def _det_beams():
    # The black beams the meshes hang between, and round the hole.
    y0, y1 = _DET_YS[0], _DET_YS[-1]
    out = [{"x": (x - (1.1 if i in (2, 4, 7, 10, 12) else 0.5), x + (1.1 if i in (2, 4, 7, 10, 12) else 0.5)), "y": (y0, y1), "z": (_DET_LID - 0.2, _DET_LID + 2.6), "mat": "black"} for i, x in enumerate(_DET_XS) if x not in (31.6, 47.6, 63.6)]
    for x in (31.6, 47.6, 63.6):
        out += [{"x": (x - 0.6, x + 0.6), "y": p, "z": (_DET_LID - 0.2, _DET_LID + 2.6), "mat": "black"} for p in ((y0, -4.6), (54.6, y1))]
    return out


def _det_floor(s):
    # What is on the floor behind a basket (+1 the right one's): four rows of
    # chairs each side of the stanchion, and at the right a stand behind them.
    x = lambda b: 47.0 + s * (47.0 + b)
    f = 180 if s > 0 else 0
    out = [{"at": (x(10.6), 25.0 + y * 17.4), "face": f, "w": 24.0, "rows": 4, "pitch": 3.1, "z0": 0.05, "rise": 0.3, "mats": ("black", "black")} for y in (-1, 1)]
    if s > 0:
        out.append({"at": (x(24.6), 24.4), "face": f, "w": 47.0, "rows": 7, "pitch": 2.9, "z0": 0.9, "rise": 0.66, "aisles": (0.0,), "aisleW": 3.8, "mats": ("slab", "black"), "rail": (2.8, "steel")})
    return out


# The lounge's floor of boards behind the left end's chairs, back to its wall;
# what stands on it: the bar, the counters behind the chairs, small tables; the
# plain blocks at the two ends' corners.
def _det_lounge():
    back = [(-46.0, 53.4), (-48.6, 42.6), (-48.6, 7.4), (-46.0, -3.4)]
    out = [{"mat": "woodLight", "pts": [(-29.8, -3.4, 0.1), (-29.8, 53.4, 0.1), *((x, y, 0.1) for x, y in back)]}]
    top = [(-49.0, 12.5), (-42.0, 12.5), (-39.6, 15.0), (-39.6, 35.0), (-42.0, 37.5), (-49.0, 37.5)]
    out += [{"mat": "fascia", "pts": [(*p, 0.0), (*q, 0.0), (*q, 3.6), (*p, 3.6)], "out": (-46.0, 25.0, 2.0)} for p, q in zip(top, top[1:])]
    inn = [(-49.0, 15.5), (-43.6, 15.5), (-42.6, 16.6), (-42.6, 33.4), (-43.6, 34.5), (-49.0, 34.5)]
    return out + [{"mat": "tread", "pts": [(*a, 3.6), (*b, 3.6), (*d, 3.6), (*c, 3.6)]} for a, b, c, d in zip(top, top[1:], inn, inn[1:])]


_DET_BOXES = [
    *({"x": (-32.8, -30.2), "y": y, "z": (0.0, 3.5), "mat": "black"} for y in ((-5.0, 20.5), (30.5, 55.0))),
    *({"x": (x - 0.12, x + 0.12), "y": (y - 0.12, y + 0.12), "z": (0.0, 3.4), "mat": "black"} for x in (-39.6, -36.0) for y in (4.0, 9.0, 41.0, 46.0)),
    *({"x": (x - 0.9, x + 0.9), "y": (y - 0.9, y + 0.9), "z": (3.4, 3.55), "mat": "trim"} for x in (-39.6, -36.0) for y in (4.0, 9.0, 41.0, 46.0)),
    {"x": (129.3, 139.0), "y": (48.4, 54.2), "z": (0.0, 6.5), "mat": "green"},
    {"x": (-46.0, -36.4), "y": (52.0, 59.5), "z": (0.0, 6.5), "mat": "green"},
]
_DET_RED = {"mats": ("panel", "panel", "panel"), "ceil": "cream", "floor": "slab"}
_DET_LOUNGE = ("from", "fr", _R(171.0, 78.4), "nr", _R(171.0, 78.4))
_DET_SUITES = ("from", "nr", _R(140.6, 78.4), "fr", _R(140.6, 78.4))
_DET_BARS = ("from", "fr", _R(207.0, 118.0), "nr", _R(207.0, 118.0))  # the right end's open bars
_DET_BACK = _det_up(13) + 0.3

DETROIT = {
    "SIDE_BACK": 17.9,
    "END_BACK": 52.6,
    "RC": 6.0,
    "FACETS": [(76.22, 42.9), (83.3, 40.65), (91.86, 34.44), (95.95, 28.8), (99.55, 17.71)],
    "WALL": "plain",
    "SEAT": "#17181b",
    "SLAB": "#7d7e82",
    "RISER_L": "#5f6064",
    "STEPS": "#b4b5b8",
    "PANEL": "#b01c22",
    "BOX_FRONT": "#a81f33",
    "TRIM": "#1d428a",
    "PLASTER": "#b9b3ae",
    "COLUMN": "#d8d4ce",
    "SUITE_WALL": "#d6c9b4",
    "CREAM": "#c9c4bd",
    "TAN_EDGE": "#d9d8d6",
    "WOOD_LIGHT": "#c39a68",
    "STEEL": "#3a3b3f",
    "CEIL": "#39476b",
    "TUNNEL_FLOOR": "#a8a49b",
    # (The basketballs on the lounge's shelves; the right end's wall.)
    "BRICK": "#b4471f",
    "GREEN": "#4a4757",
    "ROOF_Z": 128.0,
    "TRUSS_AT": (-171.0, -137.8, -93.4, -49.2, 0.0, 49.0, 93.6, 134.4, 171.0),
    "TRUSS_PANEL": 16.0,
    "FLOOR_RING": True,
    "CATWALK": (-50.0, 144.0, -82.0, 132.0),
    "CATWALK_SIDES": True,
    "CATWALK_Z": 110.0,
    "ROOF_WASH": 1.5,
    # (The roof out past the meshes at either end; the lounge's floor.)
    "WASHES": [((x, 25.0, 108.0), (x, 25.0, 128.0), (6.0, 90.0), 26000.0) for x in (-122.0, 214.0)] + [((-39.0, y, 34.0), (-41.0, y, 0.0), (10.0, 10.0), 5000.0) for y in (10.0, 40.0)],
    # (Where its own hang: the titles across over the left end, the retired
    # numbers over the right, lower.)
    "BANNERS_END": -62.0,
    "BANNERS_NEXT": 99.0,
    "BANNERS_END_Z": 99.0,
    "BANNERS_NEXT_Z": 88.5,
    "BANNERS_LONG": 84.0,
    "BANNERS_BACK": 60.0,
    "DECKS": {
        "at": {"ribbon": 77.1, "ribbons": [(43.3, 44.9), (67.6, 69.2)], "upper": (101.75, 68.6), "top": (_det_up(13), _det_upz(12))},
        "bends": True,
        "aisleW": 3.8,
        "railMat": "alum",
        "decks": [
            # The lower bowl's first fourteen rows: the sides'.
            {
                "span": ("side", {"fr": _R(84.0, 18.0), "nr": _R(84.0, 18.0), "nl": _R(93.0, 18.0), "fl": _R(89.0, 18.0)}), **_DET_LOW, **_DET_SEAT, "rows": 14, "on": _det_low(14), "z0": 0.7, "rises": _DET_SIDE, "kind": "lower",
                "wall": "fascia", "lip": 1.6, "edge": _DET_SEAM, "ends": [(0.0, "black", 0.9)],
                "aisles": [
                    {"at": S(19.5), "only": ("nl", "nr")}, {"at": S(19.5), "only": ("fl", "fr"), "rows": (0, 3)}, {"at": S(19.5), "only": ("fl", "fr"), "rows": (8, 14)},
                    S(54.0), _DET_AISLE3,
                ],
                "ways": [
                    {**_DET_VOM, "at": [S(19.5)], "only": ("fl", "fr"), "w": 4.6, "rows": (3, 8), "side": -1},
                    # (The ways straight in from the floor: grey, no steps.)
                    {**_DET_VOM, "at": [S(32.7)], "only": ("fl",), "w": 6.8, "rows": (0, 7), "foot": 0.03, "accent": "slab", "wayMat": "slab", "endMat": "black", "signMat": "slab", "stairs": ()},
                    {**_DET_VOM, "at": [S(5.4)], "only": ("fr",), "w": 4.8, "rows": (2, 7), "foot": 0.03, "accent": "slab", "wayMat": "slab", "endMat": "black", "signMat": "slab", "stairs": ()},
                    {**_DET_VOM, "at": [S(39.6)], "only": ("nl",), "w": 7.6, "rows": (0, 7), "foot": 0.03, "accent": "slab", "wayMat": "slab", "endMat": "black", "signMat": "slab", "stairs": ()},
                ],
            },
            # The ends', up on their wall; the ways out to the floor.
            {
                "span": ("end", {"fr": _R(84.0, 18.0), "nr": _R(84.0, 18.0), "nl": _R(93.0, 18.0), "fl": _R(89.0, 18.0)}), **_DET_LOW, **_DET_SEAT, "rows": 14, "on": _det_low(14), "z0": 6.82, "rises": _DET_END, "kind": "lower",
                "wall": "black", "lip": 0.6, "cap": "slab", "jut": ("black", 0.6), "edge": _DET_SEAM, "ends": [(0.0, "black", 0.9)],
                "aisles": [E(0), _DET_AISLE4, _DET_AISLE5],
                "cuts": [
                    *({"q": q, "rows": (0, 10), "a": [(d, s[q]) for d, s in _DET_SEAM], "b": [(18.0, _DET_CUT[0]), (46.0, _DET_CUT[1])]} for q in ("fr",)),
                    *({"q": q, "rows": (0, 10), "a": [(18.0, _DET_CUT[0]), (46.0, _DET_CUT[1])], "b": [(d, s[q]) for d, s in _DET_SEAM]} for q in ("nr",)),
                    {"q": "nl", "rows": (0, 4), "a": [(d, s["nl"]) for d, s in _DET_SEAM], "b": _DET_NL},
                    {"q": "nl", "rows": (4, 7), "a": [(29.0, ("P", 101.5, 43.0)), (38.0, ("P", 105.5, 51.0))], "b": _DET_NL},
                ],
            },
            # And from the fifteenth on, all the way round: 23 along the sides,
            # 27 round the corners, 25 behind the baskets.
            {
                "span": ("ring",), "front": _det_at(14), "rd": 2.77, **_DET_SEAT, "rows": 13, "z0": _det_low(14), "rises": [(1, 1.375), (5, 1.43)], "kind": "lower", "foot": 16.0, "wall": None,
                "short": [
                    (("side", _R(86.0, 82.0)), 9), (("corner", _R(86.0, 82.0), _R(113.0, 82.0), "fl", "fr"), 10), (("corner", _R(86.0, 82.0), _R(125.0, 82.0), "nl", "nr"), 10),
                    (("end", _R(171.0, 82.0), "right"), 11), (("end", _R(187.0, 82.0), "left"), 11),
                ],
                "aisles": [{"at": S(19.5), "rows": (0, 5)}, {"at": S(54.0), "rows": (0, 5)}, _DET_AISLE3, _DET_AISLE4, _DET_AISLE5, E(0)],
                "ways": [{**_DET_VOM, "at": [S(19.5), S(54.0)], "w": 4.8, "rows": (5, 8), "side": 0}],
            },
            # The five rows over the suites, a platform for wheelchairs here and
            # there among them.
            {
                "span": ("ring",), **_DET_MID, **_DET_SEAT, "rows": 5, "z0": 54.3, "rise": (1.65, 0.0), "kind": "lower", "foot": 53.2, "wall": "cream", "lip": 0.6, "cap": "cream",
                "aisles": [S(17.2), S(39.6), S(75.6), _R(109.5, 97.0), _R(142.5, 97.0), _R(177.5, 97.0), _R(212.0, 97.0), {"at": _R(245.0, 97.0), "only": ("fl", "nl")}],
                "gaps": [("end", _R(246.0, 97.0), "right")],
                "pens": [
                    {"from": st0, "to": st1, "only": (q,), "rows": (1, 5), "z": 60.0, "wall": "panel", "lip": 1.0}
                    for q, st0, st1 in (("fr", S(53.6), S(73.4)), ("nr", S(19.4), S(37.6)), ("fl", S(19.4), S(37.6)), ("nl", S(53.6), S(73.4)), ("fl", _R(145.0, 97.0), _R(175.0, 97.0)), ("nl", _R(145.0, 97.0), _R(175.0, 97.0)))
                ]
                + [{"from": _R(155.0, 97.0), "to": _R(175.0, 97.0), "only": ("fr", "nr"), "rows": (1, 5), "z": 60.0, "wall": "panel", "lip": 1.0}],
            },
            # The right end's corners', on down to the board.
            {
                "span": ("corner", _R(142.0, 78.4), _R(169.6, 78.4), "fr", "nr"), "front": 77.6, "rd": 2.875, **_DET_SEAT, "rows": 5, "z0": 46.05, "rise": (1.65, 0.0), "kind": "lower", "foot": 44.8, "wall": "slab", "lip": 0.0,
                "aisles": [_R(162.0, 85.0)],
            },
            # The upper deck: thirteen rows, eleven round the corners, twelve
            # behind the left basket, eight up to the bars behind the right one.
            {
                "span": ("ring",), "front": _DET_UP["front"], "rd": _DET_UP["rd"], "z0": _DET_UP["z0"], "rise": (_DET_UP["rise"], 0.0), **_DET_SEAT, "rows": 13, "kind": "upper", "foot": 67.8, "wall": "slab", "lip": 0.4,
                "short": [
                    (("corner", _R(92.0, 118.0), _R(218.0, 118.0), "fl", "nl"), 11), (("end", _R(218.0, 118.0), "left"), 12),
                    (("corner", _R(92.0, 118.0), _R(156.0, 118.0), "fr", "nr"), 11), (("corner", _R(156.0, 118.0), _R(207.0, 118.0), "fr", "nr"), 10), (_DET_BARS, 8),
                ],
                "aisles": [
                    *({"at": st, "rows": r} for st in (S(0), S(35.4), S(70.8), _R(108.5, 112.0), _R(146.5, 112.0), _R(183.5, 112.0)) for r in ((0, 2), (5, 13))),
                    *({"at": st, "rows": r, "only": ("fl", "nl")} for st in (_R(221.0, 112.0), _R(258.0, 112.0)) for r in ((0, 2), (5, 13))),
                    *({"at": st, "only": ("fr", "nr")} for st in (_R(222.0, 112.0), _R(258.5, 112.0))),
                ],
                "ways": [
                    {**_DET_VOM, "at": [S(0), S(35.4), S(70.8), _R(108.5, 112.0), _R(146.5, 112.0), _R(183.5, 112.0)], "w": 5.2, "rows": (2, 5), "side": 0},
                    {**_DET_VOM, "at": [_R(221.0, 112.0), _R(258.0, 112.0)], "only": ("fl", "nl"), "w": 5.2, "rows": (2, 5), "side": 0},
                ],
            },
        ],
        "rooms": [
            # The lounge behind the sides' last rows, tables and televisions.
            {"span": ("side", _R(72.0, 83.0)), "D": (83.4, 106.0), "ceilD": 83.4, "z": (33.7, 42.4), "every": 24.0, "rows": 1, "mats": ("cream", "suiteWall", "column"), "floor": "woodDark", "ceil": "cream", "lights": 3, "lit": 2.2, "cove": 1.0},
            # The red boxes on round the corners, and behind the baskets.
            {"span": ("corner", _R(72.0, 83.0), _R(113.0, 83.0), "fl", "fr"), "D": (85.2, 98.0), "z": (35.2, 42.4), "every": 20.0, "rows": 1, **_DET_RED, "counter": False, "lights": 2, "lit": 1.2},
            {"span": ("corner", _R(72.0, 83.0), _R(125.0, 83.0), "nl", "nr"), "D": (85.2, 98.0), "z": (35.2, 42.4), "every": 26.0, "rows": 1, **_DET_RED, "counter": False, "lights": 2, "lit": 1.2},
            {"span": ("end", _R(171.0, 82.0), "right"), "D": (88.0, 99.0), "z": (36.7, 42.4), "every": 34.0, "rows": 1, **_DET_RED, "counter": False, "lights": 3, "lit": 1.4},
            {"span": ("end", _R(187.0, 82.0), "left"), "D": (88.0, 99.0), "z": (36.7, 42.4), "every": 29.0, "rows": 1, **_DET_RED, "counter": False, "lights": 3, "lit": 1.4},
            # The suites; the right end's lounge in their ring.
            {"span": _DET_SUITES, "D": (77.6, 104.0), "ceilD": 91.6, "z": (46.75, 53.2), "every": 14.6, "rows": 2, "step": 1.1, "mats": ("cream", "suiteWall", "column"), "floor": "riserL", "ceil": "cream", "lights": 3, "lit": 2.6, "cove": 1.2},
            {"span": _DET_LOUNGE, "D": (77.6, 106.0), "ceilD": 91.6, "z": (46.75, 53.2), "every": 30.0, "rows": 2, "step": 1.1, "mats": ("suiteWall", "woodDark", "column"), "floor": "woodDark", "ceil": "fascia", "lights": 5, "lit": 1.6},
            # Behind the corners' twenty-seventh: a red walk, pictures along it.
            *(
                {"span": ("corner", _R(a, 82.0), _R(b, 82.0), q), "D": (93.8, 99.0), "z": (35.45, 42.4), "every": 17.0, "rows": 0, "mats": ("panel", "panel", "panel"), "ceil": "panel", "floor": "slab", "counter": False, "lights": 1, "lit": 1.0}
                for a, b, q in ((113.0, 171.0, "fr"), (125.0, 171.0, "nr"), (113.0, 187.0, "fl"), (125.0, 187.0, "nl"))
            ),
            # The walk behind the five rows, red all through.
            {"span": ("ring",), "D": (106.4, 113.0), "z": (60.9, 66.6), "every": 36.0, "rows": 0, "mats": ("panel", "panel", "panel"), "ceil": "panel", "floor": "slab", "counter": False, "lights": 2, "lit": 1.3},
        ],
        "strips": [
            # The counter behind the suites' second row.
            {"span": _DET_SUITES, "mat": "tanEdge", "pts": [(83.8, 48.4), (83.8, 49.7), (85.4, 49.7)]},
            # The wall behind the sides' last row, red, the lounge's rail on it.
            {"span": ("side", _R(86.0, 82.0)), "mat": "panel", "pts": [(82.9, 28.6), (82.9, 34.8), (83.4, 34.8), (83.4, 33.7)], "gaps": [("at", S(v), 2.6, *QUARTERS_) for v in ()]},
            {"span": ("corner", _R(86.0, 82.0), _R(113.0, 82.0), "fl", "fr"), "mat": "panel", "pts": [(85.65, 30.0), (85.65, 36.2), (86.1, 36.2), (86.1, 35.2)]},
            {"span": ("corner", _R(86.0, 82.0), _R(125.0, 82.0), "nl", "nr"), "mat": "panel", "pts": [(85.65, 30.0), (85.65, 36.2), (86.1, 36.2), (86.1, 35.2)]},
            {"span": ("end", _R(171.0, 82.0), "right"), "mat": "panel", "pts": [(88.45, 31.4), (88.45, 37.9), (88.9, 37.9), (88.9, 36.7)], "rail": 1.6},
            {"span": ("end", _R(187.0, 82.0), "left"), "mat": "panel", "pts": [(88.45, 31.4), (88.45, 37.9), (88.9, 37.9), (88.9, 36.7)], "rail": 1.6},
            # The ribbon board under the suites: the pale ceiling out to it, the
            # board, the ledge behind.
            {"span": ("ring",), "mat": "cream", "pts": [(99.0, 42.4), (88.0, 42.4), (77.3, 42.4), (77.1, 42.7), (77.1, 43.3)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(77.1, 43.3), (77.1, 44.9)]},
            {"span": ("ring",), "mat": "slab", "pts": [(77.1, 44.9), (77.1, 45.2), (77.6, 45.2), (77.6, 44.5)], "rail": 1.6},
            *({"span": ("at", _R(v, 99.0), 2.6, *qs), "mat": "suiteWall", "pts": [(98.9, 36.8), (98.9, 41.4)]} for v, qs in ((139.0, ("fl", "fr")), (156.0, QUARTERS_), (172.0, QUARTERS_), (189.0, QUARTERS_), (207.0, ("fl", "nl")))),
            # The slab over the suites, the five rows' front.
            {"span": ("ring",), "mat": "cream", "pts": [(92.0, 53.2), (91.6, 53.2), (91.6, 54.9), (92.0, 54.9)]},
            # The upper ribbon board, the red under it.
            {"span": ("ring",), "mat": "panel", "pts": [(106.4, 66.6), (100.9, 66.6)]},
            {"span": ("ring",), "mat": "panel", "pts": [(100.9, 66.6), (100.55, 66.9), (100.55, 67.6)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(100.55, 67.6), (100.55, 69.2)]},
            {"span": ("ring",), "mat": "slab", "pts": [(100.55, 69.2), (100.55, 69.5), (101.1, 69.5), (101.1, 68.6), (101.75, 68.6)], "rail": 1.6},
            # Behind the upper deck's last rows: the pale walls, higher behind
            # the ends.
            {"span": ("side", _R(92.0, 118.0)), "mat": "slab", "pts": [(_det_up(13), _det_upz(12)), (143.0, _det_upz(12))]},
            {"span": ("side", _R(92.0, 118.0)), "mat": "plaster", "pts": [(143.0, _det_upz(12)), (143.0, 108.0)], "n": 2},
            *(
                {"span": ("corner", _R(a, 118.0), _R(b, 118.0), *qs), "mat": "plaster", "pts": [(D, z), (D, 107.0)], "n": 2}
                for a, b, qs, D, z in ((92.0, 218.0, ("fl", "nl"), _det_up(11) + 0.2, _det_upz(10)), (92.0, 156.0, ("fr", "nr"), _det_up(11) + 0.2, _det_upz(10)), (156.0, 207.0, ("fr", "nr"), _det_up(10) + 0.2, _det_upz(9)))
            ),
            {"span": ("end", _R(218.0, 118.0), "left"), "mat": "plaster", "pts": [(_det_up(12) + 0.2, _det_upz(11)), (_det_up(12) + 0.2, 107.0)], "n": 2},
            # The right end's bars: a red wall up to their counter, the floor,
            # the lit wall at the back, the gallery's floor over them.
            {"span": _DET_BARS, "mat": "slab", "pts": [(_det_up(8) + 0.1, _det_upz(7)), (_det_up(8) + 0.1, 85.4)]},
            {"span": ("from", "fr", _R(236.0, 118.0), "nr", _R(236.0, 118.0)), "mat": "panel", "pts": [(_det_up(8), _det_upz(7)), (_det_up(8), 87.0)]},
            {"span": _DET_BARS, "mat": "tanEdge", "pts": [(_det_up(8), 87.0), (_det_up(8) + 2.4, 87.0), (_det_up(8) + 2.4, 83.7)]},
            {"span": _DET_BARS, "mat": "slab", "pts": [(_det_up(8) + 2.4, 83.7), (150.0, 83.7)]},
            {"span": ("from", "fr", _R(226.0, 118.0), "nr", _R(226.0, 118.0)), "mat": "panel", "pts": [(150.0, 83.7), (150.0, 92.2)], "n": 2},
            {"span": ("corner", _R(207.0, 118.0), _R(226.0, 118.0), "fr", "nr"), "mat": "suiteWall", "pts": [(150.0, 83.7), (150.0, 92.2)], "n": 2},
            *({"span": ("at", _R(v, 150.0), 7.0, "fr", "nr"), "mat": "tv", "pts": [(149.8, 87.0), (149.8, 90.0)]} for v in (270.0, 294.0, 318.0)),
            {"span": _DET_BARS, "mat": "cream", "pts": [(150.0, 92.2), (136.0, 92.2), (121.4, 92.2)], "spots": 16.0},
            {"span": _DET_BARS, "mat": "tanEdge", "pts": [(121.4, 92.2), (121.0, 92.5), (121.0, 96.0), (121.5, 96.0)], "rail": 3.0},
            {"span": _DET_BARS, "mat": "slab", "pts": [(121.5, 95.8), (150.0, 95.8)]},
            {"span": ("from", "fr", _R(236.0, 118.0), "nr", _R(236.0, 118.0)), "mat": "panel", "pts": [(150.0, 95.8), (150.0, 108.0)], "n": 2},
            {"span": ("corner", _R(207.0, 118.0), _R(236.0, 118.0), "fr", "nr"), "mat": "plaster", "pts": [(150.0, 95.8), (150.0, 108.0)], "n": 2},
            # Over all the walls: the dark.
            {"span": ("ring",), "mat": "black", "pts": [(150.5, 100.0), (150.5, 128.0)], "n": 2},
            # On the floor: the wall behind the right end's stand, a board along
            # its top.
            {"span": ("end", _R(97.0, 18.0), "right"), "mat": "green", "pts": [(17.6, 0.0), (17.6, 7.0)]},
            {"span": ("end", _R(91.5, 18.0), "right"), "mat": "trim", "pts": [(17.4, 6.9), (17.4, 9.4), (17.8, 9.4), (17.8, 6.9)]},
            # The lounge's at the left: its own board over it, blue screens and
            # shelves of basketballs by turns.
            {"span": ("end", _R(100.0, 18.0), "left"), "mat": "fascia", "pts": [(17.6, 0.0), (17.6, 7.3)]},
            {"span": ("at", E(0), 8.3, "fl"), "mat": "fascia", "pts": [(17.3, 7.2), (17.3, 9.8), (17.7, 9.8), (17.7, 7.2)]},
            *({"span": ("at", E(0, 17.4), w, "fl"), "mat": m, "pts": [(17.4, 3.0), (17.4, 7.0)]} for w, m in ((8.6, "trim"),)),
            *({"span": ("at", E(v, 17.4), w, "fl", "nl"), "mat": m, "pts": [(17.4, z), (17.4, 6.9)]} for v, w, m, z in ((10.7, 1.6, "brick", 2.2), (13.9, 1.2, "tv", 3.2), (16.2, 1.0, "brick", 2.2))),
            *({"span": ("at", _R(R, 17.4), w, "fl", "nl"), "mat": m, "pts": [(17.4, z), (17.4, 6.9)]} for R, w, m, z in ((103.2, 1.4, "brick", 2.2), (99.6, 1.6, "tv", 3.2), (96.4, 1.2, "brick", 2.2))),
            # The ways out to the floor, the floor behind the chairs.
            {"span": ("ring",), "mat": "tunnelFloor", "pts": [(8.0, 0.015), (17.95, 0.015)]},
            {"span": ("corner", _R(76.0, 18.0), _R(97.0, 18.0), "fr", "nr"), "mat": "tunnelFloor", "pts": [(17.9, 0.015), (46.0, 0.015)]},
            {"span": ("corner", _R(82.0, 18.0), _R(108.0, 18.0), "nl"), "mat": "tunnelFloor", "pts": [(17.9, 0.015), (38.0, 0.015)]},
        ],
        "columns": [
            {"at": [S(14.6), S(49.0)], "D": 141.6, "z": (_det_upz(12), 108.0), "r": 1.1, "mat": "column", "n": 8},
        ],
        "slants": [
            # The curtains down the side of each way out, under the ends' rows.
            *(
                {"from": (_DET_CUT[0], 18.0), "to": (_DET_CUT[1], 46.0), "only": ("fr", "nr"), "mat": "black", "z": ((0.0, _det_fall(18.0) + 1.0), (0.0, _det_fall(46.0) + 1.0))}
                for _ in (0,)
            ),
            {"from": (_DET_NL[0][1], 20.0), "to": (_DET_NL[1][1], 37.0), "only": ("nl",), "mat": "black", "z": ((0.0, _det_fall(20.0) + 1.0), (0.0, _det_fall(37.0) + 1.0))},
            {"from": (("P", 101.5, 43.0), 29.0), "to": (("P", 105.5, 51.0), 38.0), "only": ("nl",), "mat": "black", "z": ((0.0, _det_fall(29.0) + 1.0), (0.0, _det_fall(38.0) + 1.0))},
        ],
        # (The bars': over their counter, along the wall at their back.)
        "lamps": [{"at": [_R(v, 136.0) for v in (222.0, 246.0, 270.0, 296.0)], "D": D, "only": ("fr", "nr"), "z": 91.6, "lit": 3.0} for D in (130.0, 143.0)],
        "panels": [*_det_ceiling(), *_det_lounge()],
        "boxes": [*_det_beams(), *_DET_BOXES],
        "hung": [*_det_gondola(1), *_det_gondola(-1)],
        "blocks": [
            *_det_floor(-1),
            *_det_floor(1),
            # The chairs along each side.
            {"at": (45.0, 55.4), "face": 270, "w": 118.0, "rows": 3, "pitch": 3.3, "z0": 0.02, "rise": 0.0, "aisles": (-32.0, -3.0), "aisleW": 3.0},
            {"at": (47.0, -8.6), "face": 90, "w": 108.0, "rows": 2, "pitch": 3.2, "z0": 0.02, "rise": 0.0},
        ],
    },
}
ARENAS["detroit"] = DETROIT


# BROOKLYN - Barclays Center (opened September 2012), as it is since the left
# end was made over in 2025: a true octagon, one long flat across each corner,
# every deck the same way round the floor. Off 200 seat views registered on
# each other to a quarter of a foot, the plan and the heights checked on two
# photos solved from the court's lines; the left end's bridge and terraces off
# photos, 2026-12-23. (An end's stands are 11.6 ft further from the middle
# than a side's.)
_BKN_FACETS = [(59.9, 43.3), (76.9, 26.3)]
_BKN_RC = 22.0
_BKN_B = [_facet_c(_BKN_FACETS, _BKN_RC, i) for i in range(2)]
_BKN_0, _BKN_1 = C(_BKN_B[0]), C(_BKN_B[1])  # a corner's two bends: a side's end, an end's
_BKN_LOW = {"front": 18.3, "rd": 2.83, "rows": 21, "z0": 1.9, "rises": [(1, 0.70), (3, 0.79), (5, 0.88), (8, 0.93), (12, 0.975), (14, 1.02), (17, 1.08), (20, 1.13)]}
_BKN_MID = {"front": 83.5, "rd": 2.83, "rows": 6, "z0": 25.4, "rise": (1.6, 0.0)}
_BKN_SIDE = {"front": 102.8, "rd": 2.767, "rows": 22, "z0": 60.1, "rise": (2.067, 0.0)}
_BKN_UP = {"front": 96.3, "rd": 2.856, "rows": 13, "z0": 51.5, "rises": [(1, 1.84), (10, 1.98)]}
_BKN_MATS = ("slab", "riserL", "concreteL")
_BKN_WALK = 20.66  # the walk over the lower rows
_BKN_LB = 18.3 + 21 * 2.83
_BKN_SB = 102.8 + 22 * 2.767
_BKN_UB = 96.3 + 13 * 2.856
_BKN_RING = ("from", "fl", _BKN_1, "nl", F(-16.5, 88.0))  # all but the left end and its terraces
_BKN_FAR, _BKN_NEAR = ("from", "fl", _BKN_0, "fr", _BKN_0), ("from", "nr", _BKN_0, "nl", _BKN_0)
_BKN_ROUND = (("from", "fr", _BKN_0, "nr", _BKN_0), ("from", "nl", _BKN_0, "fl", _BKN_0))  # the ends with their corners
_BKN_SLANT = [(102.8, 50.0), (120.0, 46.0), (157.0, 37.0), (_BKN_SB, 36.0)]  # where the sides' upper rows end in the corners


def _bkn_b(i, ft, D):
    # So many feet from bend i toward the side, at D.
    return ("C", _BKN_B[i], D, ft)


def _bkn_z(dk, r):
    # Row r's tread.
    if "rise" in dk:
        return dk["z0"] + r * dk["rise"][0]
    return dk["z0"] + sum([h for r0, h in dk["rises"] if r0 <= j][-1] for j in range(1, r + 1))


def _bkn_slant(D):
    for (a, u), (b, v) in zip(_BKN_SLANT, _BKN_SLANT[1:]):
        if D <= b:
            return u + (v - u) * (D - a) / (b - a)
    return _BKN_SLANT[-1][1]


def _bkn_low():
    f, back = 18.3, _BKN_LB
    big = {"door": 8.6, "sign": 2.4, "signMat": "ribbon", "lip": 0.6, "stairs": (), "h0": 1.8, "h1": 2.0, "exit": False, "foot": 0.05, "deep": 24.0, "endMat": "tunnelWall"}
    pen = {"wall": "slab", "z": _BKN_WALK, "lip": 0.5}
    return {
        "span": ("ring",), **_BKN_LOW, "kind": "lower", "seatW": 1.75, "mats": _BKN_MATS, "wall": "riserL", "accent": "fascia", "wayMat": "fascia", "lip": 0.0,
        "aisles": [
            S(18.0), S(54.2), {"at": S(73.0), "rows": (11, 21)}, F(9.0, 45.0),
            {"at": [(f, _bkn_b(1, -2.6, f)), (back, _bkn_b(1, -2.6, back))], "rows": (10, 21), "only": ("fr", "nr")},
            {"at": [(f, _bkn_b(1, -2.6, f)), (back, _bkn_b(1, -2.6, back))], "rows": (0, 21), "only": ("fl",)},
            {"at": [(f, _bkn_b(1, -2.6, f)), (back, _bkn_b(1, -2.6, back))], "rows": (9, 21), "only": ("nl",)},
            {"at": E(18.4), "only": ("fr", "nr")},
            {"at": E(0), "only": ("fl", "nl")},
        ],
        "ways": [
            # The ways out to the floor: the middle of the right end, the left
            # end's near half, the far left corner.
            {"at": [E(0)], "w": 12.0, "rows": (0, 9), "only": ("fr", "nr"), **big},
            {"at": [E(26.4)], "w": 9.0, "rows": (0, 9), "only": ("nl",), **big},
            {"at": [F(1.4, 31.0)], "w": 10.0, "rows": (0, 9), "only": ("fl",), **big},
        ],
        "pens": [
            {"from": S(19.8), "to": S(52.4), "rows": (19, 21), "only": ("fr", "nr", "nl"), **pen},
            {"from": F(4.0, 74.0), "to": F(-26.0, 74.0), "rows": (19, 21), "only": ("fl", "fr"), **pen},
            {"from": E(16.0), "to": E(0.0), "rows": (19, 21), "only": ("fr", "nr"), **pen},
            {"from": E(24.0), "to": E(3.0), "rows": (19, 21), "only": ("nl",), **pen},
        ],
    }


def _bkn_mid():
    way = {"door": 7.6, "sign": 1.9, "signMat": "ribbon", "lip": 1.6, "stairs": (), "foot": _BKN_WALK, "exit": False, "h0": 1.4, "endMat": "woodDark"}
    return {
        "span": _BKN_RING, **_BKN_MID, "kind": "bal", "seatW": 1.75, "mats": _BKN_MATS, "wall": "slab", "accent": "panel", "wayMat": "panel", "foot": _BKN_WALK, "lip": 0.4, "rail": 1.6,
        "aisles": [S(18.0), S(54.2), {"at": S(73.0), "rows": (0, 6)}, F(25.8, 90.0), F(-13.0, 90.0)],
        "ways": [
            {"at": [S(36.0), S(0)], "w": 6.6, "rows": (0, 3), **way},
            {"at": [F(7.6, 87.0)], "w": 6.6, "rows": (0, 3), **way},
            {"at": [F(-36.5, 87.0)], "w": 6.6, "rows": (0, 3), "only": ("fr", "nr"), **way},
        ],
        "gaps": [("from", "fr", E(49.0, 90.0), "nr", E(24.0, 90.0))],
    }


def _bkn_side(side):
    way = {"door": 7.2, "sign": 1.2, "signMat": "panel", "lip": 0.6, "stairW": 3.4, "exit": True, "endMat": "woodDark"}
    f = lambda D: F(_bkn_slant(D), D)
    return {
        "span": ("side", f(102.8), side), "edge": [(D, f(D)) for D, _ in _BKN_SLANT], "ends": [(0.0, "panel", 3.0)],
        **_BKN_SIDE, "kind": "upper", "seatW": 1.75, "mats": _BKN_MATS, "wall": "fascia", "accent": "cream", "wayMat": "panel", "foot": 58.0, "lip": 0.4, "rail": 2.2,
        "aisles": [{"at": s, "rows": (6, 22)} for s in (S(0), S(46.5), S(92.5))],
        "ways": [{"at": [S(0), S(46.5), S(92.5)], "w": 6.0, "rows": (2, 6), **way}],
        "pens": [{"from": S(7.4), "to": S(39.6), "rows": (3, 6), "wall": "panel", "lip": 0.6}],
        "short": [(("corner", S(98.0, 150.0), F(30.0, 150.0), "fr", "nr"), 15)],
    }


def _bkn_up():
    way = {"door": 7.2, "sign": 1.2, "signMat": "panel", "lip": 0.6, "stairW": 3.4, "exit": True, "endMat": "woodDark"}
    out = []
    for sp, left in zip(_BKN_ROUND, (False, True)):
        qa, qb = sp[1], sp[3]
        out.append({
            "span": ("from", qa, F(46.0, 110.0), qb, F(46.0, 110.0)),
            **_BKN_UP, "kind": "upper", "seatW": 1.75, "mats": _BKN_MATS, "wall": "fascia", "accent": "cream", "wayMat": "panel", "foot": 51.1, "lip": 0.4, "rail": 2.2,
            "aisles": [
                *({"at": F(v, 122.0), "rows": (0, 8)} for v in (36.8, -1.2, -37.2)),
                *(() if left else ({"at": E(0), "rows": (0, 6)}, {"at": E(46.0), "rows": (0, 7)})),
            ],
            "ways": [
                {"at": [F(v, 122.0) for v in (36.8, -1.2, -37.2)], "w": 6.0, "rows": (8, 12), **way},
                *(() if left else ({"at": [E(46.0)], "w": 6.0, "rows": (7, 11), **way},)),
            ],
            "pens": [
                {"from": F(29.4, 120.0), "to": F(6.2, 120.0), "rows": (7, 11), "wall": "panel", "lip": 0.6},
                {"from": F(-8.6, 120.0), "to": F(-29.8, 120.0), "rows": (7, 11), "wall": "panel", "lip": 0.6},
            ],
            "short": [(("from", "fr", E(23.0, 118.0), "nr", E(23.0, 118.0)), 6)] if not left else [(("from", "nl", E(41.0, 105.0), "fl", E(41.0, 105.0)), 4), (("from", "nl", E(46.0, 115.0), "fl", E(46.0, 115.0)), 8), (("from", "nl", E(50.0, 130.0), "fl", E(50.0, 130.0)), 11)],
            "gaps": [("from", "nl", E(36.5, 96.3), "fl", E(36.5, 96.3))] if left else [],
        })
    return out


def _bkn_terrace():
    """The left end over its lower rows: dark banquettes on four broad steps,
    their edges lit, a wing of them on into the near corner; the bar behind."""
    lit = "glowWhite"
    main, wing = ("from", "nl", E(47.6, 80.0), "fl", E(3.0, 80.0)), ("from", "nl", F(-16.5, 88.0), "nl", E(49.4, 88.0))
    t = lambda D0, z0, n: [(D0 + 6.75 * i, z0 + 3.97 * i) for i in range(n)]
    decks, strips, walls = [], [], []
    for sp, D0, z0, n in ((main, 76.3, 24.6, 4), (wing, 83.05, 28.57, 3)):
        decks.append({"span": sp, "front": D0, "rows": n, "rd": 6.75, "z0": z0, "rise": (3.97, 0.0), "kind": "bal", "seatW": 2.3, "mats": ("boxFront", "trim", "boxFront"), "wall": "boxFront", "foot": z0 - 3.0, "lip": 1.1, "handrails": False, "gaps": [("at", E(24.6, D0), 2.0, "nl"), ("at", E(1.2, D0), 1.8, "fl")] if sp is main else []})
        # (Each step's own back, low, a banquette on it.)
        for i, (D, z) in enumerate(t(D0, z0, n)):
            strips.append({"span": sp, "mat": "trim", "pts": [(D + 5.6, z), (D + 5.6, z + 1.5), (D + 6.7, z + 1.5)], "gaps": decks[-1]["gaps"]})
        strips.append({"span": sp, "mat": lit, "pts": [(D0 - 0.12, z0 + 0.6), (D0 - 0.12, z0 + 1.2), (D0 + 0.3, z0 + 1.2)]})
    main_t = t(76.3, 24.6, 4)

    def edge(q, st, pts, half=0.3):
        # A line of light up beside a stair, step by step.
        line = []
        for (D, z), (Db, zb) in zip(pts, [*pts[1:], (pts[-1][0] + 6.75, pts[-1][1])]):
            line += [(D, z + 1.15), (Db, z + 1.15)]
        strips.append({"span": ("at", st, half, q), "mat": lit, "pts": line})

    for q, v in (("nl", 46.9), ("nl", 26.8), ("nl", 22.4), ("fl", 3.0)):
        edge(q, E(v, 90.0), main_t)
    for v in (("nl", E(50.0, 95.0)),):
        edge(v[0], v[1], t(83.05, 28.57, 3))
    edge("nl", F(-16.8, 95.0), t(83.05, 28.57, 3))
    # Its sides down to the walk.
    walls += [
        {"at": E(3.1, 80.0), "only": ("fl",), "mat": "boxFront", "pts": [(76.3, 21.5), (103.3, 21.5), (103.3, 37.6), (96.6, 37.6), (76.3, 25.7)]},
        {"at": F(-16.4, 95.0), "only": ("nl",), "mat": "boxFront", "pts": [(83.0, 21.0), (103.3, 21.0), (103.3, 37.6), (96.6, 37.6), (83.0, 29.7)]},
    ]
    both = ("from", "nl", F(-16.5, 88.0), "fl", E(3.0, 80.0))
    strips += [
        {"span": both, "mat": "boxFront", "pts": [(103.3, 36.5), (118.0, 36.5)]},
        {"span": both, "mat": "woodLight", "pts": [(118.0, 36.5), (118.0, 47.8)]},
        {"span": both, "mat": "fascia", "pts": [(118.0, 47.8), (94.8, 47.8)], "spots": 9.0},
        # The bar along its back, what's lit over it.
        {"span": ("from", "nl", E(40.0, 112.0), "nl", E(8.0, 112.0)), "mat": "woodLight", "pts": [(110.5, 36.5), (110.5, 40.0), (112.5, 40.0)]},
        {"span": ("from", "nl", E(38.0, 118.0), "nl", E(10.0, 118.0)), "mat": "glowGold", "pts": [(117.8, 42.2), (117.8, 43.6)]},
        *({"span": ("at", E(v, 104.0), 0.2, q), "mat": lit, "pts": [(103.6, 37.4), (103.6, 46.6)]} for q, v in (("nl", 16.4), ("nl", 3.0))),
        {"span": ("from", "nl", E(16.0, 104.0), "nl", E(3.4, 104.0)), "mat": "boxFront", "pts": [(103.7, 36.5), (103.7, 47.6)]},
        {"span": ("from", "nl", E(14.6, 104.0), "nl", E(4.8, 104.0)), "mat": "tv", "pts": [(103.5, 41.6), (103.5, 45.4)]},
    ]
    return decks, strips, walls


_BKN_TD, _BKN_TS, _BKN_TW = _bkn_terrace()


def _bkn_bridge():
    """The bar over the left end built as the Brooklyn Bridge: two stone
    towers, the deck between them with a lit arch under it, cables down to it
    and stays, behind a black front with lit panels."""
    X = lambda t, y, z: (47.0 - t, 25.0 + y, z)  # (feet out from the middle)
    boxes, panels, cables = [], [], []
    quad = lambda m, pts, out: panels.append({"mat": m, "pts": pts, "out": out})
    bx = lambda m, t0, t1, y0, y1, z0, z1: boxes.append({"mat": m, "x": (47.0 - t1, 47.0 - t0), "y": (25.0 + y0, 25.0 + y1), "z": (z0, z1)})
    # The front: black, its two ends set back at a slant, a row of lit panels
    # low on it.
    line = [(171.0, -43.0), (156.0, -33.0), (156.0, 33.0), (171.0, 43.0)]
    for (ta, ya), (tb, yb) in zip(line, line[1:]):
        ln = math.hypot(tb - ta, yb - ya)
        n = (yb - ya) / ln, (tb - ta) / ln  # (toward the floor, along it)
        out = (n[0], n[1], 0.0) if ta == tb else (0.55, 0.83 * (1 if ya > 0 else -1), 0.0)
        quad("black", [X(ta, ya, 51.0), X(tb, yb, 51.0), X(tb, yb, 63.4), X(ta, ya, 63.4)], out)
        k = max(1, int(round(ln / 9.4)))
        for i in range(k):
            for m, g, dz, o in (("glowWhite", 0.35, 0.0, 0.10), ("panel", 0.62, 0.27, 0.16)):
                a, b = [(p + (q - p) * f) for f in ((i * 1.0 + g / 9.4) / k, (i + 1.0 - g / 9.4) / k) for p, q in ((0.0, 1.0),)]
                p, q = [(ta + (tb - ta) * f - out[0] * o, ya + (yb - ya) * f + out[1] * o) for f in (a, b)]
                quad(m, [X(*p, 53.7 + dz), X(*q, 53.7 + dz), X(*q, 57.9 - dz), X(*p, 57.9 - dz)], out)
        quad("glass", [X(ta, ya, 63.4), X(tb, yb, 63.4), X(tb, yb, 66.9), X(ta, ya, 66.9)], out)
        cables.append({"mat": "steel", "line": [X(ta, ya, 66.9), X(tb, yb, 66.9)], "r": 0.1})
    quad("slab", [X(156.0, -33.0, 63.4), X(156.0, 33.0, 63.4), X(171.0, 43.0, 63.4), X(171.0, -43.0, 63.4)], (0, 0, 1))
    quad("slab", [X(171.0, -48.0, 63.4), X(171.0, 48.0, 63.4), X(190.0, 48.0, 63.4), X(190.0, -48.0, 63.4)], (0, 0, 1))
    # Behind it: the bar, screens over it, windows at both ends of it.
    quad("fascia", [X(189.8, -48.0, 63.4), X(189.8, 48.0, 63.4), X(189.8, 48.0, 73.0), X(189.8, -48.0, 73.0)], (1, 0, 0))
    quad("suiteCeil", [X(170.0, -48.0, 72.9), X(170.0, 48.0, 72.9), X(190.0, 48.0, 72.9), X(190.0, -48.0, 72.9)], (0, 0, -1))
    bx("woodDark", 180.0, 182.4, -31.0, 31.0, 63.4, 67.0)
    quad("glowGold", [X(179.9, -31.0, 66.5), X(179.9, 31.0, 66.5), X(179.9, 31.0, 66.8), X(179.9, -31.0, 66.8)], (1, 0, 0))
    for i in range(3):
        y = -12.4 + 8.2 * i
        quad("tv", [X(181.0, y - 3.7, 69.4), X(181.0, y + 3.7, 69.4), X(181.0, y + 3.7, 72.2), X(181.0, y - 3.7, 72.2)], (1, 0, 0))
    for s in (-1, 1):
        for i in range(4):
            y = s * (31.5 + 4.0 * i)
            bx("mullion", 189.2, 189.7, y - 0.15, y + 0.15, 63.4, 72.8)
        # The walls at its two ends, down along the stairs.
        bx("panel", 170.0, 190.0, s * 48.0 - 0.4, s * 48.0 + 0.4, 63.4, 76.0)
        bx("panel", 170.0, 170.8, s * 48.0 - 0.4, s * 48.0 + 0.4, 76.0, 88.6)
    # The deck across: pale, a rail of glass on it; the arch under its middle.
    bx("panel", 170.0, 173.0, -48.0, 48.0, 72.8, 75.7)
    quad("glass", [X(170.2, -48.0, 75.7), X(170.2, 48.0, 75.7), X(170.2, 48.0, 79.0), X(170.2, -48.0, 79.0)], (1, 0, 0))
    quad("slab", [X(173.0, -48.0, 75.6), X(173.0, 48.0, 75.6), X(192.0, 48.0, 75.6), X(192.0, -48.0, 75.6)], (0, 0, 1))
    quad("fascia", [X(192.0, -48.0, 75.6), X(192.0, 48.0, 75.6), X(192.0, 48.0, 96.0), X(192.0, -48.0, 96.0)], (1, 0, 0))
    # (The drape hung across over all of it.)
    bx("black", 169.0, 170.0, -62.0, 62.0, 88.4, 96.0)
    n = 10
    arch = [(-19.4 + 38.8 * i / n, 72.75 - 1.25 * (1.0 - (1.0 - abs(2.0 * i / n - 1.0) ** 2))) for i in range(n + 1)]
    for (ya, za), (yb, zb) in zip(arch, arch[1:]):
        quad("panel", [X(169.9, ya, za), X(169.9, yb, zb), X(169.9, yb, 73.2), X(169.9, ya, 73.2)], (1, 0, 0))
        quad("glowCool", [X(169.8, ya, za - 0.3), X(169.8, yb, zb - 0.3), X(169.8, yb, zb), X(169.8, ya, za)], (1, 0, 0))
    # The towers: rough stone feet, two legs, a cornice lit from under.
    for s in (-1, 1):
        y = s * 22.6
        bx("brick", 167.6, 175.0, y - 3.4, y + 3.4, 63.4, 71.2)
        for e in (-1, 1):
            bx("brick", 168.4, 174.0, *sorted((y + e * 1.1, y + e * 3.0)), 71.2, 84.6)
            for g in (1.02, 3.08):
                quad("glowWhite", [X(168.3, y + e * g - 0.12, 71.6), X(168.3, y + e * g + 0.12, 71.6), X(168.3, y + e * g + 0.12, 84.4), X(168.3, y + e * g - 0.12, 84.4)], (1, 0, 0))
        bx("brick", 168.4, 174.0, y - 3.0, y + 3.0, 84.6, 86.2)
        bx("panel", 167.6, 174.8, y - 3.9, y + 3.9, 86.4, 87.6)
        quad("glowWhite", [X(167.9, y - 3.6, 86.3), X(167.9, y + 3.6, 86.3), X(174.4, y + 3.6, 86.3), X(174.4, y - 3.6, 86.3)], (0, 0, -1))
        # (Its lattice, lit blue; the building's own post in front of it.)
        quad("glowCool", [X(171.0, y - 1.1, 73.0), X(171.0, y + 1.1, 73.0), X(171.0, y + 1.1, 84.4), X(171.0, y - 1.1, 84.4)], (1, 0, 0))
        bx("steel", 166.2, 167.4, y - 0.7, y + 0.7, 63.4, 104.0)
        # The cables, the stays down from its head.
        for way_, far_, low in ((-1, 22.6, 77.4), (1, 25.0, 76.4)):
            pts = []
            for i in range(9):
                f = i / 8.0
                pts.append(X(170.6, y + s * way_ * (3.0 + (far_ - 3.0) * f), low + (85.4 - low) * (1.0 - f) ** 2))
            cables.append({"mat": "panel", "line": pts, "r": 0.12})
            for i in range(1, 7):
                f = i / 7.0
                cables.append({"mat": "panel", "line": [X(170.6, y + s * way_ * 3.0, 84.8), X(170.6, y + s * way_ * (3.0 + (far_ - 4.0) * f), 75.8)], "r": 0.05})
    return boxes, panels, cables


_BKN_BX, _BKN_PN, _BKN_CB = _bkn_bridge()


def _bkn_floor():
    """The chairs on the floor: three rows on low steps along each side (the
    game's own are in front of them), two behind each basket each side of the
    way through."""
    mats = ("riserL", "riser")
    out = [
        {"at": (47.0, 59.5), "face": 270, "w": 112.0, "rows": 3, "pitch": 2.86, "z0": 0.45, "rise": 0.45, "aisles": (-18.0, 18.0), "aisleW": 3.6, "mats": mats},
        {"at": (47.0, -12.4), "face": 90, "w": 112.0, "rows": 2, "pitch": 2.86, "z0": 0.7, "rise": 0.6, "aisles": (-18.0, 18.0), "aisleW": 3.6, "mats": mats},
    ]
    for sg in (-1, 1):
        for y in (-15.5, 15.5):
            out.append({"at": (47.0 + sg * 56.2, 25.0 + y), "face": 0 if sg < 0 else 180, "w": 20.0, "rows": 2, "pitch": 2.9})
    # And the stools along the bridge's front.
    out.append({"at": (47.0 - 157.4, 25.0), "face": 0, "w": 62.0, "rows": 1, "pitch": 3.0, "z0": 63.6, "foot": 63.4})
    return out


def _bkn_apron():
    """The rows pulled out in front of the ends and the corners."""
    base = {"front": 5.3, "rows": 4, "rd": 3.25, "z0": 0.7, "rise": (0.36, 0.0), "kind": "lower", "seatW": 1.75, "mats": ("riserL", "riser", "riserL"), "wall": "riser", "handrails": False}
    return [
        {"span": ("from", "fr", _bkn_b(0, -3.0, 18.0), "nr", _bkn_b(0, -3.0, 18.0)), **base, "aisles": [E(18.4)], "gaps": [("at", E(0, 10.0), 6.6, "fr")]},
        {"span": ("from", "nl", _bkn_b(0, -3.0, 18.0), "nl", E(31.2, 12.0)), **base},
        {"span": ("from", "nl", E(21.6, 12.0), "fl", E(24.0, 12.0)), **base, "aisles": [E(0)]},
    ]


BROOKLYN = {
    "SIDE_BACK": 18.3,
    "END_BACK": 29.9,
    "RC": _BKN_RC,
    "FACETS": _BKN_FACETS,
    "WALL": "plain",
    "SEAT": "#17181a",
    "TRIM": "#20293a",
    "PLASTER": "#403f3e",
    "PANEL": "#757169",
    "COLUMN": "#4b4a48",
    "SUITE_WALL": "#a39d92",
    "BOX_FRONT": "#27282b",
    "BRICK": "#75685a",
    "WOOD_LIGHT": "#8a6236",
    "WOOD_DARK": "#2b2119",
    "SLAB": "#6d6961",
    "RISER_L": "#4a4844",
    "STEPS": "#8f8b81",
    "CREAM": "#b7a88c",
    "STEEL": "#2c2d30",
    "CEIL": "#2a2b2d",
    "ROOF_Z": 132.0,
    "ROOF_ARCH": (36.0, 0.0),
    "ROOF_WASH": 0.8,
    # The bridge: its stone washed from in front, from under the drape.
    "WASHES": [((-101.0, 25.0 + y, 86.0), (-124.0, 25.0 + y * 0.9, 77.0), (8.0, 2.0), 6000.0) for y in (-34.0, -12.0, 12.0, 34.0)],
    "TRUSS_AT": (-132.0, -88.0, -44.0, 0.0, 44.0, 88.0, 132.0),
    "TRUSS_GRID": True,
    "TRUSS_GRID_AT": (-110.0, -61.0, 61.0, 110.0),
    "CATWALK": [(-38.0, 132.0, -36.0, 86.0), (-38.0, 132.0, -85.0, 135.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 107.0,
    "SPEAKERS": False,
    # Titles along the far side, the retired numbers along the near one.
    "BANNERS_BACK": 66.7,
    "BANNERS_Z": 101.5,
    "BANNERS_NEAR": True,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 94.8, "ribbons": [(48.4, 51.1), (58.4, 61.1)], "upper": (102.8, 60.1), "top": (_BKN_SB, _bkn_z(_BKN_SIDE, 21))},
        "bends": True,
        "aisleW": 4.0,
        "railMat": "alum",
        "decks": [
            _bkn_low(),
            *_bkn_apron(),
            _bkn_mid(),
            _bkn_side("far"),
            _bkn_side("near"),
            *_bkn_up(),
            # The rows between the walk's two halves: beside the sides' outer
            # aisles, in the right end's near half, on the left end's far one.
            *({"span": sp, "front": _BKN_LB, "rows": n, "rd": 2.86, "z0": 22.2, "rise": (1.6, 0.0), "kind": "bal", "seatW": 1.75, "mats": _BKN_MATS, "wall": "riserL", "handrails": False} for sp, n in ((("corner", S(56.4), S(71.0)), 2), (("from", "nr", E(24.0, 80.0), "nr", E(49.0, 80.0)), 8), (("from", "fl", E(12.0, 80.0), "fl", E(47.0, 80.0)), 4))),
            # The right end's far half: tables on broad steps.
            {"span": ("from", "fr", E(48.0, 90.0), "fr", E(22.0, 90.0)), "front": 81.0, "rows": 5, "rd": 4.5, "z0": 22.4, "rise": (2.6, 0.0), "kind": "bal", "seatW": 2.6, "mats": ("boxFront", "fascia", "boxFront"), "wall": "boxFront", "foot": _BKN_WALK, "lip": 0.4, "rail": 2.2, "aisles": [E(35.0)], "handrails": False},
            *_BKN_TD,
        ],
        "rooms": [
            # The suites, all the way round but over the terraces.
            {"span": ("from", "fl", F(-34.0, 100.0), "nl", F(-14.0, 100.0)), "D": (103.2, 119.0), "z": (40.7, 48.0), "every": 13.4, "rows": 1, "step": 0.6, "mats": ("suiteWall", "suiteWall", "column"), "lights": 2, "lit": 7.0, "ceilD": 102.6},
            # The clubs over them along the sides: gold light on the far one,
            # the near one dimmer.
            {"span": _BKN_FAR, "D": (102.0, 119.0), "z": (51.8, 58.0), "every": 17.5, "rows": 1, "step": 0.6, "mats": ("woodLight", "woodLight", "woodDark"), "lights": 3, "lit": 1.0, "ceilD": 101.4},
            {"span": _BKN_NEAR, "D": (102.0, 119.0), "z": (51.8, 58.0), "every": 17.5, "rows": 1, "step": 0.6, "mats": ("woodDark", "woodDark", "woodDark"), "lights": 2, "lit": 0.6, "ceilD": 101.4},
        ],
        "strips": [
            # The walk over the lower rows.
            {"span": ("ring",), "mat": "slab", "pts": [(_BKN_LB - 0.05, _BKN_WALK), (83.6, _BKN_WALK)]},
            # Behind the middle rows, the suites' front.
            {"span": _BKN_RING, "mat": "plaster", "pts": [(102.2, 32.6), (102.2, 41.6), (102.9, 41.6), (102.9, 40.1)]},
            # The two ribbon boards: the lower one all round (further in over
            # the ends and the corners), the upper one along the sides.
            *({"span": sp, "mat": m, "pts": p} for sp in (_BKN_FAR, _BKN_NEAR) for m, p in (("fascia", [(102.6, 48.0), (99.3, 48.0), (99.3, 48.4)]), ("ribbon", [(99.3, 48.4), (99.3, 51.1)]), ("fascia", [(99.3, 51.1), (99.3, 52.4), (99.8, 52.4), (99.8, 51.2), (102.2, 51.2)]), ("fascia", [(102.0, 58.0), (101.0, 58.0), (101.0, 58.4)]), ("ribbon", [(101.0, 58.4), (101.0, 61.1)]), ("fascia", [(101.0, 61.1), (102.9, 61.1)]))),
            *({"span": sp, "mat": m, "pts": p} for sp in _BKN_ROUND for m, p in (("fascia", [(102.8, 48.0), (94.8, 48.0), (94.8, 48.4)]), ("ribbon", [(94.8, 48.4), (94.8, 51.1)]), ("fascia", [(94.8, 51.1), (96.4, 51.1)]))),
            # Behind the upper rows: dark walls up to the roof.
            *({"span": ("from", qa, F(43.0, 133.0), qb, F(43.0, 133.0)), "mat": "plaster", "pts": [(_BKN_UB, _bkn_z(_BKN_UP, 12)), (_BKN_UB, 100.0)], "n": 2, **({"gaps": [("from", "nl", E(48.0, 133.0), "fl", E(48.0, 133.0))]} if qa == "nl" else {})} for _, qa, _, qb, _ in _BKN_ROUND),
            *({"span": ("side", F(36.0, _BKN_SB), s), "mat": "plaster", "pts": [(_BKN_SB, _bkn_z(_BKN_SIDE, 21)), (_BKN_SB, 122.0)], "n": 2} for s in ("far", "near")),
            # The right end: a room lit red behind the walk, a dark wall over it.
            {"span": ("from", "fr", E(21.0, 90.0), "nr", E(19.0, 90.0)), "mat": "suiteAccent", "pts": [(83.5, _BKN_WALK + 0.02), (100.0, _BKN_WALK + 0.02)]},
            {"span": ("from", "fr", E(21.0, 90.0), "nr", E(19.0, 90.0)), "mat": "boxFront", "pts": [(100.0, _BKN_WALK), (100.0, 35.3)]},
            # (Its bar: what stands lit along its back, the screens over it.)
            {"span": ("from", "fr", E(12.0, 90.0), "nr", E(12.0, 90.0)), "mat": "woodDark", "pts": [(95.0, _BKN_WALK), (95.0, _BKN_WALK + 3.6), (97.0, _BKN_WALK + 3.6)]},
            {"span": ("from", "fr", E(12.0, 90.0), "nr", E(12.0, 90.0)), "mat": "glowGold", "pts": [(99.9, 27.6), (99.9, 28.3)]},
            *({"span": ("from", qa, E(a, 90.0), qb, E(b, 90.0)), "mat": "tv", "pts": [(99.8, 29.6), (99.8, 33.2)]} for qa, a, qb, b in (("fr", 11.4, "fr", 5.0), ("fr", 3.2, "nr", 3.2), ("nr", 5.0, "nr", 11.4))),
            {"span": ("from", "fr", E(21.0, 90.0), "nr", E(19.0, 90.0)), "mat": "fascia", "pts": [(100.0, 35.3), (88.0, 35.3), (88.0, 41.0), (102.3, 41.0)], "spots": 8.0},
            # (Its platform up in the upper rows, the pale panels over it.)
            {"span": ("end", E(22.6, 118.0), "right"), "mat": "slab", "pts": [(113.4, 66.8), (128.0, 66.8)]},
            {"span": ("end", E(22.6, 118.0), "right"), "mat": "panel", "pts": [(113.4, 61.0), (113.4, 67.0), (113.8, 67.0)], "rail": 2.8},
            {"span": ("end", E(22.6, 118.0), "right"), "mat": "fascia", "pts": [(128.0, 66.8), (128.0, 79.0)]},
            {"span": ("end", E(22.6, 118.0), "right"), "mat": "cream", "pts": [(127.9, 79.0), (127.9, 82.0)]},
            {"span": ("end", E(22.6, 118.0), "right"), "mat": "fascia", "pts": [(128.0, 82.0), (128.0, 100.0)]},
            # The left end's far half: a floor open to the dark, curtains over it.
            {"span": ("from", "fl", E(3.2, 90.0), "fl", E(50.0, 90.0)), "mat": "boxFront", "pts": [(89.0, 27.0), (120.0, 27.0)]},
            {"span": ("from", "fl", E(3.2, 90.0), "fl", E(50.0, 90.0)), "mat": "plaster", "pts": [(120.0, 27.0), (120.0, 48.0)]},
            {"span": ("from", "fl", E(3.2, 90.0), "fl", E(50.0, 90.0)), "mat": "black", "pts": [(95.6, 48.0), (95.6, 39.6), (96.1, 39.6)]},
            *_BKN_TS,
            # Rails along the wheelchair rows' fronts, and across the sides'
            # sections beside them.
            *({"span": ("corner", S(a), S(b)), "mat": "slab", "pts": [(111.4, 64.27), (111.2, 64.27)], "rail": 3.0, "railMat": "alum"} for a, b in ((7.6, 39.4), (50.0, 89.0))),
            *({"span": ("corner", F(a, 116.0), F(b, 116.0)), "mat": "slab", "pts": [(116.7, 62.56), (116.5, 62.56)], "rail": 3.0, "railMat": "alum"} for a, b in ((29.2, 6.4), (-8.8, -29.6))),
            # The tables on the right end's far half.
            *({"span": ("from", "fr", E(a, 90.0), "fr", E(b, 90.0)), "mat": "counterTop", "pts": [(81.4 + 4.5 * i, 24.9 + 2.6 * i), (82.8 + 4.5 * i, 24.9 + 2.6 * i)]} for i in range(5) for a, b in ((47.0, 37.4), (32.6, 23.0))),
        ],
        "walls": [
            {"at": E(21.0, 90.0), "only": ("fr",), "mat": "panel", "pts": [(81.0, _BKN_WALK), (102.3, _BKN_WALK), (102.3, 40.0), (88.0, 40.0), (81.0, 24.0)]},
            {"at": E(20.6, 90.0), "only": ("nr",), "mat": "panel", "pts": [(83.5, _BKN_WALK), (102.3, _BKN_WALK), (102.3, 40.0), (88.0, 40.0), (83.5, 24.0)]},
            *({"at": E(23.6, 118.0), "only": ("fr", "nr"), "mat": "panel", "pts": [(112.0, 60.0), (_BKN_UB, 74.0), (_BKN_UB, 82.0), (127.0, 82.0), (112.0, 65.0)]} for _ in (0,)),
        ],
        "slants": [
            # Up each side of the bridge, the ends of the rows.
            {"from": (E(36.4, 96.3), 96.3), "to": (E(50.0, 133.0), _BKN_UB), "z": ((51.0, 54.0), (70.0, 78.0)), "mat": "panel", "only": ("fl", "nl"), "rail": 2.4},
        ],
        "columns": [{"at": [E(24.0, 98.0), E(46.0, 98.0)], "D": 98.0, "z": (27.0, 48.0), "r": 1.3, "mat": "panel", "only": ("fl",), "seams": 0.0, "n": 10}],
        "lamps": [
            {"at": [E(12.0, 112.0), E(26.0, 112.0), E(40.0, 112.0)], "D": 109.0, "z": 46.8, "lit": 6.0, "only": ("nl",)},
            {"at": [F(-30.0, 108.0)], "D": 108.0, "z": 46.8, "lit": 4.0, "only": ("nl",)},
            {"at": [E(10.0, 95.0)], "D": 94.0, "z": 34.6, "lit": 6.0, "only": ("fr", "nr")},
            {"at": [E(14.0, 105.0), E(36.0, 105.0)], "D": 108.0, "z": 46.0, "lit": 2.4, "only": ("fl",)},
            {"at": [E(10.0, 110.0), E(34.0, 110.0)], "D": 117.0, "z": 72.0, "lit": 7.0, "only": ("fl", "nl")},
        ],
        "blocks": _bkn_floor(),
        "boxes": _BKN_BX,
        "panels": _BKN_PN,
        "cables": [
            *_BKN_CB,
            # The black drape rolled up over the ends and the corners.
            *({"mat": "black", "line": [(47.0 + s * x, 25.0 + y, 86.0) for x, y in ((78.0, -82.0), (117.0, -43.0), (117.0, 43.0), (78.0, 82.0))], "r": 2.2, "n": 8} for s in (-1, 1)),
        ],
    },
}
ARENAS["brooklyn"] = BROOKLYN


# KIA CENTER (Orlando; Amway Center till 2023, opened October 2010). Measured
# from the arena's own seat tour (a look round from 256 seats, each put right
# on the court's painted lines and on each other), and four photos of October
# 2025 solved from the same lines: the ribbon boards of the one fall on those
# of the other to a foot. The photos win where they differ (the boards over the
# floor, the lights, the dark steps).
#   Every ring of it is one shape: two straights as long as the court and half
# a circle round each end, its middle at the baseline's. So a station C is the
# way out from there, and every deck stands square on it.
#   The ends' lower bowl starts 8 ft nearer than the sides' and runs on to 34
# rows at the south (left) end, under a brown canopy; a club's rows over the
# north (right) end's, one more in each corner beside it. Over the sides, eight
# rows of club seats far and five tiers of boxes near. One upper deck all
# round, its sections in turn a low front row with a platform behind it and a
# whole one, a bar in the middle of the south end's.
_ORL_MATS = ("tread", "riser", "concreteL")
_ORL_ROW = {"seatW": 1.72, "mats": _ORL_MATS, "accent": "slab", "endMat": "tunnelWall"}
_ORL_FL, _ORL_NL = ("fl", "fr"), ("nl", "nr")
_ORL_SOUTH, _ORL_NORTH = ("fl", "nl"), ("fr", "nr")
# (The upper deck's aisles; the sections with a platform, middle and half.)
_ORL_UP = [S(19.5), C(87.6), C(74.3), C(60.9), C(47.5), C(34.1), C(20.8)]
_ORL_PLAT = [("side", S(18.0)), ("corner", C(87.0), C(74.9)), ("corner", C(60.3), C(48.1)), ("corner", C(33.5), C(21.4)), ("end", C(6.8), "right")]
_ORL_WHOLE = [("corner", S(21.0), C(88.2)), ("corner", C(73.7), C(61.5)), ("corner", C(46.9), C(34.7)), ("corner", C(20.2), C(8.0), *_ORL_NORTH), ("corner", C(20.2), C(14.0), *_ORL_SOUTH)]
_ORL_DOORS = [S(0), C(80.9), C(54.2), C(27.5)]
_ORL_BAR = ("end", C(13.5), "left")  # the bar in the south end's upper deck
_ORL_CLUB = ("side", C(60), "far")
_ORL_BOXES = ("side", C(61), "near")
_ORL_CORNER = ("corner", C(57.5), C(40.5), *_ORL_SOUTH)
_ORL_LOGES = [("side", C(70)), ("corner", C(64), C(42), *_ORL_NORTH), ("end", C(38.5), "right")]


def _orl_slab(sp, D, z0, z1, back, foot=0.8):
    # A deck's front: a ribbon board along it, grey over and under it.
    return [
        {"span": sp, "mat": "plaster", "pts": [(back, z0 - foot), (D + 0.4, z0 - foot), (D, z0)]},
        {"span": sp, "mat": "ribbon", "pts": [(D, z0), (D, z1)]},
        {"span": sp, "mat": "fascia", "pts": [(D, z1), (D, z1 + 0.5), (D + 0.6, z1 + 0.5), (D + 0.6, z1 - 1.4)]},
    ]


def _orl_lattice():
    # The grid of beams under the trusses, 12.8 ft apart both ways.
    out = []
    x0, x1, y0, y1, g, z = -74.6, 168.6, -51.5, 101.5, 12.8, (100.2, 101.2)
    for i in range(20):
        x = x0 + g * i
        out.append({"mat": "steel", "x": (x - 0.35, x + 0.35), "y": (y0, y1), "z": z})
    for j in range(13):
        y = y0 + 12.75 * j
        out.append({"mat": "steel", "x": (x0, x1), "y": (y - 0.35, y + 0.35), "z": z})
    return out


ORLANDO = {
    "SIDE_BACK": 18.4,
    "END_BACK": 43.4,
    "RC": 43.35,
    "WALL": "plain",
    "WALL_H": 0.0,
    "SEAT": "#1f3f97",
    "SEAT_UPPER": "#1f3f97",
    "SEAT_THIRD": "#33363e",
    "SLAB": "#605f60",
    "RISER_L": "#5b5a5a",
    "STEPS": "#626263",
    "PLASTER": "#858482",
    "PANEL": "#a5a5a8",
    "COLUMN": "#a4a5aa",
    "SUITE_WALL": "#b3a595",
    "CREAM": "#c9c6c0",
    "TAN_EDGE": "#a9adb4",
    "TRIM": "#2f78b8",
    "WOOD": "#764535",
    "WOOD_DARK": "#472c25",
    "WOOD_LIGHT": "#a98163",
    "GOLD": "#a86f22",
    "BOX_FRONT": "#1b3a83",
    "GREEN": "#183a78",
    "STEEL": "#47454a",
    "CEIL": "#4b494b",
    "ROOF_Z": 126.0,
    # (Deep trusses over the floor, their feet on one grid of beams, that
    # slope up to the walls from its edge.)
    "TRUSS_BELLY": {"x": 121.6, "y": 76.5, "z": 101.4, "edge": 112.6, "r": 172.0},
    "TRUSS_AT": [-160.0, *(40.53 * i for i in range(-3, 4)), 160.0],
    "TRUSS_PANEL": 19.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_AT": [-76.5, -38.25, 0.0, 38.25, 76.5],
    "CATWALK": (-63.5, 157.5, -42.0, 92.0),
    "CATWALK_Z": 103.4,
    "LIGHT_TRUSS": [((126.5, 44.7), (103.4, 63.0), 77.0), ((-32.5, 5.3), (-9.4, -13.0), 77.0)],
    "SPEAKERS": [(x, y, fx, fy, 95.0, 13) for x, y, fx, fy in ((93.0, 15.0, 1.0, -0.35), (93.0, 35.0, 1.0, 0.35), (1.0, 15.0, -1.0, -0.35), (1.0, 35.0, -1.0, 0.35), (28.0, -4.0, -0.35, -1.0), (66.0, -4.0, 0.35, -1.0), (28.0, 54.0, -0.35, 1.0), (66.0, 54.0, 0.35, 1.0))],
    # (They hang over the ends, round between the corner boards.)
    "BANNERS_END": 210.0,
    "BANNERS_ROUND": 116.0,
    "BANNERS_LONG": 150.0,
    "BANNERS_END_Z": 93.0,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 80.0, "ribbons": [(32.0, 34.9), (63.2, 65.6)], "upper": (121.0, 64.1), "top": (160.6, 92.0)},
        "bends": True,
        "aisleW": 4.4,
        "railMat": "tanEdge",
        "decks": [
            # The sides' lower bowl, sixteen rows, the first eight grey.
            {
                "span": ("side", C(65.75)), **_ORL_ROW, "front": 18.4, "rd": 2.84, "rows": 16, "z0": 3.55, "rises": [(1, 0.48), (3, 0.62), (8, 0.94), (12, 1.0)], "rise": (1.0, 0.0), "kind": "lower",
                "wall": "boxFront", "lip": 0.9, "cap": "fascia", "rail": 2.0, "edge": [(18.4, C(65.75))], "ends": [(0.0, "slab", 1.6)],
                "kinds": [(("side", C(65.75)), 0, 6, "third")],
                "late": [(("corner", C(74), C(65.75)), 1)],
                "aisles": [S(0), S(37.5), C(68.4)],
            },
            # The ends', their first rows further back toward the corners, the
            # way out to the floor cut into each.
            {
                "span": ("end", C(65.6)), **_ORL_ROW, "front": 10.0, "rd": 2.83, "rows": 34, "z0": 3.75, "rises": [(1, 0.61), (6, 0.68), (13, 0.725), (17, 0.77), (20, 1.4), (24, 1.467), (30, 1.5)], "rise": (1.0, 0.0), "kind": "lower",
                "wall": "boxFront", "lip": 0.9, "cap": "fascia", "rail": 2.0, "edge": [(10.0, C(65.6))], "ends": [(0.0, "slab", 1.6)],
                "late": [(("corner", C(40), C(25)), 3), (("corner", C(65.6), C(40), *_ORL_FL), 4), (("corner", C(65.6), C(40), *_ORL_NL), 7)],
                "short": [(("corner", C(65.6), C(14.6), *_ORL_NORTH), 21), (("end", C(14.6), "right"), 26), (("corner", C(65.6), C(39.0), *_ORL_SOUTH), 26)],
                "cuts": [{"q": q, "rows": (0, 13), "a": [(20.0, C(65.6)), (47.0, C(65.6))], "b": [(20.0, C(55.0)), (47.0, C(52.5))], "open": 9.4} if q in ("fr", "nl") else {"q": q, "rows": (0, 13), "a": [(20.0, C(55.0)), (47.0, C(52.5))], "b": [(20.0, C(65.6)), (47.0, C(65.6))], "open": 9.4} for q in ("fl", "fr", "nl", "nr")],
                "aisles": [
                    C(14.0),
                    [(10.0, C(40.6)), (60.0, C(40.6)), (84.0, C(41.6))],
                    {"at": C(26.5), "only": _ORL_SOUTH, "rows": (27, 34)},
                    {"at": C(0), "only": _ORL_SOUTH, "rows": (29, 34)},
                ],
            },
            # The club seats over the far side, the one row at their tables
            # behind them.
            {
                "span": _ORL_CLUB, **{**_ORL_ROW, "seatW": 1.9}, "front": 81.0, "rd": 2.95, "rows": 8, "z0": 33.4, "rise": (1.6, 0.0), "kind": "third",
                "wall": None, "aisles": [S(3.2), S(36), C(77.5)], "edge": [(81.0, C(59.0)), (105.0, C(60.5))],
            },
            {"span": _ORL_CLUB, **{**_ORL_ROW, "seatW": 2.3}, "front": 104.8, "rd": 3.4, "rows": 1, "z0": 48.1, "rise": (0.0, 0.0), "kind": "third", "wall": None, "aisles": [S(3.2), S(36), C(77.5)], "handrails": False, "edge": [(105.0, C(60.5))]},
            # The near side's boxes, five tiers of them.
            {
                "span": _ORL_BOXES, **{**_ORL_ROW, "seatW": 2.25, "mats": ("tread", "wood", "concreteL")}, "front": 80.8, "rd": 5.95, "rows": 5, "z0": 33.15, "rise": (3.29, 0.0), "kind": "third",
                "wall": None, "aisles": [S(18), C(86), C(73.5)], "handrails": False,
            },
            # The rows over the north end, a club's in each corner beside them.
            {
                "span": ("end", C(57), "right"), **_ORL_ROW, "front": 81.0, "rd": 2.92, "rows": 13, "z0": 33.25, "rise": (1.76, 0.0), "kind": "upper",
                "wall": None, "edge": [(81.0, C(57))],
                "kinds": [(("corner", C(57), C(40.6), *_ORL_NORTH), 0, 12, "third")],
                "short": [(("corner", C(57), C(40.6), *_ORL_NORTH), 9), (("corner", C(40), C(29), "fr"), 1)],
                "aisles": [C(56.0), C(42.0), {"at": C(26.0), "rows": (0, 7)}, {"at": C(11.0), "rows": (0, 7)}],
                "ways": [{"at": [C(26.0), C(11.0)], "only": _ORL_NORTH, "w": 7.0, "rows": (7, 11), "door": 6.8, "sign": 0.8, "signMat": "fascia", "lip": 0.6, "h0": 1.0, "h1": 1.6, "stairs": (-1, 1), "stairW": 3.0, "exit": False}],
            },
            # Its tables in tiers, blue.
            {
                "span": ("corner", C(39.6), C(29.4), "fr"), **{**_ORL_ROW, "seatW": 3.0, "mats": ("tread", "trim", "concreteL")}, "front": 83.9, "rd": 5.84, "rows": 6, "z0": 35.1, "rise": (3.52, 0.0), "kind": "third",
                "wall": None, "handrails": False,
            },
            # The upper deck: its front rows, and the ones behind the cross
            # aisle.
            {
                "span": ("ring",), **_ORL_ROW, "front": 121.0, "rd": 2.83, "rows": 5, "z0": 64.1, "rise": (1.9, 0.0), "kind": "upper",
                "wall": None, "aisles": [*_ORL_UP, {"at": C(7.4), "only": _ORL_NORTH}, {"at": C(13.0), "only": _ORL_SOUTH}],
                "short": [(sp, 3) for sp in _ORL_PLAT],
            },
            {
                "span": ("ring",), **_ORL_ROW, "front": 139.0, "rd": 2.7, "rows": 8, "z0": 78.1, "rise": (1.975, 0.0), "kind": "upper", "foot": 71.6,
                "wall": "green", "lip": 0.4, "gaps": [_ORL_BAR], "aisles": [*_ORL_UP, {"at": C(7.4), "only": _ORL_NORTH}],
                "late": [(sp, 3) for sp in _ORL_PLAT],
            },
        ],
        "rooms": [
            # The loge boxes round the back of the lower bowl.
            *({"span": sp, "D": (73.4, 90.0), "ceilD": 80.6, "z": (22.6, 31.4), "every": 16.0, "rows": 2, "step": 1.0, "mats": ("wood", "suiteWall", "wood"), "postW": 0.7, "lights": 3, "lit": 2.6, "gaps": [("at", s, 2.6, *q) for s, q in ((S(0), ("fl", "nl")), (S(37.5), ("fl", "fr", "nl", "nr")))] if sp[0] == "side" else []} for sp in _ORL_LOGES),
            # The bright club behind the north end's middle rows.
            {"span": ("end", C(14), "right"), "D": (83.6, 100.0), "ceilD": 83.0, "z": (26.2, 31.4), "every": 24.0, "rows": 0, "mats": ("cream", "suiteWall", None), "lights": 4, "lit": 1.6, "counter": False},
            # The suites under the upper deck.
            {"span": ("side", C(67.5)), "D": (118.3, 136.0), "ceilD": 121.0, "z": (56.3, 62.4), "every": 15.4, "rows": 2, "step": 1.0, "mats": ("wood", "suiteWall", "wood"), "postW": 0.7, "lights": 3, "lit": 3.4},
            # The bars over the north corners' gold walls, the glass between.
            {"span": ("corner", C(57), C(40.6), *_ORL_NORTH), "D": (111.0, 128.0), "z": (57.6, 62.4), "every": 22.0, "rows": 0, "mats": ("suiteWall", "wood", None), "lights": 5, "lamps": 2, "lit": 5.5, "counter": False},
            {"span": ("end", C(39.6), "right"), "D": (124.0, 138.0), "ceilD": 121.0, "z": (56.2, 62.4), "every": 26.0, "rows": 0, "mats": ("suiteWall", "suiteWall", "plaster"), "postW": 2.0, "lights": 4, "lit": 1.2, "counter": False},
            # The south corners': a floor to stand on, a bar behind it, the
            # club chairs on top.
            {"span": _ORL_CORNER, "D": (98.0, 112.0), "ceilD": 101.0, "z": (41.3, 46.2), "every": 26.0, "rows": 0, "mats": ("plaster", "suiteWall", None), "lights": 3, "lit": 1.6},
            {"span": _ORL_CORNER, "D": (112.2, 134.0), "ceilD": 121.0, "z": (58.4, 62.4), "every": 24.0, "rows": 3, "step": 1.0, "mats": ("cream", "wood", None), "lights": 4, "lit": 3.6, "kind": "third"},
            # The concourse behind the south end's last rows.
            {"span": ("end", C(38.6), "left"), "D": (111.0, 128.0), "z": (39.8, 46.0), "every": 28.0, "rows": 0, "mats": ("fascia", "cream", "column"), "postW": 1.6, "ceil": "fascia", "lights": 3, "lit": 0.9, "counter": False},
            # The bar in the south end's upper deck.
            {"span": _ORL_BAR, "D": (150.0, 168.0), "z": (73.6, 88.0), "every": 26.0, "rows": 0, "mats": ("wood", "wood", "column"), "postW": 1.4, "ceil": "fascia", "lights": 4, "lamps": 2, "lit": 4.5},
            # The press's boxes at the top of the far side.
            {"span": ("side", C(68), "far"), "D": (161.6, 174.0), "z": (100.9, 106.8), "every": 22.0, "rows": 0, "mats": ("fascia", "suiteWall", "column"), "postW": 0.8, "ceil": "fascia", "lights": 2, "lit": 0.7},
        ],
        "strips": [
            # Behind the lower bowl's last rows along the sides: the walk, its
            # low wall and glass; the loges' fronts round it.
            {"span": ("side", C(66.0)), "mat": "slab", "pts": [(63.84, 17.7), (72.6, 17.7)]},
            {"span": ("side", C(69.5)), "mat": "slab", "pts": [(64.4, 16.4), (64.4, 18.6), (65.0, 18.6), (65.0, 17.7)], "gaps": [("at", s, 2.4, "fl", "fr", "nl", "nr") for s in (S(0), S(37.5))], "rail": 1.9},
            *({"span": sp, "mat": "boxFront", "pts": [(D, z), (D, 24.0)], "gaps": g} for sp, D, z, g in ((_ORL_LOGES[0], 72.6, 17.7, [("at", s, 2.8, "fl", "fr", "nl", "nr") for s in (S(0), S(37.5))]), (_ORL_LOGES[1], 71.0, 17.0, []), (("corner", C(38.5), C(14.8), *_ORL_NORTH), 70.4, 17.4, []))),
            *({"span": sp, "mat": "wood", "pts": [(D, 24.0), (D, 24.4), (73.4, 24.4), (73.4, 21.0)], "gaps": g} for sp, D, g in ((_ORL_LOGES[0], 72.6, [("at", s, 2.8, "fl", "fr", "nl", "nr") for s in (S(0), S(37.5))]), (_ORL_LOGES[1], 71.0, []), (("corner", C(38.5), C(14.8), *_ORL_NORTH), 70.4, []))),
            # The stairs up between them: dark behind.
            *({"span": ("at", s, 2.9, "fl", "fr", "nl", "nr"), "mat": m, "pts": pts} for s in (S(0), S(37.5)) for m, pts in (("slab", [(72.6, 17.7), (80.0, 22.6), (90.0, 22.6)]), ("fascia", [(90.0, 22.6), (90.0, 31.6)]))),
            {"span": ("corner", C(70), C(64)), "mat": "slab", "pts": [(63.0, 17.7), (72.0, 20.0), (80.0, 22.6), (90.0, 22.6)]},
            {"span": ("corner", C(70), C(64)), "mat": "plaster", "pts": [(90.0, 22.6), (90.0, 31.6)]},
            # The first ribbon board, all round but over the south end's rows.
            *_orl_slab(("from", "fl", C(39.0), "nl", C(39.0)), 80.0, 32.0, 34.9, 92.0),
            # The far club's floor in front of its rows, behind them its glass
            # and tables, the wall at the back.
            {"span": _ORL_CLUB, "mat": "slab", "pts": [(80.6, 33.4), (81.0, 33.4)]},
            {"span": _ORL_CLUB, "mat": "plaster", "pts": [(104.6, 44.6), (104.6, 48.4), (105.0, 48.4), (105.0, 48.1)], "gaps": [("at", s, 2.4, *_ORL_FL) for s in (S(3.2), S(36), C(77.5))]},
            {"span": _ORL_CLUB, "mat": "counterTop", "pts": [(105.0, 50.4), (106.4, 50.4)], "gaps": [("at", s, 2.4, *_ORL_FL) for s in (S(3.2), S(36), C(77.5))]},
            {"span": ("side", C(66.0), "far"), "mat": "slab", "pts": [(108.2, 48.1), (124.0, 48.1)]},
            {"span": ("side", C(67.5)), "mat": "plaster", "pts": [(124.0, 47.8), (124.0, 53.4)]},
            # The near boxes: a counter along each tier, the walk behind.
            *({"span": _ORL_BOXES, "mat": m, "pts": pts, "gaps": [("at", s, 2.4, *_ORL_NL) for s in (S(18), C(86), C(73.5))]} for r in range(5) for m, pts in (("wood", [(81.4 + 5.95 * r, 33.15 + 3.29 * r), (81.4 + 5.95 * r, 35.6 + 3.29 * r)]), ("woodLight", [(81.4 + 5.95 * r, 35.6 + 3.29 * r), (82.6 + 5.95 * r, 35.6 + 3.29 * r)]))),
            {"span": ("side", C(66.0), "near"), "mat": "slab", "pts": [(110.55, 47.7), (124.0, 47.7)]},
            # The suites' front, white over a red edge, its underside.
            {"span": ("side", C(67.5)), "mat": "plaster", "pts": [(124.0, 53.2), (118.6, 52.8)]},
            {"span": ("side", C(67.5)), "mat": "cream", "pts": [(118.6, 52.8), (118.0, 53.2), (118.0, 55.6)]},
            {"span": ("side", C(67.5)), "mat": "wood", "pts": [(118.0, 55.6), (118.0, 56.2), (118.4, 56.2), (118.4, 54.3)], "rail": 1.6},
            # The second ribbon board, right round; the ceiling back from it.
            *_orl_slab(("ring",), 119.7, 63.2, 65.6, 138.0),
            {"span": ("ring",), "mat": "slab", "pts": [(120.3, 64.1), (121.0, 64.1)]},
            # The north corners' gold walls, the bars' fronts over them.
            {"span": ("corner", C(55.0), C(43.0), *_ORL_NORTH), "mat": "gold", "pts": [(107.3, 47.4), (108.6, 57.4)], "bow": [(C(55.0), 6.5), (C(52.0), 2.4), (C(49.0), 0.8), (C(46.0), 2.4), (C(43.0), 6.5)]},
            {"span": ("corner", C(57), C(40.6), *_ORL_NORTH), "mat": "slab", "pts": [(107.28, 48.8), (109.0, 49.0)]},
            {"span": ("corner", C(57), C(40.6), *_ORL_NORTH), "mat": "cream", "pts": [(114.0, 57.2), (109.0, 57.2), (109.0, 59.6), (109.6, 59.6), (109.6, 57.6), (111.0, 57.6)]},
            {"span": ("corner", C(57), C(40.6), *_ORL_NORTH), "mat": "plaster", "pts": [(116.0, 48.0), (116.0, 57.4)]},
            # Behind the north stand's last row.
            {"span": ("end", C(40.0), "right"), "mat": "slab", "pts": [(118.96, 56.2), (124.0, 56.2)]},
            {"span": ("end", C(9.0), "right"), "mat": "gold", "pts": [(119.4, 55.0), (119.4, 59.8), (120.0, 59.8), (120.0, 56.2)]},
            # The south corners: a row of stools, the panel over them, its
            # floor; the band over that and the front of the chairs on top.
            {"span": _ORL_CORNER, "mat": "slab", "pts": [(80.6, 33.2), (84.6, 33.2)]},
            {"span": ("corner", C(56.0), C(43.4), "fl"), "mat": "trim", "pts": [(84.6, 33.2), (84.6, 41.6)]},
            {"span": ("corner", C(56.0), C(43.4), "nl"), "mat": "fascia", "pts": [(84.6, 33.2), (84.6, 41.6)]},
            {"span": _ORL_CORNER, "mat": "slab", "pts": [(84.6, 41.3), (98.0, 41.3)]},
            {"span": _ORL_CORNER, "mat": "plaster", "pts": [(101.0, 46.2), (101.0, 49.1), (112.0, 49.1)], "rail": None},
            {"span": _ORL_CORNER, "mat": "counterTop", "pts": [(101.6, 51.4), (103.2, 51.4)]},
            {"span": _ORL_CORNER, "mat": "plaster", "pts": [(118.0, 49.1), (118.0, 54.8)]},
            {"span": _ORL_CORNER, "mat": "slab", "pts": [(112.0, 49.1), (118.0, 49.1)]},
            {"span": _ORL_CORNER, "mat": "cream", "pts": [(118.0, 54.8), (112.0, 54.8), (112.0, 57.4), (112.6, 57.4), (112.6, 55.4)], "rail": None},
            # The brown canopy over the south end's last rows, the plain
            # terraces over it.
            {"span": ("end", C(39.0), "left"), "mat": "slab", "pts": [(106.2, 39.8), (111.0, 39.8)]},
            {"span": ("end", C(39.0), "left"), "mat": "woodDark", "pts": [(128.0, 46.2), (111.0, 46.2), (111.0, 49.4)]},
            {"span": ("end", C(39.8), "left"), "mat": "plaster", "pts": [(111.0, 49.4), (118.0, 49.5)]},
            {"span": ("corner", C(39.8), C(29.2), *_ORL_SOUTH), "mat": "plaster", "pts": [(118.0, 49.5), (118.0, 58.0), (132.0, 58.0)], "ends": "plaster"},
            {"span": ("end", C(29.2), "left"), "mat": "plaster", "pts": [(118.0, 49.5), (118.0, 52.0), (124.0, 52.0), (124.0, 54.2), (134.0, 54.2)]},
            {"span": ("end", C(39.8), "left"), "mat": "plaster", "pts": [(134.0, 52.0), (134.0, 62.6)]},
            {"span": ("corner", C(65.6), C(39.4), *_ORL_SOUTH), "mat": "slab", "pts": [(83.58, 26.4), (92.0, 26.4)]},
            {"span": ("corner", C(65.6), C(39.4), *_ORL_SOUTH), "mat": "plaster", "pts": [(92.0, 26.4), (92.0, 31.6)]},
            # What closes the building behind the corners' stairs.
            {"span": ("corner", C(67.5), C(57.2)), "mat": "plaster", "pts": [(128.0, 32.0), (128.0, 47.0), (128.0, 62.6)]},
            {"span": ("corner", C(67.5), C(57.2)), "mat": "slab", "pts": [(80.6, 33.3), (110.0, 48.0), (128.0, 48.0)]},
            # The upper deck: the ledge behind its whole sections' front rows,
            # the platforms of the others.
            *({"span": sp, "mat": m, "pts": pts} for sp in _ORL_WHOLE for m, pts in (("green", [(135.15, 71.6), (135.15, 74.2)]), ("slab", [(135.15, 74.2), (139.1, 74.2)]))),
            *({"span": sp, "mat": m, "pts": pts, **({"ends": "green"} if m == "green" else {})} for sp in _ORL_PLAT for m, pts in (("cream", [(129.5, 67.8), (130.4, 67.8), (130.4, 74.4), (130.9, 74.4)]), ("slab", [(130.9, 73.6), (147.2, 73.6)]))),
            *({"span": ("side", S(19.4)) if sp[0] == "side" else sp, "mat": "tanEdge", "pts": [(130.65, 74.4), (130.65, 74.5)], "rail": 2.4} for sp in _ORL_PLAT),
            # (The ways out at the back of them.)
            *({"span": ("at", s, 3.6, *(_ORL_NORTH if s == C(0) else ("fl", "fr", "nl", "nr"))), "mat": m, "pts": pts} for s in (*_ORL_DOORS, C(0)) for m, pts in (("black", [(146.95, 73.6), (146.95, 80.9)]),)),
            # The bar's floor and the blue wall over it.
            {"span": _ORL_BAR, "mat": "slab", "pts": [(135.15, 71.6), (135.15, 73.6), (150.0, 73.6)], "rail": None},
            {"span": _ORL_BAR, "mat": "tanEdge", "pts": [(135.3, 73.6), (135.3, 73.7)], "rail": 3.4},
            {"span": _ORL_BAR, "mat": "trim", "pts": [(150.0, 88.0), (150.0, 98.0), (152.0, 107.6)]},
            # The wall behind the last rows, blue between pale columns; the
            # white ceiling over them, the dark over that.
            {"span": ("side", C(68), "far"), "mat": "slab", "pts": [(160.6, 92.0), (161.4, 92.0)]},
            {"span": ("side", C(68), "far"), "mat": "green", "pts": [(161.2, 91.6), (161.2, 101.0), (162.0, 101.0)]},
            {"span": ("from", "fr", C(68), "fl", C(68)), "mat": "green", "pts": [(161.2, 91.6), (161.2, 99.6), (161.2, 107.6)]},
            {"span": ("ring",), "mat": "panel", "pts": [(162.0, 106.8), (146.4, 109.6)], "spots": 26.0},
            {"span": ("ring",), "mat": "panel", "pts": [(146.4, 109.6), (146.0, 109.9), (146.0, 111.6)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(146.0, 111.6), (147.0, 112.6), (147.0, 126.0)]},
        ],
        "columns": [
            {"at": _ORL_UP[:4], "only": _ORL_FL, "D": 160.0, "z": (92.0, 107.4), "r": 1.7, "mat": "column", "seams": 99.0},
            {"at": _ORL_UP[:4], "only": _ORL_NL, "D": 160.0, "z": (92.0, 107.4), "r": 1.7, "mat": "column", "seams": 99.0},
            {"at": _ORL_UP[4:], "D": 160.0, "z": (92.0, 107.4), "r": 1.7, "mat": "column", "seams": 99.0},
            {"at": [C(7.4)], "only": _ORL_NORTH, "D": 160.0, "z": (92.0, 107.4), "r": 1.7, "mat": "column", "seams": 99.0},
        ],
        "walls": [
            # The pale walls between the clubs and what is beside them, down
            # their slopes.
            {"at": C(58.2), "only": _ORL_NORTH, "mat": "cream", "pts": [(80.6, 32.0), (128.0, 48.0), (128.0, 62.6), (108.0, 53.4), (80.6, 36.2)]},
            {"at": C(40.3), "only": _ORL_NORTH, "mat": "cream", "pts": [(80.6, 32.0), (120.0, 48.0), (120.0, 60.4), (80.6, 36.4)]},
            {"at": C(57.6), "only": _ORL_SOUTH, "mat": "cream", "pts": [(80.6, 32.0), (118.0, 32.0), (118.0, 62.6), (110.0, 62.6), (101.0, 52.0), (80.6, 36.4)]},
            {"at": C(39.4), "only": _ORL_SOUTH, "mat": "cream", "pts": [(80.2, 26.0), (118.0, 32.0), (118.0, 58.0), (111.0, 58.0), (104.0, 46.0), (98.0, 43.0), (80.2, 35.4)]},
            {"at": C(60.6), "only": _ORL_FL, "mat": "plaster", "pts": [(80.6, 32.0), (120.0, 47.8), (120.0, 53.2), (104.0, 48.4), (80.6, 36.0)]},
            {"at": C(61.4), "only": _ORL_NL, "mat": "woodLight", "pts": [(80.6, 32.0), (118.0, 47.7), (118.0, 53.2), (108.0, 50.8), (80.6, 36.0)]},
            *({"at": s, "only": _ORL_NL, "mat": "woodLight", "pts": [p for r in range(5) for p in ((81.0 + 5.95 * r, 36.6 + 3.29 * r), (81.0 + 5.95 * (r + 1), 36.6 + 3.29 * r))] + [(110.7, 46.4), (80.9, 33.2)]} for s in (S(1.2), S(36), C(80), C(68))),
            # The loges' ends.
            *({"at": s, **o, "mat": "plaster", "thick": 0.7, "pts": [(63.0, 14.0), (90.0, 14.0), (90.0, 31.6), (73.0, 31.6), (72.6, 24.4)]} for s, o in ((C(70.0), {}), (C(64.0), {"only": _ORL_NORTH}))),
            {"at": C(42.0), "only": _ORL_NORTH, "mat": "plaster", "thick": 0.7, "pts": [(70.4, 16.0), (90.0, 16.0), (90.0, 31.6), (73.0, 31.6), (70.4, 24.4)]},
            {"at": C(38.5), "only": _ORL_NORTH, "mat": "plaster", "thick": 0.7, "pts": [(70.4, 16.0), (90.0, 16.0), (90.0, 31.6), (73.0, 31.6), (70.4, 24.4)]},
            {"at": C(14.6), "only": _ORL_NORTH, "mat": "plaster", "thick": 0.7, "pts": [(70.4, 16.0), (90.0, 16.0), (90.0, 31.6), (73.0, 31.6), (70.4, 24.4)]},
            # The bar's sides, blue.
            {"at": C(13.6), "only": _ORL_SOUTH, "mat": "green", "thick": 0.8, "pts": [(135.15, 71.6), (168.0, 71.6), (168.0, 106.8), (150.0, 106.8), (146.0, 86.0), (135.15, 78.0)]},
        ],
        "boxes": _orl_lattice(),
        "blocks": [
            # The chairs on the floor: three rows along each side, the table
            # in the middle of the far one; four and three behind each basket.
            *({"at": (x0 + w / 2, -5.1), "face": 90, "w": w, "rows": 3, "pitch": 2.9, "z0": 0.02, "rise": 0.24} for x0, w in ((-6.0, 24.3), (19.9, 12.6), (61.5, 12.4), (75.8, 24.4))),
            *({"at": (x0 + w / 2, 55.6), "face": 270, "w": w, "rows": 3, "pitch": 2.9, "z0": 0.02, "rise": 0.24} for x0, w in ((-9.6, 18.0), (12.4, 32.8), (48.6, 32.4), (84.7, 17.8))),
            {"at": (-12.6, 6.0), "face": 0, "w": 21.4, "rows": 4, "pitch": 2.9, "z0": 0.02, "rise": 0.24},
            {"at": (-12.6, 43.4), "face": 0, "w": 18.0, "rows": 3, "pitch": 2.9, "z0": 0.02, "rise": 0.24},
            {"at": (106.6, 6.0), "face": 180, "w": 21.0, "rows": 4, "pitch": 2.9, "z0": 0.02, "rise": 0.24},
            {"at": (106.6, 44.0), "face": 180, "w": 19.4, "rows": 4, "pitch": 2.9, "z0": 0.02, "rise": 0.24},
        ],
    },
}
ARENAS["orlando"] = ORLANDO


# WASHINGTON - Capital One Arena (opened December 1997 as the MCI Center), as
# it is in the 2026-27 season, halfway through being made over: black seats,
# the Lexus Vaults across the far side's lower rows from 2025, the 2019 center
# board, four boards in the corners and the ring of light under the roof. Its
# plan (2026-12-23) off the team's own seat views, every seat's place known
# (each row a straight line to a tenth of a foot), checked on the court's lines.
#   Seven flats to a quarter, every fifteen degrees, every deck on the same
# ones. A lower bowl of nineteen rows, the ends' first fourteen up on a wall,
# a way out to the floor at each corner under the last five; suites, the 200
# level along the sides and round the corners, suites, the 400 level all
# round. The left end's boxes and lounge, the right one's two rows of loges.
_WAS_BASE = (43.6, 61.7, 77.7, 90.3, 98.7, 102.4, 101.0)  # how far each flat is from the middle, a side's first
_WAS_F = 18.6
_WAS_FACETS = [(75.7, 43.6), (83.5, 41.5), (89.9, 37.8), (95.2, 32.5), (99.1, 25.7), (101.0, 18.7)]
_WAS_B = [_facet_c(_WAS_FACETS, 6.0, i) for i in range(6)]
_WAS_N = [(math.sin(math.radians(15 * i)), math.cos(math.radians(15 * i))) for i in range(7)]


def _was(x, y):
    """A point on the plan (any quarter's: x along the court, y across it from
    the middle of the floor) as so many feet round its row, so far out."""
    x, y = abs(x), abs(y)
    more, i = max((x * a + y * b - w, i) for i, ((a, b), w) in enumerate(zip(_WAS_N, _WAS_BASE)))
    h = [w + more for w in _WAS_BASE]
    at = lambda j: ((h[j] * _WAS_N[j + 1][1] - h[j + 1] * _WAS_N[j][1]) / (_WAS_N[j][0] * _WAS_N[j + 1][1] - _WAS_N[j + 1][0] * _WAS_N[j][1]), (h[j + 1] * _WAS_N[j][0] - h[j] * _WAS_N[j + 1][0]) / (_WAS_N[j][0] * _WAS_N[j + 1][1] - _WAS_N[j + 1][0] * _WAS_N[j][1]))
    v = [(0.0, h[0]), *(at(j) for j in range(6))]
    return ("R", sum(math.dist(a, b) for a, b in zip(v, v[1:i + 1])) + math.dist(v[i], (x, y)), _WAS_F + more)


_WAS_MATS = ("slab", "riserL", "concreteL")
_WAS_SEAT = {"seatW": 1.7, "mats": _WAS_MATS, "accent": "panel", "wayMat": "panel"}
_WAS_LOW = [(1, 0.58), (2, 0.67), (3, 0.74), (4, 0.84), (5, 0.92), (6, 0.95), (7, 1.0), (8, 1.04), (10, 1.08), (12, 1.125)]
_was_low = lambda r: 1.34 + sum([h for r0, h in _WAS_LOW if r0 <= j][-1] for j in range(1, r + 1))  # noqa: E731
_was_d = lambda r: _WAS_F + 2.75 * r  # noqa: E731
_was_end = lambda r: 5.95 + 0.58 * min(r, 12) + 0.62 * max(0, r - 12)  # noqa: E731
_WAS_TOP = 14.62  # row P, the first of the last five, all round
_WAS_Q = ("fl", "fr", "nl", "nr")
_was_line = lambda *p: {"line": list(p)}  # noqa: E731


def _was_pt(p, v, r):
    return ("P", p[0] + v[0] * r, p[1] + v[1] * r)


# Where a side's rows and an end's stop at the way out to the floor.
_WAS_CUT_S = [_was_pt((89.9, 37.45), (1.692, 2.192), r) for r in range(15)]
_WAS_CUT_E = [_was_pt((97.2, 28.9), (2.2, 1.707), r) for r in range(15)]


def _was_low_decks():
    side = {
        "span": ("side", _WAS_CUT_S[0]), "edge": [(_was_d(r), p) for r, p in enumerate(_WAS_CUT_S)], "front": _WAS_F, "rd": 2.75, "rows": 14, "on": _WAS_TOP,
        "z0": 1.34, "rises": _WAS_LOW, **_WAS_SEAT, "kind": "lower", "wall": "cream", "foot": 0.0, "lip": 0.0, "ends": [(0.0, "riserL", 0.5)],
        # (The Vaults' place, and their two ways in.)
        "gaps": [], "late": [(("side", ("S", 41.2, 40.0), "far"), 9), (("at", ("S", 29.0, 45.0), 5.9, "fl", "fr"), 10)],
        "aisles": [{"at": S(20.0), "only": ("nl", "nr")}, {"at": S(20.5), "only": ("fl", "fr"), "rows": (9, 14)}, S(60.0), _was_line((82.05, 43.7), (99.0, 90.5))],
    }
    end = {
        "span": ("end", _WAS_CUT_E[0]), "edge": [(_was_d(r), p) for r, p in enumerate(_WAS_CUT_E)], "front": _WAS_F, "rd": 2.75, "rows": 14, "on": _WAS_TOP,
        "z0": 5.95, "rises": [(1, 0.58), (13, 0.62)], **_WAS_SEAT, "kind": "lower", "wall": "black", "foot": 0.0, "lip": 0.0, "ends": [(0.0, "boxFront", 0.5)], "rail": 3.2,
        "aisles": [E(0), _was_line((102.2, 20.6), (151.35, 28.4))],
    }
    # (Red along the left end's sides this season, by the lofts.)
    left, right = ({**end, "span": (*end["span"], e), "ends": [(0.0, m, 0.5)]} for e, m in (("left", "boxFront"), ("right", "riserL")))
    top = {
        "span": ("ring",), "front": _was_d(14), "rd": 2.75, "rows": 5, "z0": _WAS_TOP, "rises": [(1, 1.165)], **_WAS_SEAT, "kind": "lower", "wall": "plaster", "foot": 10.4,
        "aisles": [{"at": S(20.0), "only": ("nl", "nr")}, {"at": S(20.5), "only": ("fl", "fr")}, S(60.0), _was_line((82.05, 43.7), (99.0, 90.5)), _was_line((125.7, 58.7), (133.65, 66.5)), _was_line((102.2, 20.6), (151.35, 28.4)), E(0)],
    }
    # The Vaults: six deep rows up on a wall, one stand of them at the middle
    # and one each side of it, set back.
    vault = {"rows": 6, "seatW": 1.95, "mats": _WAS_MATS, "wall": "fascia", "foot": 0.0, "lip": 0.35, "cap": "alum"}
    mid = {"span": ("side", S(23.1), "far"), "front": 24.0, "rd": 3.225, "z0": 4.6, "rise": (0.75, 0.0), "on": _was_low(9), "kind": "lower", "aisles": [S(20.5)], **vault}
    wing = {"front": 26.8, "rd": 3.215, "z0": 5.0, "rise": (0.85, 0.0), "kind": "lower", **vault}
    return [side, left, right, top, mid, {"span": ("from", "fl", S(36.7), "fl", S(23.1)), **wing}, {"span": ("from", "fr", S(23.1), "fr", S(36.7)), **wing}]


_WAS_L2 = {"front": 71.6, "rd": 2.9, "z0": 30.83, "rise": (1.755, 0.0)}
_was_2 = lambda r: 71.6 + 2.9 * r  # noqa: E731
_was_2z = lambda r: 30.83 + 1.755 * r  # noqa: E731
_WAS_EDGE2 = [("P", 121.0, 78.6), ("P", 127.4, 80.4), ("P", 132.0, 81.0), ("P", 136.0, 81.7), ("P", 139.6, 82.2), ("P", 143.4, 82.6), ("P", 146.6, 83.4), ("P", 150.2, 83.8), ("P", 153.0, 85.2), ("P", 155.2, 87.2), ("P", 157.6, 89.1), ("P", 160.0, 91.0)]
_was_off = lambda r: ("P", _WAS_EDGE2[r][1] + 0.2, _WAS_EDGE2[r][2] - 0.7)  # noqa: E731
# The 200 level's ways in: at every aisle, down through its upper rows.
_WAS_2A = _was_line((101.3, 96.6), (105.8, 107.3))
_WAS_2B = _was_line((121.5, 86.3), (128.7, 95.6))
_WAS_LOGE = (_was(81.8, 110.0), _was(104.9, 105.3))  # the boxes behind six rows, a corner's


def _was_200():
    way = {"w": 5.6, "rows": (6, 10), "door": 7.4, "sign": 0.9, "lip": 0.5, "stairW": 3.6, "stairs": (-1, 1), "exit": True, "endMat": "plaster", "h0": 2.4, "signMat": "panel"}
    return {
        "span": ("side", _WAS_EDGE2[0]), "edge": [(_was_2(r), p) for r, p in enumerate(_WAS_EDGE2)], **_WAS_L2, "rows": 11, **_WAS_SEAT, "stepFace": "boxFront", "kind": "bal", "wall": None, "foot": 29.4, "rail": 2.6,
        "ends": [(0.0, "panel", 2.6)],
        "aisles": [{"at": S(17.0), "rows": (0, 6)}, {"at": S(50.4), "rows": (0, 6)}, {"at": S(78.6), "rows": (0, 6)}, {**_WAS_2A, "rows": (0, 6)}, {**_WAS_2B, "rows": (0, 6)}],
        "ways": [
            {"at": [S(50.4)], **way},
            {"at": [S(20.2)], **way, "stairs": (1,)},
            {"at": [_was(128.0, 94.7)], "only": ("fl", "fr", "nl"), **way},
            {"at": [_was(79.0, 118.8)], **way, "stairs": (-1,)},
        ],
        "short": [
            (("side", ("S", 16.6, 95.0)), 6),
            *((("corner", *_WAS_LOGE, q), 6) for q in ("fl", "fr", "nl")),
            (("corner", _WAS_LOGE[0], _was(160.0, 91.5), "nr"), 6),
        ],
    }


_WAS_L4 = {"front": 104.8, "rd": 2.75, "z0": 61.33, "rise": (2.0, 0.0)}
_was_4 = lambda r: 104.8 + 2.75 * r  # noqa: E731
_was_4z = lambda r: 61.33 + 2.0 * r  # noqa: E731
_WAS_4A = [S(19.5), S(51.6), _was_line((83.0, 131.6), (88.0, 170.1)), _was_line((112.95, 124.7), (127.75, 160.65)), _was_line((140.0, 110.4), (163.7, 141.15)), _was_line((162.5, 89.45), (193.4, 113.1)), _was_line((178.9, 63.45), (214.7, 78.4)), _was_line((187.9, 34.1), (226.4, 39.3)), E(0)]
_WAS_4W = [S(19.5), S(51.6), _was(84.6, 141.9), _was(116.8, 134.1), _was(146.3, 118.6), _was(170.7, 95.8), _was(188.4, 67.5), _was(198.3, 35.6), E(0)]
_WAS_FAR4 = ("side", _was(121.5, 150.0), "far")


def _was_400():
    own = lambda a, rows: {**(a if isinstance(a, dict) else {"at": a}), "rows": rows}  # noqa: E731
    return {
        "span": ("ring",), **_WAS_L4, "rows": 16, **_WAS_SEAT, "stepFace": "boxFront", "kind": "upper", "wall": "slab", "foot": 60.2, "lip": 0.0,
        "short": [(_WAS_FAR4, 12)],
        "aisles": [own(a, r) for a in _WAS_4A for r in ((0, 2), (7, 16))],
        "ways": [{"at": _WAS_4W, "w": 6.2, "rows": (2, 7), "door": 7.4, "sign": 1.6, "lip": 0.8, "stairW": 3.8, "exit": True, "endMat": "concourse", "signMat": "fascia"}],
    }


_WAS_SUITE = {"mats": ("suiteWall", "suiteWall", "column"), "floor": "suiteFloor", "lights": 3, "lit": 6.5, "cove": 2.0}
_WAS_ENDS = lambda x, y: ("from", "fr", _was(x, y), "nr", _was(x, y)), lambda x, y: ("from", "nl", _was(x, y), "fl", _was(x, y))  # noqa: E731
_was_ends = lambda x, y: [f(x, y) for f in _WAS_ENDS]  # noqa: E731
_WAS_UP = [(141.3, 71.5), (146.0, 72.0), (150.4, 72.6), (153.4, 74.6), (156.4, 76.6), (158.6, 78.2)]


def _was_end_decks():
    """Behind the ends' last row: a walk with a row of seats out along it, five
    more over it, the ways in between them; the right end's loges, the left
    one's lounge."""
    out = []
    v = {"front": 80.9, "rd": 2.9, "rows": 5, "z0": 27.75, "rises": [(1, 1.47), (3, 1.5)]}
    way = {"w": 5.0, "rows": (0, 4), "door": 7.6, "foot": 23.34, "sign": 1.0, "signMat": "panel", "lip": 0.9, "stairW": 3.4, "exit": True, "endMat": "plaster", "h0": 2.4}
    for sp, u in zip(_was_ends(147.9, 69.4), _was_ends(141.6, 63.6)):
        q = sp[1], sp[3]
        out.append({
            "span": sp, **v, **_WAS_SEAT, "kind": "lower", "wall": "panel", "foot": 23.34, "lip": 0.2, "rail": 2.8,
            "aisles": [_was_line((157.5, 52.4), (168.0, 58.4))],
            "ways": [{"at": [E(0)], "only": q, **way}, {"at": [_was(168.0, 30.9)], "only": q, **way}],
        })
        out.append({
            "span": u, "front": 71.4, "rd": 3.4, "rows": 1, "z0": 23.36, "rise": (0.0, 0.0), **_WAS_SEAT, "kind": "lower", "wall": None, "handrails": False,
            "gaps": [("at", E(0, 73.0), 7.4, q[0]), *(("from", a, _was(150.4, 49.0), a, _was(156.4, 24.6)) if a in ("fr", "nl") else ("from", a, _was(156.4, 24.6), a, _was(150.4, 49.0)) for a in q)],
        })
    right, left = _was_ends(159.6, 86.0)
    out.append({"span": right, "front": 101.1, "rd": 3.45, "rows": 3, "z0": 38.0, "rise": (1.7, 0.0), **_WAS_SEAT, "seatW": 2.1, "kind": "bal", "wall": "panel", "foot": 33.6, "lip": 2.7, "handrails": False, "aisles": [_was_line((172.0, 62.0), (180.0, 66.5)), E(0), _was_line((184.0, 32.0), (192.0, 34.0))]})
    out.append({"span": right, "front": 105.6, "rd": 4.2, "rows": 2, "z0": 51.9, "rise": (1.75, 0.0), **_WAS_SEAT, "seatW": 2.1, "kind": "bal", "wall": None, "handrails": False})
    out.append({"span": left, "front": 96.6, "rd": 4.05, "rows": 4, "z0": 36.4, "rise": (1.63, 0.0), **_WAS_SEAT, "seatW": 2.1, "kind": "bal", "wall": "panel", "foot": 33.6, "lip": 2.4, "handrails": False, "aisles": [_was_line((176.0, 60.0), (190.0, 66.0)), E(0)]})
    return out


def _was_strips():
    out = []
    add = lambda sp, m, pts, **more: out.append({"span": sp, "mat": m, "pts": pts, **more})  # noqa: E731
    ring = ("ring",)
    side = ("side", _was(122.6, 79.6))
    # The floor out to the stands, on out through the corners.
    for q in _WAS_Q:
        add(("corner", _was(88.0, 41.5), _was(99.8, 24.0), q), "tunnelFloor", [(18.5, 0.015), (38.0, 0.015), (57.0, 0.015), (74.0, 0.015)])
    # Behind the sides' last row: the blue wall up to the suites, its pale cap;
    # the suites' floor, the soffit out to the ribbon board.
    low = ("side", _was(131.3, 70.4))
    add(low, "panel", [(70.9, 19.3), (70.9, 23.5)])
    add(low, "alum", [(70.9, 23.5), (70.9, 23.8), (71.5, 23.8), (71.5, 22.0)])
    add(side, "plaster", [(88.0, 29.4), (71.2, 29.4)], n=2)
    add(side, "ribbon", [(71.2, 29.4), (71.2, 32.2)])
    add(side, "slab", [(71.2, 32.2), (71.6, 32.2), (71.6, 30.83)])
    # Over the 200 level's last row, up to the suites over it.
    add(side, "panel", [(103.5, _was_2z(10)), (103.5, 52.6)])
    add(("side", ("S", 23.0, 95.0)), "panel", [(97.0, 49.0), (96.6, 49.0), (96.6, 53.0), (103.6, 53.0)])
    for q in ("fl", "fr", "nl"):
        lo = ("corner", *_WAS_LOGE, q)
        add(lo, "panel", [(97.0, 49.4), (96.4, 49.4), (96.4, 50.0)])
        add(lo, "ribbon", [(96.4, 50.0), (96.4, 52.4)])
        add(lo, "panel", [(96.4, 52.4), (96.4, 52.9), (103.6, 52.9)])
    # The counters behind the sixth row, pale.
    for sp in (("side", ("S", 15.4, 95.0)), *(("corner", *_WAS_LOGE, q) for q in _WAS_Q)):
        add(sp, "cream", [(_was_2(6), _was_2z(5)), (_was_2(6), _was_2z(5) + 3.0), (_was_2(6) + 1.6, _was_2z(5) + 3.0), (_was_2(6) + 1.6, _was_2z(5) + 1.6)])
        add(sp, "slab", [(_was_2(6), _was_2z(5) + 1.6), (103.4, _was_2z(5) + 1.6)])
    # (The near right corner's: a floor of its own on from the boxes.)
    nr = ("corner", _WAS_LOGE[1], _was(160.0, 90.0), "nr")
    add(nr, "panel", [(_was_2(6), _was_2z(5)), (_was_2(6), _was_2z(5) + 3.4), (_was_2(6) + 0.6, _was_2z(5) + 3.4), (_was_2(6) + 0.6, _was_2z(5) + 1.6)])
    add(nr, "slab", [(_was_2(6), _was_2z(5) + 1.6), (103.4, _was_2z(5) + 1.6)])
    add(nr, "panel", [(103.4, _was_2z(5) + 1.6), (103.4, 52.9)])
    # The ends: the blue wall behind the last row, the walk, the wall up to
    # the loges and the lounge.
    for a, b, c in zip(_was_ends(137.0, 66.9), _was_ends(147.0, 69.0), _was_ends(159.6, 86.0)):
        gaps = [("at", _was(152.0, 28.5), 2.6, a[1], a[3]), ("at", E(0, 72.0), 2.6, a[1])]
        add(a, "panel", [(70.9, 19.3), (70.9, 24.5)], gaps=gaps)
        add(a, "alum", [(70.9, 24.5), (70.9, 24.8), (71.4, 24.8), (71.4, 23.34)], gaps=gaps)
        add(a, "slab", [(70.9, 23.34), (75.0, 23.34), (80.95, 23.34)])
        add(b, "slab", [(95.4, 33.6), (101.2, 33.6)])
        # (A pale box out over the walk beside each outer way in.)
        for q in a[1], a[3]:
            add(("corner", _was(157.4, 48.6), _was(161.4, 37.2), q), "woodLight", [(77.6, 23.34), (77.6, 29.8), (80.9, 29.8), (80.9, 27.75)], ends="woodLight")
        # The second ribbon board of the ends, the soffit under it.
        add(c, "plaster", [(118.0, 50.1), (104.1, 50.1)], n=2)
        add(c, "ribbon", [(104.1, 50.1), (104.1, 53.5)])
        add(c, "slab", [(104.1, 53.5), (104.5, 53.5), (104.5, 51.9), (105.7, 51.9)])
    # The corners between a side's 200 level and an end's rows: a floor, the
    # blue wall behind it.
    for q in _WAS_Q:
        gap = ("corner", _was(128.0, 82.0), _was(165.0, 78.0), q)
        add(gap, "slab", [(71.4, 23.34), (86.0, 23.34), (103.0, 23.34)])
        add(gap, "panel", [(103.0, 23.34), (103.0, 38.0), (103.0, 52.6)])
    # The ring over the suites: its board, the rail over it.
    add(ring, "plaster", [(122.0, 60.1), (104.6, 60.1)], n=2)
    add(ring, "ribbon", [(104.6, 60.1), (104.6, 63.2)])
    add(ring, "slab", [(104.6, 63.2), (105.0, 63.2), (105.0, 61.33)], rail=1.6)
    # Behind the 400 level's last rows, pale; the far side's, closer in, over
    # the press's long window.
    add(ring, "plaster", [(_was_4(16) + 0.1, _was_4z(15)), (_was_4(16) + 0.1, 104.0)], n=2, gaps=[_WAS_FAR4])
    add(_WAS_FAR4, "plaster", [(152.0, 94.6), (144.6, 94.6)])
    add(_WAS_FAR4, "plaster", [(_was_4(12) + 0.1, _was_4z(11)), (_was_4(12) + 0.1, 87.2), (144.6, 87.2), (144.6, 94.6)], n=2, gaps=[("side", ("S", 50.0, 144.0), "far")])
    mid = ("side", ("S", 50.0, 144.0), "far")
    add(mid, "plaster", [(_was_4(12) + 0.1, _was_4z(11)), (_was_4(12) + 0.1, 87.2), (142.0, 87.2)], n=2)
    add(mid, "green", [(142.0, 87.2), (142.0, 93.4)])
    add(mid, "plaster", [(142.0, 93.4), (142.0, 94.6), (144.6, 94.6)])
    add(_WAS_FAR4, "plaster", [(152.0, 94.6), (152.0, 104.0)], n=2)
    add(ring, "black", [(152.4, 102.0), (152.4, 130.0)], n=2)
    # The ring of light under the roof, leaning in over the last rows; along
    # the far side ten feet closer, straight past the first bend.
    b0, b1 = C(_WAS_B[0]), C(_WAS_B[1])
    bow = [(S(0), -9.2), (S(60.0), -9.2), (b0, -9.2), (b1, 0.0)]
    for sp, more in ((("from", "fr", b1, "fl", b1), {}), (("from", "fl", b1, "fr", b1), {"bow": bow})):
        add(sp, "plaster", [(123.6, 100.2), (123.6, 100.6), (124.2, 100.6)], **more)
        add(sp, "ribbon", [(131.7, 96.0), (123.6, 100.2)], **more)
        add(sp, "black", [(124.2, 100.6), (132.3, 96.4), (131.7, 96.0)], **more)
    return out


def _was_ways():
    """The ways out to the floor at the corners, and the two between the Vaults
    and the rows beside them."""
    X, Y = 47.0, 25.0
    out = []
    quad = lambda m, pts, o: out.append({"mat": m, "pts": pts, "out": o})  # noqa: E731
    # The floor out to the stands, round the game's own.
    h = [w - 0.05 for w in _WAS_BASE]
    v = [(0.0, h[0])]
    for (a, b), (c, d), p, q in zip(_WAS_N, _WAS_N[1:], h, h[1:]):
        v.append(((p * d - q * b) / (a * d - c * b), (q * a - p * c) / (a * d - c * b)))
    v.append((h[6], 0.0))
    for sx in (-1, 1):
        for sy in (-1, 1):
            w = lambda p, z=0.015: (X + sx * p[0], Y + sy * p[1], z)  # noqa: E731
            quad("tunnelFloor", [w((0.0, 31.0)), w((58.0, 31.0)), w(v[1]), w(v[0])], (0, 0, 1))
            quad("tunnelFloor", [w((58.0, 31.0)), w((58.0, 0.0)), w(v[7]), w(v[6])], (0, 0, 1))
            for i in (1, 3):
                quad("tunnelFloor", [w((58.0, 31.0)), w(v[i]), w(v[i + 1]), w(v[i + 2])], (0, 0, 1))
            quad("tunnelFloor", [w((58.0, 31.0)), w(v[5]), w(v[6])], (0, 0, 1))
    a, b = _WAS_CUT_S[-1][1:], _WAS_CUT_E[-1][1:]
    far = lambda p: (p[0] + 11.0, p[1] + 11.0)  # noqa: E731
    for sx in (-1, 1):
        for sy in (-1, 1):
            w = lambda p, z: (X + sx * p[0], Y + sy * p[1], z)  # noqa: E731
            for p, q, o in ((a, far(a), (0.7 * sx, -0.7 * sy, 0)), (b, far(b), (-0.7 * sx, 0.7 * sy, 0))):
                quad("tunnelWall", [w(p, 0.0), w(q, 0.0), w(q, 10.4), w(p, 10.4)], o)
            quad("suiteCeil", [w(a, 10.4), w(b, 10.4), w(far(b), 10.4), w(far(a), 10.4)], (0, 0, -1))
            quad("concourse", [w(far(a), 0.0), w(far(b), 0.0), w(far(b), 10.4), w(far(a), 10.4)], (-0.7 * sx, -0.7 * sy, 0))
        # The Vaults': the floor, their outer wall up beside the rows, the
        # stand's own side, the mouth at the back under a pale band.
        x = lambda v, y, z: (X + sx * v, Y - y, z)  # noqa: E731
        i, o, back, deep = 36.75, 41.15, 68.3, 80.0
        quad("tunnelFloor", [x(i - 14.0, 43.5, 0.02), x(o, 43.5, 0.02), x(o, 51.8, 0.02), x(i - 14.0, 51.8, 0.02)], (0, 0, 1))
        quad("tunnelFloor", [x(i, 51.8, 0.02), x(o, 51.8, 0.02), x(o, deep, 0.02), x(i, deep, 0.02)], (0, 0, 1))
        t = [(43.6 + 2.75 * r, _was_low(min(r, 8)) + 0.7) for r in (0, 2, 4, 6, 8, 9)]
        for (y0, z0), (y1, z1) in zip(t, t[1:]):
            quad("fascia", [x(o, y0, 0.0), x(o, y1, 0.0), x(o, y1, z1), x(o, y0, z0)], (-sx, 0, 0))
            quad("alum", [x(o, y0, z0), x(o, y1, z1), x(o + 0.45, y1, z1), x(o + 0.45, y0, z0)], (0, 0, 1))
            quad("fascia", [x(o + 0.45, y0, 0.0), x(o + 0.45, y1, 0.0), x(o + 0.45, y1, z1), x(o + 0.45, y0, z0)], (sx, 0, 0))
        y0, y1, z0, z1 = 51.8, 71.1, 5.6, 10.9
        quad("fascia", [x(i, y0, 0.0), x(i, y1, 0.0), x(i, y1, z1), x(i, y0, z0)], (sx, 0, 0))
        quad("alum", [x(i, y0, z0), x(i, y1, z1), x(i - 0.45, y1, z1), x(i - 0.45, y0, z0)], (0, 0, 1))
        quad("plaster", [x(i, back, 7.6), x(o, back, 7.6), x(o, back, 11.2), x(i, back, 11.2)], (0, 1, 0))
        quad("alum", [x(i, back, 11.2), x(o, back, 11.2), x(o, back - 0.5 + 1.0, 11.2), x(i, back + 0.5, 11.2)], (0, 0, 1))
        quad("suiteCeil", [x(i, back, 7.6), x(o, back, 7.6), x(o, deep, 7.6), x(i, deep, 7.6)], (0, 0, -1))
        for v, w in ((i, sx), (o, -sx)):
            quad("tunnelWall", [x(v, back, 0.0), x(v, deep, 0.0), x(v, deep, 7.6), x(v, back, 7.6)], (w, 0, 0))
        quad("concourse", [x(i, deep, 0.0), x(o, deep, 0.0), x(o, deep, 7.6), x(i, deep, 7.6)], (0, 1, 0))
        # The middle stand's side, forward of the one beside it, its steps up.
        quad("fascia", [x(23.1, 49.0, 0.0), x(23.1, 51.8, 0.0), x(23.1, 51.8, 4.9), x(23.1, 49.0, 4.9)], (sx, 0, 0))
    return out


def _was_floor():
    """What stands on the floor: two rows on low steps along each side; behind
    the right basket three of chairs, then three broad steps with tables along
    them; behind the left one two, then the lofts, dark booths on three steps."""
    X, Y = 47.0, 25.0
    out, boxes = [], []
    steps = ("slab", "riserL")
    ais = (-60.0, -20.0, 20.0, 60.0)
    out += [
        {"at": (X, Y + 36.5), "face": 270, "w": 148.0, "rows": 2, "pitch": 3.3, "z0": 1.06, "rise": 0.49, "aisles": ais, "aisleW": 4.0, "mats": steps},
        {"at": (X, Y - 36.4), "face": 90, "w": 148.0, "rows": 2, "pitch": 3.3, "z0": 0.85, "rise": 0.45, "aisles": ais, "aisleW": 4.0, "mats": steps},
        {"at": (X - 0.7, Y - 43.0), "face": 90, "w": 27.0, "rows": 1, "pitch": 3.3, "z0": 1.35, "mats": steps},
        {"at": (X + 63.8, Y), "face": 180, "w": 54.0, "rows": 3, "pitch": 3.95, "z0": 0.14, "rise": 0.45, "aisles": (0.0,), "aisleW": 7.6, "mats": steps},
        {"at": (X - 64.7, Y), "face": 0, "w": 54.0, "rows": 2, "pitch": 3.5, "z0": 0.14, "rise": 0.45, "aisles": (0.0,), "aisleW": 8.6, "mats": steps},
    ]
    bx = lambda m, x0, x1, y0, y1, z0, z1: boxes.append({"mat": m, "x": tuple(sorted((X + x0, X + x1))), "y": (Y + y0, Y + y1), "z": (z0, z1)})  # noqa: E731
    # The tables' steps: each a black counter, its chairs behind it.
    for x, z, y0, y1 in ((79.3, 1.76, 3.2, 26.8), (85.7, 3.16, 3.2, 26.8), (92.2, 4.46, 3.2, 18.0)):
        w = 2 * y1
        out.append({"at": (X + x, Y), "face": 180, "w": 2 * 27.6 if z < 4 else 2 * 22.0, "rows": 1, "pitch": 6.45 if z < 4 else 8.6, "z0": z, "mats": steps, "kind": None})
        out.append({"at": (X + x + 3.0, Y), "face": 180, "w": w, "rows": 1, "pitch": 2.4, "z0": z, "foot": z, "aisles": (0.0,), "aisleW": 2 * y0, "seatW": 2.3})
        for s in (-1, 1):
            bx("black", x + 0.5, x + 2.5, *sorted((s * y0, s * y1)), z, z + 2.55)
    # The lofts: three broad steps in a low wall, red along its front.
    red, dark = "boxFront", "fascia"
    for x, z, n in ((79.4, 3.25, 3), (86.9, 4.6, 3), (94.2, 6.0, 2)):
        d = 7.5 if n == 3 else 6.6
        out.append({"at": (X - x, Y), "face": 0, "w": 60.0 if n == 3 else 40.0, "rows": 1, "pitch": d, "z0": z, "mats": ("fascia", "black"), "kind": None})
        for s in (-1, 1):
            for j in range(n):
                wd = 7.4 if n == 3 else 8.6
                y0 = 2.6 + j * (wd + 0.3)
                a, b = sorted((s * y0, s * (y0 + wd)))
                # (A booth: low walls round three sides, a bench along its
                # back, a table.)
                bx(dark, -x - d + 0.3, -x - d + 1.0, a, b, z, z + 3.0)
                bx(dark, -x - d + 0.3, -x - 1.4, a, a + 0.5, z, z + 3.0)
                bx(dark, -x - d + 0.3, -x - 1.4, b - 0.5, b, z, z + 3.0)
                bx("slab", -x - 3.4, -x - 1.7, a + 1.6, b - 1.6, z + 2.1, z + 2.35)
                out.append({"at": (X - x - 3.3, Y + (a + b) / 2), "face": 0, "w": wd - 1.4, "rows": 1, "pitch": 2.4, "z0": z, "foot": z, "seatW": 1.75 if n == 3 else 1.8})
    bx(dark, -79.4, -78.95, -31.0, 31.0, 0.0, 6.0)
    bx(red, -78.95, -78.8, -31.0, 31.0, 2.9, 6.0)
    for s in (-1, 1):
        bx(dark, -94.0, -79.4, *sorted((s * 31.0, s * 30.6)), 0.0, 6.6)
        bx(red, -94.0, -78.8, *sorted((s * 31.15, s * 31.0)), 2.9, 6.6)
    return out, boxes


_WAS_BL, _WAS_BX = _was_floor()

WASHINGTON = {
    "SIDE_BACK": 18.6,
    "END_BACK": 54.0,
    "RC": 6.0,
    "FACETS": _WAS_FACETS,
    "WALL": "plain",
    "SEAT": "#1b1c20",
    "PANEL": "#2c4a68",
    "PLASTER": "#8f8b84",
    "COLUMN": "#8d8880",
    "SUITE_WALL": "#d8c29c",
    "BOX_FRONT": "#a3262e",
    "SLAB": "#7f7e7b",
    "RISER_L": "#59595a",
    "STEPS": "#a09d96",
    "CREAM": "#b3aea4",
    "WOOD_LIGHT": "#8f7a5c",
    "GREEN": "#24443c",
    "STEEL": "#3a4650",
    "CEIL": "#77746e",
    # (Each truss where it is, off the seat views' own roof laid flat.)
    "TRUSS_AT": (-137.6, -92.7, -56.6, -24.5, 0.0, 24.5, 56.6, 92.7, 137.6),
    "TRUSS_GRID": True,
    "TRUSS_GRID_AT": (-114.0, -76.5, -37.6, 0.0, 37.6, 76.5, 114.0),
    "TRUSS_PANEL": 18.8,
    "ROOF_Z": 130.0,
    "FLOOR_RING": True,
    # (Its lights: two rows along each side.)
    "CATWALK": [(-37.0, 131.0, -44.2, 94.2), (-37.0, 131.0, -80.6, 130.6)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 101.0,
    "SPEAKERS": False,
    # (A pipe along each side, in over the lower bowl.)
    "BANNERS_BACK": 48.0,
    "BANNERS_Z": 100.0,
    "BANNERS_NEAR": True,
    "DECKS": {
        "at": {"ribbon": 71.2, "ribbons": [(29.4, 32.2), (60.1, 63.2)], "upper": (104.8, 61.33), "top": (_was_4(16), _was_4z(15))},
        "bends": True,
        "aisleW": 4.0,
        "railMat": "alum",
        "decks": [*_was_low_decks(), _was_200(), _was_400(), *_was_end_decks()],
        "rooms": [
            # The suites behind the lower bowl; the ones over the 200 level.
            {"span": ("side", _was(129.6, 72.9)), "D": (71.6, 86.0), "z": (22.0, 29.4), "every": 18.6, "rows": 1, "step": 0.0, **_WAS_SUITE},
            {"span": ("side", _was(160.6, 86.6)), "D": (103.6, 118.0), "ceilD": 105.0, "z": (52.6, 60.1), "every": 12.6, "rows": 1, "step": 1.0, **_WAS_SUITE},
            # The bars behind the 200 level's sixth row.
            {"span": ("side", ("S", 15.6, 95.0)), "D": (96.8, 108.0), "z": (_was_2z(5) + 1.6, 49.0), "every": 15.6, "rows": 0, "mats": ("panel", "fascia", "column"), "lights": 3, "lit": 1.2},
            *({"span": ("corner", *_WAS_LOGE, q), "D": (96.8, 104.0), "z": (_was_2z(5) + 1.6, 49.4), "every": 24.0, "rows": 0, "mats": ("panel", "suiteWall", "panel"), "counter": False, "lights": 3, "lit": 1.6} for q in _WAS_Q),
            # The right end: the room behind its loges, windows and pale wood;
            # behind the boxes over them. The left end: its lounge, the suites.
            {"span": _was_ends(159.6, 86.0)[0], "D": (111.5, 124.0), "z": (41.4, 50.1), "every": 15.0, "rows": 0, "mats": ("woodLight", "woodLight", "panel"), "counter": False, "lights": 3, "lit": 2.4},
            {"span": _was_ends(159.6, 86.0)[0], "D": (114.1, 120.0), "z": (53.7, 60.1), "every": 24.0, "rows": 0, "mats": ("plaster", "suiteWall", "woodDark"), "counter": False, "lights": 2, "lit": 1.6},
            {"span": _was_ends(159.6, 86.0)[1], "D": (112.9, 126.0), "z": (41.3, 50.1), "every": 22.0, "rows": 0, "mats": ("woodDark", "woodLight", "panel"), "counter": True, "lights": 3, "lit": 1.6},
            {"span": _was_ends(159.6, 86.0)[1], "D": (105.6, 120.0), "z": (52.4, 60.1), "every": 15.0, "rows": 1, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 3.0, "cove": 1.2},
        ],
        "strips": _was_strips(),
        # (Where the far side's last rows stop short, on back to the others'.)
        "walls": [{"at": _WAS_FAR4[1], "only": ("fl", "fr"), "pts": [(_was_4(12) + 0.1, _was_4z(11)), (_was_4(12) + 0.1, 87.2), (144.6, 87.2), (144.6, 94.6), (152.0, 94.6), (152.0, 70.0)], "mat": "plaster", "thick": 0.3}],
        # (The rail down each side of the ends' rows, over the ways out.)
        "slants": [{"from": (_WAS_CUT_E[r], _was_d(r)), "to": (_WAS_CUT_E[s], _was_d(s)), "z": (_was_end(r) + 0.4, _was_end(s) + 0.4), "mat": m, "only": q, "rail": 3.0, "railMat": "alum"} for r, s in ((0, 7), (7, 14)) for m, q in (("boxFront", ("fl", "nl")), ("riserL", ("fr", "nr")))] + [
            # (The 200 level's slanted ends, one wall over the rows' own.)
            {"from": (_was_off(r), _was_2(r)), "to": (_was_off(t), _was_2(t)), "z": ((29.4, _was_2z(r) + 2.7), (29.4, _was_2z(t) + 2.7)), "mat": "panel"} for r, t in ((0, 3), (3, 7), (7, 11))
        ],
        "panels": _was_ways(),
        "boxes": _WAS_BX,
        "blocks": _WAS_BL,
    },
}


ARENAS["washington"] = WASHINGTON


# FEDEXFORUM (Memphis; opened September 2004). Measured from the team's own seat
# tour (235 of its pictures put right on the court's painted lines and on each
# other: every ring, row, aisle and way in read between them, to a foot), and
# photos of games there solved from the same lines, which win where they
# differ (its colors, the boards over the floor, this season's red deck
# behind the left basket). The scorer's table's side is the far one.
#   A building of twelve flats, thirty degrees from each to the next, every
# row and ring keeping them. Three sides of the lower bowl are fixed, sixteen
# or seventeen rows down to the floor; behind the right basket a stand that
# rolls out, on a black wall, a wing either side of it, passages out to the
# floor between them and the corners. A ring of suites open at the front, a
# ribbon board, ten rows over those; behind the left basket a terrace with a
# red front and tiers of counters instead. Suites, a second board, and one
# upper deck all round, higher along the sides; pale walls behind it, and a
# dark dome on trusses like a wheel's.
_MEM_MATS = ("slab", "riserL", "concreteL")
_MEM_SEAT = {"seatW": 1.75, "mats": _MEM_MATS, "accent": "plaster", "wayMat": "plaster"}
_MEM_LOW = {"front": 15.2, "rd": 2.777, "z0": 0.98, "rises": [(1, 0.4), (3, 0.45), (4, 0.53), (5, 0.9), (7, 0.8), (9, 0.95), (10, 1.0), (12, 0.95), (14, 1.05), (15, 1.12)]}
_MEM_RET = {"front": 20.0, "rd": 2.785, "z0": 5.06, "rise": (1.352, 0.0)}
_MEM_MID = {"front": 66.9, "rd": 2.86, "z0": 28.3, "rise": (1.61, 0.0)}
_MEM_UP = {"front": 101.7, "rd": 2.78, "z0": 58.67, "rise": (1.965, 0.0)}
_mem_at = lambda d, r: d["front"] + r * d["rd"]  # noqa: E731
_mem_z = lambda d, r: d["z0"] + r * d["rise"][0]  # noqa: E731
_MEM_L, _MEM_R = ("fl", "nl"), ("fr", "nr")


def _PT(x, y):
    return ("P", x, y)


# The bends between its flats, so far out (30 to 60 degrees; 60 to the end's).
def _mem_bend(D, i=1):
    a, b = [((53.44, 42.0), (66.54, 34.44), (73.85, 21.79))[i], ((85.07, 160.0), (152.96, 121.3), (191.94, 53.42))[i]]
    f = (D - 17.0) / (135.0 - 17.0)
    return _PT(a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f)


_MEM_VOM = {"door": 7.6, "h0": 2.9, "sign": 2.1, "signMat": "fascia", "lit": "glowWhite", "lip": 0.6, "stairs": (-1, 1), "stairW": 3.4, "exit": False, "endMat": "black"}
# The upper deck's ways in, and the narrow ones onto its platforms.
_MEM_WAYS = [S(36.5), S(68.0), _PT(93.7, 134.5), _PT(127.7, 114.5), _PT(146.7, 94.8), _PT(166.5, 61.0), E(36.5), E(0)]
_MEM_DOORS = [_PT(110.0, 125.0), _PT(156.5, 78.4), E(22.3)]
_MEM_WALL = ("from", "fl", _mem_bend(74.0), "fl", E(0))
# The wing's side of the right end's passages; the mid deck's left end.
_MEM_WING = [(20.0, E(29.3)), (44.9, E(29.3)), (45.0, _PT(91.6, 44.6)), (56.0, _PT(100.0, 54.6)), (65.3, _mem_bend(65.3)), (74.0, _mem_bend(74.0))]
_mem_flat = lambda D, t: _PT(0.866 * (57.9 + D) - 0.5 * t, 0.5 * (57.9 + D) + 0.866 * t)  # noqa: E731 (on the flat by an end, t ft along it)
_MEM_DECK = ("from", "nl", _mem_flat(66.0, -1.0), "fl", _mem_flat(66.0, -1.0))  # the red terrace
_MEM_TIERS = ("from", "nl", _mem_flat(86.0, 17.5), "fl", _mem_flat(86.0, 17.5))
_MEM_TERR = ("from", "nl", _mem_bend(74.0, 2), "fl", _mem_bend(74.0, 2))  # the tiers' first, across the end alone
_MEM_WALK = ("corner", _mem_flat(78.6, 17.5), _mem_bend(78.6, 2), *_MEM_L)  # the open walk beside it
_MEM_SUITES = ("from", "nr", _mem_bend(65.3), "fr", _mem_bend(65.3))  # the courtside ones, and their board
_MEM_CLUB = [("corner", S(0.0), _PT(120.0, 90.5), *_MEM_L), ("corner", S(0.0), _PT(151.0, 74.0), *_MEM_R)]
_MEM_STEPS = [("fl", 22), ("nl", 22), ("fr", 22), ("nr", 22)]


# How far out each tier of counters is, how high its top (the one across the
# end alone, the four over it, the last); the stairs between them.
_MEM_TIER = [(73.7, 37.4), (78.6, 40.3), (83.45, 43.1), (88.4, 45.9), (93.4, 48.7), (98.2, 52.3)]
_MEM_BAYS = [("at", st, 2.05, *_MEM_L) for st in (E(9.5), E(32.2), _mem_flat(84.0, -10.3))]


def _mem_tier(i):
    # A tier: its white front, the wooden top, the floor behind it.
    (D, z), low = _MEM_TIER[i], _MEM_TIER[i - 1][1] - 3.1
    gaps = _MEM_BAYS + [("at", _mem_flat(D, 16.0), 2.2, *_MEM_L)] if i > 1 else [*_MEM_BAYS[:2], ("at", E(0), 9.5, *_MEM_L)]
    cap = 0.25 if i < 5 else 1.0
    out = [
        {"span": _MEM_TIERS, "mat": "tanEdge", "pts": [(D, low), (D, z - cap)], "gaps": gaps + ([] if i > 1 else [_MEM_WALK])},
        {"span": _MEM_TIERS, "mat": "woodLight", "pts": [(D, z - cap), (D, z), (D + 1.5, z)], "gaps": gaps},
    ]
    if i < 5:
        out.append({"span": _MEM_TIERS, "mat": "slab", "pts": [(D + 3.2, z - 3.1), (_MEM_TIER[i + 1][0], z - 3.1)], "gaps": [] if i > 1 else [("at", E(0), 7.2, *_MEM_L)]})
    return out


def _mem_stools(D, z, gaps, span=_MEM_TIERS):
    # A row of loose pale chairs up at a counter.
    return {"span": span, "front": D, "rd": 3.0, "z0": z, "rise": (0.1, 0.0), "rows": 1, "kind": "lower", "wall": "slab", "foot": z - 0.1, "lip": 0.0, "seatW": 2.0, "gaps": gaps}


MEMPHIS = {
    "SIDE_BACK": 15.2,
    "END_BACK": 25.05,
    "RC": 6.0,
    "FACETS": [(52.97, 40.2), (65.23, 33.12), (72.05, 21.31)],
    "WALL": "plain",
    "SEAT": "#262b3b",
    "SEAT_UPPER": "#262b3b",
    "SLAB": "#6f6b64",
    "RISER_L": "#4d4a46",
    "STEPS": "#a39c8a",
    "PLASTER": "#8f8b83",
    "PANEL": "#8a121c",
    "COLUMN": "#7f7b73",
    "SUITE_WALL": "#c79c6c",
    "CREAM": "#a5a097",
    "TAN_EDGE": "#b9b6b0",
    "TRIM": "#23304f",
    "WOOD_DARK": "#3a2a22",
    "WOOD_LIGHT": "#8c6540",
    "BOX_FRONT": "#232838",
    "GREEN": "#232c4e",
    "STEEL": "#2f2e30",
    "CEIL": "#3b3937",
    "TUNNEL_FLOOR": "#8b877f",
    "ROOF_Z": 160.0,
    "ROOF_WHEEL": {
        "deck": [(0.0, 160.0), (60.0, 158.0), (92.0, 153.0), (117.0, 146.0), (141.0, 136.0), (168.0, 121.0)],
        "foot": [(20.0, 147.0), (56.0, 146.5), (90.0, 142.0), (115.0, 135.0), (140.0, 126.0), (165.0, 114.5)],
        "n": 24,
        "skirt": (166.0, 103.6, 121.0),
        "soffit": [(166.0, 112.0), (236.0, 116.0)],
        "lamps": (160.0, 111.6, 84),
    },
    "CATWALK": [(-92.0, 182.0, -38.0, 92.0), (-68.0, 164.0, -77.0, 131.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 113.6,
    "ROOF_WASH": 0.5,
    # (Under the dome round the board: four clusters, one more at each corner.)
    "SPEAKERS": [(47.0 + fx * 28.0 - fy * t * 3.2, 25.0 + fy * 28.0 + fx * t * 3.2, fx - fy * t * 0.16, fy + fx * t * 0.16, 97.0, 11) for fx, fy in ((1, 0), (-1, 0), (0, 1), (0, -1)) for t in (-1.5, -0.5, 0.5, 1.5)]
    + [(47.0 + fx * 21.0, 25.0 + fy * 21.0, fx, fy, 95.0, 9) for fx in (-1, 1) for fy in (-1, 1)],
    # (They hang before the wall over the right end's last rows.)
    "BANNERS_END": 236.0,
    "BANNERS_END_Z": 106.0,
    "BANNERS_LONG": 118.0,
    "FLOOR_RING": True,
    "DECKS": {
        "at": {"ribbon": 65.3, "ribbons": [(27.0, 29.2), (57.5, 59.6)], "upper": (101.7, 58.67), "top": (_mem_at(_MEM_UP, 22), _mem_z(_MEM_UP, 21))},
        "bends": True,
        "aisleW": 3.8,
        "railMat": "steel",
        "decks": [
            # The lower bowl: the sides, their corners, the left end.
            {
                "span": ("from", "nr", _mem_bend(17.0), "fr", _mem_bend(17.0)), **_MEM_LOW, **_MEM_SEAT, "rows": 17, "kind": "lower", "wall": "black", "lip": 0.4, "ends": [(0.0, "black", 0.6)],
                "edge": [(15.0, _mem_bend(15.0)), (65.0, _mem_bend(65.0))],
                "late": [(("corner", _mem_bend(17.0, 0), E(0), *_MEM_L), 1), (("corner", _mem_bend(17.0, 0), _mem_bend(17.0), *_MEM_R), 1)],
                "aisles": [S(19.4), [(15.0, S(52.0)), (31.0, S(55.6)), (45.0, S(59.6)), (62.4, S(63.2))], {"at": [(18.0, _PT(67.3, 35.2)), (62.4, _PT(101.1, 69.0))], "only": _MEM_L}, {"at": [(18.0, _mem_bend(18.0, 2)), (62.4, _mem_bend(62.4, 2))], "only": _MEM_L}, {"at": E(0), "only": _MEM_L}],
                "cuts": [{"q": "nl", "rows": (0, 13), "a": [(18.0, _PT(72.0, 30.5)), (53.0, _PT(104.5, 42.0))], "b": [(18.0, _PT(79.3, 14.4)), (53.0, _PT(110.0, 30.4))], "open": 11.0}],
                "pens": [{"from": S(53.6), "to": _PT(94.6, 62.8), "only": _MEM_L, "rows": (15, 17), "z": 13.25, "wall": "plaster", "lip": 0.6}, {"from": S(36.0), "to": S(58.0), "only": ("nl", "fr", "nr"), "rows": (15, 17), "z": 13.25, "wall": "plaster", "lip": 0.6}],
            },
            # The right end's: the stand that rolls out, its wings from the
            # tenth row.
            {
                "span": ("end", E(29.3), "right"), **_MEM_RET, **_MEM_SEAT, "mats": ("slab", "black", "concreteL"), "rows": 19, "kind": "lower", "wall": "black", "foot": 0.0, "lip": 0.4, "jut": ("black", 0.4), "ends": [(0.0, "black", 0.6)],
                "edge": _MEM_WING, "late": [(("corner", _MEM_WING[2][1], E(29.2), *_MEM_R), 9)],
                "aisles": [E(0), E(26.9), {"at": _PT(109.5, 57.4), "rows": (14, 19)}],
            },
            # The ten rows over the suites, down both sides and round the
            # corners.
            {
                "span": ("from", "nr", E(0), "nl", _mem_flat(66.9, -1.0)), **_MEM_MID, **_MEM_SEAT, "rows": 11, "kind": "lower", "foot": 26.0, "wall": "plaster", "lip": 0.4,
                "edge": [(66.0, _mem_flat(66.0, -1.0)), (78.2, _mem_flat(78.2, -1.0)), (78.4, _mem_flat(78.4, 17.8)), (98.0, _mem_flat(98.0, 17.8))],
                "short": [(("corner", S(0), _mem_bend(90.0)), 10)],
                "late": [(("corner", _PT(122.0, 63.0), E(0), *_MEM_R), 5)],
                "gaps": [("end", E(15.0), "right")],
                "aisles": [S(20.9), S(52.7), _PT(76.2, 107.0), {"at": E(16.6), "only": _MEM_R}],
                "ways": [
                    {**_MEM_VOM, "at": [_PT(100.5, 93.5)], "w": 10.5, "rows": (4, 9), "stairW": 4.0, "door": 7.0},
                    {**_MEM_VOM, "at": [_PT(125.5, 67.3)], "only": _MEM_R, "w": 10.5, "rows": (5, 9), "foot": 30.0, "stairW": 4.0, "door": 9.6},
                ],
                "pens": [{"from": S(-18.8), "to": S(18.8), "only": ("fr", "nr"), "rows": (8, 10), "z": 41.4, "wall": "fascia", "lip": 0.4}],
            },
        ],
    },
}
_MEM = MEMPHIS["DECKS"]
_MEM["decks"].append({**_MEM["decks"][2], "span": ("from", "fl", _mem_flat(66.9, -1.0), "fr", E(0))})
_MEM["decks"] += [
    # The upper deck: twenty-two rows along the sides, down to fourteen.
    {
        "span": ("ring",), **_MEM_UP, **_MEM_SEAT, "rows": 22, "kind": "upper", "foot": 57.5, "wall": "plaster", "lip": 0.4,
        "short": [
            (("corner", _mem_bend(150.0, 0), _PT(117.0, 143.0)), 20), (("corner", _PT(117.0, 143.0), _PT(136.0, 131.5)), 18), (("corner", _PT(136.0, 131.5), E(40.0)), 16),
            (("end", E(40.0), "right"), 15), (("end", E(40.0), "left"), 14),
        ],
        "aisles": [{"at": st, "rows": r} for st in _MEM_WAYS[:-1] for r in ((0, 3), (9, 22))] + [{"at": E(0), "rows": r} for r in ((0, 3), (9, 22))] + [{"at": S(0), "rows": (9, 22)}],
        "ways": [
            {**_MEM_VOM, "at": _MEM_WAYS, "w": 5.4, "rows": (3, 9)},
            {**_MEM_VOM, "at": [S(0)], "w": 9.6, "rows": (4, 9), "stairW": 4.0},
            {**_MEM_VOM, "at": _MEM_DOORS, "w": 4.6, "rows": (4, 8), "stairs": (), "sign": 1.6},
        ],
        "pens": [
            {"from": st0, "to": st1, **o, "rows": (2, 5), "z": 63.0, "wall": "fascia", "lip": 0.4}
            for st0, st1, o in (
                (S(6.0), S(30.0), {}), (_PT(100.4, 130.6), _PT(112.8, 123.4), {}), (_PT(107.2, 126.6), _PT(121.0, 118.6), {}),
                (_PT(150.6, 88.0), _PT(155.2, 80.6), {}), (_PT(158.2, 75.4), _PT(162.8, 67.6), {}), (E(6.0), E(19.8), {}), (E(24.8), E(30.4), {}),
            )
        ],
    },
]
_MEM["decks"] += [
    # The left end's terrace and the tiers over it.
    _mem_stools(67.9, 29.9, [], _MEM_DECK),
    _mem_stools(73.9, 34.3, [("at", E(0), 7.2, *_MEM_L)], _MEM_TERR),
    _mem_stools(78.8, 37.2, [("at", E(0), 7.2, *_MEM_L), *_MEM_BAYS]),
    *(_mem_stools(D + 0.2, z - 3.1, [*_MEM_BAYS, ("at", _mem_flat(D, 16.0), 2.2, *_MEM_L)]) for D, z in _MEM_TIER[2:]),
]
_MEM_UPB = [(("side", _mem_bend(150.0, 0)), 22), (("corner", _mem_bend(150.0, 0), _PT(117.0, 143.0)), 20), (("corner", _PT(117.0, 143.0), _PT(136.0, 131.5)), 18), (("corner", _PT(136.0, 131.5), E(40.0)), 16), (("end", E(40.0), "right"), 15), (("end", E(40.0), "left"), 14)]
# The lower bowl's aisles go on up between the courtside suites.
_MEM_THRU = [("at", S(19.4), 2.7), ("at", S(63.9), 2.7), ("at", _mem_bend(72.0), 2.7, *_MEM_L), ("at", _mem_bend(72.0, 2), 2.7, *_MEM_L), ("at", E(0), 2.7, *_MEM_L)]
_MEM["rooms"] = [
    # The courtside suites, two rows of chairs in front of each.
    {"span": _MEM_SUITES, "D": (63.6, 80.0), "ceilD": 65.6, "z": (18.9, 26.4), "every": 22.0, "gaps": _MEM_THRU, "ends": "plaster", "cheek": [(62.45, 12.8), (66.3, 12.8), (66.3, 24.6), (62.45, 19.3)], "rows": 2, "step": 1.0, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.8, "floor": "slab", "ceil": "cream", "lights": 3, "lit": 3.6, "cove": 1.2},
    # The club's suites over the ten rows, to where the right end's curtain
    # starts.
    *({"span": sp, "D": (97.6, 113.0), "ceilD": 100.6, "z": (48.6, 56.7), "every": 30.0, "rows": 2, "step": 1.0, "mats": ("plaster", "suiteWall", "column"), "postW": 1.2, "floor": "slab", "ceil": "cream", "lights": 3, "lit": 3.6, "cove": 1.2} for sp in _MEM_CLUB),
]
_MEM["strips"] = [
    # The suites' front over the lower bowl's last row.
    {"span": _MEM_SUITES, "mat": "plaster", "pts": [(62.45, 13.0), (62.45, 19.3), (63.2, 19.3), (63.2, 18.9), (63.6, 18.9)], "gaps": _MEM_THRU},
    *(
        {"span": sp, "mat": mat, "pts": pts}
        for sp in _MEM_THRU
        for mat, pts in (
            ("concreteL", [(62.4, 14.3)] + [q for i in range(7) for q in ((62.4 + i, 14.95 + 0.65 * i), (63.4 + i, 14.95 + 0.65 * i))]),
            ("slab", [(69.4, 18.85), (80.0, 18.85)]), ("black", [(80.0, 18.85), (80.0, 26.4)]), ("cream", [(66.0, 26.38), (80.0, 26.38)]),
        )
    ),
    # The first board: the slab it is on, the rail over it.
    {"span": _MEM_SUITES, "mat": "plaster", "pts": [(80.0, 26.4), (65.9, 26.4), (65.4, 26.7), (65.4, 27.0)]},
    {"span": _MEM_SUITES, "mat": "ribbon", "pts": [(65.3, 27.0), (65.3, 29.2)]},
    {"span": _MEM_SUITES, "mat": "fascia", "pts": [(65.3, 29.2), (65.3, 29.5), (65.9, 29.5), (65.9, 28.3), (66.9, 28.3)], "rail": None},
    # The wall at the back of the ten rows, the club suites' front.
    {"span": ("side", _mem_bend(90.0, 0)), "mat": "slab", "pts": [(95.5, 42.8), (95.7, 42.8)]},
    *({"span": sp, "mat": "plaster", "pts": [(95.6, 42.0), (95.6, 49.2), (96.2, 49.2), (96.2, 46.6), (97.6, 46.6)]} for sp in _MEM_CLUB),
    # The right end: the walk behind the stand, the wall over it, a black
    # curtain up to the board.
    {"span": ("end", _PT(121.4, 64.0), "right"), "mat": "slab", "pts": [(72.915, 29.9), (81.2, 29.9)]},
    {"span": ("end", _PT(122.0, 63.0), "right"), "mat": "plaster", "pts": [(98.4, 44.4), (98.4, 48.4), (99.0, 48.4)]},
    {"span": ("end", _PT(151.0, 74.0), "right"), "mat": "plaster", "pts": [(98.4, 44.4), (98.4, 48.4), (100.8, 48.4)]},
    {"span": ("end", _PT(151.0, 74.0), "right"), "mat": "black", "pts": [(100.8, 48.0), (100.8, 57.0)]},
    # (The box in the middle of it: its floor, its back.)
    {"span": ("end", E(15.0), "right"), "mat": "slab", "pts": [(81.2, 29.9), (98.0, 29.9)]},
    {"span": ("end", E(15.0), "right"), "mat": "black", "pts": [(98.0, 29.9), (98.0, 44.6)]},
    {"span": ("end", E(12.0), "right"), "mat": "slab", "pts": [(83.0, 40.6), (95.0, 40.6)], "rail": None},
    {"span": ("end", E(12.0), "right"), "mat": "fascia", "pts": [(95.0, 40.0), (83.0, 40.0), (83.0, 40.6)]},
    *({"span": ("from", "fr", E(a), "fr", E(b)) if q == "fr" else ("from", "nr", E(b), "nr", E(a)), "mat": "trim", "pts": [(82.6, 30.4), (82.6, 40.4)]} for q, a, b in (("fr", 12.5, 5.0), ("nr", 12.5, 5.0))),
    # The left end's terrace: its red front, the row of tables behind it, the
    # wall at its back.
    {"span": _MEM_DECK, "mat": "panel", "pts": [(66.0, 28.4), (66.0, 32.9)]},
    {"span": _MEM_DECK, "mat": "tanEdge", "pts": [(66.0, 32.9), (67.8, 32.9), (67.8, 32.6)]},
    {"span": _MEM_DECK, "mat": "slab", "pts": [(70.9, 29.9), (74.0, 29.9)]},
    {"span": _MEM_WALK, "mat": "slab", "pts": [(74.0, 29.9), (78.6, 29.9)]},
    # (A bar of its own out on it.)
    {"span": ("corner", _mem_flat(73.0, -2.0), _mem_flat(73.0, -20.0), *_MEM_L), "mat": "boxFront", "pts": [(72.6, 29.9), (72.6, 33.4)]},
    {"span": ("corner", _mem_flat(73.0, -2.0), _mem_flat(73.0, -20.0), *_MEM_L), "mat": "woodLight", "pts": [(72.4, 33.4), (72.4, 33.7), (74.6, 33.7), (74.6, 33.4)]},
    {"span": _MEM_TERR, "mat": "boxFront", "pts": [(73.7, 29.9), (73.7, 37.15)], "gaps": [("at", E(0), 7.2, *_MEM_L)]},
    {"span": _MEM_TERR, "mat": "woodLight", "pts": [(73.7, 37.15), (73.7, 37.4), (75.2, 37.4)], "gaps": [("at", E(0), 7.2, *_MEM_L)]},
    {"span": _MEM_TERR, "mat": "slab", "pts": [(76.9, 34.3), (78.6, 34.3)], "gaps": [("at", E(0), 7.2, *_MEM_L)]},
    *(s for i in range(1, 6) for s in _mem_tier(i)),
    {"span": _MEM_WALK, "mat": "boxFront", "pts": [(78.6, 29.9), (78.6, 40.05)]},
    # (The way in at the back of the middle of it, its board over it.)
    {"span": ("at", E(0), 7.2, *_MEM_L), "mat": "slab", "pts": [(73.7, 29.9), (83.5, 29.9)]},
    {"span": ("at", E(0), 7.4, *_MEM_L), "mat": "black", "pts": [(83.4, 29.9), (83.4, 40.2)]},
    {"span": ("at", E(0), 6.6, *_MEM_L), "mat": "glowWhite", "pts": [(83.3, 38.2), (83.3, 40.0)]},
    {"span": _MEM_TIERS, "mat": "fascia", "pts": [(104.0, 48.8), (104.0, 56.8)]},
    # The second board, right round.
    {"span": ("ring",), "mat": "cream", "pts": [(113.0, 56.7), (100.9, 56.7), (100.4, 57.0), (100.4, 57.5)]},
    {"span": ("ring",), "mat": "ribbon", "pts": [(100.3, 57.5), (100.3, 59.6)]},
    {"span": ("ring",), "mat": "fascia", "pts": [(100.3, 59.6), (100.3, 59.9), (100.9, 59.9), (100.9, 58.67), (101.7, 58.67)], "rail": 1.8},
    # Behind the upper deck's last rows: the pale walls.
    *({"span": sp, "mat": "plaster", "pts": [(_mem_at(_MEM_UP, n), _mem_z(_MEM_UP, n - 1)), (_mem_at(_MEM_UP, n) + 0.3, _mem_z(_MEM_UP, n - 1)), (_mem_at(_MEM_UP, n) + 0.3, 116.0)], "n": 2} for sp, n in _MEM_UPB[:-1]),
    {"span": _MEM_UPB[-1][0], "mat": "plaster", "pts": [(_mem_at(_MEM_UP, 14), _mem_z(_MEM_UP, 13)), (_mem_at(_MEM_UP, 14) + 0.3, _mem_z(_MEM_UP, 13)), (_mem_at(_MEM_UP, 14) + 0.3, 91.0), (_mem_at(_MEM_UP, 14) + 0.9, 91.0)]},
    {"span": _MEM_UPB[-1][0], "mat": "plaster", "pts": [(_mem_at(_MEM_UP, 14) + 0.9, 96.4), (_mem_at(_MEM_UP, 14) + 0.3, 96.4), (_mem_at(_MEM_UP, 14) + 0.3, 116.0)]},
]
# (The press's box in the left end's.)
_MEM["rooms"].append({"span": _MEM_UPB[-1][0], "D": (_mem_at(_MEM_UP, 14) + 0.9, 151.0), "z": (91.0, 96.4), "every": 20.0, "rows": 0, "mats": ("plaster", "suiteWall", "plaster"), "postW": 4.0, "floor": "slab", "ceil": "cream", "lights": 2, "lit": 0.8, "counter": False})
_MEM["walls"] = [
    # The low pale wall down the corners' middle rows.
    {"at": _PT(84.0, 102.6), "mat": "plaster", "thick": 0.6, "pts": [(66.9, 27.0), (95.5, 43.0), (95.5, 46.6), (66.9, 31.2)]},
    # The wooden edge the tiers' ends come down.
    {"at": _mem_flat(86.0, 17.6), "only": _MEM_L, "mat": "plaster", "thick": 0.6, "pts": [(78.4, 28.3), (104.0, 40.0), (104.0, 55.0), (80.0, 40.3), (78.4, 40.2)]},
    {"at": _mem_flat(86.0, 17.6), "only": _MEM_L, "mat": "woodLight", "thick": 0.9, "pts": [(78.4, 40.2), (80.0, 40.3), (104.0, 55.0), (104.0, 55.7), (79.8, 40.9), (78.4, 40.8)]},
    # The way in's sides, down from the tiers.
    *({"at": E(7.3), "only": (q,), "mat": "panel", "thick": 0.5, "pts": [(73.7, 29.9), (83.4, 29.9), (83.4, 43.1), (77.5, 38.0), (73.7, 37.4)]} for q in _MEM_L),
    # The stairs' wall out on the walk, by the rows' ends.
    {"at": _mem_flat(80.0, -1.4), "only": _MEM_L, "mat": "plaster", "thick": 0.6, "pts": [(75.6, 29.9), (78.6, 29.9), (78.6, 40.6), (75.6, 40.6)]},
    # Where the upper deck steps down: the pale walls' ends.
    *(
        {"at": st, **o, "mat": "plaster", "pts": [(_mem_at(_MEM_UP, a), _mem_z(_MEM_UP, a - 1)), (_mem_at(_MEM_UP, b) + 0.3, _mem_z(_MEM_UP, b - 1)), (_mem_at(_MEM_UP, b) + 0.3, 116.0), (_mem_at(_MEM_UP, a), 116.0)]}
        for st, a, b, o in ((_mem_bend(150.0, 0), 20, 22, {}), (_PT(117.0, 143.0), 18, 20, {}), (_PT(136.0, 131.5), 16, 18, {}), (E(40.0), 15, 16, {"only": _MEM_R}), (E(40.0), 14, 16, {"only": _MEM_L}))
    ),
    # The sides of the box over the right end.
    {"at": E(14.8), "only": _MEM_R, "mat": "plaster", "thick": 0.7, "pts": [(81.2, 29.9), (98.4, 29.9), (98.4, 47.6), (81.2, 38.0)]},
]
# The near left way out's blue walls, a pale top along each, the rail on it.
_MEM_OUT = [((_PT(72.2, 30.1), 18.4), (_PT(104.5, 41.6), 53.0), 1), ((_PT(79.2, 14.8), 18.4), (_PT(110.0, 30.8), 53.0), -1)]
_MEM["slants"] = [
    {"from": (_PT(a[1] + 0.35 * o * w * 0.5, a[2] + 0.35 * o * w), Da), "to": (_PT(b[1] + 0.35 * o * w * 0.5, b[2] + 0.35 * o * w), Db), "z": z, "mat": mat, "only": ("nl",), **more}
    for (a, Da), (b, Db), w in _MEM_OUT
    for o, z, mat, more in (
        (0.0, ((0.0, 4.4), (0.0, 12.2)), "trim", {}), (1.0, ((0.0, 4.4), (0.0, 12.2)), "plaster", {}), (0.5, ((4.4, 4.75), (12.2, 12.55)), "tanEdge", {"rail": 2.4, "railMat": "steel"}),
    )
]
_MEM["strips"] += [{"span": ("corner", _PT(104.5, 42.0), _PT(110.0, 30.4), "nl"), "mat": mat, "pts": pts} for mat, pts in (("trim", [(52.9, 8.2), (52.9, 12.2)]), ("tanEdge", [(52.8, 12.2), (52.8, 12.55), (53.4, 12.55)]))]
_MEM["blocks"] = [
    # The chairs on the floor behind the baskets and along the near side.
    *({"at": (94.0 + 10.4, 25.0 + s * 16.8), "face": 180, "w": 24.0, "rows": 4, "pitch": 3.0, "z0": 0.05, "rise": 0.28, "mats": ("black", "black")} for s in (-1, 1)),
    *({"at": (-10.4, 25.0 + s * 16.8), "face": 0, "w": 24.0, "rows": 4, "pitch": 3.0, "z0": 0.05, "rise": 0.28, "mats": ("black", "black")} for s in (-1, 1)),
    {"at": (47.0, 56.0), "face": 270, "w": 104.0, "rows": 3, "pitch": 2.9, "z0": 0.05, "rise": 0.28, "aisles": (0.0,), "aisleW": 3.6, "mats": ("black", "black")},
]
ARENAS["memphis"] = MEMPHIS


# NEW ORLEANS - Smoothie King Center (1999; New Orleans Arena till 2014). Its
# plan (2026-12-23) from its own seat views, sixty of them, each deck laid flat
# and read off in feet; its size against a photo of a game solved from the
# court's lines (one to one) and thirty real pictures taken all round it.
# Every ring is the same corner of flats, a bend every 18 degrees: the blue
# lower bowl right down to the floor along the sides, stands on wheels behind
# the baskets, a way out to the floor cut into each corner; behind its last
# rows a wall and one row of chairs on a platform; one ring of suites between
# two ribbon boards; an upper deck of thirty-two sections, every other one
# with a way in behind a platform for wheelchairs.
_NOL_R = 19.15
_NOL_FACETS = [(68.7 + _NOL_R / math.cos(math.radians(9)) * math.sin(math.radians(a)), _NOL_R / math.cos(math.radians(9)) * math.cos(math.radians(a)) + 25.0) for a in (9, 27, 45, 63, 81)]
_NOL_B = [_facet_c(_NOL_FACETS, _NOL_R, i) for i in range(5)]
# (The middle of the flat after bend i.)
_NOL_M = [(a + b) / 2 for a, b in zip(_NOL_B, _NOL_B[1:])]


def _nol_m(i, D, ft=0.0):
    # So many feet from the middle of the flat after bend i, toward the side.
    return ("C", _NOL_M[i], D, ft) if ft else ("C", _NOL_M[i], D)


_nol_b = lambda i: C(_NOL_B[i])  # noqa: E731
_NOL_FL, _NOL_NL, _NOL_LEFT, _NOL_RIGHT = ("fl", "fr"), ("nl", "nr"), ("fl", "nl"), ("fr", "nr")
_NOL_BLUE = ("trim", "boxFront", "boxFront")
_NOL_PALE = ("concreteL", "riserL", "concreteL")
_NOL_LOW_MIX = {"lower": [("lower", 0.52), ("fifth", 0.3), ("fourth", 0.18)]}
_NOL_UP_MIX = {"upper": [("upper", 0.62), ("fourth", 0.38)]}
_NOL_WAYS = (S(0), S(36))
_NOL_UP = {"front": 87.65, "rd": 2.75, "z0": 45.9, "rise": (2.0, 0.0)}
_nol_up = lambda r: (87.65 + 2.75 * r, 45.9 + 2.0 * (r - 1))  # noqa: E731  (the back of row r, its tread)
_NOL_AISLES = [S(17.2), S(51.4), *(_nol_b(i) for i in range(5)), E(17.2)]
_NOL_PLATS = [
    (S(-10.6), S(10.6), {"only": _NOL_LEFT}), (S(58.1), S(79.3), {}), (E(-10.6), E(10.6), {"only": _NOL_FL}),
    *((_nol_m(i, 92.0, 10.6), _nol_m(i, 92.0, -10.6), {}) for i in (1, 3)),
]
# The upper deck's rows, where they stop short of twenty: the press box over
# the near side's middle, the bar and the press beside it, the walls round the
# corners.
_NOL_PRESS = ("side", S(41.7), "near")
_NOL_BARS = [("corner", S(41.7), _nol_m(0, 131.0), q) for q in _NOL_NL]
_NOL_SHORT = [
    (_NOL_PRESS, 15),
    *((sp, 16) for sp in _NOL_BARS),
    *((("corner", _nol_m(0, 131.0), _nol_b(4), q), 17) for q in _NOL_NL),
    (("corner", _nol_b(2), _nol_b(3), *_NOL_FL), 17),
    (("corner", _nol_b(3), _nol_b(4), *_NOL_FL), 18),
    (("corner", _nol_b(4), E(17.2), "nl"), 18),
]
_NOL_FULL = [  # its whole sections: (from, to, quarters), an aisle at each end
    (S(17.2), S(51.4), _NOL_FL), (S(51.4), _nol_b(0), _NOL_FL), (_nol_b(0), _nol_b(1), _NOL_FL), (_nol_b(1), _nol_b(2), _NOL_FL),
    (_nol_b(4), E(17.2), ("fl", "fr", "nr")),
]
_NOL_SUITE = 17.5


def _nol_low():
    # The lower bowl: the sides' rows round to the middle of each corner, the
    # ends' stands on wheels (pale) and the fixed rows behind them.
    out = [
        {
            "span": ("side", _nol_b(2)), "front": _NOL_R, "rd": 2.75, "rows": 21, "z0": 0.85, "rises": [(1, 0.75), (6, 0.9), (10, 0.95), (13, 1.0), (18, 1.4)], "seatW": 1.8, "kind": "lower",
            "wall": "boxFront", "mats": _NOL_BLUE, "accent": "fascia", "wayMat": "cream", "mix": _NOL_LOW_MIX,
            "kinds": [(("side", S(69.0)), 0, 20, "bal")],
            "aisles": [*({"at": s, "rows": (0, 14)} for s in _NOL_WAYS), S(69.0), _nol_b(1)],
            "ways": [{"at": list(_NOL_WAYS), "w": 6.2, "rows": (14, 21), "foot": 12.15, "door": 7.6, "sign": 1.8, "signMat": "cream", "lip": 1.4, "h0": 1.2, "endMat": "tunnelWall", "stairs": (-1, 1), "stairW": 3.0, "exit": False}],
        },
    ]
    # (The way out to the floor, between the corner's own rows and the end's.)
    side = [(8.15, _nol_m(2, 12.0, 4.0)), (14.0, _nol_m(2, 14.0, 4.0)), (41.2, _nol_m(2, 41.0, 7.0))]
    end = [(8.15, _nol_m(2, 12.0, -2.4)), (14.0, _nol_m(2, 14.0, -2.4)), (41.2, _nol_m(2, 41.0, -4.6))]
    cut = [{"q": q, "rows": (0, 12), "a": side if q in ("fr", "nl") else end, "b": end if q in ("fr", "nl") else side, "open": 8.0} for q in QUARTERS_]
    aisles = [E(0), {"at": E(21.5), "rows": (0, 19)}, _nol_b(4), {"at": _nol_m(2, 41.0, 1.0), "rows": (12, 25)}]
    out.append(
        {
            "span": ("end", _nol_b(2)), "front": 8.15, "rd": 2.75, "rows": 19, "z0": 0.15, "rises": [(1, 0.75)], "seatW": 1.8, "kind": "lower", "edge": [(8.15, _nol_b(2))],
            "wall": "trim", "lip": 1.6, "mats": _NOL_PALE, "mix": _NOL_LOW_MIX, "on": 14.5, "railMat": "alum",
            "late": [(("corner", _nol_b(2), _nol_m(2, 12.0, 0.8)), 4)],
            "cuts": cut, "aisles": aisles,
        }
    )
    out.append(
        {
            "span": ("end", _nol_b(2)), "front": 60.4, "rd": 2.75, "rows": 6, "z0": 14.5, "rises": [(1, 0.8), (3, 0.9), (4, 1.4)], "seatW": 1.8, "kind": "lower", "edge": [(60.4, _nol_b(2))],
            "wall": None, "mats": _NOL_BLUE, "mix": _NOL_LOW_MIX,
            "short": [(_NOL_LOGE, 4)],
            "aisles": [E(0), _nol_b(4), _nol_m(2, 41.0, 1.0)],
        }
    )
    return out


# (The boxes over the left end's last rows: tables and chairs in two tiers.)
_NOL_LOGE = ("end", _nol_m(2, 74.0, -3.4), "left")
_NOL_LOGE_AISLES = [E(0), _nol_b(4), _nol_b(3)]


def _nol_loges():
    gaps = [("at", s, 2.6, *_NOL_LEFT) for s in _NOL_LOGE_AISLES]
    fr = [
        {"span": _NOL_LOGE, "mat": "green", "pts": [(71.4, 17.0), (71.4, 23.0)], "gaps": gaps},
        {"span": _NOL_LOGE, "mat": "counterTop", "pts": [(71.4, 23.0), (73.2, 23.0)], "gaps": gaps},
        {"span": _NOL_LOGE, "mat": "slab", "pts": [(71.4, 19.6), (79.4, 19.6)], "gaps": gaps},
        {"span": _NOL_LOGE, "mat": "boxFront", "pts": [(79.4, 19.6), (79.4, 24.2)], "gaps": gaps},
    ]
    up = []
    for a, b, qs in ((E(2.8), E(16.0), _NOL_LEFT), (_nol_m(3, 80.0, 12.0), _nol_m(3, 80.0, 1.5), _NOL_LEFT), (_nol_m(3, 80.0, -2.0), _nol_m(3, 80.0, -12.0), _NOL_LEFT), (_nol_m(2, 80.0, -4.0), _nol_m(2, 80.0, -12.4), _NOL_LEFT), (E(20.6), E(35.0), _NOL_LEFT)):
        sp = ("corner", a, b, *qs)
        up += [
            {"span": sp, "mat": "green", "pts": [(79.4, 24.0), (79.4, 28.1)]},
            {"span": sp, "mat": "counterTop", "pts": [(79.4, 28.1), (81.0, 28.1)]},
        ]
    return fr + up


def _nol_suites():
    """The low glass fronts between the suites' seats, down their steps."""
    out = []
    for q in QUARTERS_:
        n = 14 if q in _NOL_LEFT else 11
        for i in range(0 if q in ("fl", "nl") else 1, n):
            s = ("R", _NOL_SUITE * i, 90.0)
            out += [
                {"at": s, "only": (q,), "mat": "mullion", "thick": 0.14, "pts": [(78.7, 33.0), (90.8, 37.4), (90.8, 39.6), (78.7, 35.4)]},
                {"at": s, "only": (q,), "mat": "glass", "pts": [(78.7, 35.4), (90.8, 39.6), (90.8, 41.4), (78.7, 36.9)]},
            ]
    return out


def _nol_floor():
    # The chairs on the floor: along the sides, a row and then two on a
    # platform on the benches' side, four on the other; three behind each
    # basket.
    out = []
    for a, b in ((-62.0, -37.0), (-16.0, 15.0), (39.0, 65.0)):
        out.append({"at": (47.0 + (a + b) / 2, -9.4), "face": 90, "w": b - a, "rows": 1, "pitch": 2.9, "z0": 0.02, "rise": 0.0})
    out.append({"at": (50.5, -13.0), "face": 90, "w": 133.0, "rows": 2, "pitch": 3.0, "z0": 0.5, "rise": 0.0, "aisles": (-39.5, -3.5, 32.5), "aisleW": 4.0, "mats": ("boxFront", "fascia")})
    for a, b in ((-58.0, -11.0), (-8.5, 8.5), (11.0, 57.0)):
        out.append({"at": (47.0 + (a + b) / 2, 56.4), "face": 270, "w": b - a, "rows": 1, "pitch": 2.9, "z0": 0.02, "rise": 0.0})
    out.append({"at": (48.0, 59.6), "face": 270, "w": 130.0, "rows": 3, "pitch": 2.95, "z0": 0.4, "rise": 0.15, "aisles": (-37.0, 1.0, 35.0), "aisleW": 4.0, "mats": ("boxFront", "fascia")})
    for sg, f in ((-1, 0), (1, 180)):
        for y, w in ((-19.5, 27.0), (21.0, 28.0)):
            out.append({"at": (47.0 + sg * 60.4, 25.0 + y), "face": f, "w": w, "rows": 3, "pitch": 2.7, "z0": 0.02, "rise": 0.2})
    return out


def _nol_top():
    """Behind the upper deck's last rows: the walls, the concourse seen between
    them at the whole sections' aisles, the beam over them."""
    out = []
    d = _nol_up(20)[0]
    d17, z17 = _nol_up(17)
    for a, b, qs in _NOL_FULL:
        sh = {}
        for q in qs:
            sh[q] = ("corner", (*a, d) if len(a) == 2 else a, (*b, d) if len(b) == 2 else b, q)
        for q, sp in sh.items():
            out.append({"span": sp, "mat": "plaster", "pts": [(d, z17), (d, 92.2)], "gaps": [("at", s, 2.6, q) for s in (a, b)]})
    # (The whole sections of an end's middle and the far side's.)
    for sp in (("side", S(17.2), "far"), ("end", E(17.2))):
        s = sp[1]
        out.append({"span": sp, "mat": "plaster", "pts": [(d, z17), (d, 92.2)], "gaps": [("at", s, 2.6, *(_NOL_FL if sp[0] == "side" else QUARTERS_))]})
    far = ("from", "fl", _nol_b(2), "fr", _nol_b(2))
    ends = [("from", "nl", _nol_b(3), "fl", _nol_b(3)), ("from", "fr", _nol_b(3), "nr", _nol_b(3))]
    for sp in (far, *ends):
        out += [
            {"span": sp, "mat": "slab", "pts": [(d17, z17), (156.0, z17)]},
            {"span": sp, "mat": "black", "pts": [(156.0, z17), (156.0, 92.7), (138.2, 92.7)]},
            {"span": sp, "mat": "column", "pts": [(138.2, 92.7), (138.2, 96.8), (142.0, 96.8)]},
        ]
    # (Round the corners a wall right behind the last row, dark at its foot.)
    for sp, n in (
        *(((("corner", _nol_b(2), _nol_b(3), q)), 17) for q in _NOL_FL),
        *(((("corner", _nol_b(3), _nol_b(4), q)), 18) for q in _NOL_FL),
        *(((("corner", _nol_m(0, 134.4), _nol_b(4), q)), 17) for q in _NOL_NL),
        (("corner", _nol_b(4), E(17.2), "nl"), 18),
    ):
        d_, z_ = _nol_up(n)
        top = 96.6 if n == 17 else 92.7
        out += [
            {"span": sp, "mat": "slab", "pts": [(d_, z_), (d_ + 0.3, z_)]},
            {"span": sp, "mat": "panel", "pts": [(d_ + 0.3, z_), (d_ + 0.3, 86.7)]},
            {"span": sp, "mat": "plaster", "pts": [(d_ + 0.3, 86.7), (d_ + 0.3, top), (142.0, top)], "ends": None},
        ]
    # (The dark windows in those walls on the near side.)
    for x, y, D, z in ((_nol_m(0, 134.0, -4.0), _nol_m(0, 134.0, -21.0), 134.6, (83.6, 90.0)), (_nol_m(2, 134.0, -17.0), _nol_m(3, 134.0, 2.5), 134.6, (85.2, 91.6))):
        for q in _NOL_NL:
            out.append({"span": ("corner", x, y, q), "mat": "black", "pts": [(D, z[0]), (D, z[1])]})
    # The press box over the near side's middle: a wall, dark glass, a wall.
    d_, z_ = _nol_up(15)
    out += [
        {"span": _NOL_PRESS, "mat": "plaster", "pts": [(d_, z_ - 2.0), (d_, 83.0), (d_ + 0.8, 83.0)], "ends": "plaster"},
        {"span": _NOL_PRESS, "mat": "plaster", "pts": [(d_, 90.2), (d_, 96.4), (142.0, 96.4)]},
    ]
    # The bar and the press's rows beside it, open to the floor.
    d_, z_ = _nol_up(16)
    for sp in _NOL_BARS:
        out += [
            {"span": sp, "mat": "plaster", "pts": [(d_, z_ - 2.0), (d_, 81.3), (d_ + 0.8, 81.3), (d_ + 0.8, 78.4)]},
            {"span": sp, "mat": "counterTop", "pts": [(d_ + 0.8, 81.4), (d_ + 2.6, 81.4)]},
            {"span": sp, "mat": "column", "pts": [(140.0, 92.2), (140.0, 96.6), (143.0, 96.6)]},
        ]
    # What closes it all up to the roof.
    out.append({"span": ("ring",), "mat": "fascia", "pts": [(141.6, 96.4), (150.0, 97.4), (150.0, 110.0), (146.0, 124.0)]})
    return out


def _nol_cheeks():
    """The sides of the last three rows, where they stop short of an aisle."""
    out = []
    b = lambda i, ft: ("C", _NOL_B[i], 135.0, ft)  # noqa: E731
    ends = [*((S(v + o), _NOL_FL) for v in (17.2, 51.4) for o in (-5.4, 5.4)), *((b(i, o), _NOL_FL) for i in (0, 1) for o in (-5.4, 5.4)), (b(2, 5.4), _NOL_FL), (b(4, -5.4), ("fl", "fr", "nr")), (E(22.6), ("fl", "fr", "nr")), (E(11.8), QUARTERS_)]
    for r in range(17, 20):
        (d, z), (d1, z1), back = _nol_up(r), _nol_up(r + 1), _nol_up(20)[0]
        for st, qs in ends:
            out.append({"at": st, "only": qs, "mat": "riserL", "pts": [(d, z), (back, z), (back, z1), (d, z1)]})
    return out


def _nol_duct():
    # The black air duct right round over the upper deck.
    p = lambda r, z: [(47.0 + x, 25.0 + y, z) for x, y in [(sx * (68.7 + r / math.cos(math.radians(9)) * math.sin(math.radians(a))), sy * (25.0 + r / math.cos(math.radians(9)) * math.cos(math.radians(a)))) for sx, sy, aa in ((1, -1, (9, 27, 45, 63, 81)), (1, 1, (81, 63, 45, 27, 9)), (-1, 1, (9, 27, 45, 63, 81)), (-1, -1, (81, 63, 45, 27, 9))) for a in aa]]  # noqa: E731
    ln = p(97.0, 104.0)
    return [{"mat": "black", "line": [*ln, ln[0]], "r": 2.3, "n": 8}]


NEW_ORLEANS = {
    "SIDE_BACK": _NOL_R,
    "END_BACK": _NOL_R + 21.7,
    "RC": _NOL_R,
    "FACETS": _NOL_FACETS,
    "WALL": "plain",
    "SEAT": "#2f55a4",
    "SEAT_UPPER": "#a08a6c",
    "SEAT_THIRD": "#8a8276",
    "SEAT_FOURTH": "#6f6e70",
    "SEAT_FIFTH": "#a3b3a4",
    "SEAT_SHELL": "#1d2f74",
    "TRIM": "#2a4690",
    "BOX_FRONT": "#1f2f66",
    "GREEN": "#171d33",
    "PLASTER": "#8f877b",
    "PANEL": "#6d6862",
    "COLUMN": "#8f897f",
    "CREAM": "#8d8474",
    "SUITE_WALL": "#8a5a38",
    "SLAB": "#66635e",
    "RISER_L": "#5f5b55",
    "STEPS": "#6f6a60",
    "STEEL": "#3b3a3d",
    "CEIL": "#3f3e40",
    # (The upper deck in the half dark for a game.)
    "HOUSE": 0.22,
    "ROOF_Z": 142.0,
    "ROOF_ARCH": (10.0, 16.0),
    "TRUSS_PANEL": 17.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 46.0,
    "CATWALK": (-43.0, 137.0, -49.0, 99.0),
    "CATWALK_Z": 97.0,
    "LAMP_LONG": 1.4,
    "LAMP_GROUPS": {"side": [(m, 5, 2.4) for m in (-60.0, -29.5, -13.5, 13.5, 29.5, 60.0)], "end": [(-35.0, 7, 5.2), (35.0, 7, 5.2)]},
    "FLOOR_RING": True,
    "BANNERS_BACK": 66.0,
    "BANNERS_Z": 97.0,
    "DECKS": {
        "at": {"ribbon": 77.4, "ribbons": [(32.4, 34.0), (45.2, 47.0)], "upper": (87.65, 47.0), "top": (142.65, 83.9)},
        "bends": True,
        "aisleW": 3.8,
        "decks": [
            *_nol_low(),
            # The chairs on the platform behind them; the boxes' own.
            {"span": ("ring",), "front": 81.3, "rows": 1, "rd": 3.4, "z0": 24.6, "rise": (0.0, 0.0), "seatW": 2.6, "kind": "dark", "wall": None, "mats": ("slab", "slab", "slab"), "handrails": False, "gaps": [_NOL_LOGE, *(("at", s, 3.4) for s in (S(0), S(36), S(69), _nol_b(1), _nol_b(2), _nol_b(3), _nol_b(4), E(0)))]},
            *({"span": _NOL_LOGE, "front": D, "rows": 1, "rd": 3.4, "z0": z, "rise": (0.0, 0.0), "seatW": 2.7, "kind": "third", "wall": None, "mats": ("slab", "slab", "slab"), "handrails": False, "gaps": [("at", s, 3.0, *_NOL_LEFT) for s in _NOL_LOGE_AISLES]} for D, z in ((74.0, 19.6), (82.0, 24.6))),
            # The suites' seats: three rows, on a step each.
            {
                "span": ("ring",), "front": 78.8, "rd": 4.0, "rows": 3, "z0": 33.4, "rise": (2.25, 0.0), "seatW": 2.15, "kind": "third", "wall": None, "mats": ("slab", "slab", "slab"), "handrails": False,
                "aisles": [("R", _NOL_SUITE * i + o, 85.0) for i in range(1, 14, 2) for o in (-2.0, 2.0)],
            },
            # The upper deck.
            {
                "span": ("ring",), **_NOL_UP, "rows": 20, "seatW": 1.8, "kind": "upper", "foot": 47.0, "wall": "cream", "mats": ("slab", "riserL", "concreteL"), "accent": "cream", "wayMat": "cream", "mix": _NOL_UP_MIX,
                "short": [*_NOL_SHORT, *((("at", s, 5.4), 17) for s in _NOL_AISLES)],
                "aisles": [{"at": s, "rows": (1, 17)} for s in _NOL_AISLES],
                "ways": [
                    {"at": [S(0), S(68.7), _nol_m(1, 100.0), _nol_m(3, 100.0), E(0)], "w": 7.4, "rows": (3, 6), "foot": 48.2, "door": 7.4, "sign": 1.7, "signMat": "cream", "lip": 0.6, "h0": 0.8, "endMat": "tunnelWall", "stairs": (), "exit": False},
                    # (The bar in the right end's far corner section.)
                    {"at": [E(33.0)], "only": ("fr",), "w": 22.0, "rows": (3, 11), "foot": 48.2, "door": 11.0, "sign": 1.4, "signMat": "cream", "lip": 0.8, "h0": 1.0, "endMat": "suiteWall", "stairs": (), "exit": False},
                ],
                "pens": [{"from": a, "to": b, "rows": (1, 3), "z": 48.2, "lip": 0.9, "wall": "cream", **q} for a, b, q in _NOL_PLATS],
            },
        ],
        "rooms": [
            # The suites, wood and warm light; the club behind the right end's.
            {"span": ("side", ("R", _NOL_SUITE * 4, 90.0)), "D": (90.8, 106.0), "z": (37.9, 45.2), "every": _NOL_SUITE, "rows": 0, "mats": ("suiteWall", "plaster", "suiteWall"), "postW": 0.8, "lights": 3, "lit": 8.0},
            {"span": ("corner", ("R", _NOL_SUITE * 4, 90.0), E(0), *_NOL_LEFT), "D": (90.8, 106.0), "z": (37.9, 45.2), "every": _NOL_SUITE, "rows": 0, "mats": ("suiteWall", "plaster", "suiteWall"), "postW": 0.8, "lights": 3, "lit": 8.0},
            {"span": ("corner", ("R", _NOL_SUITE * 4, 90.0), ("R", _NOL_SUITE * 10, 90.0), *_NOL_RIGHT), "D": (90.8, 106.0), "z": (37.9, 45.2), "every": _NOL_SUITE, "rows": 0, "mats": ("suiteWall", "plaster", "suiteWall"), "postW": 0.8, "lights": 3, "lit": 8.0},
            {"span": ("end", ("R", _NOL_SUITE * 10, 90.0), "right"), "D": (90.8, 112.0), "z": (37.9, 45.2), "every": 35.0, "rows": 0, "mats": ("suiteWall", "suiteWall", "plaster"), "postW": 1.0, "lights": 6, "lamps": 3, "lit": 8.0},
            # High on the near side: the press box, the bar and the press.
            {"span": _NOL_PRESS, "D": (129.7, 146.0), "z": (83.0, 90.2), "every": 28.0, "rows": 0, "mats": ("panel", "panel", "panel"), "lights": 2, "lit": 0.5},
            {"span": _NOL_BARS[0], "D": (134.0, 150.0), "z": (78.4, 92.2), "every": 34.0, "rows": 0, "mats": ("suiteWall", "suiteWall", "column"), "postW": 1.3, "lights": 4, "lamps": 2, "lit": 8.0},
            {"span": _NOL_BARS[1], "D": (134.0, 150.0), "z": (78.4, 92.2), "every": 34.0, "rows": 0, "mats": ("plaster", "plaster", "column"), "postW": 1.3, "lights": 3, "lit": 1.4},
        ],
        "strips": [
            # Behind the lower rows: the walk, the blue wall and its pale curb,
            # the platform, the pale wall with a way out at each aisle.
            {"span": ("ring",), "mat": "slab", "pts": [(76.9, 20.45), (80.6, 20.45)], "gaps": [_NOL_LOGE]},
            {"span": ("ring",), "mat": "trim", "pts": [(80.6, 20.45), (80.6, 24.2)], "gaps": [_NOL_LOGE, *(("at", s, 3.1) for s in _NOL_WAYS)]},
            {"span": ("ring",), "mat": "cream", "pts": [(80.6, 24.2), (80.6, 24.7), (81.3, 24.7)], "gaps": [_NOL_LOGE], "rail": 2.6},
            {"span": ("ring",), "mat": "slab", "pts": [(79.4, 24.6), (86.5, 24.6)]},
            {"span": ("ring",), "mat": "plaster", "pts": [(86.5, 24.6), (86.5, 32.4)], "gaps": [("at", s, 2.8) for s in (S(0), S(36), S(69), _nol_b(1), _nol_b(2), _nol_b(3), _nol_b(4), E(0))]},
            *({"span": ("at", s, 2.9), "mat": m, "pts": p} for s in (S(0), S(36), S(69), _nol_b(1), _nol_b(2), _nol_b(3), _nol_b(4), E(0)) for m, p in (("slab", [(86.5, 24.6), (94.0, 24.6)]), ("tunnelWall", [(94.0, 24.6), (94.0, 32.4)]))),
            {"span": ("ring",), "mat": "slab", "pts": [(94.2, 32.4), (77.9, 32.4)]},
            # (A lit board over each side's ways in.)
            *({"span": ("at", s, 3.1), "mat": m, "pts": p} for s in _NOL_WAYS for m, p in (("ribbon", [(80.3, 22.6), (80.3, 25.2)]), ("fascia", [(80.3, 25.2), (80.6, 25.2)]))),
            # The platform over each corner's way out, a lit board along it.
            *(
                {"span": ("corner", _nol_m(2, 33.4, 6.4), _nol_m(2, 33.4, -4.4)), "mat": m, "pts": p, **({"rail": 2.8} if m == "cream" else {})}
                for m, p in (("slab", [(41.4, 8.0), (33.4, 8.0)]), ("ribbon", [(33.3, 8.0), (33.3, 10.4)]), ("fascia", [(33.3, 10.4), (33.7, 10.4), (33.7, 9.2)]), ("slab", [(41.4, 9.2), (33.7, 9.2)]), ("cream", [(33.65, 10.38), (33.7, 10.4)]))
            ),
            *_nol_loges(),
            # The first ribbon board, the suites' front over it.
            {"span": ("ring",), "mat": "fascia", "pts": [(77.9, 32.4), (77.4, 32.4)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(77.4, 32.4), (77.4, 34.0)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(77.4, 34.0), (77.9, 34.0), (77.9, 33.4), (78.8, 33.4)], "rail": None},
            {"span": ("ring",), "mat": "glass", "pts": [(77.7, 34.0), (77.7, 35.8)]},
            # The second one, its underside; the rail along the upper deck's
            # front.
            {"span": ("ring",), "mat": "fascia", "pts": [(90.8, 45.2), (87.7, 45.2), (87.2, 45.2)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(87.2, 45.2), (87.2, 47.0)]},
            {"span": ("ring",), "mat": "cream", "pts": [(87.2, 47.0), (87.65, 47.0), (87.65, 45.9)]},
            {"span": ("ring",), "mat": "cream", "pts": [(87.4, 47.0), (87.45, 47.02)], "rail": 1.9},
            *_nol_top(),
        ],
        "walls": [*_nol_suites(), *_nol_cheeks()],
        "columns": [
            {"at": [S(17.2), S(51.4), *(_nol_b(i) for i in range(3))], "only": _NOL_FL, "D": 139.6, "z": (77.9, 92.8), "r": 1.35, "mat": "column", "n": 10},
            {"at": [E(17.2), _nol_b(4)], "D": 139.6, "z": (77.9, 92.8), "r": 1.35, "mat": "column", "n": 10},
        ],
        "posts": [],
        "boxes": [],
        "cables": _nol_duct(),
        "blocks": _nol_floor(),
    },
}
ARENAS["neworleans"] = NEW_ORLEANS


# SALT LAKE CITY - Delta Center (1991; rebuilt inside for 2025-26 and 2026-27).
# Its plan (2026-12-23) from its own seat views, every seat's place read off in
# feet, checked against real photos of September 2026 (one to one: each board's
# edge and each terrace lands on them). A building made for two floors: steep
# black stands right down to the court on all four sides, the ends in one run
# of thirty rows; a corner's way out to the floor under short rows of its own;
# a ring of suites between two boards; an upper deck round three sides, four
# terraces stacked over the left end in its place; two long lounges hung over
# the sides' last rows. No two rings have the same corner: each follows its
# own line ("plan").
_UTA_R = 11.0
_uta_p = lambda x, y: ("P", x, y)  # noqa: E731
_UTA_FACETS = [(47.37, 36.0), (49.53, 35.62), (51.92, 34.51), (53.94, 32.81), (55.45, 30.66), (56.5, 27.76)]


def _uta_line(D, dists):
    """The plan of a ring: its flats, {the way each faces, in degrees from the
    side's: how far it is from the middle of the floor}, at D."""
    n = [(math.sin(math.radians(a)), math.cos(math.radians(a)), c) for a, c in sorted(dists.items())]
    at_ = []
    for (ax, ay, a), (bx, by, b) in zip(n, n[1:]):
        w = ax * by - ay * bx
        at_.append(((a * by - ay * b) / w, (ax * b - bx * a) / w))
    (x, y), (nx, ny, _) = at_[0], n[0]
    at_.insert(0, (0.0, n[0][2]) if nx < 1e-6 else (x - 60.0 * ny, y + 60.0 * nx))
    (x, y), (nx, ny, _) = at_[-1], n[-1]
    at_.append((n[-1][2], 0.0) if ny < 1e-6 else (x + 60.0 * ny, y - 60.0 * nx))
    return {"D": D, "at": [(round(x, 3), round(y, 3)) for x, y in at_]}


def _uta_at(plan, *pts):
    """[(D, station), ...] of points on the plan, each as far out as it is by
    that line."""
    out, line = [], []
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        n = max(1, round(math.dist((x0, y0), (x1, y1)) / 6.0))
        line += [(x0 + (x1 - x0) * i / n, y0 + (y1 - y0) * i / n) for i in range(n)]
    for x, y in [*line, pts[-1]]:
        d = max(((py - qy) * (x - px) + (qx - px) * (y - py)) / math.hypot(qx - px, qy - py) for (px, py), (qx, qy) in zip(plan["at"], plan["at"][1:]))
        out.append((plan["D"] + d, ("P", x, y)))
    return out


# (Out along a line from a point on it, at that x.)
_uta_on = lambda a, b, x: (x, a[1] + (b[1] - a[1]) * (x - a[0]) / (b[0] - a[0]))  # noqa: E731
_UTA_L, _UTA_Rt = ("nl", "fl"), ("fr", "nr")
_UTA_MATS = ("treadL", "riserL", "concreteL")
_UTA_SIDE = _uta_line(18.94, {0: 43.94, 5: 48.44, 15: 56.8, 25: 63.9})
_UTA_CORNER = _uta_line(42.45, {25: 82.85, 45: 95.55})
_UTA_FRONT = _uta_line(11.4, {80: 70.0, 90: 56.9})
_UTA_END = _uta_line(66.4, {60: 111.85, 75: 114.1, 90: 111.9})
# Where the stands meet: the ends' and the corners' along one stair, the
# corners' and the sides' along another.
_UTA_E = ((89.7, 47.3), (118.1, 69.5))
_UTA_S = [(71.5, 62.0), (80.5, 83.5), (84.0, 90.9), (91.6, 105.3), (94.6, 111.0)]
_uta_end_edge = [_uta_on(*_UTA_E, 72.0), _UTA_E[0], _UTA_E[1], _uta_on(*_UTA_E, 130.0)]
_UTA_AISLES = (S(17.5), S(52.9))
_UTA_RISE_SIDE = [(1, 0.68), (2, 0.72), (4, 0.79), (5, 0.92), (6, 1.04), (7, 1.17), (9, 1.21), (12, 1.25), (14, 1.29), (20, 1.33)]
_UTA_RISE_END = [(1, 0.8), (16, 0.93), (19, 1.0), (21, 1.04), (23, 1.09), (25, 1.17), (27, 1.27), (28, 1.4), (29, 1.5), (30, 1.8)]
_uta_z = lambda z0, rises, n: z0 + sum([h for r0, h in rises if r0 <= r][-1] for r in range(1, n + 1))  # noqa: E731


def _uta_low():
    out = [
        # Two rows on the floor along each side, then the stand.
        {
            "span": ("side", _uta_p(56.6, 38.0)), "front": 11.25, "rd": 2.67, "rows": 2, "z0": 0.96, "rise": (0.69, 0.0), "seatW": 1.6, "kind": "lower", "wall": "black", "mats": _UTA_MATS,
            "aisles": [*_UTA_AISLES, S(0), S(35.3)], "handrails": False, "ends": [(0.0, "black", 0.0)],
        },
        {
            "span": ("side", _uta_p(57.0, 45.0)), "plan": _UTA_SIDE, "front": 18.94, "rd": 2.738, "rows": 26, "z0": 3.03, "rises": _UTA_RISE_SIDE, "seatW": 1.67, "kind": "lower", "wall": "black", "mats": _UTA_MATS,
            "edge": _uta_at(_UTA_SIDE, (61.4, 44.1), (65.8, 50.7), (70.0, 60.2), (74.7, 76.7), (80.4, 83.5), (84.0, 90.9), (91.6, 105.3)), "ends": [(0.0, "black", 0.1)],
            "short": [(("side", S(14.8)), 23)],
            "kinds": [(("corner", ("S", 55.0, 42.2), _uta_p(74.5, 66.0)), 8, 8, "none")],
            "aisles": [{"at": s, "rows": r} for s in _UTA_AISLES for r in ((0, 13), (20, 26))],
            "accent": "panel", "wayMat": "panel",
            "ways": [
                {"at": [S(0), S(35.3)], "w": 4.4, "rows": (0, 6), "foot": 1.65, "door": 5.6, "sign": 1.0, "signMat": "black", "h0": 0.4, "lip": 0.4, "endMat": "black", "accent": "black", "wayMat": "black", "stairs": (), "exit": False},
                {"at": list(_UTA_AISLES), "w": 5.4, "rows": (13, 20), "door": 7.4, "sign": 1.4, "signMat": "panel", "h0": 0.9, "lip": 1.2, "endMat": "tunnelWall", "stairs": (-1, 1), "stairW": 3.1, "exit": False},
            ],
        },
    ]
    a = (73.4, 62.2), (89.1, 93.4)
    b = (92.0, 44.4), (120.4, 66.6)
    for side, rows in (("l", 15), ("r", 17)):
        qs = _UTA_L if side == "l" else _UTA_Rt
        # The corners' own, over the way out to the floor.
        e = [*_uta_at(_UTA_CORNER, *_UTA_S)]
        w = [*_uta_at(_UTA_CORNER, _uta_on(*_UTA_E, 84.0), _UTA_E[0], _UTA_E[1], _uta_on(*_UTA_E, 130.0))]
        ds = [42.45 + 2.75 * i for i in range(0, rows + 1, 3)] + [42.45 + 2.75 * rows]
        out.append({
            "span": ("corner", _uta_p(75.0, 66.0), _uta_p(92.0, 49.0), *qs), "plan": _UTA_CORNER, "front": 42.45, "rd": 2.75, "rows": rows, "z0": 11.39, "rises": [(1, 0.88), (5, 0.98), (7, 1.11), (9, 1.37), (11, 1.46), (13, 1.56), (15, 1.68)],
            "edge": [(d, _uta_mid(e, d), _uta_mid(w, d)) for d in ds], "ends": [(0.0, "black", 0.1)],
            "late": [(("corner", _uta_p(70.0, 66.0), _uta_p(82.6, 54.6), *qs), 1)],
            "seatW": 1.67, "kind": "lower", "wall": "black", "mats": _UTA_MATS, "aisles": [{"line": list(a), "w": 5.4}], "pad": 0.5,
        })
        # The ends': thirty rows in one run (two more at the right), the first
        # seven straight across.
        n = 30 if side == "l" else 32
        sd = "left" if side == "l" else "right"
        out.append({
            "span": ("end", _uta_p(60.0, 33.2), sd), "plan": _UTA_FRONT, "front": 11.4, "rd": 2.75, "rows": 7, "z0": 0.05, "rises": [(1, 0.8)], "on": 5.65,
            "edge": _uta_at(_UTA_FRONT, (57.0, 33.2), (70.5, 33.2), (70.8, 24.4), (73.3, 24.4), (73.6, 17.6), (76.2, 17.6)), "ends": [(0.0, "black", 0.1)],
            "seatW": 1.55, "kind": "lower", "wall": "black", "mats": _UTA_MATS, "aisles": [{"at": E(0), "w": 4.3}], "handrails": False,
        })
        out.append({
            "span": ("end", _uta_p(76.0, 34.0), sd), "plan": _UTA_END, "front": 30.65, "rd": 2.75, "rows": n - 7, "z0": 5.65, "rises": [(max(1, a_ - 7), h) for a_, h in _UTA_RISE_END],
            "edge": _uta_at(_UTA_END, *_uta_end_edge), "ends": [(0.0, "black", 0.1)],
            "seatW": 1.55, "kind": "lower", "wall": "black", "mats": _UTA_MATS,
            "aisles": [{"at": E(0), "w": 4.3}, {"line": [(98.3, 24.5), (138.2, 29.0)], "rows": (9, n - 7), "w": 4.6}, {"line": [_uta_on(*b, 76.0), b[1]], "rows": (0, n - 7), "w": 7.0}],
        })
    return out


def _uta_mid(ln, d):
    # The point of a line of [(D, ("P", x, y)), ...] at D.
    for (a, (_, x0, y0)), (b, (_, x1, y1)) in zip(ln, ln[1:]):
        if d <= b or (b, (_, x1, y1)) == ln[-1]:
            f = (d - a) / (b - a)
            return ("P", x0 + (x1 - x0) * f, y0 + (y1 - y0) * f)


# The suites' ring and the board along its front, left and right.
_UTA_SUITE = {
    "l": {"D": 86.4, "at": [(0.0, 111.4), (58.0, 111.4), (81.0, 106.9), (106.0, 95.3), (126.5, 75.2), (136.5, 55.5), (138.8, 42.0), (138.8, 0.0)]},
    "r": {"D": 86.4, "at": [(0.0, 111.4), (58.0, 111.4), (81.0, 106.7), (93.5, 101.0), (113.5, 84.0), (121.6, 72.5), (129.0, 54.0), (131.9, 34.0), (131.9, 0.0)]},
}
_UTA_HALF = {"l": ("from", "nl", S(0), "fl", S(0)), "r": ("from", "fr", S(0), "nr", S(0))}


def _uta_suites():
    decks, rooms, strips = [], [], []
    for s in ("l", "r"):
        pl, sp = _UTA_SUITE[s], _UTA_HALF[s]
        qs = _UTA_L if s == "l" else _UTA_Rt
        stairs_ = [S(18.3), S(36.3), S(54.3), _uta_p(67.8, 110.3), _uta_p(80.8, 106.8), _uta_p(94.0, 101.6), *((_uta_p(106.0, 95.3), _uta_p(117.0, 85.5), _uta_p(126.5, 75.2)) if s == "l" else (_uta_p(104.0, 92.3), _uta_p(113.5, 84.0), _uta_p(121.6, 72.5)))]
        decks.append({"span": sp, "plan": pl, "front": 84.8, "rd": 2.7, "rows": 3, "z0": 41.0, "rise": (1.55, 0.0), "seatW": 1.9, "kind": "third", "wall": "black", "foot": 40.2, "mats": ("slab", "slab", "slab"), "handrails": False, "aisles": [{"at": x, "only": qs, "w": 2.6} for x in stairs_]})
        rooms += [
            {"span": ("from", qs[0], S(0), qs[0], _uta_p(126.5, 75.2)) if s == "l" else ("from", qs[0], S(0), qs[0], _uta_p(121.6, 72.5)), "plan": pl, "D": (92.9, 110.0), "z": (44.2, 50.4), "every": 18.0, "rows": 0, "mats": ("suiteWall", "woodDark", "mullion"), "postW": 0.6, "lights": 3, "lit": 6.0},
            {"span": ("from", qs[1], _uta_p(126.5, 75.2), qs[1], S(0)) if s == "l" else ("from", qs[1], _uta_p(121.6, 72.5), qs[1], S(0)), "plan": pl, "D": (92.9, 110.0), "z": (44.2, 50.4), "every": 18.0, "rows": 0, "mats": ("suiteWall", "woodDark", "mullion"), "postW": 0.6, "lights": 3, "lit": 6.0},
            {"span": ("end", _uta_p(126.5, 75.2) if s == "l" else _uta_p(121.6, 72.5), "left" if s == "l" else "right"), "plan": pl, "D": (92.9, 116.0), "z": (44.2, 50.4), "every": 24.0, "rows": 0, "mats": ("suiteWall", "suiteWall", "mullion"), "postW": 0.8, "lights": 4, "lamps": 2, "lit": 6.0},
        ]
        strips += [
            {"span": sp, "plan": pl, "mat": "black", "pts": [(112.0, 40.15), (83.5, 40.15), (83.3, 40.15)]},
            {"span": sp, "plan": pl, "mat": "fascia", "pts": [(83.3, 42.65), (83.5, 42.65), (83.5, 41.0), (84.8, 41.0)]},
        ]
        end = _uta_p(126.5, 75.2) if s == "l" else None
        if end:
            # (Round the left end only a line of light.)
            for a, b, q in ((S(0), end, "nl"), (end, S(0), "fl")):
                strips.append({"span": ("from", q, a, q, b), "plan": pl, "mat": "ribbon", "pts": [(83.3, 40.15), (83.3, 42.65)]})
            strips += [
                {"span": ("end", end, "left"), "plan": pl, "mat": "fascia", "pts": [(83.3, 40.5), (83.3, 42.65)]},
                {"span": ("end", end, "left"), "plan": pl, "mat": "glowWhite", "pts": [(83.3, 40.15), (83.3, 40.5)]},
            ]
        else:
            strips.append({"span": sp, "plan": pl, "mat": "ribbon", "pts": [(83.3, 40.15), (83.3, 42.65)]})
    return decks, rooms, strips


# The upper deck: its lines at row 8's seats; its aisles between two points.
_UTA_UP = {
    "r": _uta_line(105.3, {0: 130.3, 10: 137.6, 25: 149.7, 40: 156.1, 55: 160.0, 70: 157.8, 85: 153.2, 90: 150.85}),
    "l": _uta_line(105.3, {0: 130.3, 5: 134.0, 15: 142.6, 25: 154.8, 45: 172.7}),
}
# (Beside the terraces it ends at their wall.)
_UTA_FLANK = ((142.5, 60.5), (164.7, 97.5))
_UTA_UP_RISE = [(1, 1.9), (9, 1.93)]
_uta_up = lambda r: (84.83 + 2.7 * r, 51.3 + 1.915 * (r - 1))  # noqa: E731  (the back of row r, its tread)
_UTA_UP_AISLES = {
    "r": [((87.1, 124.2), (96.4, 152.2)), ((102.4, 117.2), (118.6, 145.2)), ((128.1, 95.6), (152.9, 116.4)), ((137.6, 81.8), (165.8, 98.1)), ((149.0, 50.5), (178.5, 55.5))],
    "l": [((88.0, 127.0), (94.8, 150.2)), ((125.9, 115.2), (131.7, 127.2))],
}


def _uta_upper():
    decks, strips = [], []
    al = [S(9.15), S(33.8), S(54.4)]
    base_ = {"front": 84.83, "rd": 2.7, "z0": 51.3, "rises": _UTA_UP_RISE, "seatW": 1.66, "kind": "upper", "foot": 50.7, "wall": "black", "mats": _UTA_MATS, "accent": "slab", "wayMat": "slab"}
    way = {"rows": (2, 7), "door": 7.0, "sign": 1.8, "signMat": "panel", "lip": 1.0, "h0": 1.6, "hb": 0.9, "endMat": "tunnelWall", "exit": False}
    a9 = lambda s, i: _uta_p(*_UTA_UP_AISLES[s][i][1])  # noqa: E731
    lines = lambda s: [{"line": list(p), "rows": (7, 21)} for p in _UTA_UP_AISLES[s]]  # noqa: E731
    decks.append({
        # (The two meet in the middle of a section, where the line's the same.)
        **base_, "span": ("from", "fl", S(22.0), "nl", S(22.0)), "plan": _UTA_UP["r"], "rows": 21,
        "short": [(("side", S(54.4)), 17), (("corner", S(54.4), a9("r", 0), *_UTA_Rt), 19), (("corner", a9("r", 1), a9("r", 3), *_UTA_Rt), 20), (("end", a9("r", 4), "right"), 19)],
        "aisles": [*({"at": s, "rows": (7, 21)} for s in al), {"at": E(9.15), "rows": (7, 21)}, {"at": E(33.8), "rows": (7, 21)}, *lines("r"), *({"at": s, "rows": (0, 2)} for s in (S(0), S(45.5), _uta_p(86.5, 105.5), _uta_p(118.8, 79.0), _uta_p(131.5, 40.6), E(0)))],
        "ways": [{**way, "at": [S(0), S(43.7), E(0)], "w": 12.4, "stairs": (-1, 1), "stairW": 5.0}, *({**way, "at": [_uta_p(x, y)], "face": f, "w": 11.0, "stairs": (-1, 1), "stairW": 4.4} for x, y, f in ((91.5, 113.6, 25.0), (126.5, 84.2, 55.0), (142.0, 41.5, 85.0)))],
    })
    e = _uta_at(_UTA_UP["l"], _UTA_FLANK[0], _uta_on(*_UTA_FLANK, 150.0), _UTA_FLANK[1], _uta_on(*_UTA_FLANK, 176.0))
    decks.append({
        **base_, "span": ("corner", S(22.0), _uta_p(150.0, 74.0), *_UTA_L), "plan": _UTA_UP["l"], "rows": 19, "edge": [(d, S(22.0), p) for d, p in e],
        "short": [(("side", S(54.4)), 17), (("corner", a9("l", 1), _uta_p(178.0, 110.0)), 14)],
        "aisles": [*({"at": s, "rows": (7, 19)} for s in al[1:]), *lines("l"), *({"at": s, "rows": (0, 2)} for s in (S(45.5), _uta_p(86.0, 107.5), _uta_p(118.0, 98.5)))],
        "ways": [{**way, "at": [S(43.7)], "w": 12.4, "stairs": (-1, 1), "stairW": 5.0}, *({**way, "at": [_uta_p(x, y)], "face": f, "w": 5.0, "stairs": (-1, 1), "stairW": 3.6} for x, y, f in ((89.7, 118.6, 13.0), (122.5, 107.0, 29.0)))],
    })
    # The board along its front, the slab's edge over it.
    for sp, pl in ((("from", "fl", S(22.0), "nl", S(22.0)), _UTA_UP["r"]), (("corner", S(22.0), _uta_p(142.0, 61.5), *_UTA_L), _UTA_UP["l"])):
        strips += [
            {"span": sp, "plan": pl, "mat": "black", "pts": [(96.0, 50.75), (83.2, 50.75), (83.0, 50.75)]},
            {"span": sp, "plan": pl, "mat": "ribbon", "pts": [(83.0, 50.75), (83.0, 53.3)]},
            {"span": sp, "plan": pl, "mat": "fascia", "pts": [(83.0, 53.3), (83.6, 53.3), (83.6, 51.3), (84.83, 51.3)]},
        ]
    return decks, [], strips


def _uta_backs():
    """What is behind each deck's last row."""
    decks, rooms, strips = [], [], []
    for s in ("l", "r"):
        qs = _UTA_L if s == "l" else _UTA_Rt
        pl, sd = _UTA_SUITE[s], "left" if s == "l" else "right"
        # The sides': a walk, a wall of brown wood under the suites.
        sp = ("corner", S(0), _uta_p(93.5, 103.0), *qs)
        strips += [
            {"span": sp, "plan": pl, "mat": "slab", "pts": [(88.6, 32.0), (92.0, 32.0)]},
            {"span": sp, "plan": pl, "mat": "woodDark", "pts": [(92.0, 32.0), (92.0, 40.15)]},
        ]
        # (Behind the middle section, short of the others: the cameras'.)
        cam = ("corner", S(0), S(14.8), *qs)
        strips += [
            {"span": cam, "plan": _UTA_SIDE, "mat": "black", "pts": [(81.9, 28.0), (81.9, 31.9), (82.5, 31.9), (82.5, 30.0)]},
            {"span": cam, "plan": _UTA_SIDE, "mat": "slab", "pts": [(82.5, 30.0), (91.0, 30.0)]},
            {"span": cam, "plan": _UTA_SIDE, "mat": "glass", "pts": [(82.2, 31.9), (82.2, 35.2)]},
        ]
        # The corners': a platform for wheelchairs, open to the walk behind.
        d, z = (83.7, 28.11) if s == "l" else (89.2, 31.47)
        sp = ("corner", _uta_p(95.0, 100.0), _uta_p(122.0, 73.0), *qs)
        strips += [
            {"span": sp, "plan": _UTA_CORNER, "mat": "panel", "pts": [(d, z - 1.7), (d, z + 0.5), (d + 0.4, z + 0.5), (d + 0.4, z)], "rail": 2.6, "railMat": "alum"},
            {"span": sp, "plan": _UTA_CORNER, "mat": "slab", "pts": [(d + 0.4, z), (108.0, z)]},
            {"span": sp, "plan": _UTA_CORNER, "mat": "tunnelWall", "pts": [(108.0, z), (108.0, 40.15)]},
        ]
        # The ends': a pale wall, glass on it, the walk behind.
        d, z = (93.9, 27.6) if s == "l" else (99.4, 31.3)
        sp = ("end", _uta_p(*_uta_on(*_UTA_E, 121.0)), sd)
        strips += [
            {"span": sp, "plan": _UTA_END, "mat": "panel", "pts": [(d, z), (d, z + 4.4), (d + 0.7, z + 4.4), (d + 0.7, z + 1.0)]},
            {"span": sp, "plan": _UTA_END, "mat": "glass", "pts": [(d + 0.3, z + 4.4), (d + 0.3, z + 7.8 if s == "l" else z + 6.4)]},
        ]
        rooms.append({"span": sp, "plan": _UTA_END, "D": (d + 0.7, 121.0), "z": (z + 1.0, 39.9), "every": 25.0, "rows": 0, "mats": ("tunnelWall", "tunnelWall", "column"), "postW": 1.2, "lights": 4, "lit": 2.5, "counter": False, "floor": "slab"})
    return decks, rooms, strips


def _uta_top():
    """Over the upper deck: the lounges hung over the sides' last rows, the
    walk behind the right end's, the floor over the left corners'."""
    decks, rooms, strips = [], [], []
    ur, ul = _UTA_UP["r"], _UTA_UP["l"]
    side = ("side", S(54.4))
    corner = [(("corner", S(54.4), _uta_p(94.2, 151.5), *_UTA_Rt), ur), (("corner", S(54.4), _uta_p(93.6, 149.5), *_UTA_L), ul)]
    dk, wl = ("slab", "slab", "slab"), {"rows": 0, "mats": ("plaster", "woodLight", "plaster"), "postW": 1.2, "lights": 3, "lit": 6.0, "floor": "slab"}
    for sp, pl, d, z in ((side, ur, 130.73, 80.0), *((sp, pl, 136.13, 83.8) for sp, pl in corner)):
        # A lounge at the top of the sides.
        strips += [
            {"span": sp, "plan": pl, "mat": "panel", "pts": [(d, z), (d, 88.0), (d + 0.4, 88.0)], "ends": "panel", "endPts": [(d, z), (155.0, z), (155.0, 87.9), (d, 87.9)], "rail": 2.4, "railMat": "alum"},
            {"span": sp, "plan": pl, "mat": "slab", "pts": [(d + 0.4, 87.75), (143.0, 87.75)]},
        ]
        decks.append({"span": sp, "plan": pl, "front": d + 2.6, "rows": 1, "rd": 3.0, "z0": 87.76, "rise": (0.0, 0.0), "seatW": 2.4, "kind": "third", "wall": None, "mats": dk, "handrails": False})
        rooms.append({"span": sp, "plan": pl, "D": (143.0, 155.0), "z": (87.75, 97.4), "every": 17.0, **wl})
    # The one hung over it: its white front, two rows, its rooms.
    sky = {"D": 123.3, "at": [(0.0, 148.3), (84.0, 148.3), (108.0, 143.0)]}
    sp = ("side", _uta_p(101.0, 144.6))
    strips += [
        {"span": sp, "plan": sky, "mat": "cream", "pts": [(142.0, 97.6), (131.0, 97.6), (130.4, 98.3), (124.2, 99.6), (123.3, 100.2), (123.3, 103.2), (123.7, 103.2), (123.7, 101.85)], "ends": "cream"},
        {"span": sp, "plan": sky, "mat": "slab", "pts": [(123.7, 101.85), (133.0, 101.85)]},
    ]
    decks.append({"span": sp, "plan": sky, "front": 123.75, "rows": 2, "rd": 2.8, "z0": 101.9, "rise": (0.9, 0.0), "seatW": 2.0, "kind": "third", "wall": "slab", "foot": 101.85, "mats": dk, "handrails": False})
    rooms.append({"span": sp, "plan": sky, "D": (131.5, 146.0), "z": (102.8, 111.4), "every": 16.9, "rows": 0, "mats": ("cream", "woodLight", "cream"), "postW": 1.4, "lights": 3, "lit": 5.0, "floor": "slab"})
    strips.append({"span": sp, "plan": sky, "mat": "plaster", "pts": [(131.5, 111.4), (131.5, 114.5), (146.0, 114.5)]})
    # Round the right end: a low wall, the walk, the wall behind it.
    a9 = lambda i: _uta_p(*_UTA_UP_AISLES["r"][i][1])  # noqa: E731
    for sp, r in ((("corner", a9(0), a9(1), *_UTA_Rt), 21), (("corner", a9(1), a9(3), *_UTA_Rt), 20), (("corner", a9(3), a9(4), *_UTA_Rt), 21), (("end", a9(4), "right"), 19)):
        d, z = _uta_up(r)
        strips += [
            {"span": sp, "plan": ur, "mat": "panel", "pts": [(d, z - 1.0), (d, z + 3.4), (d + 0.6, z + 3.4), (d + 0.6, z)]},
            {"span": sp, "plan": ur, "mat": "slab", "pts": [(d + 0.6, z), (158.0, z)]},
            {"span": sp, "plan": ur, "mat": "tunnelWall", "pts": [(158.0, z), (158.0, 100.4), (146.0, 100.4)]},
            {"span": sp, "plan": ur, "mat": "plaster", "pts": [(146.0, 100.4), (146.0, 112.5)]},
            {"span": sp, "plan": ur, "mat": "black", "pts": [(146.0, 112.5), (150.0, 130.0)]},
        ]
    # The left corners': the top terrace carried on round behind them.
    top = {"D": 140.0, "at": [(20.0, 176.0), (74.0, 161.8), (124.0, 148.2), (139.0, 137.8), (158.4, 118.6), (170.0, 102.0), (190.0, 73.0)]}
    sp = ("corner", _uta_p(77.0, 158.0), _uta_p(166.5, 101.0), *_UTA_L)
    strips += [
        {"span": sp, "plan": top, "mat": "plaster", "pts": [(134.4, 70.0), (134.4, 86.3)]},
        {"span": ("corner", _uta_p(76.4, 158.2), _uta_p(166.9, 100.5), *_UTA_L), "plan": top, "mat": "black", "pts": [(134.6, 86.3), (160.0, 86.3)], "ends": "plaster", "endPts": [(134.4, 86.3), (160.0, 86.3), (160.0, 101.0), (144.2, 101.0), (144.2, 91.9), (138.4, 90.4), (138.4, 88.6), (134.4, 88.6)]},
        {"span": sp, "plan": top, "mat": "fascia", "pts": [(134.4, 86.3), (134.2, 86.3), (134.2, 88.2)]},
        {"span": sp, "plan": top, "mat": "glowWhite", "pts": [(134.2, 88.2), (134.2, 88.55)]},
        {"span": sp, "plan": top, "mat": "slab", "pts": [(134.2, 88.55), (138.4, 88.55)]},
        {"span": sp, "plan": top, "mat": "glass", "pts": [(134.4, 88.55), (134.4, 92.0)]},
        {"span": sp, "plan": top, "mat": "plaster", "pts": [(145.0, 101.0), (143.0, 101.0), (143.0, 112.5)]},
        {"span": sp, "plan": top, "mat": "black", "pts": [(143.0, 112.5), (147.0, 130.0)]},
    ]
    decks.append({"span": sp, "plan": top, "front": 138.4, "rows": 2, "rd": 2.8, "z0": 90.3, "rise": (1.4, 0.0), "seatW": 1.8, "kind": "third", "wall": "slab", "foot": 88.5, "mats": dk, "handrails": False})
    rooms.append({"span": sp, "plan": top, "D": (144.0, 160.0), "z": (91.7, 101.0), "every": 20.0, "rows": 0, "mats": ("plaster", "plaster", "column"), "postW": 1.4, "lights": 3, "lit": 5.0, "floor": "slab"})
    return decks, rooms, strips


def _uta_terraces():
    """The left end's four terraces, one over the other in the upper deck's
    place: each a black edge with a line of light on it, two rows (the first
    has two more behind a step), rooms behind."""
    decks, rooms, strips = [], [], []
    (ax, ay), (bx, by) = _UTA_FLANK
    dk = ("slab", "slab", "slab")

    def level(x0, yb):
        pl = {"D": x0 - 45.5, "at": [(x0 - 17.5, yb + 57.3), (x0, yb), (x0, 0.0)]}

        def end(off):
            # Where that line, so far out, meets the wall beside the terraces.
            nx, ny = 0.9564, 0.292
            c = nx * x0 + ny * yb + off
            f = (c - nx * ax - ny * ay) / (nx * (bx - ax) + ny * (by - ay))
            return _uta_p(ax + (bx - ax) * f, ay + (by - ay) * f)

        return pl, x0 - 45.5, end

    for i, (x0, yb, z, r1, z1, dz, back, roof) in enumerate((
        (146.0, 50.0, 52.05, 148.3, 52.1, 2.0, 159.0, 65.7),
        (157.6, 51.5, 67.85, 160.3, 68.2, 2.0, 180.0, 75.6),
        (164.0, 54.5, 77.75, 166.8, 78.15, 1.95, 186.0, 86.4),
        (172.3, 54.0, 88.55, 174.2, 88.9, 2.6, 194.0, 104.0),
    )):
        pl, D, end = level(x0, yb)
        at_ = lambda off: ("end", end(off), "left")  # noqa: E731, B023
        f = r1 - 1.6 - x0
        zb = z1 + dz
        strips += [
            {"span": at_(0.4), "plan": pl, "mat": "plaster", "pts": [(D + 16.0, z - 2.2), (D + 0.4, z - 2.2)], "spots": 8.0},
            {"span": at_(0.0), "plan": pl, "mat": "fascia", "pts": [(D + 0.4, z - 2.2), (D, z - 2.2), (D, z - 0.35)]},
            {"span": at_(0.0), "plan": pl, "mat": "glowWhite", "pts": [(D, z - 0.35), (D, z)]},
            {"span": at_(0.4), "plan": pl, "mat": "slab", "pts": [(D, z), (D + f + 0.1, z)]},
            {"span": at_(0.1), "plan": pl, "mat": "glass", "pts": [(D + 0.2, z), (D + 0.2, z + 3.0)]},
        ]
        decks.append({"span": at_(4.0), "plan": pl, "front": D + f, "rows": 2, "rd": 2.9, "z0": z1, "rise": (dz, 0.0), "seatW": 1.75, "kind": "third", "wall": "slab", "foot": z - 0.5, "mats": dk, "handrails": False, "aisles": [{"at": E(0), "w": 4.4}, {"at": E(42.5), "w": 4.0}, *([{"at": E(22.0), "w": 4.0}] if i else [])]})
        d = D + f + 5.8
        if not i:
            # (A step up to two more rows, a wall behind them.)
            strips.append({"span": at_(8.0), "plan": pl, "mat": "plaster", "pts": [(d, zb), (d, 59.0)]})
            decks.append({"span": ("end", E(38.0), "left"), "plan": pl, "front": d, "rows": 2, "rd": 2.8, "z0": 59.0, "rise": (1.9, 0.0), "seatW": 1.75, "kind": "third", "wall": None, "mats": dk, "handrails": False, "aisles": [{"at": E(0), "w": 13.0}]})
            strips += [
                {"span": at_(8.0), "plan": pl, "mat": "slab", "pts": [(d, 58.98), (D + 14.0, 58.98)]},
                {"span": at_(12.0), "plan": pl, "mat": "plaster", "pts": [(D + 14.0, 58.98), (D + 14.0, 66.0)]},
            ]
            continue
        rooms.append({"span": at_(5.5), "plan": pl, "D": (d, back - 45.5), "z": (zb, roof), "every": 21.0, "rows": 0, "mats": ("plaster", "plaster", "column"), "postW": 1.5, "lights": 4, "lit": 5.0, "floor": "slab", "counter": i < 3})
        if i == 3:
            strips += [
                {"span": at_(12.0), "plan": pl, "mat": "plaster", "pts": [(d, roof), (d, 107.0)]},
                # (Its windows, dark at night.)
                {"span": at_(12.0), "plan": pl, "mat": "tunnelWall", "pts": [(d, 107.0), (d, 112.0)]},
                {"span": at_(12.0), "plan": pl, "mat": "black", "pts": [(d, 112.0), (d + 6.0, 130.0)]},
            ]
    return decks, rooms, strips


def _uta_panels():
    """The floor out to each corner's way in and its walls; the corridor down
    to the wheelchairs' row beside it; the walls beside the terraces."""
    out = []

    def quad(mat, pts, qs=QUARTERS_, up=(0.0, 0.0, 1.0)):
        for q in qs:
            sx, sy = (-1 if q[1] == "l" else 1), (1 if q[0] == "n" else -1)
            out.append({"mat": mat, "pts": [(47.0 + sx * x, 25.0 + sy * y, z) for x, y, z in pts], "out": (sx * up[0], sy * up[1], up[2])})

    fl = lambda *ps: [(x, y, 0.06) for x, y in ps]  # noqa: E731
    quad("slab", fl((56.8, 33.6), (72.5, 33.6), (68.0, 45.0), (61.0, 45.0)))
    quad("slab", fl((72.5, 33.6), (90.0, 47.6), (82.0, 57.0), (68.0, 45.0)))
    quad("slab", fl((82.0, 57.0), (76.0, 61.0), (72.0, 53.0), (68.0, 45.0)))
    quad("slab", fl((68.0, 45.0), (76.0, 61.0), (70.5, 63.0), (61.0, 45.0)))
    # (The corridor: level with the ninth row, dark where it goes in.)
    quad("slab", [(69.6, 60.4, 10.23), (71.5, 61.6, 10.23), (80.6, 83.6, 10.23), (75.2, 84.0, 10.23)])
    quad("tunnelWall", [(75.0, 82.0, 10.2), (80.4, 82.0, 10.2), (80.4, 82.0, 19.0), (75.0, 82.0, 19.0)], up=(0.0, -1.0, 0.0))
    # The walls beside the terraces: up along each one's end a slope, its line
    # of light carried on along it.
    (ax, ay), (bx, by) = _UTA_FLANK
    n = (0.857, -0.515, 0.0)
    at_ = lambda t, z, o=0.0: (ax + (bx - ax) * t - n[0] * o, ay + (by - ay) * t - n[1] * o, z)  # noqa: E731
    back = (-n[0], -n[1], 0.0)
    for t0, t1, z0, z1, z2 in ((-0.02, 0.36, 50.0, 53.2, 61.0), (0.36, 0.59, 50.0, 69.0, 73.0), (0.59, 0.78, 60.0, 78.9, 81.8), (0.78, 1.06, 60.0, 88.6, 91.6), (1.06, 1.7, 70.0, 91.6, 91.6)):
        quad("plaster", [at_(t0, z0), at_(t1, z0), at_(t1, z2), at_(t0, z1)], _UTA_L, n)
        quad("plaster", [at_(t0, z0, 0.3), at_(t1, z0, 0.3), at_(t1, z2, 0.3), at_(t0, z1, 0.3)], _UTA_L, back)
        if t0 < 0.6:
            quad("plaster", [at_(t0, z1), at_(t1, z2), at_(t1, z2, 0.3), at_(t0, z1, 0.3)], _UTA_L)
    for t0, t1, z0, z1 in ((0.0, 0.36, 51.7, 59.5), (0.37, 0.78, 67.5, 74.8), (0.59, 1.04, 77.4, 84.6), (0.83, 1.06, 88.15, 88.15)):
        quad("glowWhite", [at_(t0, z0, 0.42), at_(t1, z1, 0.42), at_(t1, z1 + 0.35, 0.42), at_(t0, z0 + 0.35, 0.42)], _UTA_L, back)
    return out


def _uta_blocks():
    # Four short rows of their own over each way out.
    out = []
    for q in QUARTERS_:
        sx, sy = (-1 if q[1] == "l" else 1), (1 if q[0] == "n" else -1)
        out.append({"at": (47.0 + sx * 77.6, 25.0 + sy * 41.8), "face": math.degrees(math.atan2(-sy, -sx)), "w": 7.2, "rows": 4, "pitch": 2.75, "z0": 8.0, "rise": 0.83, "foot": 0.0, "kind": "lower", "seatW": 1.67, "mats": ("treadL", "black")})
    return out


_UTA_PARTS = [_uta_suites(), _uta_upper(), _uta_backs(), _uta_top(), _uta_terraces()]

UTAH = {
    "SIDE_BACK": _UTA_R,
    "END_BACK": 9.5,
    "RC": 6.0,
    "FACETS": _UTA_FACETS,
    "WALL": "plain",
    "SEAT": "#1a1c24",
    "SEAT_UPPER": "#1a1b1f",
    "SEAT_THIRD": "#18191c",
    "SEAT_SHELL": "#101114",
    "PLASTER": "#2f2e2f",
    "PANEL": "#8d8a84",
    "COLUMN": "#3a393a",
    "SUITE_WALL": "#8a5c38",
    "WOOD_DARK": "#35261c",
    "SLAB": "#5b5955",
    "RISER_L": "#5f5c57",
    "STEPS": "#8a8478",
    "STEEL": "#5c574e",
    "CEIL": "#3f3e40",
    "HOUSE": 0.22,
    "ROOF_Z": 130.0,
    "TRUSS_PANEL": 20.0,
    "TRUSS_GRID": True,
    "TRUSS_AT": (-150.0, -105.0, -60.0, -20.0, 20.0, 60.0, 105.0, 150.0),
    "TRUSS_GRID_AT": (-120.0, -80.0, -40.0, 0.0, 40.0, 80.0, 120.0),
    "CATWALK": [(-93.0, 187.0, -19.0, 69.0), (-93.0, 187.0, -86.0, 136.0)],
    "CATWALK_Z": 114.0,
    "CATWALK_STEP": 20.0,
    "FLOOR_RING": True,
    "SPEAKERS": False,
    "BANNERS_END": 166.0,
    "BANNERS_LONG": 100.0,
    "BANNERS_END_Z": 100.0,
    "DECKS": {
        "at": {"ribbon": 83.3, "ribbons": [(40.15, 42.65), (50.75, 53.3)], "upper": (84.83, 53.3), "top": (141.5, 89.7)},
        "bends": True,
        "aisleW": 4.9,
        "decks": [*_uta_low(), *(p for ps in _UTA_PARTS for p in ps[0])],
        "rooms": [p for ps in _UTA_PARTS for p in ps[1]],
        "strips": [p for ps in _UTA_PARTS for p in ps[2]],
        "walls": [],
        "columns": [],
        "posts": [],
        "boxes": [],
        "panels": _uta_panels(),
        "blocks": _uta_blocks(),
    },
}
ARENAS["utah"] = UTAH


# GOLDEN 1 CENTER (Sacramento; opened October 2016). Measured from the team's
# own seat tour (281 of its pictures put right on the court's painted lines,
# each deck then laid flat and read off in feet) and photos of games there
# solved from the same lines, which win where they differ (its colors, the
# board, what the lit boards are). The scorer's table's side is the far one.
#   An octagon: one flat across each corner at 45 degrees, every row and ring
# keeping it, an end's stands five feet further from the middle than a side's.
# One lower bowl of twenty-six rows, dark, nearly alike all round, a way out to
# the floor under a lit board at each corner; the concourse open behind its
# last rows, lofts over that and suites over those between two ribbon boards;
# one steep upper deck round three sides, at the right end only its first rows
# and, over a terrace, its last eight behind a board of their own. The left end
# has none: a hall as high as the building, its windows on the plaza, two
# bridges across it.
_SAC_FACETS = [(64.9, 49.87), (76.87, 37.9)]
_SAC_RC = 20.0
_SAC_B = [_facet_c(_SAC_FACETS, _SAC_RC, i) for i in range(2)]
_SAC_LOW = {"front": 23.3, "rd": 2.877, "rows": 26, "z0": 3.39, "rises": [(1, 0.945), (12, 1.03), (22, 1.11), (24, 1.21)]}
_SAC_UP = {"front": 103.2, "rd": 2.92, "z0": 63.13, "rises": [(1, 2.75), (2, 2.23), (6, 2.06)]}
_SAC_SEAT = {"seatW": 1.75, "mats": ("slab", "riserL", "concreteL"), "accent": "plaster", "wayMat": "plaster"}
_SAC_LB, _SAC_UB = 23.3 + 26 * 2.877, 103.2 + 16 * 2.92
_SAC_FLOOR = 29.9  # the concourse's
_SAC_FAR, _SAC_NEAR, _SAC_L, _SAC_R = ("fl", "fr"), ("nl", "nr"), ("fl", "nl"), ("fr", "nr")


def _sac_b(i, D=60.0, ft=0.0):
    # So many feet from bend i (0 a side's end, 1 an end's) toward the side.
    return ("C", _SAC_B[i], D, ft) if ft else ("C", _SAC_B[i], D)


def _sac_line(i, Da, Db, ft=0.0):
    # The line up beside a bend.
    return [(Da, _sac_b(i, Da, ft)), (Db, _sac_b(i, Db, ft))]


def _sac_z(dk, r):
    # Row r's tread.
    return dk["z0"] + sum([h for r0, h in dk["rises"] if r0 <= j][-1] for j in range(1, r + 1))


_SAC_LEFT = ("from", "nl", _sac_b(1), "fl", _sac_b(1))
_SAC_RIGHT = ("from", "fr", _sac_b(1), "nr", _sac_b(1))
_SAC_RING = ("from", "fl", _sac_b(1), "nl", _sac_b(1))  # all but the left end
_SAC_LOFTS = ("from", "fl", F(-21.0, 97.0), "nl", F(-21.0, 97.0))


def _sac_low():
    # (The corners' ways out: a far one under the rows between its corner's
    # middle aisle and the end's stand, a near one cut into the end's stand.)
    diag = [(23.0, _PT(63.6, 48.4)), (46.4, _PT(84.6, 60.5))]
    bend = _sac_line(1, 23.0, 55.0)
    end = [(23.0, E(23.2)), (55.0, E(23.2))]
    pen = {"rows": (24, 26), "z": _SAC_FLOOR, "wall": "plaster", "lip": 0.5}
    return {
        "span": ("ring",), **_SAC_LOW, **_SAC_SEAT, "kind": "lower", "wall": "black", "lip": 0.4,
        "late": [(("side", ("C", _SAC_B[0]), "far"), 1)],
        "aisles": [
            S(18.0), S(53.2), {"at": _sac_line(0, 20.0, 99.0, 2.3)}, {"at": F(1.2, 60.0), "only": _SAC_FAR, "rows": (8, 26)}, {"at": F(1.2, 60.0), "only": _SAC_NEAR},
            {"at": _sac_line(1, 20.0, 99.0, -2.3), "only": _SAC_FAR}, {"at": _sac_line(1, 20.0, 99.0, -2.3), "only": _SAC_NEAR, "rows": (11, 26)},
            E(0), {"at": E(26.7), "rows": (15, 26)},
        ],
        "cuts": [
            {"q": "fr", "rows": (0, 8), "a": diag, "b": bend, "open": 7.3}, {"q": "fl", "rows": (0, 8), "a": bend, "b": diag, "open": 7.3},
            {"q": "nr", "rows": (0, 11), "a": end, "b": bend, "open": 9.6}, {"q": "nl", "rows": (0, 11), "a": bend, "b": end, "open": 9.6},
        ],
        # (Its last rows: every other section's a place for wheelchairs, out on
        # the concourse's floor.)
        "pens": [
            {"from": S(-15.8), "to": S(15.8), "only": ("fr",), **pen}, {"from": S(55.4), "to": _sac_b(0, 94.0, 4.6), "only": _SAC_FAR, **pen}, {"from": S(20.2), "to": S(51.0), "only": _SAC_NEAR, **pen},
            {"from": F(-1.0, 94.0), "to": _sac_b(1, 94.0), **pen}, {"from": _sac_b(1, 94.0, -4.6), "to": E(28.9), "only": ("fr", "fl", "nr"), **pen}, {"from": E(24.5), "to": E(2.2), "only": ("nl",), **pen},
        ],
        "short": [(("side", S(15.8), "near"), 25), (("corner", E(24.5), E(2.2), "nr"), 25)],
    }


_SAC_VOM = {"door": 7.2, "h0": 2.6, "h1": 2.6, "sign": 1.8, "signMat": "fascia", "lip": 0.5, "stairs": (-1, 1), "stairW": 3.2, "exit": True, "endMat": "tunnelWall"}
_SAC_WAYS = [S(24.5), S(70.5), F(41.0, 115.0), F(1.0, 115.0), F(-35.4, 115.0)]
_SAC_TIER = {"front": _SAC_UP["front"] + 8 * 2.92, "rd": 2.92, "z0": _sac_z(_SAC_UP, 8), "rise": (2.06, 0.0)}


def _sac_up():
    pen = {"rows": (2, 6), "z": 69.3, "wall": "plaster", "lip": 0.4}
    return [
        {
            "span": _SAC_RING, "edge": _sac_line(1, 103.0, 151.0), **_SAC_UP, **_SAC_SEAT, "rows": 16, "kind": "upper", "wall": "fascia", "foot": 62.0, "lip": 0.4, "ends": [(0.0, "plaster", 2.6)],
            # (Up the bends themselves: no D, or it would be kept square to the rows.)
            "short": [(("from", "fr", ("C", _SAC_B[1]), "nr", ("C", _SAC_B[1])), 2)],
            "aisles": [
                *({"at": s, "rows": r} for s in (S(24.5), S(70.5), F(1.0, 115.0)) for r in ((0, 2), (9, 16))),
                {"at": _sac_line(0, 103.0, 151.0, 2.2), "rows": (0, 16)}, {"at": _sac_line(1, 103.0, 151.0, 2.2), "rows": (0, 16)}, {"at": E(24.0), "rows": (0, 2), "only": _SAC_R},
            ],
            "ways": [{**_SAC_VOM, "at": _SAC_WAYS, "w": 5.4, "rows": (2, 7)}],
            "pens": [{"from": S(-16.0), "to": S(16.0), "only": ("fr", "nr"), **pen}, {"from": F(34.0, 112.0), "to": F(9.0, 112.0), **pen}],
        },
        # The right end's last rows, over its terrace, the press's box in them.
        {
            "span": _SAC_RIGHT, "edge": _sac_line(1, 126.0, 151.0), **_SAC_TIER, **_SAC_SEAT, "rows": 8, "kind": "upper", "wall": "riserL", "foot": _SAC_TIER["z0"] - 0.6, "lip": 0.2,
            "short": [(("end", E(17.6), "right"), 3)],
            "aisles": [{"at": E(51.5), "rows": (4, 8)}],
            "ways": [{**_SAC_VOM, "at": [E(51.5), E(0)], "w": 5.4, "rows": (0, 4)}],
        },
    ]


def _sac_hall():
    """The left end: the hall behind its lower rows - its floor, the windows
    on the plaza over its doors, four posts, the bridge between the lofts and
    the suites' floors, the one over it with the ribbon board on."""
    X = lambda t, y, z: (47.0 - t, 25.0 + y, z)  # (feet out from the middle)
    boxes, panels = [], []
    quad = lambda m, pts, out: panels.append({"mat": m, "pts": pts, "out": out})
    bx = lambda m, t0, t1, y0, y1, z0, z1: boxes.append({"mat": m, "x": (47.0 - t1, 47.0 - t0), "y": (25.0 + y0, 25.0 + y1), "z": (z0, z1)})
    back, wide, top = 232.0, 72.5, 93.3
    past = 89.0  # (out to where the upper rows end, in front of its opening)
    quad("slab", [X(173.0, -past, _SAC_FLOOR), X(173.0, past, _SAC_FLOOR), X(back, past, _SAC_FLOOR), X(back, -past, _SAC_FLOOR)], (0, 0, 1))
    quad("cream", [X(202.0, -wide, top), X(202.0, wide, top), X(back, wide, top), X(back, -wide, top)], (0, 0, -1))
    for s in (-1, 1):
        quad("cream", [X(202.0, s * wide, _SAC_FLOOR), X(back, s * wide, _SAC_FLOOR), X(back, s * wide, top), X(202.0, s * wide, top)], (0, -s, 0))
        quad("cream", [X(202.0, s * wide, _SAC_FLOOR), X(202.0, s * past, _SAC_FLOOR), X(202.0, s * past, top), X(202.0, s * wide, top)], (1, 0, 0))
    # The windows: five bays of them between pale piers, four floors high.
    edges = [-wide, -47.2, -16.8, 16.8, 47.2, wide]
    floors = [(30.4, 41.0, 1), (45.5, 53.0, 2), (57.5, 66.0, 2), (69.5, 84.0, 3), (86.0, 92.6, 1)]
    quad("cream", [X(back, -wide, _SAC_FLOOR), X(back, wide, _SAC_FLOOR), X(back, wide, top), X(back, -wide, top)], (1, 0, 0))
    for a, b in zip(edges, edges[1:]):
        a, b = a + 2.6, b - 2.6
        n = max(3, int(round((b - a) / 4.6)))
        for z0, z1, m in floors:
            quad("boxFront", [X(back - 0.3, a, z0), X(back - 0.3, b, z0), X(back - 0.3, b, z1), X(back - 0.3, a, z1)], (1, 0, 0))
            for i in range(n + 1):
                y = a + (b - a) * i / n
                bx("alum", back - 0.9, back - 0.3, y - 0.14, y + 0.14, z0, z1)
            for j in range(m + 1):
                z = z0 + (z1 - z0) * j / m
                bx("alum", back - 0.9, back - 0.3, a, b, z - 0.12, z + 0.12)
    # The posts, a base round each.
    for y in (-47.2, -16.8, 16.8, 47.2):
        bx("column", 205.0, 209.0, y - 2.0, y + 2.0, _SAC_FLOOR, top)
        bx("woodLight", 203.0, 211.0, y - 5.0, y + 5.0, _SAC_FLOOR, _SAC_FLOOR + 2.4)
    # The bridges.
    bx("cream", 200.0, 214.0, -wide, wide, 51.8, 55.1)
    bx("cream", 200.0, 201.9, -past, past, 51.8, 55.1)
    quad("glass", [X(200.1, -past, 55.1), X(200.1, past, 55.1), X(200.1, past, 58.2), X(200.1, -past, 58.2)], (1, 0, 0))
    for y in (-52.0, -31.0, -8.0, 8.0, 31.0, 52.0):
        bx("woodLight", 203.6, 205.0, y - 5.4, y + 5.4, 55.1, 58.3)
    bx("fascia", 197.9, 201.9, -past + 2.0, past - 2.0, 64.6, 66.5)
    bx("fascia", 201.9, 214.0, -wide, wide, 64.6, 66.5)
    quad("ribbon", [X(197.2, -past + 2.0, 66.5), X(197.2, past - 2.0, 66.5), X(197.2, past - 2.0, 69.9), X(197.2, -past + 2.0, 69.9)], (1, 0, 0))
    bx("fascia", 197.65, 198.4, -past + 2.0, past - 2.0, 66.4, 70.1)
    return boxes, panels


_SAC_BX, _SAC_PN = _sac_hall()


def _sac_right():
    """The right end's terrace: counters behind its two rows, posts under the
    rows over it; the press's box up in those."""
    X = lambda t, y, z: (47.0 + t, 25.0 + y, z)
    boxes, panels = [], []
    quad = lambda m, pts, out: panels.append({"mat": m, "pts": pts, "out": out})
    bx = lambda m, t0, t1, y0, y1, z0, z1: boxes.append({"mat": m, "x": (47.0 + t0, 47.0 + t1), "y": (25.0 + y0, 25.0 + y1), "z": (z0, z1)})
    for y in (-57.0, -46.0, -26.0, -4.6, 4.6, 26.0, 46.0, 57.0):
        bx("plaster", 173.6, 175.4, y - 0.75, y + 0.75, 68.2, 78.0)
    for a, b in ((-45.0, -29.0), (-23.0, -8.0), (8.0, 23.0), (29.0, 45.0)):
        bx("woodLight", 176.0, 178.2, a, b, 68.2, 71.7)
        bx("counterTop", 175.6, 178.6, a - 0.3, b + 0.3, 71.7, 71.95)
    bx("plaster", 187.6, 203.0, -17.6, 17.6, 86.6, 107.0)
    quad("boxFront", [X(187.5, -13.0, 97.6), X(187.5, 13.0, 97.6), X(187.5, 13.0, 102.0), X(187.5, -13.0, 102.0)], (-1, 0, 0))
    for i in range(8):
        y = -13.0 + 26.0 * i / 7
        bx("mullion", 187.2, 187.6, y - 0.12, y + 0.12, 97.6, 102.0)
    return boxes, panels


_SAC_RBX, _SAC_RPN = _sac_right()


def _sac_floor():
    mats = ("concreteL", "riserL")
    return [
        # Four rows of chairs on low steps behind the benches and the table,
        # up to the fixed rows' foot; along the near side three, and two more
        # behind them that are as steep as the stands; three behind each
        # basket, the way in between.
        {"at": (47.0, -11.6), "face": 90, "w": 107.0, "rows": 4, "pitch": 3.1, "z0": 0.35, "rise": 0.8, "aisles": (-18.0, 18.0), "aisleW": 3.8, "mats": mats},
        {"at": (47.0, 55.0), "face": 270, "w": 107.0, "rows": 3, "pitch": 3.6, "z0": 0.12, "rise": 0.3, "aisles": (-18.0, 18.0), "aisleW": 3.8, "mats": mats},
        {"at": (47.0, 67.5), "face": 270, "w": 107.0, "rows": 2, "pitch": 2.9, "z0": 1.55, "rise": 0.92, "aisles": (-18.0, 18.0), "aisleW": 3.8, "mats": mats},
        *({"at": (47.0 + sg * 57.2, 25.0 + s * 17.4), "face": 0 if sg < 0 else 180, "w": 28.0, "rows": 3, "pitch": 3.8, "z0": 0.12, "rise": 0.35, "mats": mats} for sg in (-1, 1) for s in (-1, 1)),
    ]


def _sac_lanes():
    # The lanes on steps between the chairs on the floor and the first fixed
    # row (gray concrete: a photo from up behind the left basket, 2016, and one
    # from the near side, 2023), and the floor on through the corners' ways out.
    out = [{"mat": "concreteL", "x": (-6.5, 100.5), "y": y, "z": (0.0, z)} for y, z in (((-26.2, -24.0), 2.75), ((65.8, 67.5), 0.85))]
    for s in (-1, 1):
        e = lambda a, b: tuple(sorted((47.0 + s * a, 47.0 + s * b)))  # noqa: B023, E731
        out += [{"mat": "concreteL", "x": e(a, b), "y": (-6.4, 56.4), "z": (0.0, z)} for a, b, z in ((68.6, 70.6, 0.9), (70.6, 75.3, 1.75))]
        out += [{"mat": "tread", "x": e(60.0, 104.0), "y": y, "z": (-0.2, 0.05)} for y in ((-58.0, -6.5), (56.5, 100.0))]
    return out


def _sac_board(a, b, D, z0, z1, *q):
    # A lit board along the front of the rows over a way out.
    sp = ("corner", a, b, *q)
    return [
        {"span": sp, "mat": "ribbon", "pts": [(D, z0), (D, z1)]},
        {"span": sp, "mat": "fascia", "pts": [(D, z1), (D, z1 + 0.2), (D + 1.4, z1 + 0.2)]},
        {"span": sp, "mat": "black", "pts": [(D + 1.4, z0), (D, z0)]},
    ]


SACRAMENTO = {
    "SIDE_BACK": 24.87,
    "END_BACK": 29.87,
    "RC": _SAC_RC,
    "FACETS": _SAC_FACETS,
    "WALL": "plain",
    "TREAD": "#6c6c6b",
    "SEAT": "#17181c",
    "SEAT_UPPER": "#17181c",
    "TRIM": "#3a2a63",
    "SLAB": "#767675",
    "RISER_L": "#5c5c5b",
    "STEPS": "#949493",
    "PLASTER": "#7c7976",
    "CREAM": "#9c9184",
    "PANEL": "#43271d",
    "COLUMN": "#8f877b",
    "SUITE_WALL": "#b09a80",
    "BOX_FRONT": "#2b3346",
    "WOOD_LIGHT": "#8a6a48",
    "WOOD_DARK": "#2a2019",
    "STEEL": "#626467",
    "CEIL": "#2f2d2e",
    "HOUSE": 0.22,
    "ROOF_Z": 146.0,
    "ROOF_ARCH": (12.0, 18.0),
    "TRUSS_AT": (-190.0, -152.0, -114.0, -76.0, -38.0, 0.0, 38.0, 76.0, 114.0, 152.0, 190.0),
    "TRUSS_PANEL": 15.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_AT": (-118.0, -59.0, 0.0, 59.0, 118.0),
    "ROOF_WASH": 0.7,
    "CATWALK": (-35.4, 129.4, -34.0, 84.0),
    "CATWALK_Z": 116.0,
    "SPEAKERS": [(47.0 + fx * 64.0, 25.0 + fy * 52.0, fx * 0.62, fy * 0.78, 113.0, 12) for fx in (-1, 1) for fy in (-1, 1)] + [(47.0, 25.0 + fy * 58.0, 0.0, fy, 113.0, 12) for fy in (-1, 1)] + [(47.0 + fx * 80.0, 25.0, fx, 0.0, 113.0, 10) for fx in (-1, 1)],
    "FLOOR_RING": True,
    "BANNERS_BACK": 78.0,
    "BANNERS_Z": 107.0,
    "DECKS": {
        "at": {"ribbon": 96.7, "ribbons": [(42.05, 44.35), (61.95, 64.3)], "upper": (103.2, 64.3), "top": (_SAC_UB, _sac_z(_SAC_UP, 15))},
        "bends": True,
        "aisleW": 3.9,
        "railMat": "rail",
        "decks": [_sac_low(), *_sac_up()],
        "rooms": [
            # The lofts, one row of chairs at a counter; the suites over them.
            {"span": _SAC_LOFTS, "D": (97.6, 116.0), "z": (43.35, 51.9), "every": 19.05, "rows": 1, "step": 0.0, "mats": ("suiteWall", "suiteWall", "suiteWall"), "postW": 0.5, "ceil": "cream", "lights": 2, "lit": 7.0, "cove": 1.0},
            {"span": _SAC_RING, "D": (102.8, 124.0), "z": (54.1, 61.9), "every": 19.05, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "postW": 1.0, "ceil": "cream", "lights": 2, "lit": 5.0, "cove": 0.8},
        ],
        "strips": [
            # The concourse behind the lower rows, open: its floor, back wall
            # and ceiling.
            {"span": ("ring",), "mat": "slab", "pts": [(_SAC_LB - 0.05, _SAC_FLOOR), (122.0, _SAC_FLOOR)]},
            {"span": _SAC_RING, "mat": "cream", "pts": [(122.0, _SAC_FLOOR), (122.0, 40.6)]},
            {"span": _SAC_RING, "mat": "cream", "pts": [(122.0, 40.55), (97.4, 40.55)], "spots": 12.0},
            # The first ribbon board, the lofts' front over it.
            {"span": _SAC_LOFTS, "mat": "fascia", "pts": [(97.4, 40.5), (96.7, 40.8), (96.7, 42.05)]},
            {"span": _SAC_LOFTS, "mat": "ribbon", "pts": [(96.7, 42.05), (96.7, 44.35)]},
            {"span": _SAC_LOFTS, "mat": "fascia", "pts": [(96.7, 44.35), (96.7, 44.6), (97.3, 44.6), (97.3, 43.35), (97.6, 43.35)]},
            # The suites' brown front.
            {"span": _SAC_RING, "mat": "panel", "pts": [(103.4, 51.9), (102.3, 51.9), (102.3, 54.1), (102.8, 54.1), (102.8, 52.7)]},
            # The second one, the rail along the upper deck's front.
            # (And under the suites past the lofts' end.)
            *({"span": ("from", q, a, q, b), "mat": "cream", "pts": [(124.0, 53.6), (102.8, 53.6)]} for q, a, b in (("fl", _sac_b(1), F(-21.0, 97.0)), ("nl", F(-21.0, 97.0), _sac_b(1)))),
            {"span": _SAC_RING, "mat": "cream", "pts": [(102.8, 61.9), (101.7, 61.9)]},
            {"span": _SAC_RING, "mat": "ribbon", "pts": [(101.7, 61.95), (101.7, 64.3)]},
            {"span": _SAC_RING, "mat": "fascia", "pts": [(101.7, 64.3), (101.7, 64.6), (102.2, 64.6), (102.2, 63.13), (103.2, 63.13)]},
            {"span": _SAC_RING, "mat": "fascia", "pts": [(101.9, 64.58), (101.95, 64.6)], "rail": 1.6},
            # Behind the upper rows: the pale walls up to the roof.
            {"span": _SAC_RING, "mat": "plaster", "pts": [(_SAC_UB, _sac_z(_SAC_UP, 15)), (_SAC_UB + 0.3, _sac_z(_SAC_UP, 15)), (_SAC_UB + 0.3, 111.5), (_SAC_UB + 1.6, 111.5), (_SAC_UB + 1.6, 126.0)], "n": 2},
            {"span": _SAC_LEFT, "mat": "plaster", "pts": [(_SAC_UB + 0.3, 93.3), (_SAC_UB + 0.3, 111.5), (_SAC_UB + 1.6, 111.5), (_SAC_UB + 1.6, 126.0)], "n": 2},
            # The right end: the terrace, the board on the rows over it.
            {"span": _SAC_RIGHT, "mat": "slab", "pts": [(109.04, 68.2), (134.0, 68.2)]},
            {"span": _SAC_RIGHT, "mat": "plaster", "pts": [(109.04, 65.0), (109.04, 68.4), (109.4, 68.4), (109.4, 68.2)], "rail": 2.8},
            {"span": _SAC_RIGHT, "mat": "boxFront", "pts": [(134.0, 68.2), (134.0, 79.0)]},
            {"span": _SAC_RIGHT, "mat": "cream", "pts": [(134.0, 78.6), (121.3, 77.5)], "spots": 12.0},
            {"span": _SAC_RIGHT, "mat": "ribbon", "pts": [(121.0, 77.7), (121.0, 80.3)]},
            {"span": _SAC_RIGHT, "mat": "fascia", "pts": [(121.0, 80.3), (121.0, 80.6), (121.5, 80.6), (121.5, 80.4)], "rail": 2.4},
            {"span": _SAC_RIGHT, "mat": "slab", "pts": [(121.5, 80.4), (126.6, 80.4)]},
            # The boards over the ways out to the floor.
            *_sac_board(_PT(84.6, 60.5), _sac_b(1, 46.3), 46.2, 7.4, 10.6, *_SAC_FAR),
            *_sac_board(_sac_b(1, 54.9), E(23.2), 54.8, 9.7, 12.9, *_SAC_NEAR),
        ],
        "slants": [
            # The rails up the bends the ways out are beside.
            *({"from": (_sac_b(1, Da), Da), "to": (_sac_b(1, Db), Db), "only": q, "mat": "black", "z": ((0.0, za), (0.0, zb))} for q, Da, Db, za, zb in ((_SAC_FAR, 23.3, 46.3, 4.6, 11.4), (_SAC_NEAR, 23.3, 54.9, 4.6, 14.4))),
            {"from": (_PT(63.7, 48.5), 23.3), "to": (_PT(84.6, 60.5), 46.3), "only": _SAC_FAR, "mat": "black", "z": ((0.0, 4.6), (0.0, 11.4))},
            {"from": (E(23.2, 23.3), 23.3), "to": (E(23.2, 54.9), 54.9), "only": _SAC_NEAR, "mat": "black", "z": ((0.0, 4.6), (0.0, 14.4))},
            {"from": (_sac_b(1, 122.0), 122.0), "to": (_sac_b(1, _SAC_UB), _SAC_UB), "only": _SAC_L, "mat": "cream", "z": ((_SAC_FLOOR, 64.0), (_SAC_FLOOR, 90.0))},
            # Where the upper rows end, over the right end's terrace and at the
            # left end's hall.
            {"from": (_sac_b(1, 109.0), 109.0), "to": (_sac_b(1, 126.6), 126.6), "only": _SAC_R, "mat": "plaster", "z": ((66.0, 71.6), (77.0, 84.4))},
        ],
        "columns": [
            {"at": [S(0), S(36.7), S(73.4), F(22.0, 104.0), F(-16.0, 104.0)], "D": 104.5, "z": (_SAC_FLOOR, 40.6), "r": 1.25, "mat": "column", "n": 10},
            {"at": [E(18.5), E(52.0)], "only": _SAC_R, "D": 104.5, "z": (_SAC_FLOOR, 40.6), "r": 1.25, "mat": "column", "n": 10},
        ],
        "lamps": [
            {"at": [S(0), S(38.0), S(76.0), F(24.0, 112.0), F(-14.0, 112.0)], "D": 113.0, "z": 39.6, "lit": 2.4},
            {"at": [E(12.0), E(46.0)], "D": 113.0, "z": 39.6, "lit": 2.4, "only": _SAC_R},
            {"at": [E(14.0, 170.0), E(50.0, 170.0)], "D": 172.0, "z": 48.0, "lit": 9.5, "only": _SAC_L},
            {"at": [E(14.0, 170.0), E(50.0, 170.0)], "D": 166.0, "z": 90.0, "lit": 12.5, "only": _SAC_L},
            {"at": [E(14.0, 120.0), E(44.0, 120.0)], "D": 127.0, "z": 76.4, "lit": 3.0, "only": _SAC_R},
        ],
        "blocks": _sac_floor(),
        "boxes": [
            *_SAC_BX, *_SAC_RBX, *_sac_lanes(),
            # The platforms in the near corners' ways out.
            *({"mat": m, "x": tuple(sorted((47.0 + s * 89.0, 47.0 + s * 99.0))), "y": (51.0, 63.6), "z": z} for s in (-1, 1) for m, z in (("black", (0.0, 6.2)), ("slab", (6.2, 6.5)))),
        ],
        "panels": [*_SAC_PN, *_SAC_RPN],
        # The two great trusses' lower chords across the building, what they
        # hang from at each bend.
        "cables": [
            *({"mat": "steel", "line": [(47.0 + s * 75.9, 25.0 + y, z) for y, z in ((-150.0, 115.5), (-46.5, 81.3), (46.5, 81.3), (150.0, 115.5))], "r": 0.75, "n": 8} for s in (-1, 1)),
            *({"mat": "steel", "line": [(47.0 + s * 75.9, 25.0 + t * 46.5, 81.3), (47.0 + s * 75.9 + dx, 25.0 + t * 46.5 + dy, 137.0)], "r": 0.6, "n": 8} for s in (-1, 1) for t in (-1, 1) for dx, dy in ((-9.0, 0.0), (9.0, 0.0), (0.0, t * -9.0))),
        ],
    },
}
ARENAS["sacramento"] = SACRAMENTO


# INGLEWOOD - Intuit Dome (2024). Its plan (2026-12-23) from the team's own seat
# tour, 348 seats' places solved in feet and its decks unrolled into flat
# plans; checked against real game photos (one with its camera solved: the
# stands, the board's ring and the ways in land on it within a few pixels).
# Every row in the building, from the first off the floor to the last under
# the roof, runs alongside one line ("_CLP"), so many feet further out: the
# left end and both sides are a lower stand, a ring of suites, a row of
# lounge chairs over their board and an upper deck. At the right end nothing
# is between: the Wall, one stand of fifty rows from the floor to the roof,
# a black wall down each side of it.
_CLP = _uta_line(105.8, {0: 130.8, 15: 141.6, 30: 150.8, 45: 157.2, 60: 160.5, 75: 160.6, 90: 157.6})
P_ = _uta_p
_CLP_L, _CLP_R = ("nl", "fl"), ("fr", "nr")
# (How far out the back of a lower row is, of one of the Wall's: 0 the last
# of the floor's own.)
_CLP_RD = 2.912
_clp_low = lambda r: 34.1 + _CLP_RD * r  # noqa: E731
_clp_wall = lambda r: 21.7 + _CLP_RD * r  # noqa: E731
_CLP_TERR = _clp_wall(31)
_CLP_MATS = ("concrete", "riser", "concreteL")
# The line of the wall between the sides and the Wall.
_CLP_W = [(74.0, 29.0), (80.5, 40.0), (86.5, 52.0), (92.0, 68.0), (94.0, 74.0), (98.5, 87.0), (103.5, 103.0), (108.0, 116.0), (118.0, 141.0), (134.0, 178.0)]
_clp_w = lambda D: _uta_mid(_uta_at(_CLP, *_CLP_W), D)  # noqa: E731
# Where the sides' own rows end, along it.
_CLP_S = [(76.0, 51.0), (80.0, 61.0), (89.5, 83.0), (98.5, 105.0), (107.0, 124.0), (112.0, 136.0)]
_CLP_WAY = {"door": 7.2, "sign": 1.7, "signMat": "black", "lit": "ribbon", "h0": 0.9, "hb": 1.2, "lip": 1.3, "accent": "black", "wayMat": "slab", "endMat": "tunnelWall", "exit": False}


def _clp_lower():
    """The lower stand: six rows by the floor along the sides and round the
    left's corners, twenty-six over them."""
    decks = []
    n, f = ("nl", "nr"), ("fl", "fr")
    left = lambda a, b: ("from", "nl", a, "fl", b)  # noqa: E731
    # The floor's: a row of chairs, a lane, six rows.
    decks.append({"span": ("side", S(46.0)), "front": 11.3, "rd": 2.75, "rows": 1, "z0": 0.33, "rise": (0.2, 0.0), "seatW": 1.75, "kind": "lower", "wall": "black", "mats": ("slab", "black", "slab"), "aisles": [S(19)], "handrails": False, "ends": [(0.0, "black", 0.0)]})
    fl = {"plan": _CLP, "front": _clp_low(-6), "rd": _CLP_RD, "rows": 6, "z0": 1.33, "rises": [(1, 0.846)], "on": 7.51, "seatW": 1.72, "kind": "lower", "wall": "black", "mats": _CLP_MATS, "ends": [(0.0, "slab", 1.2)], "handrails": False}
    decks.append({
        **fl, "span": ("corner", S(0), P_(60.0, 44.0), *_CLP_R), "edge": [(d, S(0), p) for d, p in _uta_at(_CLP, (55.5, 37.0), (60.0, 44.0), (66.0, 51.0))],
        "aisles": [S(18.7), {"line": [(45.5, 42.0), (50.0, 60.0)]}],
    })
    decks.append({
        **fl, "span": ("corner", S(0), P_(70.0, 43.0), *_CLP_L), "edge": [(d, S(0), p) for d, p in _uta_at(_CLP, (61.5, 34.5), (70.0, 40.5), (78.0, 46.5))],
        "aisles": [S(18.7), {"line": [(46.5, 42.0), (50.0, 60.0)]}, {"line": [(57.0, 41.0), (68.0, 56.5)]}],
    })
    # The stand: its ways in, near and far each the other's turned round.
    w = _CLP_WAY
    way = lambda at_, rows, wide, **k_: {**w, "at": [at_], "rows": rows, "w": wide, "stairs": (-1, 1), "stairW": 3.2, **k_}  # noqa: E731
    ways = lambda qs: [x for x in (  # noqa: E731
        way(S(20.3), (1, 5), 10.0, only=[q for q in ("nl", "fr") if q in qs]),
        way(S(16.8), (1, 5), 4.4, only=[q for q in ("nr", "fl") if q in qs]),
        way(P_(60.5, 68.5), (1, 5), 9.4, only=[q for q in ("nr", "fl") if q in qs], stairs=()),
        way(P_(60.5, 68.5), (1, 5), 4.4, only=[q for q in ("nl", "fr") if q in qs], stairs=()),
        way(S(17.0), (8, 13), 7.6),
        way(S(47.2), (8, 13), 7.4, stairs=(-1,)),
        way(P_(64.8, 120.0), (18, 23), 7.0),
    ) if x.get("only", 1)]
    aisles = [
        {"at": S(23.4), "rows": (5, 8)}, {"at": S(0), "rows": (1, 7), "w": 2.6}, {"at": S(19.0), "rows": (13, 26)},
        {"line": [(50.4, 66.0), (59.0, 136.0)], "rows": (1, 26)},
    ]
    pens = [{"from": S(0), "to": S(12.6), "rows": (7, 9), "z": 18.2, "wall": "slab"}]
    st = {"plan": _CLP, "front": _clp_low(0), "rd": _CLP_RD, "rows": 26, "z0": 7.51, "rises": [(1, 0.955), (3, 1.14), (5, 1.44), (10, 1.4), (15, 1.5), (20, 1.7)], "seatW": 1.68, "kind": "lower", "wall": "slab", "lip": 0.0, "mats": _CLP_MATS}
    decks.append({
        **st, "span": ("corner", S(0), P_(86.0, 74.0), *_CLP_R), "edge": [(d, S(0), p) for d, p in _uta_at(_CLP, *_CLP_S)], "ends": [(0.0, "black", 0.4)],
        "ways": [*ways(_CLP_R), way(P_(72.3, 49.8), (0, 2), 8.0, foot=0.05, face=42.0, stairs=(), door=7.4)],
        "aisles": [*aisles, {"line": [(78.0, 60.5), (105.4, 124.6)], "rows": (2, 26), "w": 3.6}],
        "pens": pens,
        "cuts": [],
    })
    decks.append({
        **st, "span": left(S(0), S(0)),
        "ways": [
            *ways(_CLP_L), way(P_(81.0, 81.0), (8, 13), 7.6, face=43.0), way(P_(97.6, 107.0), (18, 23), 7.0, face=40.0), way(P_(135.0, 72.5), (18, 23), 7.0, face=60.0), way(E(23.6), (18, 23), 7.0),
            way(P_(80.5, 40.2), (0, 2), 7.6, foot=0.05, face=62.0, stairs=(), door=7.4), way(E(0), (0, 3), 5.4, foot=0.05, stairs=(), door=8.0),
        ],
        "aisles": [
            *aisles, {"line": [(68.5, 56.0), (79.0, 72.0)], "rows": (0, 8)}, {"line": [(87.0, 45.5), (131.0, 68.5)], "rows": (2, 18)}, {"at": E(20.5), "rows": (0, 18)},
        ],
        "pens": [
            *pens, {"from": P_(57.5, 81.5), "to": P_(75.0, 73.5), "rows": (7, 9), "z": 18.2, "wall": "slab"},
            {"from": P_(103.0, 98.0), "to": P_(126.5, 71.5), "rows": (16, 19), "z": 33.4, "wall": "slab"}, {"from": E(0), "to": E(19.2), "rows": (17, 19), "z": 32.8, "wall": "slab"},
            {"from": S(0), "to": S(16.0), "rows": (18, 20), "z": 33.6, "wall": "slab", "only": ("nl",)},
        ],
    })
    decks[-2]["pens"] = [*pens, {"from": S(0), "to": S(16.0), "rows": (18, 20), "z": 33.6, "wall": "slab", "only": ("nr",)}]
    # The left end's one more row in front of it.
    decks.append({"span": ("end", E(31.0), "left"), "plan": _CLP, "front": _clp_low(-1), "rd": _CLP_RD, "rows": 1, "z0": 6.6, "rise": (0.91, 0.0), "on": 7.51, "seatW": 1.68, "kind": "lower", "wall": "slab", "mats": _CLP_MATS, "aisles": [E(20.5)], "gaps": [("at", E(0), 2.9, *_CLP_L)], "ends": [(0.0, "slab", 1.0)], "handrails": False})
    return decks


def _clp_walls():
    """The Wall: thirty-one rows from the floor, the upper deck's fourteen
    straight on behind them."""
    w = _CLP_WAY
    aisles = [
        {"at": E(20.0), "rows": (0, 13)}, {"at": E(20.6), "rows": (20, 31)}, {"line": [(110.0, 57.0), (168.0, 99.5)], "rows": (15, 31)},
        {"line": [(152.0, 45.5), (172.0, 51.0)], "rows": (28, 31)}, {"line": [(122.0, 97.0), (158.0, 126.5)], "rows": (28, 31)}, {"line": [(105.5, 101.0), (119.5, 137.5)], "rows": (20, 31), "w": 4.4},
    ]
    return [{
        "span": ("corner", E(0), P_(94.0, 74.0), *_CLP_R), "plan": _CLP, "front": _clp_wall(0), "rd": _CLP_RD, "rows": 31, "z0": 8.42, "rises": [(1, 1.63), (7, 1.52), (12, 2.08), (17, 1.985)], "on": 66.04,
        "edge": [(d, p, E(0)) for d, p in _uta_at(_CLP, *_CLP_W[:-2])], "ends": [(0.0, "black", 1.6), (74.0, "black", 3.0)],
        "seatW": 1.68, "kind": "lower", "wall": "black", "mats": _CLP_MATS, "aisles": aisles,
        "ways": [
            {**w, "at": [E(0)], "rows": (0, 1), "w": 5.4, "foot": 0.05, "door": 7.4, "sign": 1.2, "stairs": ()},
            {**w, "at": [E(21.0)], "rows": (15, 20), "w": 7.4, "stairs": (-1, 1), "stairW": 3.0},
            {**w, "at": [P_(100.2, 80.5)], "face": 51.0, "rows": (15, 20), "w": 14.5, "stairs": ()},
        ],
        "pens": [{"from": E(0), "to": E(17.0), "rows": (13, 15), "z": 31.9, "wall": "slab"}, {"from": P_(94.5, 71.0), "to": P_(107.5, 57.0), "rows": (13, 15), "z": 31.9, "wall": "slab"}],
    }]


def _clp_upper():
    decks, rooms, strips = [], [], []
    T, rd = _CLP_TERR, 2.905
    base_ = {"plan": _CLP, "front": T, "rd": rd, "rows": 14, "z0": 66.04, "rise": (1.99, 0.0), "seatW": 1.68, "kind": "upper", "foot": 65.4, "mats": _CLP_MATS, "accent": "slab"}
    pw = _clp_w(T)
    left, right = ("from", "nr", pw, "fr", pw), ("from", "fr", pw, "nr", pw)
    w = {**_CLP_WAY, "rows": (0, 3), "foot": 60.12, "door": 7.4, "stairs": (), "w": 5.4}
    decks += [
        {
            **base_, "span": left, "wall": "slab", "lip": 1.6, "ways": [{**w, "at": [S(22.5)]}, {**w, "at": [P_(78.5, 141.5)], "face": 15.0}, {**w, "at": [P_(135.5, 109.0)], "face": 51.0, "only": _CLP_L}, {**w, "at": [P_(169.0, 52.0)], "face": 75.0, "only": _CLP_L}],
            "aisles": [
                {"at": S(22.5), "rows": (3, 14)}, S(49.4), {"line": [(81.5, 145.0), (92.5, 172.0)], "rows": (3, 14)}, *({"line": list(p), "rows": r, "only": _CLP_L} for p, r in ((((110.0, 125.0), (127.0, 152.0)), (0, 14)), (((140.0, 113.0), (157.5, 127.0)), (3, 14)), (((155.0, 82.0), (185.0, 95.5)), (0, 14)), (((176.0, 56.5), (201.0, 62.0)), (3, 14)))),
                {"at": E(21.0), "rows": (0, 14)},
            ],
        },
        {
            **base_, "span": right, "wall": None,
            "aisles": [{"at": E(20.7), "rows": (0, 14)}, *({"line": list(p), "rows": (0, 14)} for p in (((172.0, 51.0), (201.0, 60.0)), ((168.0, 99.5), (187.0, 115.0)), ((122.0, 97.0), (158.0, 126.5)), ((117.5, 133.0), (131.0, 163.0))))],
        },
    ]
    # Behind its last row: a rail, a walk, the wall with its openings, the
    # low ceiling out over the last rows.
    B, zb = T + 14 * rd, 93.2
    ring = ("ring",)
    strips += [
        {"span": ring, "plan": _CLP, "mat": "slab", "pts": [(B, 91.0), (B, zb)], "rail": 3.0, "railMat": "alum"},
        {"span": ring, "plan": _CLP, "mat": "slab", "pts": [(B, zb), (163.5, zb)]},
        {"span": ring, "plan": _CLP, "mat": "plaster", "pts": [(163.5, zb), (163.5, 102.0)]},
        {"span": ring, "plan": _CLP, "mat": "plaster", "pts": [(163.5, 102.0), (141.0, 104.2)], "spots": 24.0},
        {"span": ring, "plan": _CLP, "mat": "plaster", "pts": [(141.0, 104.2), (141.0, 108.0)]},
        {"span": ring, "plan": _CLP, "mat": "black", "pts": [(141.0, 108.0), (150.0, 128.0)]},
    ]
    for q in (S(11.0), S(37.0), P_(74.0, 182.0), P_(107.0, 170.0), P_(138.0, 151.0), P_(164.0, 128.0), P_(187.0, 97.0), P_(202.0, 62.0), P_(209.0, 33.0), E(10.0)):
        strips.append({"span": ("at", q, 4.5), "plan": _CLP, "mat": "tunnelWall", "pts": [(163.4, zb), (163.4, zb + 7.6)]})
    # The lounge chairs' ledge over the suites, the board round its front.
    pr = _clp_w(103.0)
    lf = ("from", "nr", pr, "fr", pr)
    R0, R1 = 102.5, 114.2
    strips += [
        {"span": lf, "plan": _CLP, "mat": "panel", "pts": [(R1, 58.6), (R0, 59.35)]},
        {"span": lf, "plan": _CLP, "mat": "ribbon", "pts": [(R0, 59.35), (R0, 61.45)]},
        {"span": lf, "plan": _CLP, "mat": "fascia", "pts": [(R0, 61.45), (R0 + 0.5, 61.45), (R0 + 0.5, 60.1)], "rail": 1.6, "railMat": "alum"},
        {"span": lf, "plan": _CLP, "mat": "slab", "pts": [(R0 + 0.5, 60.1), (T, 60.1)]},
    ]
    # (Its wall behind them, up to the deck: open at each way up.)
    decks.append({"span": lf, "plan": _CLP, "front": 103.6, "rows": 1, "rd": 2.6, "z0": 60.13, "rise": (0.0, 0.0), "seatW": 2.5, "kind": "third", "wall": None, "mats": ("slab", "slab", "slab"), "handrails": False, "aisles": [{"at": S(22.5), "w": 6.0}, {"at": P_(74.0, 130.0), "w": 6.0}, {"at": P_(127.0, 102.0), "w": 6.0, "only": _CLP_L}, {"at": P_(156.0, 49.0), "w": 6.0, "only": _CLP_L}]})
    # The suites: a black wall along their front, a line of light on top of
    # it, a row of black chairs each, a warm room.
    ps = _clp_w(112.0)
    sf = ("from", "nr", ps, "fr", ps)
    strips += [
        {"span": sf, "plan": _CLP, "mat": "slab", "pts": [(114.0, 46.4), (109.5, 46.4)]},
        {"span": sf, "plan": _CLP, "mat": "fascia", "pts": [(109.5, 46.4), (109.5, 48.93)]},
        {"span": sf, "plan": _CLP, "mat": "glowWhite", "pts": [(109.5, 48.93), (109.5, 49.15)]},
        {"span": sf, "plan": _CLP, "mat": "fascia", "pts": [(109.5, 49.15), (110.0, 49.15), (110.0, 47.7)]},
        {"span": sf, "plan": _CLP, "mat": "slab", "pts": [(110.0, 47.7), (114.2, 47.7)]},
    ]
    decks.append({"span": sf, "plan": _CLP, "front": 111.2, "rows": 1, "rd": 2.8, "z0": 47.72, "rise": (0.0, 0.0), "seatW": 1.9, "kind": "third", "wall": None, "mats": ("slab", "slab", "slab"), "handrails": False})
    rooms.append({"span": sf, "plan": _CLP, "D": (114.0, 127.0), "z": (47.75, 58.6), "every": 15.3, "rows": 0, "mats": ("suiteWall", "suiteWall", "column"), "postW": 1.5, "lights": 3, "lit": 5.0})
    # Under them, behind the last row.
    strips.append({"span": ("from", "nr", _clp_w(109.9), "fr", _clp_w(109.9)), "plan": _CLP, "mat": "tunnelWall", "pts": [(109.9, 42.5), (109.9, 46.4)]})
    return decks, rooms, strips


def _clp_panels():
    """The floor out to the ways in at its corners, the walls beside them."""
    out = []

    def quad(mat, pts, qs, up=(0.0, 0.0, 1.0)):
        for q in qs:
            sx, sy = (-1 if q[1] == "l" else 1), (1 if q[0] == "n" else -1)
            out.append({"mat": mat, "pts": [(47.0 + sx * x, 25.0 + sy * y, z) for x, y, z in pts], "out": (sx * up[0], sy * up[1], up[2])})

    f_ = lambda *ps: [(x, y, 0.05) for x, y in ps]  # noqa: E731
    quad("slab", f_((56.6, 27.0), (78.0, 27.0), (84.0, 40.0), (76.0, 47.0)), _CLP_L)
    quad("slab", f_((55.0, 27.0), (56.6, 27.0), (76.0, 47.0), (55.0, 37.0)), _CLP_L)
    quad("slab", f_((55.0, 22.0), (72.0, 22.0), (74.0, 30.0), (55.0, 37.0)), _CLP_R)
    quad("slab", f_((55.0, 37.0), (74.0, 30.0), (82.0, 46.0), (70.0, 55.0)), _CLP_R)
    quad("slab", f_((82.0, 46.0), (90.0, 64.0), (82.0, 66.0), (72.0, 53.0)), _CLP_R)
    # (Up the gap between the sides' last chairs and the Wall.)
    quad("black", [(80.5, 61.0, 0.05), (91.0, 66.0, 0.05), (108.0, 116.0, 40.0), (99.0, 106.0, 33.0)], _CLP_R)
    # The Wall's front corner on the floor, black.
    for (ax, ay), (bx, by) in (((74.0, 29.0), (72.5, 24.0)), ((72.5, 24.0), (73.6, 19.0))):
        quad("black", [(ax, ay, 0.0), (bx, by, 0.0), (bx, by, 8.5), (ax, ay, 8.5)], _CLP_R, (-1.0, 0.0, 0.0))
    return out


def _clp_blocks():
    """The chairs on the floor behind each basket, the left end's four boxes
    of courtside seats, the Wall's own first rows."""
    m = ("slab", "black")
    out = []
    for s in (-1, 1):
        y = 25.0 + s * 14.6
        out += [
            {"at": (-11.7, y), "face": 0.0, "w": 21.5, "rows": 1, "pitch": 2.8, "z0": 0.17, "rise": 0.0, "foot": 0.0, "kind": "lower", "seatW": 1.7, "mats": m},
            {"at": (-16.6, y + s * 0.6), "face": 0.0, "w": 19.0, "rows": 4, "pitch": 3.5, "z0": 1.5, "rise": 0.45, "foot": 0.0, "kind": "third", "seatW": 2.1, "mats": m, "panel": 1.2},
            {"at": (105.7, y - s * 3.0), "face": 180.0, "w": 16.5, "rows": 2, "pitch": 2.8, "z0": 0.17, "rise": 0.16, "foot": 0.0, "kind": "lower", "seatW": 1.7, "mats": m},
            {"at": (112.1, y - s * 3.0), "face": 180.0, "w": 16.5, "rows": 3, "pitch": 2.78, "z0": 2.5, "rise": 1.5, "foot": 0.0, "kind": "lower", "seatW": 1.7, "mats": ("treadL", "black")},
        ]
    return out



_CLP_UP = _clp_upper()

CLIPPERS = {
    "SIDE_BACK": 11.0,
    "END_BACK": 9.5,
    "RC": 6.0,
    "FACETS": _UTA_FACETS,
    "WALL": "plain",
    "SEAT": "#16171a",
    "SEAT_UPPER": "#16171a",
    "SEAT_THIRD": "#1b1b1d",
    "SEAT_SHELL": "#0e0f11",
    "PLASTER": "#55524f",
    "PANEL": "#8b8783",
    "COLUMN": "#8a7a66",
    "SUITE_WALL": "#d6c8ab",
    "SLAB": "#64615e",
    "RISER_L": "#4a4947",
    "STEPS": "#77746f",
    "STEEL": "#26272b",
    "CEIL": "#1c1c1f",
    "HOUSE": 0.22,
    "ROOF_Z": 142.0,
    "TRUSS_PANEL": 20.0,
    "TRUSS_GRID": True,
    "TRUSS_AT": (-150.0, -105.0, -60.0, -20.0, 20.0, 60.0, 105.0, 150.0),
    "TRUSS_GRID_AT": (-120.0, -80.0, -40.0, 0.0, 40.0, 80.0, 120.0),
    "CATWALK": [(-60.0, 154.0, -23.0, 73.0)],
    "CATWALK_Z": 118.0,
    "CATWALK_STEP": 20.0,
    "LAMP_GROUPS": {"side": [(m, 4, 3.0) for m in (-84.0, -50.0, -17.0, 17.0, 50.0, 84.0)], "end": [(-30.0, 4, 3.0), (30.0, 4, 3.0)]},
    "FLOOR_RING": True,
    "SPEAKERS": False,
    "BANNERS_END": 166.0,
    "BANNERS_LONG": 100.0,
    "BANNERS_END_Z": 112.0,
    "DECKS": {
        "at": {"ribbon": 102.5, "ribbons": [(59.35, 61.45)], "upper": (_CLP_TERR, 67.6), "top": (141.0, 104.2)},
        "bends": True,
        "aisleW": 4.0,
        "decks": [*_clp_lower(), *_clp_walls(), *_CLP_UP[0]],
        "rooms": _CLP_UP[1],
        "strips": _CLP_UP[2],
        "walls": [],
        "columns": [],
        "posts": [],
        "boxes": [],
        "panels": _clp_panels(),
        "blocks": _clp_blocks(),
    },
}
ARENAS["clippers"] = CLIPPERS


# PORTLAND - Moda Center (1995; the Rose Garden till 2013). Its plan
# (2026-12-23) from the team's own seat tour, 261 seats of it each placed
# against the court's lines and every deck laid flat out of them and read off
# in feet; its boards (new in 2025) and what the building looks like lit for a
# game from this season's photos, the boards' places off their maker's own
# drawing solved from the court's lines.
#   Seven flats to a quarter (FACETS), 15 degrees from each to the next, long
# ones along the sides. The sides' lower rows run right down to the floor, black
# and then red; behind the baskets stands on wheels, the fixed rows behind
# them, all black; between the two, in each corner, a way out to the floor in
# under the corner's own narrow rows. The next deck goes straight on up from
# them all: black along the sides, where the club's own ways in are cut into its
# top rows, red round the corners and the ends. One ring of suites, one ribbon
# board, an upper deck of thirty-four red sections with a way in at every
# aisle; behind its last rows a grey wall, over it a pale one, and a ring of
# black curtain hung in front of that.
_POR_FACETS = [(75.98, 43.0), (85.2, 40.53), (90.2, 37.64), (94.74, 33.1), (99.41, 25.01), (100.6, 20.59)]
_POR_B = (15.0, 30.0, 45.0, 60.0, 75.0, 90.0)
_PRP = lambda x, y: ("P", x, y)  # noqa: E731
_POR_FAR, _POR_NEAR, _POR_LEFT, _POR_RIGHT = ("fl", "fr"), ("nl", "nr"), ("fl", "nl"), ("fr", "nr")
_POR_MATS = ("slab", "riserL", "concreteL")
_POR_SEAT = {"rd": 2.75, "seatW": 1.8, "mats": _POR_MATS, "accent": "cream", "wayMat": "cream", "railMat": "black"}
# The line in each corner between a side's rows and the corner's own.
_POR_CUT = [(18.35, _PRP(77.6, 43.1)), (34.6, _PRP(87.3, 57.3)), (43.0, _PRP(91.5, 65.5)), (59.6, _PRP(98.8, 79.6))]
_POR_CUT_AISLE = [(18.35, _PRP(75.6, 43.35)), (34.6, _PRP(85.2, 57.9)), (43.0, _PRP(89.4, 66.1)), (59.6, _PRP(96.6, 80.2))]
# And between the club's black rows and the corner's red ones over them.
_POR_CLUB = [(59.75, _PRP(99.6, 79.6)), (98.25, _PRP(113.8, 116.2))]
_POR_CLUB_AT = lambda D: _PRP(99.6 + (D - 59.75) * 0.3688, 79.6 + (D - 59.75) * 0.9506)  # noqa: E731
_por_mid = lambda k: (59.75 + 2.75 * k, 20.35 + 1.56 * k)  # noqa: E731  (row k's front, its tread)
_por_up = lambda k: (99.6 + 2.75 * k, 53.1 + 1.86 * k)  # noqa: E731
_POR_WAY = {"foot": 18.75, "w": 5.4, "stairW": 3.5, "door": 7.6, "sign": 2.3, "signMat": "trim", "lip": 0.5, "h0": 2.6, "h1": 1.0, "hb": 1.0, "endMat": "tunnelWall", "exit": False}
# (The club's own ways in, over the lower ones; how far along from each's middle.)
_POR_CLUB_WAY = lambda k, ft: (S(17.4 + ft), S(50.3 + ft), _PRP(88.5 + 0.9 * ft, 103.0 - 0.5 * ft))[k]  # noqa: E731
# (The colored lights at the lower ones' heads: pink in every game video of
# this season's looked at.)
_POR_WASH = {"wash": ((1.0, 0.06, 0.5), 1800.0)}
_POR_DOORS = [_PRP(116.0, 84.1), _PRP(141.6, 58.5), _PRP(153.0, 25.4)]
# (The upper deck's ways in, 32.3 ft from each to the next round it.)
_por_w = lambda i, ft=0.0: ("R", 17.3 + 32.28 * i + ft, 112.0)  # noqa: E731
_POR_UPWAYS = [_por_w(i) for i in range(8)]
# The near side's right half: two pairs of upper sections stop at their tenth
# row, a cloth over the wall behind it, an open bar over that.
_POR_BARS = [("corner", _por_w(1), _por_w(3), "nr"), ("corner", _por_w(3), _por_w(5), "nr")]
_POR_PRESS = ("from", "nr", S(3.0), "nl", S(45.0))


def _por_low():
    # The lower bowl's fixed rows.
    aisles = [S(18.3), S(49.6), _POR_CUT_AISLE]
    side = {
        "span": ("side", _POR_CUT[0][1]), "front": 18.35, "rows": 15, "z0": 2.76, "rises": [(1, 0.67), (5, 0.82), (7, 1.25), (11, 1.33)], "kind": "lower", **_POR_SEAT, "edge": _POR_CUT,
        "wall": "black", "lip": 0.3, "ends": [(0.0, "black", 0.3)], "aisles": aisles, "kinds": [(("side", _POR_CUT[3][1]), 7, 14, "upper")],
    }
    end = {
        "span": ("end", _POR_CUT[0][1]), "front": 18.7, "rows": 15, "z0": 8.35, "rises": [(1, 0.72), (8, 0.76)], "kind": "lower", **_POR_SEAT, "edge": _POR_CUT,
        "wall": "black", "foot": 7.4, "lip": 0.4, "rail": 2.6, "railMat": "steel",
        "short": [(("end", _PRP(137.0, 27.0)), 13)],
        "aisles": [
            {"at": E(0), "rows": (0, 13)}, {"at": [(18.7, _PRP(101.3, 21.2)), (54.5, _PRP(137.0, 29.4))], "rows": (0, 13)}, [(18.7, _PRP(90.4, 38.6)), (52.0, _PRP(108.0, 68.0)), (59.75, _PRP(112.2, 74.6))],
            {"at": _PRP(127.0, 51.2), "rows": (12, 15)},
        ],
    }
    # The rows over a side's: three over the sections beside the middle one's,
    # one over the next.
    extra = {"front": 59.6, "z0": 18.75, "rises": [(1, 1.33)], "kind": "upper", **_POR_SEAT, "wall": None, "handrails": False}
    return [
        side, end,
        {**extra, "span": ("corner", S(23.6), S(44.4), *_POR_FAR, "nr"), "rows": 3},
        {**extra, "span": ("corner", S(54.0), S(79.5)), "rows": 1},
        {**extra, "span": ("corner", S(1.4), S(13.8), "fr"), "rows": 3},
        # The chairs behind the counters.
        *(
            {"span": ("corner", S(a), S(b), q), "front": D, "rd": 2.75, "z0": z, "rise": (0.1, 0.0), "rows": 1, "kind": k, "wall": "slab", "foot": z - 0.1, "lip": 0.0, "seatW": 1.9}
            for q, a, b, D, z, k in (
                ("fl", 1.5, 11.5, 61.6, 20.0, "upper"),
                ("nl", 1.0, 7.0, 64.4, 20.0, "lower"), ("nl", 1.0, 7.0, 67.4, 20.6, "lower"), ("nr", 0.6, 5.0, 64.4, 20.0, "lower"), ("nr", 0.6, 5.0, 67.4, 20.6, "lower"),
                ("nl", 21.0, 47.0, 60.4, 20.0, "lower"), ("nl", 21.0, 33.0, 67.4, 21.4, "lower"), ("nr", 34.0, 46.5, 68.6, 22.7, "lower"),
            )
        ),
    ]


def _por_mid_decks():
    top = {"front": 59.75, "rows": 14, "z0": 20.35, "rise": (1.56, 0.0), **_POR_SEAT, "wall": "cream", "lip": 1.5, "jut": ("cream", 1.5)}
    return [
        # Along the sides: the club's, black.
        {
            **top, "span": ("side", _POR_CLUB[0][1]), "kind": "third", "edge": _POR_CLUB, "foot": 18.7,
            "late": [(("side", S(14.4)), 5), (("corner", S(14.4), S(53.0), *_POR_FAR), 3), (("corner", S(14.4), S(53.0), *_POR_NEAR), 5), (("corner", S(53.0), S(80.0)), 1), (("corner", S(80.0), _POR_CLUB[1][1]), 3)],
            "aisles": [{"at": s, "rows": (6, 8)} for s in (S(17.4), S(50.3), _PRP(89.4, 105.0))],
            "ways": [
                # (No steps where the floor beside it is flat.)
                *({**_POR_WAY, **_POR_WASH, "at": [at], "only": qs, "rows": (0, 5), "stairs": st} for at, qs, st in (
                    (S(17.4), (*_POR_FAR, "nr"), (1,)), (S(17.4), ("nl",), ()), (S(50.3), (*_POR_FAR, "nr"), (-1, 1)), (S(50.3), ("nl",), (1,)), (_PRP(88.0, 98.0), (*_POR_FAR, *_POR_NEAR), (-1, 1)),
                )),
                {**_POR_WAY, "at": [S(17.4), S(50.3), _PRP(90.8, 112.6)], "rows": (8, 13), "foot": 31.3, "h1": 2.8, "hb": 2.8},
            ],
            # (The landing before each of the upper ones, a black front to it.)
            "pens": [{"from": _POR_CLUB_WAY(k, -3.4), "to": _POR_CLUB_WAY(k, 3.4), "rows": (5, 8), "z": 31.3, "wall": "black", "lip": 0.9, "bare": True} for k in range(3)],
        },
        # Round the corners and the ends: red.
        {
            **top, "span": ("end", _POR_CLUB[0][1]), "wall": "black", "kind": "upper", "edge": _POR_CLUB, "foot": 18.6, "lip": 0.0, "jut": ("black", 0.0),
            "aisles": [{"at": s, "rows": (6, 14)} for s in (*_POR_DOORS, E(0))],
            "ways": [{**_POR_WAY, **_POR_WASH, "at": [*_POR_DOORS, E(0)], "rows": (0, 6), "foot": 18.6, "door": 8.4, "sign": 3.0}],
            "pens": [
                {"from": _PRP(155.2, 65.6), "to": _PRP(170.2, 32.6), "rows": (9, 12), "wall": "black", "lip": 0.6},
                # (A black front over each way in.)
                *({"from": _PRP(x + 1.2 * dx, y - 1.2 * dy), "to": _PRP(x - 1.2 * dx, y + 1.2 * dy), "rows": (6, 7), "z": 29.75, "wall": "black", "lip": 2.4, "bare": True} for x, y, dx, dy in ((116.0, 84.1, 2.95, -1.7), (141.6, 58.5, -1.7, -2.95))),
                {"from": _PRP(153.8, 22.1), "to": _PRP(152.2, 28.7), "rows": (6, 7), "z": 29.75, "wall": "black", "lip": 2.4, "bare": True},
            ],
        },
    ]


def _por_upper():
    # The upper deck: fifteen rows, fourteen over the near side's middle.
    pens = [("fl", 2), ("nl", 2), ("fr", 2), ("fr", 4), ("fr", 6), ("nl", 6)]
    return {
        "span": ("ring",), "front": 99.6, "rows": 15, "z0": 53.1, "rise": (1.86, 0.0), "kind": "upper", **_POR_SEAT, "wall": "cream", "foot": 51.9, "lip": 0.6,
        "short": [*((sp, 10) for sp in _POR_BARS), (("from", "nr", _por_w(1), "nl", _por_w(3)), 14)],
        "aisles": [{"at": s, "rows": r} for s in (*_POR_UPWAYS, E(0)) for r in ((0, 2), (6, 15))],
        "ways": [{**_POR_WAY, "at": [*_POR_UPWAYS, E(0)], "rows": (2, 6), "foot": 54.96, "door": 7.0}],
        "pens": [{"from": _por_w(i, 7.4), "to": _por_w(i + 1, -7.4), "only": (q,), "rows": (1, 3), "z": 56.8, "wall": "fascia", "lip": 0.4} for q, i in pens],
    }


def _por_ends(x):
    # The stands on wheels behind the baskets, turned in a little at their
    # sides; the chairs on the floor before them.
    s = 1 if x > 0 else -1
    f = 180 if s > 0 else 0
    return [
        {
            "at": (47.0 + s * 70.0, 25.0), "face": f, "w": 76.0, "rows": 11, "pitch": 2.8, "z0": 1.63, "aisleW": 3.6, "mats": ("slab", "black"),
            "bent": {
                "front": [(0.0, 0.0), (20.7, 0.0), (38.5, -4.6)], "back": [(0.0, 31.1), (20.7, 31.1), (38.5, 22.0)], "rises": [(1, 0.58)],
                "edge": [(0, 30.4), (11, 37.8)], "aisles": [[(0, 0.0)], [(0, 20.7)]], "kinds": [(0, "lower")], "side": "black", "rail": (3.0, "black"),
            },
        },
        *({"at": (47.0 + s * 56.0, 25.0 + y), "face": f, "w": 17.6, "rows": 4, "pitch": 3.0, "z0": 0.2, "rise": 0.27, "mats": ("black", "black")} for y in (-13.0, 13.0)),
    ]


def _por_floor():
    # The rows on the floor along the sides, to the first fixed ones.
    step = {"pitch": 2.85, "aisleW": 4.4, "mats": ("slab", "black")}
    return [
        {**step, "at": (47.0, -12.3), "face": 90, "w": 126.0, "rows": 2, "z0": 1.55, "rise": 0.62, "aisles": (-49.6, -18.3, 18.3, 49.6)},
        *({"at": (47.0 + a, -8.3), "face": 90, "w": w, "rows": 1, "pitch": 2.9, "z0": 0.2, "rise": 0.0, "mats": ("black", "black")} for a, w in ((0.0, 31.0), (-28.0, 13.0), (28.0, 13.0))),
        {**step, "at": (47.0, 54.8), "face": 270, "w": 116.0, "rows": 5, "z0": 0.37, "rise": 0.45, "aisles": (-49.6, -18.3, 18.3, 49.6)},
    ]


def _por_corner():
    # The way out to the floor under each corner's rows: its dark walls and
    # floor, in to a black end.
    sp = ("corner", _PRP(77.8, 43.3), _PRP(92.0, 36.6))
    out = [
        {"span": sp, "mat": "tunnelFloor", "pts": [(18.6, 0.02), (40.0, 0.02)]},
        {"span": sp, "mat": "black", "pts": [(40.0, 0.0), (40.0, 7.8), (18.8, 7.8)]},
    ]
    return out


def _por_boxes_low():
    """What stands between the lower rows' ways in, in place of rows: a bar and
    tables over the middle sections, a box of red chairs at each side's ends."""
    out = []
    mid = (("corner", S(0.0), S(14.2), *_POR_NEAR, "fl"), ("corner", S(0.0), S(1.0), "fr"))
    for sp, foot in (*((sp, 73.5) for sp in mid), (("corner", S(20.4), S(47.6), "nl"), 66.2)):
        out.append({"span": sp, "mat": "slab", "pts": [(59.6, 20.0), (foot, 20.0)]})
        out.append({"span": sp, "mat": "cream", "pts": [(59.6, 18.7), (59.6, 20.0)]})
    # The counters: a pale top, its dark front, what's under it.
    for q, u0, u1, D, z in (
        ("nl", 0.0, 13.0, 61.2, 20.0), ("nr", 0.0, 5.0, 61.2, 20.0),
        ("nl", 34.0, 46.6, 66.6, 21.4), ("nr", 21.4, 33.0, 69.0, 22.7),
    ):
        sp = ("corner", S(u0), S(u1), q)
        out += [
            {"span": sp, "mat": "column", "pts": [(D + 0.5, z), (D + 0.5, z + 2.3)]},
            {"span": sp, "mat": "counterTop", "pts": [(D + 1.9, z + 2.3), (D, z + 2.3), (D, z + 2.6), (D + 1.9, z + 2.6)]},
        ]
    out += [
        # (Along the far side's wall, a ledge to stand at.)
        {"span": ("corner", S(0.0), S(12.6), *_POR_FAR), "mat": "counterTop", "pts": [(73.45, 23.3), (72.3, 23.3), (72.3, 23.6), (73.45, 23.6)]},
        {"span": ("corner", S(0.0), S(13.6), "fl"), "mat": "black", "pts": [(59.9, 20.0), (59.9, 20.2)], "rail": 2.6},
        {"span": ("corner", S(5.4), S(13.6), "nr"), "mat": "black", "pts": [(59.9, 20.0), (59.9, 20.2)], "rail": 2.6},
        {"span": ("corner", S(20.4), S(47.6), "nl"), "mat": "slab", "pts": [(66.2, 20.0), (66.2, 21.4), (73.5, 21.4)]},
        {"span": ("corner", S(1.4), S(13.8), "fr"), "mat": "slab", "pts": [(67.85, 22.7), (73.5, 22.7)]},
        {"span": ("corner", S(20.4), S(47.6), *_POR_FAR), "mat": "slab", "pts": [(67.85, 22.7), (68.3, 22.7)]},
        {"span": ("corner", S(20.4), S(47.6), "nr"), "mat": "slab", "pts": [(67.85, 22.7), (73.5, 22.7)]},
        {"span": ("corner", S(80.0), _PRP(98.0, 79.8)), "mat": "slab", "pts": [(59.6, 18.75), (68.0, 18.75)]},
        {"span": ("corner", S(80.6), _PRP(95.0, 81.0)), "mat": "black", "pts": [(59.7, 18.75), (59.7, 19.4)], "rail": 2.6},
        {"span": ("corner", S(54.0), S(79.5)), "mat": "slab", "pts": [(62.35, 20.1), (62.6, 20.1)]},
        # (The rail before the ends' wheelchair rows.)
        {"span": ("corner", _PRP(155.2, 65.6), _PRP(170.2, 32.6)), "mat": "black", "pts": [(84.7, 32.8), (84.7, 33.1)], "rail": 2.7},
        # (The walk behind the ends' last lower row, its black front.)
        {"span": ("end", _PRP(137.0, 32.0)), "mat": "slab", "pts": [(54.45, 18.55), (60.0, 18.55)]},
        {"span": ("end", _PRP(137.0, 25.6)), "mat": "black", "pts": [(54.5, 17.0), (54.5, 21.4), (55.0, 21.4), (55.0, 18.6)], "gaps": [("at", E(0), 3.0)]},
    ]
    return out


def _por_top():
    """Behind the upper deck: the grey wall, the pale one, the ceiling in from
    it, the black curtain round the floor's side of that."""
    d15, z15 = _por_up(15)
    d14, z14 = _por_up(14)
    d10, z10 = _por_up(10)
    zs = z15 - 1.86
    full = ("from", "nl", _por_w(3), "nr", _por_w(5))
    out = [
        {"span": full, "mat": "slab", "pts": [(d15, zs), (142.0, zs)]},
        {"span": full, "mat": "panel", "pts": [(142.0, zs), (142.0, 86.9)]},
        {"span": full, "mat": "plaster", "pts": [(142.0, 86.9), (142.0, 101.4)]},
        {"span": ("from", "nr", _por_w(1), "nl", S(45.0)), "mat": "plaster", "pts": [(d14, z14 - 1.86), (d14, 84.4), (142.0, 84.4)]},
        {"span": ("from", "nr", _por_w(1), "nl", S(45.0)), "mat": "plaster", "pts": [(142.0, 84.4), (142.0, 101.4)], "gaps": [_POR_PRESS]},
        {"span": ("from", "nl", S(45.0), "nl", _por_w(3)), "mat": "panel", "pts": [(d14, z14 - 1.86), (142.0, z14 - 1.86), (142.0, 86.9)]},
        {"span": ("from", "nl", S(45.0), "nl", _por_w(3)), "mat": "plaster", "pts": [(142.0, 86.9), (142.0, 101.4)]},
        {"span": _POR_PRESS, "mat": "plaster", "pts": [(138.6, 89.8), (138.6, 101.4)]},
        {"span": ("ring",), "mat": "plaster", "pts": [(142.0, 101.4), (110.0, 101.4)]},
        {"span": ("ring",), "mat": "black", "pts": [(110.0, 101.4), (107.6, 101.4), (107.6, 90.5), (107.0, 90.5), (107.0, 103.4), (110.0, 103.4)]},
    ]
    # The cloths over the two bars' fronts, plain: the red one, the black one.
    for sp, m in zip(_POR_BARS, ("trim", "black")):
        out += [
            {"span": sp, "mat": m, "pts": [(d10, z10 - 1.86), (d10, 78.6)]},
            {"span": sp, "mat": "counterTop", "pts": [(d10, 78.6), (d10 + 1.6, 78.6), (d10 + 1.6, 76.0)]},
            {"span": sp, "mat": "slab", "pts": [(d10 + 1.6, 76.0), (132.0, 76.0)]},
            {"span": sp, "mat": "plaster", "pts": [(132.0, 86.6), (132.0, 101.4)]},
        ]
    return out


def _por_cheeks():
    # Where the upper rows stop short: the pale walls down their ends.
    d10, z10 = _por_up(10)
    out = [{"at": st, "only": ("nr",), "mat": "cream", "thick": 0.5, "pts": [(d10, z10 - 1.8), (142.0, _por_up(15)[1]), (142.0, 101.4), (132.0, 101.4), (132.0, 86.6), (d10, 80.0)]} for st in (_por_w(1, 2.4), _por_w(5, -2.4))]
    return out


def _por_panels():
    # The long rows of tan panels hung under the roof, four each side of the
    # scoreboard.
    out = []
    for a, b in ((-95.0, -85.6), (-81.0, -71.7), (-66.5, -57.7), (-52.6, -44.0), (48.7, 60.0), (61.7, 73.0), (75.5, 86.8), (90.0, 101.6)):
        for i in range(10):
            x = -62.0 + 21.5 * i
            out.append({"mat": "ceiling", "pts": [(x + 0.35, 25.0 + a, 91.3), (x + 21.15, 25.0 + a, 91.3), (x + 21.15, 25.0 + b, 91.3), (x + 0.35, 25.0 + b, 91.3)]})
    return out


PORTLAND = {
    "SIDE_BACK": 18.0,
    "END_BACK": 53.6,
    "RC": 4.0,
    "FACETS": _POR_FACETS,
    "WALL": "plain",
    "SEAT": "#38383b",
    "SEAT_UPPER": "#8a2436",
    "SEAT_THIRD": "#1d1d1f",
    "SLAB": "#7b776e",
    "RISER_L": "#5a5751",
    "STEPS": "#a29d90",
    "CREAM": "#a8a294",
    "PLASTER": "#8f897c",
    "PANEL": "#4f4d4b",
    "TRIM": "#8c1420",
    "COLUMN": "#85807a",
    "SUITE_WALL": "#94806a",
    "BOX_FRONT": "#2a2624",
    "STEEL": "#39383a",
    "CEIL": "#857a6c",
    "HOUSE": 0.22,
    "ROOF_Z": 134.0,
    "ROOF_ARCH": (6.0, 14.0),
    "TRUSS_PANEL": 18.0,
    "TRUSS_GRID": True,
    "TRUSS_GRID_Y": 44.0,
    "CATWALK": [(-52.0, 146.0, 1.0, 55.0), (-52.0, 146.0, -104.0, 156.0)],
    "CATWALK_SIDES": True,
    "CATWALK_Z": 110.0,
    "LAMP_LONG": 1.6,
    "SPEAKERS": [(47.0 + sx * 29.5, 25.0 + sy * 15.0, sx, sy * 0.25, 79.8, 15) for sx in (-1, 1) for sy in (-1, 1)] + [(47.0, 25.0 + sy * 30.0, 0.0, sy, 79.8, 15) for sy in (-1, 1)],
    "SPEAKER": {"w": 4.3, "h": 1.08, "d": 2.2, "mat": "column", "curl": 62.0},
    "FLOOR_RING": True,
    "BANNERS_BACK": 87.0,
    "BANNERS_Z": 90.0,
    "DECKS": {
        "at": {"ribbon": 97.4, "ribbons": [(51.9, 51.9), (51.9, 54.9)], "upper": (99.6, 53.1), "top": _por_up(15)},
        "bends": True,
        "aisleW": 3.8,
        "railMat": "black",
        "decks": [*_por_low(), *_por_mid_decks(), _por_upper()],
        "rooms": [
            {"span": ("ring",), "D": (98.3, 114.0), "z": (44.0, 51.5), "every": 15.1, "rows": 2, "step": 0.8, "mats": ("suiteWall", "suiteWall", "column"), "postW": 0.8, "floor": "slab", "ceil": "cream", "lights": 3, "lit": 5.6},
            {"span": _POR_PRESS, "D": (138.6, 150.0), "z": (84.4, 89.8), "every": 16.0, "rows": 0, "mats": ("fascia", "fascia", "plaster"), "lights": 2, "lit": 0.4},
            *({"span": sp, "D": (132.0, 146.0), "z": (76.0, 86.6), "every": 16.2, "rows": 0, "mats": ("woodLight", "woodLight", "column"), "postW": 1.6, "lights": 2, "lit": 1.6} for sp in _POR_BARS),
        ],
        "strips": [
            *_por_corner(),
            *_por_boxes_low(),
            # Behind the second deck: a wall up to the suites, pale along the
            # sides, grey at the ends.
            *({"span": sp, "mat": m, "pts": [(98.25, 40.6), (98.25, 45.2), (98.7, 45.2), (98.7, 42.4)]} for sp, m in ((("side", _POR_CLUB[1][1]), "cream"), (("end", _POR_CLUB[1][1]), "fascia"))),
            # The slab over the suites, the ribbon board along it.
            {"span": ("ring",), "mat": "cream", "pts": [(114.0, 51.5), (98.0, 51.5), (97.5, 51.9)]},
            {"span": ("ring",), "mat": "ribbon", "pts": [(97.4, 51.9), (97.4, 54.9)]},
            {"span": ("ring",), "mat": "fascia", "pts": [(97.4, 54.9), (97.4, 55.2), (98.0, 55.2), (98.0, 53.1), (99.6, 53.1)]},
            *_por_top(),
        ],
        "walls": _por_cheeks(),
        # The pale walls between the club's rows and the corners' red ones.
        "slants": [{"from": (_POR_CLUB_AT(a), a), "to": (_POR_CLUB_AT(b), b), "z": ((za - 1.6, za + 1.5), (zb - 1.6, zb + 1.5)), "mat": "cream"} for a, za, b, zb in ((62.5, 21.9, 98.2, 42.2),)],
        "columns": [],
        "posts": [],
        "boxes": [],
        "panels": _por_panels(),
        "blocks": [*_por_ends(1), *_por_ends(-1), *_por_floor()],
    },
}
ARENAS["portland"] = PORTLAND


# FOSTER PAVILION, Waco (2024), Baylor's - and, in grey, what every school with
# seven or eight thousand seats plays in (bowlData.ts COLLEGE_BOWLS). Measured
# (2026-12-23) off the owner's seat views, their cameras solved from the court's
# own lines, and held against a real game photo: within a foot or two
# everywhere, the roof too. Pictures: arenas/college/6-mid-foster.
#   Eight sides, every corner one flat at 45 degrees (FACETS), each row and
# ring behind the first keeping them; s ft out along a side is s + 29.5 along
# an end and square out from a corner. Not alike anywhere else: the near side
# thirteen black rows up to two tiers of loge boxes, a wide way in through the
# back of two of its sections; the far side five gold rows on wheels, a wall,
# ten more; over both a walk open to the floor, a ribbon board along the slab
# over it, eleven more rows up to a grey wall and a flat soffit that comes back
# in over the last ones to a green band. The ends eleven rows, the corners'
# running straight on up from theirs to the sides' last. A way out to the floor
# under each corner, a pale raking wall between it and the side's rows. Behind
# the ends' rows a short ribbon, a few more rows or suites, a tall wall of pale
# panels up to a pitched roof on bare trusses. No board over the floor: one as
# wide as the court is long on each end wall (scoreboard.py STYLE gable).
def _fos_x(D, back=0.0):
    # Where a side's flat turns into the corner's, along the court, so far out.
    return 0.41421 * (25.0 + D) + 41.72 - back


def _fos_c(t, D):
    # A point on a corner's flat: so many ft along it from its middle toward
    # the end, D out.
    n = D + 54.5
    return ("P", round((n + t) / math.sqrt(2), 3), round((n - t) / math.sqrt(2), 3))


def _fos_e(D, back=0.0):
    # Where the corner's flat turns into the end's, so far back along it.
    return _fos_c(0.41421 * (D + 54.5) - back, D)


def _fos_f(D, back=0.0):
    # The same, on the end's side of it.
    return ("E", 0.41421 * (D + 54.5) - back, D)


def _fos_side(Ds, back=0.6):
    return [(D, S(_fos_x(D, back), D)) for D in Ds]


_FOS_MATS = ("treadL", "riserL", "concreteL")
_FOS_LOW = {"front": 11.0, "rd": 2.75, "rows": 11, "z0": 1.9, "rise": (1.88, 0.0), "seatW": 1.75, "mats": _FOS_MATS, "handrails": False}
_FOS_UP = {"front": 56.3, "rd": 2.6, "rows": 11, "z0": 32.9, "rise": (1.9, 0.0), "seatW": 1.75, "mats": _FOS_MATS, "wall": "slab", "foot": 31.4, "handrails": False}
_FOS_VOM = {"h0": 2.6, "h1": 2.6, "hb": 2.6, "stairs": (-1, 1), "stairW": 3.2, "wayMat": "slab", "accent": "cream", "endMat": "plaster", "sign": 0.6, "signMat": "cream", "exit": False}
# The middle of the corner's one aisle and way in, along its flat.
_FOS_T = 16.3
_FOS_BENDS = {"line": [_fos_e(5.0)[1:], _fos_e(90.0)[1:]], "w": 4.4}


def _fos_near():
    # The near side's black rows, the loge boxes' two tiers behind them.
    ways = {**_FOS_VOM, "rows": (7, 11), "stairs": (), "door": 6.2, "h0": 2.8, "h1": 4.2, "hb": 4.2, "lip": 2.8, "sign": 2.6}
    step = [{"span": ("at", S(x, 50.0), 1.9, q), "front": 47.75, "rows": 4, "rd": 2.6, "z0": 16.4, "rise": (1.75, 0.0), "wall": None, "mats": _FOS_MATS, "kinds": [(("ring",), 0, 9, "none")], "handrails": False} for q in ("nl", "nr") for x in (20.0, 48.0)]
    gaps = [("at", S(x, 50.0), 2.0, q) for q in ("nl", "nr") for x in (20.0, 48.0)]
    loge = {"rows": 1, "rd": 5.0, "rise": (0.1, 0.0), "kind": "dark", "seatW": 2.3, "mats": ("tread", "boxFront", "tread"), "wall": "boxFront", "cap": "boxFront", "handrails": False, "gaps": gaps}
    return [
        {
            "span": ("side", S(_fos_x(12.0, 0.6), 12.0), "near"), "front": 12.0, "rows": 13, "rd": 2.75, "z0": 1.55, "rises": [(1, 0.8), (2, 1.0), (4, 1.1), (8, 1.2), (9, 1.3)],
            "edge": _fos_side((12.0, 28.0, 47.8)), "kind": "dark", "seatW": 1.75, "mats": _FOS_MATS, "stepMats": [(0, "black", "alum"), (5, "concreteL", "concreteL")], "wall": "black", "handrails": False,
            "aisles": [S(20.0), S(48.0)],
            "ways": [{**ways, "at": [S(24.9)], "w": 4.4, "low": 1}, {**ways, "at": [S(43.7)], "w": 4.2, "low": -1}],
            # (Between its two passages a few rows short of the wall behind.)
            "kinds": [(("corner", S(27.0), S(41.8), "nl", "nr"), 10, 10, "none")],
        },
        {**loge, "span": ("side", S(_fos_x(48.0, 1.2), 48.0), "near"), "edge": _fos_side((48.0, 53.0), 1.2), "front": 48.0, "z0": 18.4, "foot": 15.0, "lip": 2.7},
        {**loge, "span": ("side", S(_fos_x(53.0, 1.2), 53.0), "near"), "edge": _fos_side((53.0, 58.0), 1.2), "front": 53.0, "z0": 22.0, "foot": 18.4, "lip": 3.6},
        *step,
    ]


def _fos_far():
    # The far side's: gold ones on wheels, a wall, ten rows over it.
    return [
        {
            "span": ("side", S(_fos_x(13.0, 0.6), 13.0), "far"), "front": 13.0, "rows": 5, "rd": 2.54, "z0": 0.35, "rise": (0.92, 0.0), "edge": _fos_side((13.0, 25.7)), "kind": "third", "seatW": 1.75,
            "mats": ("black", "black", "black"), "stepMats": [(0, "black", "alum")], "wall": "black", "aisles": [S(16.0), S(47.5)], "handrails": False, "ends": [(0.0, "black", 0.1)],
        },
        {
            "span": ("side", S(_fos_x(26.2, 0.6), 26.2), "far"), "front": 26.2, "rows": 10, "rd": 2.75, "z0": 5.6, "rise": (1.11, 0.0), "edge": _fos_side((26.2, 53.7)), "kind": "lower", "seatW": 1.75, "mats": _FOS_MATS,
            "wall": "trim", "foot": 0.0, "lip": 3.7, "cap": "slab", "aisles": [S(20.0), S(48.0)], "handrails": False,
            "short": [(("corner", S(50.4), S(_fos_x(60.0) + 4.0), "fr"), 6)],
        },
        # (The box over the last of them at the right.)
        {"span": ("corner", S(50.4, 48.0), S(_fos_x(48.0, 1.0), 48.0), "fr"), "front": 42.7, "rows": 1, "rd": 11.3, "z0": 21.6, "rise": (0.1, 0.0), "kind": "dark", "seatW": 2.6, "mats": ("tread", "cream", "tread"), "wall": "cream", "cap": "cream", "foot": 10.0, "lip": 3.2, "handrails": False},
        # (The aisles' last steps, up through the edge of the walk.)
        *({"span": ("at", S(x, 56.0), 1.9, q), "front": 53.7, "rows": 4, "rd": 1.7, "z0": 16.7, "rise": (1.25, 0.0), "wall": None, "mats": _FOS_MATS, "kinds": [(("ring",), 0, 9, "none")], "handrails": False} for q in ("fl", "fr") for x in (20.0, 48.0)),
        # The chairs along the walk's rail behind them.
        {"span": ("side", S(66.0, 57.0), "far"), "front": 55.4, "rows": 1, "rd": 3.0, "z0": 21.6, "rise": (0.1, 0.0), "kind": "dark", "seatW": 2.4, "mats": ("slab", "slab", "slab"), "wall": None, "handrails": False, "gaps": [("at", S(x, 57.0), 3.0, q) for q in ("fl", "fr") for x in (20.0, 48.0)]},
    ]


def _fos_ends():
    # Behind the baskets, the corners' lower rows with them: cut back along the
    # way out to the floor, up to the platform over it.
    edge = [(11.0, _fos_c(23.4, 11.0)), (27.4, _fos_c(15.4, 27.4)), (27.6, _fos_c(14.0, 27.6)), (41.3, _fos_c(14.0, 41.3))]
    aisles = [E(0.0), _FOS_BENDS, {"at": _fos_c(_FOS_T, 34.0), "rows": (6, 11), "w": 4.2}]
    low = {**_FOS_LOW, "kind": "lower", "edge": edge, "aisles": aisles}
    loge = {"rows": 1, "rd": 5.2, "rise": (0.1, 0.0), "kind": "dark", "seatW": 2.3, "mats": ("tread", "slab", "tread"), "wall": "boxFront", "cap": "slab", "handrails": False}
    pen = [{"span": ("corner", _fos_c(3.6, 40.0), _fos_c(13.8, 40.0)), "front": 38.5, "rows": 1, "rd": 2.75, "z0": 20.7, "rise": (1.4, 0.0), "kind": "lower", "seatW": 1.75, "mats": _FOS_MATS, "wall": "slab", "foot": 14.0, "handrails": False}]
    return [
        # The right end's, on a pale wall.
        {**low, "span": ("end", _fos_c(23.4, 11.0), "right"), "wall": "slab", "ends": [(0.0, "slab", 2.5)]},
        # The left end's, on wheels: black under its first rows.
        {
            **low, "span": ("end", _fos_c(23.4, 11.0), "left"), "wall": "black", "ends": [(0.0, "black", 0.1)], "stepMats": [(0, "black", "alum"), (7, "concreteL", "concreteL")],
            "short": [(("corner", E(2.4, 38.0), _fos_f(38.0, 2.4), "fl"), 8), (("corner", E(2.4, 39.0), E(29.0, 39.0), "nl"), 10)],
        },
        {**loge, "span": ("corner", E(3.0, 36.0), _fos_f(36.0, 2.6), "fl"), "front": 33.1, "z0": 18.6, "foot": 15.0, "lip": 2.6},
        {**loge, "span": ("corner", E(3.0, 41.0), _fos_f(41.0, 2.6), "fl"), "front": 38.3, "z0": 22.4, "foot": 18.6, "lip": 2.8},
        *pen,
    ]


def _fos_corners():
    # The corners' bank: on up from the lower rows, a way in through the first
    # of it, to the sides' last row; its outer end cut back along the raking wall.
    b = 2.5
    return [
        {
            "span": ("corner", _fos_c(3.4, 41.25), _fos_e(41.25, b)), "front": 41.25, "rows": 6, "rd": 2.508, "z0": 22.2, "rise": (1.78, 0.0), "kind": "lower", "seatW": 1.75, "mats": _FOS_MATS, "wall": "slab", "foot": 20.0,
            "edge": [(41.25, _fos_c(3.4, 41.25), _fos_e(41.25, b)), (56.3, _fos_c(-2.9, 56.3), _fos_e(56.3, b))],
            "ways": [{**_FOS_VOM, "at": [_fos_c(_FOS_T, 48.0)], "w": 5.0, "rows": (0, 6), "foot": 21.8, "door": 11.0, "lip": 2.2, "sign": 1.6, "endMat": "plaster"}], "handrails": False, "on": 32.9,
        },
        {
            **_FOS_UP, "span": ("corner", _fos_c(-3.4, 56.3), _fos_e(56.3, b)), "kind": "lower", "foot": 30.0,
            "edge": [(56.3, _fos_c(-3.4, 56.3), _fos_e(56.3, b)), (66.7, _fos_c(-7.7, 66.7), _fos_e(66.7, b)), (84.9, _fos_c(-15.3, 84.9), _fos_c(39.4, 84.9))],
            "aisles": [{"at": _fos_c(_FOS_T, 70.0), "rows": (0, 11), "w": 4.2}],
        },
        # The steps up between them and what is behind the ends' rows.
        {"span": ("corner", _fos_e(41.3, 2.5), _fos_f(41.3, 2.2)), "front": 41.25, "rows": 10, "rd": 2.55, "z0": 21.6, "rise": (1.75, 0.0), "wall": None, "mats": _FOS_MATS, "kinds": [(("ring",), 0, 20, "none")], "edge": [(D, _fos_e(D, 2.5), _fos_f(D, 2.2)) for D in (41.3, 54.0, 66.8)], "aisles": [_FOS_BENDS], "handrails": False},
    ]


def _fos_upper():
    way = {**_FOS_VOM, "at": [S(22.5), S(67.75)], "w": 4.8, "rows": (3, 9), "door": 7.4, "foot": 36.7}
    aisles = [{"at": S(x), "rows": (0, 3), "w": 4.0} for x in (22.5, 67.75)]
    side = {**_FOS_UP, "kind": "lower", "edge": _fos_side((56.3, 70.0, 85.0), 0.0), "ways": [way], "aisles": aisles}
    return [
        {**side, "span": ("side", S(_fos_x(56.3), 56.3), "near"), "short": [(("side", S(12.5), "near"), 8)]},
        {**side, "span": ("side", S(_fos_x(56.3), 56.3), "far"), "short": [(("side", S(6.4), "far"), 8)]},
    ]


def _fos_behind():
    # Behind the ends' rows: a few more either side of the ribbon there, on a
    # white wall, and over it at the left.
    low = {"front": 49.5, "rd": 2.6, "z0": 29.6, "rise": (1.9, 0.0), "seatW": 1.75, "mats": _FOS_MATS, "wall": "cream", "cap": "cream", "foot": 21.6, "lip": 0.3, "kind": "lower", "handrails": False}
    out = [{**low, "span": ("corner", E(23.6, 49.5), _fos_f(49.5, 2.4), *qs), "rows": n, "edge": [(D, E(23.6, D), _fos_f(D, 2.4)) for D in (49.5, 57.0, 65.0)]} for qs, n in ((("fl", "nl"), 6), (("fr", "nr"), 5))]
    out.append({**low, "span": ("end", E(22.8, 57.0), "left"), "front": 56.4, "rows": 4, "z0": 33.2, "rise": (1.6, 0.0), "foot": 32.2, "wall": "slab", "short": [(("corner", E(0.6, 57.0), E(22.8, 57.0), "fl"), 1)], "aisles": []})
    return out


def _fos_strips():
    walk, near, far = 21.6, ("side", S(_fos_x(70.0, 1.0), 70.0), "near"), ("side", S(_fos_x(70.0, 1.0), 70.0), "far")
    rib = lambda D, z: [(D, z), (D, z + 2.5)]
    out = []
    for sp, D0 in ((near, 58.0), (far, 53.7)):
        s_ = ("side", S(_fos_x(56.3, 0.6), 56.3), sp[2])
        out += [
            # The walk behind the lower rows, its ceiling, the wall at its back.
            {"span": s_, "mat": "slab", "pts": [(D0, walk), (60.5, walk)], "gaps": [("at", S(x, 57.0), 1.9, q) for q in ("fl", "fr") for x in (20.0, 48.0)] if sp is far else []},
            {"span": s_, "mat": "slab", "pts": [(60.5, walk), (72.0, walk)]},
            {"span": s_, "mat": "black", "pts": [(55.0, 31.6), (72.0, 31.6)], "spots": 15.0},
            {"span": s_, "mat": "plaster", "pts": [(72.0, walk), (72.0, 31.6)]},
            # The slab over it, the ribbon board along that.
            {"span": s_, "mat": "black", "pts": [(55.0, 31.6), (54.7, 32.2)]},
            {"span": s_, "mat": "ribbon", "pts": rib(54.7, 32.2)},
            {"span": s_, "mat": "slab", "pts": [(54.7, 34.7), (54.7, 35.1), (55.3, 35.1), (55.3, 32.9), (56.3, 32.9)]},
        ]
        # What is let into that wall: white panels, dark doors, counters.
        for q in (("nl", "nr") if sp is near else ("fl", "fr")):
            for a, b, m, z in ((13.0, 26.0, "cream", 30.6), (29.0, 35.0, "black", 29.4), (36.0, 47.0, "cream", 30.6), (50.0, 53.0, "black", 29.0), (56.0, 68.0, "cream", 30.6)):
                out.append({"span": ("corner", S(a, 71.8), S(b, 71.8), q), "mat": m, "pts": [(71.85, walk), (71.85, z)]})
        out.append({"span": ("side", S(11.0, 71.8), sp[2]), "mat": "slats", "pts": [(71.8, walk + 3.4), (71.8, 30.0)]})
        out.append({"span": ("side", S(11.0, 70.0), sp[2]), "mat": "boxFront", "pts": [(70.0, walk), (70.0, walk + 3.4), (71.8, walk + 3.4)]})
        # Behind the last row: the grey wall, the soffit over it is a panel.
        t_ = ("side", S(_fos_x(85.5), 85.5), sp[2])
        out += [
            {"span": t_, "mat": "slab", "pts": [(84.9, 51.9), (85.5, 51.9)]},
            {"span": t_, "mat": "plaster", "pts": [(85.5, 51.9), (85.5, 57.0), (85.5, 62.2)]},
        ]
    out += [
        {"span": far, "mat": "slab", "pts": [(53.7, 15.55), (53.7, walk)], "rail": 3.2, "gaps": [("at", S(x, 53.7), 2.0, q) for q in ("fl", "fr") for x in (20.0, 48.0)] + [("corner", S(50.4), S(74.0), "fr")]},
        # The wide lintel over each of the near side's ways in.
        {"span": ("corner", S(27.0, 42.2), S(41.7, 42.2), "nl", "nr"), "mat": "cream", "pts": [(42.2, 13.9), (42.2, 16.65), (42.7, 16.65), (42.7, 13.8)]},
        {"span": ("corner", S(27.0, 42.2), S(41.7, 42.2), "nl", "nr"), "mat": "black", "pts": [(42.15, 11.3), (42.15, 13.9)]},
        # (Its passages' tops, seen from over them.)
        *({"span": ("corner", S(a, 45.0), S(b, 45.0), "nl", "nr"), "mat": "slab", "pts": [(42.7, 14.2), (48.2, 14.2)]} for a, b in ((22.8, 27.0), (41.7, 45.7))),
        # (The white wall at the back of the few rows in the middle of it.)
        {"span": ("corner", S(27.0, 39.6), S(41.7, 39.6), "nl", "nr"), "mat": "cream", "pts": [(39.6, 11.2), (39.6, 13.7), (40.1, 13.7), (40.1, 11.2)]},
        # The camera platforms over the sides' last rows.
        *({"span": ("side", S(x, 78.0), s_), "mat": "slab", "pts": [(77.1, 46.2), (77.1, 49.4), (85.5, 49.4)]} for s_, x in (("near", 12.5), ("far", 6.4))),
        *({"span": ("side", S(x, 78.0), s_), "mat": "slab", "pts": [(77.1, 49.4), (77.1, 49.5)], "rail": 3.4} for s_, x in (("near", 12.5), ("far", 6.4))),
        # The corners: their wall, down a little to its outer end.
        {"span": ("corner", _fos_c(-15.3, 85.3), _fos_c(41.0, 85.3)), "mat": "slab", "pts": [(84.9, 51.9), (85.5, 51.9)]},
        # The platform over each way out to the floor, its way through under it.
        {"span": ("corner", _fos_c(7.6, 28.0), _fos_c(14.2, 28.0)), "mat": "slab", "pts": [(27.7, 12.2), (27.7, 14.2), (38.5, 14.2)], "rail": 3.0},
        {"span": ("corner", _fos_c(7.6, 28.0), _fos_c(15.0, 28.0)), "mat": "slab", "pts": [(27.7, 14.2), (27.7, 14.3)], "rail": 3.0},
        {"span": ("corner", _fos_c(7.0, 28.0), _fos_c(15.2, 28.0)), "mat": "black", "pts": [(46.0, 0.0), (46.0, 12.2), (27.8, 12.2)]},
        {"span": ("corner", _fos_c(7.0, 28.0), _fos_c(15.2, 28.0)), "mat": "tunnelFloor", "pts": [(28.0, 0.03), (46.0, 0.03)]},
    ]
    # Behind the ends' rows: the walk, white walls under the small rows, the
    # ribbon over the middle.
    for s_, qs in (("left", ("fl", "nl")), ("right", ("fr", "nr"))):
        mid, all_ = ("end", E(23.0, 55.0), s_), ("end", _fos_f(44.0, 2.4), s_)
        out += [
            {"span": all_, "mat": "slab", "pts": [(41.25, 20.7), (41.25, walk), (49.6, walk)], "gaps": [("at", E(0.0, 41.3), 2.1)] if s_ == "right" else [("corner", E(-1.0, 41.3), _fos_f(41.3, 0.0), "fl")]},
            {"span": ("corner", E(3.0, 41.3), E(36.0, 41.3), *(qs if s_ == "right" else ("nl",))), "mat": "slab", "pts": [(41.3, walk), (41.3, walk + 0.5), (41.9, walk + 0.5), (41.9, walk)], "rail": 3.0},
            {"span": mid, "mat": "slab", "pts": [(41.9, walk), (70.0, walk)]},
            {"span": mid, "mat": "black", "pts": [(70.0, 32.0), (55.0, 32.0)], "spots": 12.0},
            {"span": mid, "mat": "plaster", "pts": [(70.0, walk), (70.0, 32.0)]},
            {"span": mid, "mat": "black", "pts": [(55.0, 32.0), (54.6, 32.3)]},
            {"span": mid, "mat": "ribbon", "pts": rib(54.6, 32.3)},
        ]
    out += [
        # (A big screen's dark wall under the left one; doors under the right.)
        {"span": ("corner", E(-8.0, 66.0), E(16.0, 66.0), "fl"), "mat": "black", "pts": [(66.0, walk + 1.5), (66.0, 30.6)]},
        {"span": ("end", E(16.0, 69.8), "right"), "mat": "cream", "pts": [(69.8, walk), (69.8, 30.6)], "gaps": [("at", E(0.0, 69.8), 5.0)]},
        # The left end's platform of chairs, over the ribbon; the right end's green band.
        {"span": ("end", E(23.0, 55.0), "left"), "mat": "slab", "pts": [(54.6, 34.8), (54.6, 35.2), (55.2, 35.2), (55.2, 33.2), (56.4, 33.2)]},
        {"span": ("corner", E(0.6, 57.0), E(22.8, 57.0), "fl"), "mat": "slab", "pts": [(59.0, 33.2), (59.0, 39.6), (70.0, 39.6)], "rail": 0.0},
        {"span": ("end", E(23.6, 55.0), "right"), "mat": "trim", "pts": [(54.6, 34.8), (54.6, 38.6), (55.4, 38.6)]},
        # The floors behind the small rows, out to the end walls.
        {"span": ("end", E(23.0, 67.0), "left"), "mat": "slab", "pts": [(66.8, 39.6), (82.4, 39.6)]},
        {"span": ("corner", E(23.6, 66.0), _fos_f(66.0, -2.0), "fl", "nl"), "mat": "slab", "pts": [(65.1, 39.1), (65.1, 41.0), (82.4, 41.0)]},
        {"span": ("corner", E(23.6, 64.0), _fos_f(64.0, -2.0), "fr", "nr"), "mat": "slab", "pts": [(62.5, 37.2), (62.5, 38.6), (82.4, 38.6)]},
        {"span": ("corner", E(23.6, 64.0), _fos_f(64.0, 3.0), "fr", "nr"), "mat": "slab", "pts": [(62.6, 38.6), (62.6, 38.8)], "rail": 3.2},
    ]
    return out


def _fos_slants():
    cheek = {"mat": "slab", "thick": 0.8}
    r = []
    at_ = lambda D: S(_fos_x(D), D)
    for a, b, za, zb in ((28.6, 41.0, 17.9, 26.4), (41.0, 54.6, 26.4, 35.3)):
        r.append({**cheek, "from": (at_(a), a), "to": (at_(b), b), "z": ((0.0 if a < 30 else 6.0, za), (6.0, zb))})
    # (Back beside the walk, up to the sides' upper rows.)
    r.append({**cheek, "mat": "cream", "from": (at_(54.6), 54.6), "to": (at_(72.0), 72.0), "z": (20.0, 33.0)})
    # The corners' wall, and the raking one down its end.
    r += [
        {"mat": "plaster", "from": (_fos_c(-15.6, 85.5), 85.5), "to": (_fos_c(13.0, 85.5), 85.5), "z": ((51.9, 62.2), (51.9, 60.2))},
        {"mat": "plaster", "from": (_fos_c(13.0, 85.5), 85.5), "to": (_fos_c(41.4, 85.5), 85.5), "z": ((51.9, 60.2), (51.9, 58.0))},
        {"mat": "plaster", "thick": 0.9, "from": (_fos_c(41.4, 85.4), 85.4), "to": (_fos_c(49.6, 66.7), 66.7), "z": ((40.0, 58.0), (30.0, 41.6))},
    ]
    # The white walls beside the ends' ribbons, back to front.
    r += [{"mat": "cream", "thick": 0.6, "from": (E(23.4, 49.6), 49.6), "to": (E(23.4, 66.0), 66.0), "z": ((21.6, 31.0), (21.6, 41.0))}]
    return r


def _fos_panels():
    """The flat soffits over the sides' last rows, the green bands up from their
    edges; the end walls."""
    out = []
    hx, hy, slope = 137.0, 111.4, 0.18
    roof = lambda y: 89.4 - slope * abs(y)
    P3 = lambda x, y, z: (47.0 + x, 25.0 + y, z)
    for s in (-1, 1):
        yb, x0 = s * 90.4, 108.0
        n = 12
        for i in range(n):
            a, b = -x0 + 2 * x0 * i / n, -x0 + 2 * x0 * (i + 1) / n
            # (Out to the wall behind the last row, that of the corners past the bend.)
            back = lambda x: s * min(110.9, 198.6 - abs(x))
            out.append({"mat": "boxFront", "pts": [P3(a, yb, 62.0), P3(b, yb, 62.0), P3(b, back(b), 62.0), P3(a, back(a), 62.0)]})
            out.append({"mat": "boxFront", "pts": [P3(a, yb, 62.0), P3(b, yb, 62.0), P3(b, yb, roof(90.4)), P3(a, yb, roof(90.4))], "out": (0, -s, 0)})
        for e in (-1, 1):
            for x, o in ((x0, e), (x0 - 0.5, -e)):  # (seen from either side)
                out.append({"mat": "plaster", "pts": [P3(e * x, yb, 61.4), P3(e * x, yb + s * 14.0, 61.4), P3(e * x, yb + s * 14.0, roof(104.0)), P3(e * x, yb, roof(90.4))], "out": (o, 0, 0)})
    # The end walls: pale panels between dark joints up to the roof, on a grey
    # wall at the left, over windows at the right.
    for e, sill in ((-1, 50.8), (1, 53.0)):
        n = 26
        for i in range(n):
            a, b = -104.0 + 208.0 * i / n, -104.0 + 208.0 * (i + 1) / n
            out.append({"mat": "panel", "pts": [P3(e * hx, a + 0.12, sill), P3(e * hx, b - 0.12, sill), P3(e * hx, b - 0.12, roof(b)), P3(e * hx, a + 0.12, roof(a))], "out": (-e, 0, 0)})
        out.append({"mat": "plaster", "pts": [P3(e * hx, -104.0, 30.0), P3(e * hx, 104.0, 30.0), P3(e * hx, 104.0, sill), P3(e * hx, -104.0, sill)], "out": (-e, 0, 0)})
        out.append({"mat": "black", "pts": [P3(e * (hx + 0.6), -104.0, sill), P3(e * (hx + 0.6), 104.0, sill), P3(e * (hx + 0.6), 0.0, 90.0)], "out": (-e, 0, 0)})
    # The pale cloths slung under the deck either side of the ridge, two rows a
    # side, one between each two of the middle trusses.
    for s in (-1, 1):
        for y0, y1 in ((2.6, 12.0), (12.8, 25.0)):
            n = 6
            sag = [(y0 + (y1 - y0) * k / n, 87.2 - slope * (y0 + (y1 - y0) * k / n) - 1.36 * (y1 - y0) * (k / n) * (1 - k / n)) for k in range(n + 1)]
            for x0, x1 in ((-51.5, -18.5), (-16.5, 16.5), (18.5, 51.5)):
                for (ya, za), (yb, zb) in zip(sag, sag[1:]):
                    out.append({"mat": "cream", "pts": [P3(x0, s * ya, za), P3(x1, s * ya, za), P3(x1, s * yb, zb), P3(x0, s * yb, zb)]})
    # The windows under the right one, either side of its suites.
    for s in (-1, 1):
        for i in range(5):
            a = s * (26.0 + 7.2 * i)
            for z0, z1 in ((39.6, 45.6), (46.2, 51.6)):
                out.append({"mat": "concourse", "pts": [P3(hx - 0.1, a, z0), P3(hx - 0.1, a + s * 6.7, z0), P3(hx - 0.1, a + s * 6.7, z1), P3(hx - 0.1, a, z1)], "out": (-1, 0, 0)})
    return out


def _fos_boxes():
    B = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted((47.0 + x[0], 47.0 + x[1]))), "y": (25.0 + y[0], 25.0 + y[1]), "z": z}
    out = []
    roof = lambda y: 89.4 - 0.18 * abs(y)
    # The end walls' columns, their sills.
    for e in (-1, 1):
        for y in (-84.0, -50.5, -17.0, 17.0, 50.5, 84.0):
            out.append(B("column", (e * 134.6, e * 136.6), (y - 1.0, y + 1.0), (39.0, roof(y) - 1.0)))
        out.append(B("boxFront", (e * 136.2, e * 137.0), (-104.0, 104.0), (50.2, 51.4) if e < 0 else (52.2, 53.4)))
    # The right end's parapet along the floor, open at its aisles, a step up to
    # each.
    for a, b in ((2.3, 24.9),):
        for s in (-1, 1):
            out.append(B("slab", (65.1, 65.8), tuple(sorted((s * a, s * b))), (0.0, 4.5)))
    for e in (-1, 1):
        for y in (-27.1, 0.0, 27.1):
            out.append(B("slab" if e > 0 else "black", (e * 64.2, e * 65.5), (y - 2.1, y + 2.1), (0.0, 0.95)))
    return out


def _fos_ducts():
    # The big round ducts under the roof: one across each end, one along each
    # side out by the soffit's edge.
    out = []
    for e in (-1, 1):
        out.append({"mat": "black", "r": 2.6, "n": 10, "line": [(47.0 + e * 108.0, 25.0 + y, 73.4) for y in (-60.0, -30.0, 0.0, 30.0, 60.0)]})
        out.append({"mat": "black", "r": 2.2, "n": 10, "line": [(47.0 + x, 25.0 + e * 77.0, 70.2) for x in (-100.0, -66.0, -33.0, 0.0, 33.0, 66.0, 100.0)]})
    return out


def _fos_washes(up, power):
    # The end walls lit from their sills: pale all along them, colored lights
    # (up) in pairs between their columns.
    out = []
    for e in (-1, 1):
        for y in (-67.0, -33.5, 0.0, 33.5, 67.0):
            out.append(((47.0 + e * 128.0, 25.0 + y, 54.0), (47.0 + e * 137.0, 25.0 + y, 72.0), (30.0, 1.5), 1100.0))
        for y in (-61.0, -44.5, -27.5, -11.0, 11.0, 27.5, 44.5, 61.0):
            top = 89.4 - 0.18 * abs(y)
            out.append(((47.0 + e * 132.6, 25.0 + y, top - 24.0), (47.0 + e * 137.0, 25.0 + y, top - 10.0), (2.0, 1.0), power, up))
    return out


def _fos_floor():
    # The chairs on the floor: behind each basket, along both sides.
    ch = {"rows": 1, "pitch": 3.0, "z0": 0.2, "rise": 0.0, "mats": ("black", "black")}
    return [
        *({**ch, "at": (47.0 + s * 57.0, 25.0 + y), "face": 180 if s > 0 else 0, "w": 19.0} for s in (-1, 1) for y in (-17.5, 17.5)),
        {**ch, "at": (47.0, 54.8), "face": 270, "w": 96.0, "rows": 2, "pitch": 3.1, "aisles": (-32.0, 32.0)},
        *({**ch, "at": (47.0 + a, -8.6), "face": 90, "w": 22.0} for a in (-36.0, 36.0)),
    ]


FOSTER = {
    "SIDE_BACK": 10.0,
    "END_BACK": 17.5,
    "RC": 4.0,
    "FACETS": [(56.22, 35.0), (64.5, 26.72)],
    "WALL": "plain",
    "SEAT": "#1d3a2c",
    "SEAT_DARK": "#17181a",
    "SEAT_THIRD": "#c8961e",
    "TRIM": "#1f4636",
    "SLAB": "#a19f9a",
    "RISER_L": "#6f6d69",
    "STEPS": "#8d8b86",
    "CREAM": "#d2d0ca",
    "PLASTER": "#85878b",
    "PANEL": "#a9aea2",
    "BOX_FRONT": "#5a5c5e",
    "COLUMN": "#6d6f73",
    "SLATS": "#a58a5c",
    "SUITE_WALL": "#a9a59c",
    "STEEL": "#6e6c66",
    "HOUSE": 0.24,
    "ROOF_Z": 90.0,
    "ROOF_GABLE": 0.18,
    "ROOF_EDGE": (137.6, 108.0),
    "TRUSS_AT": [-122.5, -87.5, -52.5, -17.5, 17.5, 52.5, 87.5, 122.5],
    "TRUSS_DEEP": 11.4,
    "TRUSS_PANEL": 12.0,
    "CATWALK": (-46.0, 140.0, -35.4, 85.4),
    "CATWALK_SIDES": True,
    "CATWALK_TRUSS": True,
    "CATWALK_Z": 65.4,
    "LAMP_LONG": 1.5,
    "ROOF_WASH": 1.2,
    "WASHES": _fos_washes((0.12, 1.0, 0.22), 5000.0),
    "SPEAKERS": [(47.0 + x, 25.0 + s * 25.5, 0.0, s, 66.0, 9) for x in (-52.5, -17.5, 17.5, 52.5) for s in (-1, 1)] + [(47.0 + s * 62.0, 25.0, s, 0.0, 70.0, 10) for s in (-1, 1)] + [(47.0 + s * 4.0, 25.0, s, 0.0, 76.0, 10) for s in (-1, 1)],
    "SPEAKER": {"w": 3.6, "h": 1.0, "d": 1.9, "curl": 46.0},
    "FLOOR_RING": "woodLight",
    "WOOD_LIGHT": "#c9ac7f",
    "DECK_MAT": "ceiling",
    "CEIL": "#46484a",
    "TRUSS_TIES": (0.0, 24.0, 48.0, 72.0),
    "BANNERS_END": 152.0,
    "BANNERS_END_Z": 71.0,
    "BANNERS_LONG": 96.0,
    "BANNERS_BACK": 50.4,
    "BANNERS_Z": 64.6,
    "DECKS": {
        "at": {"ribbon": 54.7, "ribbons": [(32.2, 34.7), (32.3, 34.8)], "upper": (56.3, 32.9), "top": (84.9, 51.9)},
        "bends": True,
        "aisleW": 3.8,
        "railMat": "black",
        "decks": [*_fos_near(), *_fos_far(), *_fos_ends(), *_fos_corners(), *_fos_upper(), *_fos_behind()],
        "rooms": [
            {"span": ("end", E(23.0, 56.0), "right"), "D": (55.4, 72.0), "z": (38.6, 47.4), "every": 11.5, "rows": 2, "step": 0.7, "mats": ("suiteWall", "suiteWall", "column"), "floor": "slab", "ceil": "cream", "lights": 2, "lit": 2.4},
        ],
        "strips": _fos_strips(),
        "slants": _fos_slants(),
        "columns": [
            {"at": [S(x, 62.0) for x in (18.5, 52.0)], "only": ("nl", "nr", "fl", "fr"), "D": 62.0, "z": (21.6, 31.6), "r": 1.2, "mat": "column", "seams": 0},
        ],
        "posts": [],
        "lamps": [{"at": [S(x, 65.0) for x in (8.0, 24.0, 40.0, 58.0)], "D": 65.0, "z": 31.2, "lit": 2.2}, {"at": [E(12.0, 60.0)], "D": 60.0, "z": 31.6, "lit": 1.6}],
        "boxes": _fos_boxes(),
        "panels": _fos_panels(),
        "cables": _fos_ducts(),
        "blocks": _fos_floor(),
    },
}
# (Grey: any school's of its size. Its own name, green and gold: Team Info's.)
ARENAS["foster"] = {**FOSTER, "SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#26282c", "SEAT_THIRD": "#5d626b", "WASHES": _fos_washes((1.0, 0.95, 0.88), 800.0), "TRIM": "#3b4049"}
ARENAS["school-WAC"] = FOSTER


# ALEX G. SPANOS CENTER, Stockton (1981), Pacific's - and, in grey, what every
# school with some six thousand seats plays in (bowlData.ts COLLEGE_BOWLS).
# Measured (2026-12-23) off seven photos, their cameras solved together from
# the court's own lines: within a foot or so, the roof too. Pictures:
# arenas/college/7-small-spanos.
#   The sides straight, each end two flats that meet in the middle, a little
# further out there than at the corners (_SPA_END: the ends' stands run on
# past the corners, on a line of their own). The far side sixteen rows up to a
# walk 19 ft over the floor that goes all the way round, twelve more over it;
# the ends eight on a ten-foot wall padded dark, a ribbon board along its top;
# a few seats turned into each far corner. The near side bleachers: planks,
# pulled out over the floor from under the walk, the upper rows behind them as
# the far side's (Pacific's own under a black cover). At the corners the
# lobby's doors, off the walk. Over it all a pale roof on a star of timber
# trusses (bowl.py TIMBER). No board over the floor: two screens over the near
# corners' doors, an old one of lamps over a far one (scoreboard.py STYLE
# lodge).
def _spa_e(t, D):
    # A point on an end's flat: so many ft along it from the middle toward the
    # side (as at its front), D out.
    n, a = 59.63 + D, t - 15.53
    return ("P", round(0.9767 * n - 0.2148 * a, 3), round(0.2148 * n + 0.9767 * a, 3))


_SPA_END = {"D": 11.0, "at": [(0.0, 62.0), (58.68, 62.0), (72.1, 1.0), (72.1, 0.0)]}
_SPA_WALK = 19.4
_SPA_MATS = ("riserL", "riserL", "concreteL")
_SPA_Q = [(sx, sy, ("n" if sy > 0 else "f") + ("r" if sx > 0 else "l")) for sx in (-1, 1) for sy in (-1, 1)]


def _spa_decks(cover):
    low = {"kind": "lower", "seatW": 1.75, "mats": _SPA_MATS, "wall": "slab"}
    out = [
        # The far side's, a flight of steps down each end of it to the floor.
        {
            **low, "span": ("side", S(64.4, 11.0), "far"), "front": 11.0, "rows": 16, "rd": 2.72, "z0": 1.2, "rise": (1.11, 0.0), "on": _SPA_WALK, "rail": 2.3, "ends": [(0.0, "slab", 0.2)],
            "edge": [(11.0, S(64.4, 11.0)), (33.5, S(59.6, 33.5)), (54.6, S(64.2, 54.6))],
            "aisles": [S(13.5), S(39.6), [(11.0, S(62.3, 11.0)), (33.5, S(57.5, 33.5)), (54.6, S(62.2, 54.6))]],
        },
        # The ends', on their wall.
        {
            **low, "span": ("end", _spa_e(60.6, 11.0)), "plan": _SPA_END, "front": 11.0, "rows": 8, "rd": 2.8, "z0": 10.0, "rise": (1.11, 0.0), "on": _SPA_WALK, "wall": "boxFront", "lip": 0.6, "cap": "black", "rail": 2.1,
            "edge": [(11.0, _spa_e(60.6, 11.0)), (33.4, _spa_e(65.8, 33.4))], "ends": [(0.0, "slab", 0.2)],
            "aisles": [_spa_e(9.0, 11.0), _spa_e(34.3, 11.0), {"line": [_spa_e(58.4, 11.0)[1:], _spa_e(63.6, 33.4)[1:]]}],
        },
        # The near side's bleachers (their planks: _spa_strips).
        {
            "span": ("side", S(58.4, 13.0), "near"), "front": 13.0, "rows": 16, "rd": 2.594, "z0": 1.0, "rise": (1.11, 0.0), "kind": "plank", "seatW": 1.6, "mats": ("counter", "black", "counter"), "wall": "wood", "ends": [(0.0, "black", 0.0)],
            "edge": [(13.0, S(58.4, 13.0)), (54.5, S(58.4, 54.5))], "aisles": [{"at": S(x), "w": 3.5} for x in _SPA_BENCH], "handrails": False,
        },
    ]
    up = {
        **low, "front": 62.0, "rows": 12, "rd": 2.75, "z0": 21.6, "rise": (1.22, 0.0), "foot": _SPA_WALK, "on": 36.2, "rail": 2.8, "ends": [(0.0, "slab", 0.2)],
        "edge": [(62.0, S(62.7, 62.0)), (75.7, S(62.7, 75.7)), (75.8, S(66.6, 75.8)), (95.0, S(66.6, 95.0))], "aisles": [S(14.4), S(39.3), S(60.7)],
    }
    out += [{**up, "span": ("side", S(62.7, 62.0), s_)} for s_ in (("far",) if cover else ("far", "near"))]
    return out


_SPA_BENCH = (0.0, 21.8, 49.5)


def _spa_strips():
    w, both = _SPA_WALK, lambda x, D: ("side", S(x, D))
    ends = lambda t, D: {"span": ("end", _spa_e(t, D)), "plan": _SPA_END}
    aisle = lambda xs, D, hw=2.2: [("at", S(x, D), hw, q) for x in xs for q in ("fl", "fr")]
    planks = [{"span": ("side", S(58.1, 13.0), "near"), "mat": "wood", "step": 30.0, "pts": [(d - 0.95, z + 1.12), (d - 0.95, z + 1.42), (d - 0.1, z + 1.42)], "gaps": [("at", S(x, d), 1.75, q) for x in _SPA_BENCH for q in ("nl", "nr")]} for d, z in ((13.0 + 2.594 * (r + 1), 1.0 + 1.11 * r) for r in range(16))]
    return [
        *planks,
        # The walk: along the sides, a rail over the rows' top; the ends'.
        {"span": both(62.2, 58.0), "mat": "slab", "pts": [(54.5, w), (62.0, w)]},
        {"span": ("side", S(60.0, 54.6), "far"), "mat": "slab", "pts": [(54.6, w), (54.61, w)], "rail": 3.0, "gaps": aisle((13.5, 39.6), 54.6)},
        {"span": ("side", S(62.0, 54.5), "near"), "mat": "slab", "pts": [(54.5, 16.0), (54.5, w)], "rail": 3.0},
        {**ends(65.8, 33.4), "mat": "slab", "pts": [(33.4, w), (43.0, w)]},
        {**ends(61.4, 33.4), "mat": "slab", "pts": [(33.4, w), (33.41, w)], "rail": 3.0, "gaps": [("at", _spa_e(t, 33.4), 2.2) for t in (9.0, 34.3)]},
        # The ribbon board along the ends' wall.
        {**ends(35.5, 11.0), "mat": "black", "pts": [(10.9, 6.8), (10.7, 6.8), (10.7, 10.7), (11.0, 10.7)], "ends": "black"},
        {**ends(35.4, 11.0), "mat": "ribbon", "pts": [(10.66, 7.0), (10.66, 10.6)]},
        # The upper rows' walk along the top, the wall behind.
        {"span": both(66.6, 96.0), "mat": "slab", "pts": [(95.0, 36.2), (100.4, 36.2)]},
        {"span": both(66.4, 100.4), "mat": "plaster", "pts": [(100.4, 36.2), (100.4, 51.0)]},
        # The floor by the doorway under the last few seats of them.
        {"span": both(66.6, 70.0), "mat": "slab", "pts": [(62.0, w), (75.8, w)], "gaps": [("side", S(62.7, 70.0))]},
    ]


def _spa_ends(cover):
    # The walls behind the ends' walk: pale, the school's color over it (the
    # left one's printed pictures left dark).
    out = []
    for s_, up in (("left", "boxFront" if cover else "trim"), ("right", "trim")):
        sp = {"span": ("end", _spa_e(64.4, 43.0), s_), "plan": _SPA_END}
        out += [
            {**sp, "mat": "plaster", "pts": [(43.0, _SPA_WALK), (43.0, 29.3)]},
            {**sp, "mat": up, "pts": [(43.0, 29.3), (43.0, 53.6)]},
        ]
    return out


def _spa_panels(cover):
    out = []
    w = _SPA_WALK
    for sx, sy, q in _SPA_Q:
        P3 = lambda x, y, z, sx=sx, sy=sy: (47.0 + sx * x, 25.0 + sy * y, z)
        flat = lambda mat, pts, out_=(0, 0, 1): out.append({"mat": mat, "pts": [P3(*p) for p in pts], "out": out_})
        into = (-sx * 0.6, -sy * 0.8, 0.0)
        # The lobby's floor, off the walk.
        if sy < 0:
            flat("slab", [(62.2, 79.6, w), (74.0, 76.9, w), (70.6, 86.4, w), (62.2, 87.0, w)])
            flat("slab", [(74.0, 76.9, w), (80.3, 68.9, w), (89.9, 71.0, w), (86.2, 74.9, w)])
            flat("slab", [(74.0, 76.9, w), (86.2, 74.9, w), (70.6, 86.4, w)])
        else:
            flat("slab", [(62.2, 79.5, w), (80.3, 68.9, w), (89.9, 71.0, w), (86.2, 74.9, w), (70.6, 86.4, w), (62.2, 87.0, w)])
        # Its doors, the wall over them.
        d = lambda f: (70.6 + 15.6 * f, 86.4 - 11.5 * f)
        flat("black", [(*d(0.0), w), (*d(1.0), w), (*d(1.0), 28.3), (*d(0.0), 28.3)], into)
        for i in range(4):
            a, b = d(0.02 + 0.245 * i), d(0.02 + 0.245 * i + 0.225)
            a, b = (a[0] - 0.1, a[1] - 0.13), (b[0] - 0.1, b[1] - 0.13)
            for z0, z1 in ((w + 0.4, w + 7.0), (w + 7.3, 28.0)):
                flat("concourse", [(*a, z0), (*b, z0), (*b, z1), (*a, z1)], into)
        flat("plaster", [(*d(0.0), 28.3), (*d(1.0), 28.3), (*d(1.0), 52.4), (*d(0.0), 52.4)], into)
        flat("plaster", [(86.2, 74.9, w), (90.0, 69.3, w), (90.0, 69.3, 52.6), (86.2, 74.9, 52.6)], into)
        # The wall up beside the upper rows.
        flat("slab", [(70.6, 86.4, w), (66.5, 125.4, w), (66.5, 125.4, 51.0), (70.6, 86.4, 52.4)], (-sx, 0, 0))
        # The doorway under the last few of them.
        flat("black", [(63.2, 100.7, w), (66.2, 100.7, w), (66.2, 100.7, 26.6), (63.2, 100.7, 26.6)], (0, -sy, 0))
        if sy < 0:
            # Behind the corner's few seats, a low wall in the school's color.
            for a, b in (((64.6, 79.4), (74.0, 76.8)), ((74.0, 76.8), (79.9, 69.2))):
                flat("trim", [(*a, 17.8), (*b, 17.8), (*b, 22.7), (*a, 22.7)], into)
                a2, b2 = (a[0] + 0.3, a[1] + 0.4), (b[0] + 0.3, b[1] + 0.4)
                flat("trim", [(*a2, w), (*b2, w), (*b2, 22.7), (*a2, 22.7)], tuple(-v for v in into))
                flat("wood", [(*a, 22.7), (*b, 22.7), (*b2, 22.7), (*a2, 22.7)])
        else:
            # The slope in the near one, a panel on it; the wall by the
            # bleachers' end; the floor in front of them and beside.
            A, B, C = (59.6, 61.2, 10.0), (80.3, 69.2, w), (64.3, 79.6, w)
            flat("riserL", [A, B, C], (-sx * 0.4, -sy * 0.6, 0.7))
            m = tuple(sum(v) / 3 for v in zip(A, B, C))
            for f, mat, up in ((0.86, "black", 0.25), (0.76, "trim", 0.35)):
                flat(mat, [tuple(m[i] + (p[i] - m[i]) * f + (up if i == 2 else 0.0) for i in range(3)) for p in (A, B, C)], (-sx * 0.4, -sy * 0.6, 0.7))
            flat("boxFront", [(58.9, 61.0, 0.0), (64.3, 79.6, 0.0), (64.3, 79.6, w), (58.9, 61.0, 10.6)], (-sx, 0, 0))
            flat("woodLight", [(58.4, 38.0, 0.0), (64.0, 38.0, 0.0), (58.9, 61.0, 0.0), (58.4, 61.0, 0.0)])
            flat("woodLight", [(58.4, 61.0, 0.0), (58.9, 61.0, 0.0), (64.3, 79.6, 0.0), (58.4, 79.6, 0.0)])
            flat("woodLight", [(0.0, 36.0, 0.0), (64.4, 36.0, 0.0), (64.0, 38.0, 0.0), (0.0, 38.0, 0.0)])
    if cover:
        # The black cover over the near side's upper rows.
        n = 8
        x = lambda i: -14.0 + 122.0 * i / n
        for i in range(n):
            out.append({"mat": "black", "pts": [(x(i), 112.4, 25.0), (x(i + 1), 112.4, 25.0), (x(i + 1), 146.0, 39.4), (x(i), 146.0, 39.4)], "out": (0, -0.4, 0.9)})
            out.append({"mat": "black", "pts": [(x(i), 112.4, _SPA_WALK), (x(i + 1), 112.4, _SPA_WALK), (x(i + 1), 112.4, 25.0), (x(i), 112.4, 25.0)], "out": (0, -1, 0)})
    return out


def _spa_boxes():
    out = []
    for s_ in (-1, 1):
        # The steps up from the walk to the upper rows; the ends' dark posts.
        for x in (14.4, 39.3, 60.7):
            for sx in (-1, 1):
                y = sorted((25.0 + s_ * 85.9, 25.0 + s_ * 87.0))
                out.append({"mat": "concreteL", "x": (47.0 + sx * x - 1.8, 47.0 + sx * x + 1.8), "y": tuple(y), "z": (_SPA_WALK, 20.5)})
        out.append({"mat": "black", "x": tuple(sorted((47.0 + s_ * 102.4, 47.0 + s_ * 104.4))), "y": (24.0, 26.0), "z": (_SPA_WALK, 47.0)})
    return out


def _spa_blocks():
    # The far corners' few seats, their rows bent; the chairs along the near
    # sideline.
    bn = {"front": [(0.0, 0.0), (12.0, -3.1)], "back": [(0.0, 18.2), (12.0, 15.1)], "edge": [(0, 2.4), (7, 9.7)], "rises": [(0, 1.11)], "aisles": [], "kinds": [(0, "lower")], "mid": 0.5}
    out = [{"at": (47.0 + s_ * 62.0, 25.0 - 61.5), "face": 90.0 + s_ * 22.5, "rows": 7, "pitch": 2.6, "z0": 11.2, "rise": 1.11, "mats": ("slab", "slab"), "bent": {**bn, "lean": s_ * 0.29}} for s_ in (-1, 1)]
    out.append({"rows": 2, "pitch": 3.1, "z0": 0.2, "rise": 0.0, "mats": ("black", "black"), "at": (47.0, 54.8), "face": 270, "w": 92.0, "aisles": (-30.0, 30.0)})
    return out


def _spanos(cover):
    words = [
        {"text": word, "at": (x, y, 5.2), "facing": (-s_ * 0.9767, -(1 if y > 25.0 else -1) * 0.2148), "w": 18.6, "h": 3.1, "mat": "cream", "bold": 0.045, "lean": 0.2, "edge": ("trim", 0.03)}
        for s_ in (-1, 1)
        for word, way_ in (("PACIFIC", -1), ("TIGERS", 1))
        for x, y in ((47.0 + s_ * (72.32 - 0.22 * 11.4), 25.0 + s_ * way_ * 11.4),)
    ]
    return {
        **({"LETTERS": words} if cover else {}),
        "CREAM": "#faf8f4",
        "SIDE_BACK": 11.0,
        "END_BACK": 25.1,
        "RC": 4.0,
        "FACETS": [(64.4, 36.0), (72.1, 1.0)],
        "WALL": "plain",
        "SEAT": "#a8321f",
        "SEAT_DARK": "#17181a",
        "TRIM": "#a8412a",
        "SLAB": "#7d7b77",
        "RISER_L": "#5f5e5d",
        "STEPS": "#54555a",
        "PLASTER": "#7f7d79",
        "PILASTER": "#a56c40",
        "BOX_FRONT": "#242428",
        "COLUMN": "#6d6f73",
        "STEEL": "#4a4a4c",
        "WOOD": "#c08a3e",
        "WOOD_DARK": "#6a3f28",
        "WOOD_LIGHT": "#d3ae7c",
        "CEIL": "#cfc5bb",
        "FLOOR_RING": "woodLight",
        "HOUSE": 0.2,
        "ROOF": "timber",
        "ROOF_Z": 64.0,
        "CATWALK_Z": 36.0,
        "TIMBER": {
            "hub": 14.2, "foot": 47.1, "panel": 28.0, "chord": (1.3, 3.7), "web": (1.0, 1.4), "purlins": 4,
            "top": [(0.0, 64.0), (28.0, 61.0), (56.0, 57.8), (89.0, 54.0), (114.0, 49.8)],
            "arms": (111.2, 114.0, 91.2),
            "edge": [(0.0, 126.0), (68.0, 126.0), (81.2, 95.4), (95.4, 81.2), (106.0, 0.0)],
            "lampZ": 43.7,
            "lamps": [(12.0, 15.0), (40.0, 12.0), (14.0, 43.0), (31.0, 31.0), (75.0, 9.0), (93.0, 11.0), (67.0, 40.0), (54.0, 62.0), (34.0, 76.0), (12.0, 84.0), (50.0, 100.0)],
            "rim": [((66.0, 123.6), (0.0, 123.6)), ((89.0, 69.0), (103.6, 1.0))],
            "duct": (52.0, 2.7, [(61.0, 0.0), (61.0, 22.0), (36.0, 62.0), (0.0, 62.0)]),
            "cases": [(7.5, 0.0, 42.8, 0.0, 3.2, 3.6, 3.0), (0.0, 7.5, 42.8, 90.0, 3.2, 3.6, 3.0), (5.4, 5.4, 42.4, 45.0, 3.2, 3.6, 3.0), (34.0, 34.0, 44.4, 45.0, 3.4, 3.6, 3.2)],
        },
        "LAMP_COLOR": (1.0, 0.97, 0.93),
        # (What the lamps throw up at the pale deck.)
        "WASHES": [((47.0 + x, 25.0 + y, 45.0), (47.0 + x, 25.0 + y, 60.0), (44.0, 44.0), 9000) for x, y in ((0.0, 0.0), (62.0, 34.0), (-62.0, 34.0), (62.0, -34.0), (-62.0, -34.0), (0.0, 78.0), (0.0, -78.0))],
        "BANNERS_END": 47.0 + 102.0,
        "BANNERS_END_Z": 43.6,
        "BANNERS_LONG": 96.0,
        "BANNERS_ROUND": 116.0,
        "BANNERS_BACK": 99.2,
        "DECKS": {
            "at": {"ribbon": 11.0, "ribbons": [(7.0, 7.0), (7.0, 10.6)], "upper": (62.0, 21.6), "top": (95.0, 36.2)},
            "bends": True,
            "aisleW": 3.2,
            "railMat": "trim",
            "railTop": ("wood", 0.4, 0.3),
            "stepLights": False,
            "decks": _spa_decks(cover),
            "strips": [*_spa_strips(), *_spa_ends(cover)],
            "panels": _spa_panels(cover),
            "boxes": _spa_boxes(),
            "blocks": _spa_blocks(),
        },
    }


# (Grey, all its rows open: any school's of its size. Its own names, orange
# and black: Team Info's.)
ARENAS["spanos"] = {**_spanos(False), "SEAT": NEUTRAL_SEAT, "TRIM": "#3b4049"}
ARENAS["school-STN"] = _spanos(True)

# THE ROBINS CENTER, Richmond (since its 2013 rebuilding), measured
# (2026-12-23) off three photos placed against the court's own lines (one from
# the top of an end, one from the top of a side, an older one low from a side;
# arenas/college/6-mid-robins and college/arenas/robins): what two of them see
# is triangulated, the rest set on the rows it stands on. The scorer's table's
# side is the far one, the students' end the right.
#   One bowl of rows round its corners, 24 along the sides and the ends, 17
# round the corners up to four terraces - each a brick and wood front with a
# big screen between two signs, open over it to a lit bar. Ways in through its
# middle, the corners' wide ones behind a platform with a board; at floor level
# one in the middle of each side and end. Over it all a low dark ceiling, the
# court's lights in two slots along it.
_ROB_IN = 1.345  # a row's rise, up to the 17th; more over that
_ROB_UP = 1.48


def _rob_z(row):
    # The floor of a row, from 1.
    return 2.9 + _ROB_IN * (min(row, 17) - 1) + _ROB_UP * max(0, row - 17)


def _rob_d(row):
    # A row's front.
    return 25.0 + 2.4 * (row - 1)


# A terrace's front on the plan, feet either way from the middle of the floor
# (along the court, across it), from the side round to the end: (point, what
# stands from it to the next).
_ROB_FRONT = [
    ((69.8, 90.6), "pier"),
    ((72.6, 89.2), "sign"),
    ((83.9, 85.1), "pier"),
    ((86.7, 84.1), "screen"),
    ((110.9, 63.2), "pier"),
    ((112.4, 60.6), "sign"),
    ((117.6, 50.8), "pier"),
    ((119.4, 47.6), None),
]
# (The band over it, a few feet out in front; the wall at its back.)
_ROB_BAND = [(69.8, 87.6), (80.5, 82.7), (109.6, 57.7), (117.2, 47.6)]
_ROB_BACK = [(69.8, 117.0), (98.0, 117.0), (142.5, 72.0), (142.5, 49.3)]
_ROB_SOFFIT, _ROB_CEIL = 48.8, 51.2


def _rob_terraces():
    out = []
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda p, z: (47.0 + sx * p[0], 25.0 + sy * p[1], z)

            def up(mat, a, b, z0, z1, inward=True, n=1):
                # An upright from a to b on the plan, seen from over the floor
                # (or from behind).
                (za, zb), (zc, zd) = (z if isinstance(z, tuple) else (z, z) for z in (z0, z1))
                nx, ny = b[1] - a[1], a[0] - b[0]
                if nx * a[0] + ny * a[1] > 0:
                    nx, ny = -nx, -ny
                s = 1 if inward else -1
                for i in range(n):
                    p, q = ([a[k] + (b[k] - a[k]) * f for k in (0, 1)] for f in (i / n, (i + 1) / n))
                    out.append({"mat": mat, "pts": [at(p, za), at(q, zb), at(q, zd), at(p, zc)], "out": (s * nx * sx, s * ny * sy, 0)})

            def flat(mat, pts, z, up_=1):
                out.append({"mat": mat, "pts": [at(p, z) for p in pts], "out": (0, 0, up_)})

            def off(a, b, d):
                # The same piece d ft out in front of itself (or, less, behind).
                nx, ny = b[1] - a[1], a[0] - b[0]
                ln = math.hypot(nx, ny) * (1 if nx * a[0] + ny * a[1] < 0 else -1)
                return (a[0] + nx / ln * d, a[1] + ny / ln * d), (b[0] + nx / ln * d, b[1] + ny / ln * d)

            z0 = _rob_z(17)
            for (a, what), (b, _) in zip(_ROB_FRONT, _ROB_FRONT[1:]):
                n = 3 if what == "screen" else 1
                if what == "pier":
                    # Brick, standing out of the front and over it, a pale cap.
                    p, q = off(a, b, 0.9)
                    r, t = off(a, b, -1.6)
                    up("brick", p, q, z0, 36.0)
                    up("brick", p, q, 36.0, 43.4)
                    for e, f in ((p, r), (q, t)):
                        out.append({"mat": "brick", "pts": [at(e, z0), at(f, z0), at(f, 43.4), at(e, 43.4)], "out": ((e[0] - (q if e is p else p)[0]) * sx, (e[1] - (q if e is p else p)[1]) * sy, 0)})
                    c, d = off(a, b, 1.2)
                    u, v = off(a, b, -1.9)
                    m = lambda e, f, k=0.3: tuple(e[i] + (e[i] - f[i]) / math.dist(e, f) * k for i in (0, 1))
                    c, d, u, v = m(c, d), m(d, c), m(u, v), m(v, u)
                    up("cream", c, d, 43.4, 44.0)
                    flat("cream", [c, d, v, u], 44.0)
                    flat("cream", [c, d, v, u], 43.4, -1)
                    for e, f in ((c, u), (d, v)):
                        out.append({"mat": "cream", "pts": [at(e, 43.4), at(f, 43.4), at(f, 44.0), at(e, 44.0)], "out": ((e[0] - (d if e is c else c)[0]) * sx, (e[1] - (d if e is c else c)[1]) * sy, 0)})
                else:
                    # Wood panels round the board, a wood ledge along the top.
                    up("wood", a, b, z0, 33.0, n=n)
                    up("wood", a, b, 33.0, 42.6, n=n)
                    p, q = off(a, b, 0.5)
                    r, t = off(a, b, -1.4)
                    up("woodLight", p, q, 42.6, 43.0, n=n)
                    flat("woodLight", [p, q, t, r], 43.0)
                    flat("woodLight", [p, q, b, a], 42.6, -1)
                    # (A rail of glass stands on it.)
                    up("rail", a, b, 43.0, 44.3)
                # What lies between the last row and the front.
            # The way along behind the ledge, its floor.
            fl = [p for p, _ in _ROB_FRONT]
            pairs = [(fl[0], fl[2], _ROB_BACK[1], _ROB_BACK[0]), (fl[2], fl[5], _ROB_BACK[2], _ROB_BACK[1]), (fl[5], fl[7], _ROB_BACK[3], _ROB_BACK[2])]
            for q in pairs:
                flat("woodLight", q, 40.0)
            # The tiles over it, out to the band.
            for q in ((_ROB_BAND[0], _ROB_BAND[1], _ROB_BACK[1], _ROB_BACK[0]), (_ROB_BAND[1], _ROB_BAND[2], _ROB_BACK[2], _ROB_BACK[1]), (_ROB_BAND[2], _ROB_BAND[3], _ROB_BACK[3], _ROB_BACK[2])):
                a, b, c, d = q
                mid = lambda p, r, f: tuple(p[i] + (r[i] - p[i]) * f for i in (0, 1))
                for f0, f1 in ((0.0, 0.5), (0.5, 1.0)):
                    flat("suiteCeil", [mid(a, d, f0), mid(b, c, f0), mid(b, c, f1), mid(a, d, f1)], _ROB_SOFFIT, -1)
            # The band.
            for a, b, n in zip(_ROB_BAND, _ROB_BAND[1:], (1, 3, 1)):
                up("trim", a, b, _ROB_SOFFIT, _ROB_CEIL, n=n)
            # The wall at the back: wood, a bar of light along its top, dark
            # doorways.
            for a, b, n in zip(_ROB_BACK, _ROB_BACK[1:], (2, 4, 2)):
                up("suiteWall", a, b, 40.0, _ROB_SOFFIT, n=n)
                p, q = off(a, b, 0.3)
                cut = lambda f: tuple(p[i] + (q[i] - p[i]) * f for i in (0, 1))
                for f0, f1 in ((0.08, 0.44), (0.56, 0.92)):
                    up("suiteLight", cut(f0), cut(f1), 47.3, 47.7)
                    up("tv", cut(f0 + 0.13), cut(f0 + 0.13 + 4.6 / math.dist(a, b)), 44.0, 46.6)
            # The walls at its two ends: down between it and the rows beside
            # it, up over the opening.
            for pts in ([(69.8, 90.6), (69.8, 108.0)], [(119.4, 49.3), (131.6, 49.3)]):
                a, b = pts
                g = (a[0], 87.6) if a[0] == b[0] else (117.2, a[1])
                h = (a[0], 117.0) if a[0] == b[0] else (142.5, a[1])
                away = (-sx, 0, 0) if a[0] == b[0] else (0, -sy, 0)
                # (In pieces: the near ones' light is at their corners.)
                for i in range(4):
                    p, q = (tuple(a[k] + (b[k] - a[k]) * f for k in (0, 1)) for f in (i / 4, (i + 1) / 4))
                    for e, f in ((z0, 34.0), (34.0, 43.5)):
                        out.append({"mat": "wood", "pts": [at(p, e), at(q, e), at(q, f), at(p, f)], "out": away})
                out.append({"mat": "trim", "pts": [at(g, _ROB_SOFFIT), at(h, _ROB_SOFFIT), at(h, _ROB_CEIL), at(g, _ROB_CEIL)], "out": away})
            # The brown walls behind the last rows, up toward it.
            for run in ([((50.0, 107.5), 39.8), ((59.5, 107.5), 44.6), ((69.8, 107.5), 43.5)], [((131.4, 29.0), 39.7), ((131.4, 38.5), 44.6), ((131.4, 49.3), 43.5)]):
                for (a, za), (b, zb) in zip(run, run[1:]):
                    up("wood", a, b, _rob_z(24), (za, zb))
            # The sides of the flat place cut into the sides' last two rows.
            for x, way in ((24.1, 1), (37.7, -1)):
                for d0, d1, row in ((_rob_d(23), _rob_d(24), 23), (_rob_d(24), 82.7, 24)):
                    out.append({"mat": "slab", "pts": [at((x, 25 + d0), _rob_z(22)), at((x, 25 + d1), _rob_z(22)), at((x, 25 + d1), _rob_z(row)), at((x, 25 + d0), _rob_z(row))], "out": (way * sx, 0, 0)})
    return out


def _rob_floor():
    # The low risers of folding chairs in front of the rows: along both sides,
    # and behind the baskets - the students' of benches.
    out = []
    side = {"rows": 5, "pitch": 3.1, "z0": 0.35, "rise": 0.5, "kind": "lower", "seatW": 1.62, "mats": ("slab", "riserL")}
    for near, gap in ((0, 6.0), (1, 9.2)):
        for sx in (-1, 1):
            for a, b in ((gap, 13.2), (17.4, 44.6), (48.8, 58.6)):
                out.append({**side, "at": (47.0 + sx * (a + b) / 2, 59.3 if near else -9.3), "face": 270 if near else 90, "w": b - a})
    for end in (-1, 1):
        for sy in (-1, 1):
            out.append({
                "at": (47.0 + end * 60.6, 25.0 + sy * 17.8), "face": 180 if end > 0 else 0, "w": 18.8, "rows": 4, "pitch": 3.4, "z0": 0.65, "rise": 0.6,
                "seatW": 1.62, "kind": "bench" if end > 0 else "lower", "mats": ("slab", "trim" if end > 0 else "riserL"),
            })
    return out


_ROB_SIDE_EDGE = [(_rob_d(18), C(79.9)), (_rob_d(25), C(82.3))]
_ROB_END_EDGE = [(_rob_d(18), C(13.9)), (_rob_d(25), C(10.5))]
_ROB_MATS = {"seatW": 1.62, "mats": ("slab", "riserL", "concreteL"), "wall": "trim", "accent": "concreteL"}
_ROB_WAY = {"w": 6.4, "rows": (11, 15), "door": 6.2, "sign": 1.0, "stairs": (-1, 1), "stairW": 3.2, "signMat": "trim", "h0": 1.6, "h1": 1.0, "rail": 2.2}
ROBINS = {
    "SIDE_BACK": 25.0,
    "END_BACK": 27.2,
    "RC": 13.8,
    "WALL": "plain",
    "SEAT": "#151a30",
    "TRIM": "#12162c",
    "WOOD": "#543a29",
    "WOOD_LIGHT": "#a9774a",
    "BRICK": "#8a6a52",
    "CREAM": "#c9bda6",
    "SUITE_WALL": "#a87a4e",
    "SLAB": "#9a958b",
    "RISER_L": "#8d887e",
    "STEPS": "#958f83",
    "CEIL": "#2a2c3c",
    "ROOF": "closed",
    "ROOF_Z": 56.4,
    "CLOSED": {
        "across": [(0.0, 56.4), (19.5, 55.2), (56.3, 51.2), (200.0, 51.2)],
        "to": (146.0, 118.0),
        "houseUp": 0.05,
        "slots": [{"y": 56.3, "w": 2.4, "long": 53.0, "up": 2.2, "lamps": [s * x for x in (1.8, 5.4, 10.4, 15.6, 20.2, 26.2, 30.6, 34.2, 40.4, 45.6) for s in (-1, 1)]}],
        "wells": [(12.6, 19.5), (64.0, 19.5)],
    },
    "CATWALK_Z": 40.0,
    "SPEAKERS": [],
    "FLOOR_RING": "tunnelFloor",
    "TUNNEL_FLOOR": "#b39a78",
    "BANNERS_BACK": 53.0,
    "DECKS": {
        "at": {"ribbon": _rob_d(9), "ribbons": [(16.2, 16.2), (16.2, 18.6)], "upper": (_rob_d(18), _rob_z(18)), "top": (_rob_d(25), _rob_z(24))},
        "bends": True,
        "aisleW": 3.7,
        "railMat": "trim",
        "decks": [
            {
                "span": ("ring",), "front": 25.0, "rows": 17, "rd": 2.4, "z0": 2.9, "rise": (_ROB_IN, 0.0), "on": _rob_z(18), **_ROB_MATS,
                "aisles": [
                    S(46.7), S(15.3), C(66.5), C(24.6), E(27.2),
                    {"at": E(0), "rows": (6, 17)},
                ],
                "kinds": [(("end", E(25.2), "right"), 0, 9, "bench")],
                "ways": [
                    {**_ROB_WAY, "at": [S(46.0), S(15.3), E(26.6), E(0)]},
                    {**_ROB_WAY, "at": [C(46.5)], "w": 20.0, "stairW": 3.4},
                    {"at": [S(0)], "only": ("nl", "nr"), "w": 17.6, "rows": (0, 5), "foot": 0.0, "stairs": (), "door": 8.2, "sign": 1.4, "signMat": "trim", "accent": "trim", "h0": 0.8, "h1": 0.8, "rail": 2.4},
                    {"at": [S(0)], "only": ("fl", "fr"), "w": 9.6, "rows": (0, 5), "foot": 0.0, "stairs": (), "door": 8.2, "sign": 1.4, "signMat": "trim", "accent": "trim", "h0": 0.8, "h1": 0.8, "rail": 2.4},
                    {"at": [E(0)], "w": 11.2, "rows": (0, 6), "foot": 0.0, "stairs": (-1, 1), "stairW": 2.9, "door": 8.2, "sign": 2.4, "signMat": "trim", "accent": "trim", "h0": 0.8, "h1": 0.8, "rail": 2.4},
                ],
                "pens": [{"from": C(58.6), "to": C(34.4), "rows": (8, 10), "z": _rob_z(11), "lip": 2.5, "wall": "trim", "bare": True}],
            },
            {
                "span": ("side", C(81)), "edge": _ROB_SIDE_EDGE, "front": _rob_d(18), "rows": 7, "rd": 2.4, "z0": _rob_z(18), "rise": (_ROB_UP, 0.0), "foot": _rob_z(17), **_ROB_MATS,
                "aisles": [S(46.7), S(15.3)], "short": [(("at", S(30.9), 13.6), 5)],
            },
            {
                "span": ("end", C(12)), "edge": _ROB_END_EDGE, "front": _rob_d(18), "rows": 7, "rd": 2.4, "z0": _rob_z(18), "rise": (_ROB_UP, 0.0), "foot": _rob_z(17), **_ROB_MATS,
                "aisles": [E(27.2), E(0)],
            },
        ],
        "strips": [
            # The board on the front of each corner's platform.
            {"span": ("corner", C(57.4), C(35.6)), "mat": "ribbon", "pts": [(_rob_d(9) - 0.12, 16.2), (_rob_d(9) - 0.12, 18.6)]},
            # The wall along the front of the corners' first row.
            {"span": ("corner", C(63.4), C(27.8)), "mat": "trim", "pts": [(25.0, 2.9), (25.0, 5.4), (25.4, 5.4), (25.4, 2.9)]},
            # From the last of the corners' rows back to the terraces' fronts.
            {"span": ("corner", C(80), C(13.9)), "mat": "slab", "pts": [(_rob_d(18), _rob_z(17)), (73.0, _rob_z(17))]},
            # The walls behind the last rows, up to the ceiling.
            *({"span": sp, "mat": "trim", "pts": [(82.7, _rob_z(24)), (82.7, 43.0), (82.7, _ROB_CEIL)], "n": 1} for sp in (("side", C(82.3)), ("end", C(10.5)))),
            {"span": ("at", S(30.9), 13.6), "mat": "slab", "pts": [(_rob_d(23), _rob_z(22)), (82.7, _rob_z(22))]},
        ],
        "panels": _rob_terraces(),
        "blocks": _rob_floor(),
        "boxes": [{"x": (47.0 + sx * 34.0 - 1.4, 47.0 + sx * 34.0 + 1.4), "y": (25.0 + sy * 51.0 - 1.1, 25.0 + sy * 51.0 + 1.1), "z": (47.0, 50.4), "mat": "black"} for sx in (-1, 1) for sy in (-1, 1)],
        # The terraces' drum lamps.
        "columns": [{"at": [C(v) for v in (24, 36, 56, 68)], "D": 72.0, "z": (46.9, 47.8), "r": 0.9, "mat": "suiteLight", "seams": 0.0, "n": 10, "hung": True}],
        "lamps": [{"at": [C(v) for v in (22, 34, 46, 58, 70)], "D": D_, "z": 47.6, "lit": 1.0} for D_ in (76.0, 90.0)],
    },
}
# Two copies: "robins" the neutral one, any school's (grey seats and walls);
# "school-RVC", its own, for the Team Info file.
ARENAS["robins"] = {**ROBINS, "SEAT": NEUTRAL_SEAT, "TRIM": "#4a4e56"}
ARENAS["school-RVC"] = ROBINS


# REESE COURT, Cheney (1975), Eastern Washington's - and, in grey, a second
# building for any school of its size (bowlData.ts COLLEGE_BOWLS). Measured
# (2026-12-23) off three photos placed against the court's own lines (one from
# the near side's middle, one from its corner on a game night, one from an
# end), older ones and TV pictures beside them. Pictures:
# arenas/college/7-small-reese.
#   A box, its corners square. One concrete front nine feet up goes all the
# way round it, four rows and a walk behind: seats along the sides, bare steps
# at the ends, under a tan wall there on white columns. Under it bleachers
# pulled out over the floor: folding chairs on wood along the far side, planks
# along the near one and behind both baskets. Over the sides' walk an upper
# deck each, thirteen rows up to a low ceiling; over the middle a higher one,
# white upright faces down its two long sides. No board over the floor: one on
# each end's wall (scoreboard.py STYLE wall).
#   How far out: "D" along the sides is the feet past the sideline, 25 less
# than from the building's middle; an end's D 30 (the front) is 84.7 ft from it.
_REE_FRONT, _REE_WALK = 30.0, 13.9
_REE_WALL = 87.2  # the end walls', from the middle of the floor
_REE_MATS = ("slab", "riserL", "concreteL")
_REE_AISLES = (14.4, 42.6, 70.8)
_REE_UP = (14.1, 42.2, 70.2)
_REE_FAR_ROWS = [(11.2 + 2.66 * r, 2.15 + 1.02 * r) for r in range(7)]
_REE_NEAR = (11.4, 2.3, 0.3, 0.85)  # the planks': front, depth, foot, rise
_REE_ENDS = (12.0, 2.25, 0.3, 0.95)
_REE_BENCH = (14.5, 44.0)
_REE_END_AISLES = ()  # (none to be seen in any photo)
# (A side's bleachers' ends, square to the floor.)
_REE_SQUARE = [(D, S(72.4, D)) for D in (11.2, 29.9)]


def _ree_decks():
    f, rd, z0, up = _REE_NEAR
    g, gd, gz, gup = _REE_ENDS
    planks = {"rows": 8, "kind": "plank", "seatW": 1.5, "mats": ("wood", "black", "slab"), "wall": "wood", "ends": [(0.0, "black", 0.0)], "handrails": False}
    mezz = {"front": _REE_FRONT, "rows": 4, "rd": 2.67, "z0": 9.7, "rise": (1.37, 0.0), "on": _REE_WALK, "foot": 9.1, "mats": _REE_MATS, "wall": "slab", "cap": "slab", "lip": 2.3, "rail": 0.95, "railMat": "black", "handrails": False}
    return [
        # The far side's folding chairs, the top row a way along.
        {
            "span": ("side", S(72.4, 11.2), "far"), "edge": _REE_SQUARE, "front": 11.2, "rows": 7, "rd": 2.66, "z0": 2.15, "rise": (1.02, 0.0), "kind": "dark", "seatW": 1.62, "mats": ("concreteL", "riserL", "concreteL"), "wall": "wood", "rail": 3.1,
            "ends": [(0.0, "black", 0.0)], "aisles": [{"at": S(x), "w": 3.9} for x in (14.5, 44.0, 70.4)], "kinds": [(("side", S(80.0, 11.2), "far"), 6, 6, "none")],
        },
        # The near side's planks (what is sat on: _ree_strips), the ends'.
        {**planks, "span": ("side", S(72.4, f), "near"), "edge": _REE_SQUARE, "front": f, "rd": rd, "z0": z0, "rise": (up, 0.0), "aisles": [{"at": S(x), "w": 3.9} for x in _REE_BENCH]},
        {**planks, "span": ("end", E(19.5)), "front": g, "rd": gd, "z0": gz, "rise": (gup, 0.0), "aisles": [{"at": E(x), "w": 3.2} for x in _REE_END_AISLES]},
        # The four rows on the front all round; the last one's seats in pairs
        # of short runs.
        {
            **mezz, "span": ("side", S(84.7, 30.0)), "edge": [(D, S(84.7, D)) for D in (30.0, 40.68)], "kind": "lower", "aisleKind": "dark", "seatW": 1.66, "aisles": [S(x) for x in _REE_AISLES],
            "kinds": [(("at", S(x), 2.6), 3, 3, "none") for x in (0.0, 28.4, 56.6)],
        },
        {**mezz, "span": ("end", E(54.9, 30.0)), "edge": [(D, E(54.9, D)) for D in (30.0, 40.68)], "kinds": [(("end", E(70.0, 30.0)), 0, 3, "none")]},
        # The upper decks.
        {
            "span": ("side", S(_REE_WALL, 50.3)), "edge": [(D, S(_REE_WALL, D)) for D in (50.3, 85.01)], "front": 50.3, "rows": 13, "rd": 2.67, "z0": 24.8, "rise": (1.58, 0.0), "foot": 23.6, "mats": _REE_MATS, "wall": "slab", "kind": "lower", "aisleKind": "dark", "seatW": 1.66, "aisles": [S(x) for x in _REE_UP], "railMat": "steel",
            "kinds": [(("from", a, S(82.4, 58.0), a, S(90.0, 58.0)) if a in ("fr", "nl") else ("from", a, S(90.0, 58.0), a, S(82.4, 58.0)), 0, 5, "none") for a in ("fl", "fr", "nl", "nr")] + [(("from", "nr", S(9.0), "nl", S(20.0)), 12, 12, "none")],
            "ways": [{"at": [S(0), S(28.2), S(56.4)], "w": 4.1, "rows": (0, 2), "foot": 23.6, "door": 4.0, "stairs": (), "h0": 0.4, "hb": 0.4, "lip": 0.1, "sign": 0.5, "signMat": "slab", "accent": "slab", "endMat": "tunnelWall", "deep": 5.0}],
        },
    ]




def _ree_strips():
    w, side = _REE_WALK, lambda x, D=60.0, *q: ("side", S(x, D), *q)
    f, rd, z0, up = _REE_NEAR
    g, gd, gz, gup = _REE_ENDS
    out = []
    # What is sat on, a board along the back of each row.
    board = lambda d, z: [(d - 0.95, z + 1.12), (d - 0.95, z + 1.36), (d - 0.05, z + 1.36)]
    for r in range(8):
        d = f + rd * (r + 1)
        out.append({"span": side(72.2, d, "near"), "mat": "wood", "step": 30.0, "pts": board(d, z0 + up * r), "gaps": [("at", S(x, d), 1.95, q) for x in _REE_BENCH for q in ("nl", "nr")]})
        d = g + gd * (r + 1)
        out.append({"span": ("end", E(19.3)), "mat": "wood", "step": 30.0, "pts": board(d, gz + gup * r), "gaps": [("at", E(x, d), 1.6, q) for x in _REE_END_AISLES for q in ("fl", "fr", "nl", "nr")[: 2 if not x else 4]]})
    back = 78.0
    return out + [
        # The bleachers' own back, a strip of wood over their top row.
        {"span": ("side", S(68.0, 29.8), "far"), "mat": "wood", "pts": [(29.8, 8.3), (29.8, 9.05)], "gaps": [("at", S(x, 29.8), 2.6, q) for x in (14.5, 44.0) for q in ("fl", "fr")]},
        # Under the front: its soffit, the dark behind the bleachers' ends.
        {"span": ("side", S(83.2, 30.1)), "mat": "black", "pts": [(_REE_FRONT + 0.1, 0.0), (_REE_FRONT + 0.1, 9.1)]},
        {"span": ("end", E(43.7, 32.5)), "mat": "slab", "pts": [(_REE_FRONT, 9.1), (32.5, 9.1)]},
        {"span": ("end", E(43.7, 32.5)), "mat": "cream", "pts": [(32.5, 0.6), (32.5, 9.1)]},
        {"span": ("end", E(43.7, 32.5)), "mat": "black", "pts": [(32.42, 0.0), (32.42, 0.6)]},
        # The walk behind the rows, its wall at the back, the upper deck's
        # underside over it.
        {"span": side(_REE_WALL, back), "mat": "plaster", "pts": [(back, w), (back, 22.9)]},
        # The front's own back, seen from the rows behind it.
        {"span": ("side", S(84.4, 30.5)), "mat": "slab", "pts": [(30.5, 9.7), (30.5, 12.0)]},
        {"span": ("end", E(54.6, 30.5)), "mat": "slab", "pts": [(30.5, 9.7), (30.5, 12.0)]},
        # The upper deck's front, the way along behind it.
        {"span": side(_REE_WALL, 46.0), "mat": "slab", "pts": [(46.0, 22.9), (46.0, 25.75), (46.6, 25.75), (46.6, 23.6), (50.3, 23.6)]},
        {"span": side(_REE_WALL, 46.0), "mat": "slab", "pts": [(46.3, 25.74), (46.3, 25.75)], "rail": 0.9, "railMat": "black"},
        # Behind its last row, up to the ceiling.
        {"span": side(_REE_WALL, 85.0), "mat": "slab", "pts": [(85.0, 43.7), (85.0, 52.3)]},
    ]


def _ree_panels():
    out = []
    w, T = _REE_WALK, _REE_WALL
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda x, y, z, sx=sx, sy=sy: (47.0 + sx * x, 25.0 + sy * y, z)
            add = lambda mat, pts, out_: out.append({"mat": mat, "pts": [at(*p) for p in pts], "out": out_})
            into, down, across = (-sx, 0, 0), (0, 0, -1), (0, -sy, 0)

            def up(mat, a, b, z0, z1, way_, nz=1, n=None):
                # An upright from a to b on the plan, in pieces.
                n = n or max(1, math.ceil(math.dist(a, b) / 11.0))
                for i in range(n):
                    p, q = ([a[k] + (b[k] - a[k]) * f for k in (0, 1)] for f in (i / n, (i + 1) / n))
                    for j in range(nz):
                        e, f = (z0 + (z1 - z0) * v / nz for v in (j, j + 1))
                        add(mat, [(*p, e), (*q, e), (*q, f), (*p, f)], way_)

            # At floor level, round the end wall's corner: a bit of it across,
            # the doors in the dark behind.
            up("trim", (87.2, 43.7), (83.2, 43.7), 0.0, 9.1, across)
            up("black", (83.2, 43.7), (83.2, 55.1), 0.0, 9.1, into)
            # The floor out to the walls.
            for a, b, c, d in ((65.9, 87.2, 0.0, 43.7), (65.9, 83.2, 43.7, 55.0), (0.0, 65.9, 36.2, 55.0)):
                nx, ny = max(1, round((b - a) / 16)), max(1, round((d - c) / 16))
                for i in range(nx):
                    for j in range(ny):
                        x0, x1, y0, y1 = a + (b - a) * i / nx, a + (b - a) * (i + 1) / nx, c + (d - c) * j / ny, c + (d - c) * (j + 1) / ny
                        add("woodLight", [(x0, y0, 0.0), (x1, y0, 0.0), (x1, y1, 0.0), (x0, y1, 0.0)], (0, 0, 1))
            # The sides' walk behind the rows; the upper deck's underside.
            for i in range(6):
                x0, x1 = _REE_WALL * i / 6, _REE_WALL * (i + 1) / 6
                add("slab", [(x0, 65.6, w), (x1, 65.6, w), (x1, 103.0, w), (x0, 103.0, w)], (0, 0, 1))
                for y0, y1 in ((71.0, 86.0), (86.0, 103.0)):
                    add("slab", [(x0, y0, 22.9), (x1, y0, 22.9), (x1, y1, 22.9), (x0, y1, 22.9)], down)
            # The dark mats laid by the end's bleachers.
            for a, b in ((21.5, 30.0), (30.0, 38.5)):
                add("concrete", [(67.0, a, 0.06), (79.5, a, 0.06), (79.5, b, 0.06), (67.0, b, 0.06)], (0, 0, 1))
            # Behind an end's steps: the walk, its back wall, its ceiling with
            # tubes of light, a glass door.
            for y0, y1 in ((0.0, 17.0), (17.0, 35.0), (35.0, 55.0)):
                x0 = 95.4
                add("slab", [(x0, y0, w), (108.0, y0, w), (108.0, y1, w), (x0, y1, w)], (0, 0, 1))
                add("suiteCeil", [(T + 0.6, y0, 23.1), (108.0, y0, 23.1), (108.0, y1, 23.1), (T + 0.6, y1, 23.1)], down)
                up("plaster", (108.0, y0), (108.0, y1), w, 23.1, into)
            for y in (8.0, 24.0, 42.0):
                add("suiteLight", [(96.0, y - 2.0, 23.0), (97.0, y - 2.0, 23.0), (97.0, y + 2.0, 23.0), (96.0, y + 2.0, 23.0)], down)
            add("black", [(107.8, 33.4, w), (107.8, 39.2, w), (107.8, 39.2, 22.0), (107.8, 33.4, 22.0)], into)
            for y0, y1 in ((33.8, 36.1), (36.5, 38.8)):
                add("concourse", [(107.7, y0, w + 0.4), (107.7, y1, w + 0.4), (107.7, y1, 21.6), (107.7, y0, 21.6)], into)
            # The end wall: a white beam, tan, white from there up; the plain
            # concrete at its two ends down to the walk, and on back beside the
            # upper deck.
            up("cream", (T - 0.5, 0.0), (T - 0.5, 54.3), 23.0, 25.6, into)
            add("cream", [(T - 0.5, 0.0, 23.0), (T + 0.6, 0.0, 23.0), (T + 0.6, 54.3, 23.0), (T - 0.5, 54.3, 23.0)], down)
            add("cream", [(T - 0.5, 0.0, 25.6), (T, 0.0, 25.6), (T, 54.3, 25.6), (T - 0.5, 54.3, 25.6)], (0, 0, 1))
            up("plaster", (T, 0.0), (T, 54.3), 25.6, 41.6, into)
            up("cream", (T, 0.0), (T, 54.3), 41.6, 58.0, into)
            up("slab", (T, 54.3), (T, 71.0), 9.7, 52.3, into, nz=4)
            up("slab", (T, 71.0), (T, 110.2), 22.9, 52.3, into, nz=3)
            up("concreteL", (T, 71.0), (T, 103.0), w, 22.9, into)
            add("slab", [(T, 54.3, 9.7), (T, 54.3, 23.0), (108.0, 54.3, 23.0), (108.0, 54.3, 9.7)], across)
            # The slope under the stairs up at the end of the sides' walk.
            add("concreteL", [(83.6, 74.0, w), (83.6, 96.0, w), (83.6, 96.0, 22.9), (83.6, 88.0, 22.9)], into)
            # Doors and windows along that walk's back wall, a pier with a
            # picture between each two pairs.
            Y = 102.8
            for x0, x1, mat in _REE_DOORS:
                add(mat, [(x0, Y, w + (0.0 if mat == "woodDark" else 1.1)), (x1, Y, w + (0.0 if mat == "woodDark" else 1.1)), (x1, Y, 21.9), (x0, Y, 21.9)], across)
            for x in (0.0, 28.2, 56.4):
                a, b = max(0.0, x - 2.3), x + 2.3
                up("slab", (a, 98.0), (b, 98.0), w, 22.9, across, n=1)
                for e, s_ in ((a, -1), (b, 1)):
                    if e:
                        add("slab", [(e, 98.0, w), (e, 103.0, w), (e, 103.0, 22.9), (e, 98.0, 22.9)], (s_ * sx, 0, 0))
            # The ceiling's dark vents.
            for x in (12.0, 40.0, 66.0):
                add("riser", [(x - 2.4, 54.1, 53.6), (x + 2.4, 54.1, 53.6), (x + 2.4, 54.1, 56.2), (x - 2.4, 54.1, 56.2)], across)
            for x in (22.0, 50.0, 78.0):
                for y in (66.0, 92.0):
                    add("riser", [(x - 2.2, y - 0.8, 52.25), (x + 2.2, y - 0.8, 52.25), (x + 2.2, y + 0.8, 52.25), (x - 2.2, y + 0.8, 52.25)], down)
    return out


# (Along it from the middle of the building, either way: from, to.)
_REE_DOORS = [(2.5, 8.8, "concourse"), (8.9, 16.1, "woodDark"), (16.3, 22.7, "concourse"), (31.4, 34.0, "concourse"), (34.0, 41.1, "woodDark"), (41.4, 47.9, "concourse"), (60.5, 65.9, "woodDark"), (66.0, 72.8, "concourse")]


def _ree_gates():
    # A red gate of bars in the front at every aisle, the dark way behind it.
    out = []

    def gate(p, along_, into):
        at = lambda a, z, o: (p[0] + along_[0] * a + into[0] * o, p[1] + along_[1] * a + into[1] * o, z)
        bar = lambda a0, a1, z0, z1, mat, o: out.append({"mat": mat, "pts": [at(a0, z0, o), at(a1, z0, o), at(a1, z1, o), at(a0, z1, o)], "out": (*into, 0)})
        bar(-2.0, 2.0, 9.3, 12.0, "black", 0.06)
        for a in (-2.0, 1.75):
            bar(a, a + 0.25, 9.2, 13.0, "trim", 0.12)
        for z in (9.2, 12.75):
            bar(-1.75, 1.75, z, z + 0.25, "trim", 0.12)
        for i in range(6):
            a = -1.75 + 3.5 * (i + 1) / 7
            bar(a - 0.05, a + 0.05, 9.45, 12.75, "trim", 0.1)

    for sy in (-1, 1):
        for sx in (-1, 1):
            for x in _REE_AISLES:
                gate((47.0 + sx * x, 25.0 + sy * 55.0), (1.0, 0.0), (0.0, -sy))
            for y in (15.5, 44.0):
                gate((47.0 + sx * 84.7, 25.0 + sy * y), (0.0, 1.0), (-sx, 0.0))
    return out


def _ree_hung():
    # What hangs from the ceiling: the speakers, eight round the middle, their
    # fronts out and down.
    out = []
    ring = lambda r, z, k: (47.0 + r * math.cos(math.pi * k / 4), 25.0 + r * math.sin(math.pi * k / 4), z)
    for k in range(8):
        a, b, c, d = ring(2.4, 47.4, k), ring(2.4, 47.4, k + 1), ring(5.0, 53.8, k + 1), ring(5.0, 53.8, k)
        m = tuple(sum(v) / 4 for v in zip(a, b, c, d))
        n = (m[0] - 47.0, m[1] - 25.0, -1.4)
        out.append({"mat": "cream", "pts": [a, b, c, d], "out": n})
        ln = math.hypot(*n)
        out.append({"mat": "black", "pts": [tuple(m[i] + (p[i] - m[i]) * 0.66 + n[i] / ln * 0.08 for i in (0, 1, 2)) for p in (a, b, c, d)], "out": n})
        out.append({"mat": "cream", "pts": [d, c, ring(5.0, 56.0, k + 1), ring(5.0, 56.0, k)], "out": (n[0], n[1], 0)})
    out.append({"mat": "cream", "pts": [ring(2.4, 47.4, k) for k in range(8)], "out": (0, 0, -1)})
    # The press's three windows, the middle one lit.
    for x0, x1, mat in ((30.4, 37.4, "black"), (38.8, 45.8, "tv"), (47.2, 54.2, "black")):
        out.append({"mat": mat, "pts": [(x0, 106.9, 47.6), (x1, 106.9, 47.6), (x1, 106.9, 51.4), (x0, 106.9, 51.4)], "out": (0, -1, 0)})
    # Four more baskets for the floor's cross courts, folded up: each a pane in
    # a white edge.
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda a, z, o: (47.0 + sx * (39.5 + a), 25.0 + sy * (28.0 + o + (z - 45.2) * 0.12), z)
            pane = lambda mat, a0, a1, z0, z1, o: out.append({"mat": mat, "pts": [at(a0, z0, o), at(a1, z0, o), at(a1, z1, o), at(a0, z1, o)], "out": (0, -sy, 0)})
            pane("glass", -3.0, 3.0, 45.2, 48.8, 0.0)
            for a0, a1, z0, z1 in ((-3.0, 3.0, 45.2, 45.5), (-3.0, 3.0, 48.5, 48.8), (-3.0, -2.75, 45.5, 48.5), (2.75, 3.0, 45.5, 48.5)):
                pane("cream", a0, a1, z0, z1, -0.03)
    return out


def _ree_cables():
    # Their arms: back and up to the ceiling.
    out = []
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda a, z, o: (47.0 + sx * (39.5 + a), 25.0 + sy * (28.0 + o), z)
            for a in (-2.4, 2.4):
                out.append({"mat": "black", "r": 0.09, "line": [at(a, 58.0, 0.6), at(a, 45.3, 0.2), at(a, 44.0, 9.0), at(a, 48.7, 0.6)]})
                out.append({"mat": "black", "r": 0.05, "line": [at(a, 44.0, 9.0), at(a, 58.0, 9.0)]})
            out.append({"mat": "black", "r": 0.09, "line": [at(-2.4, 44.0, 9.0), at(2.4, 44.0, 9.0)]})
    # The stair's sides and rails (_ree_boxes).
    for x in (127.6, 131.4):
        for up_, r in ((0.0, 0.22), (1.7, 0.06), (3.2, 0.09)):
            out.append({"mat": "black", "r": r, "line": [(x, -18.6, 8.9 + up_), (x, -5.6, 0.2 + up_)]})
        for f in (0.0, 0.33, 0.67, 1.0):
            y, z = -18.6 + 13.0 * f, 8.9 - 8.7 * f
            out.append({"mat": "black", "r": 0.07, "line": [(x, y, z), (x, y, z + 3.2)]})
    return out


def _ree_boxes():
    out = []
    for sx in (-1, 1):
        x = 47.0 + sx * 87.4
        for y in (-53.4, -28.2, 0.0, 28.2, 53.4):
            out.append({"mat": "cream", "x": (x - 0.8, x + 0.8), "y": (25.0 + y - 0.8, 25.0 + y + 0.8), "z": (9.7, 23.0)})
        # The old spotlights along the foot of the ceiling's step.
        for y in (-53.2, 53.2):
            for t in (6.5, 23.0, 36.0, 52.0):
                out.append({"mat": "steel", "x": (47.0 + sx * t - 0.7, 47.0 + sx * t + 0.7), "y": (25.0 + y - 0.6, 25.0 + y + 0.6), "z": (52.7, 54.0)})
    # A steel stair down from the front to the floor by the far right corner
    # (game nights': 2024 to 2026's broadcasts).
    n = 13
    for i in range(n):
        y = -18.6 + 1.0 * i
        z = 9.4 * (n - i) / (n + 1)
        out.append({"mat": "black", "x": (47.0 + 80.6, 47.0 + 84.4), "y": (y, y + 1.0), "z": (z - 0.18, z)})
    # The white box under the speakers; the press's room at the top of the near
    # deck.
    out.append({"mat": "cream", "x": (46.0, 48.0), "y": (24.0, 26.0), "z": (44.9, 47.6)})
    out.append({"mat": "black", "x": (45.9, 48.1), "y": (23.9, 26.1), "z": (44.3, 44.9)})
    out.append({"mat": "boxFront", "x": (29.4, 55.2), "y": (25.0 + 82.0, 25.0 + 85.0), "z": (45.4, 52.3)})
    return out


REESE = {
    "SIDE_BACK": 11.2,
    "END_BACK": 18.9,
    "RC": 4.0,
    "FACETS": [(65.9, 36.2)],
    "WALL": "plain",
    "SEAT": "#a8321f",
    "SEAT_DARK": "#1d1f23",
    "TRIM": "#a5202a",
    "SLAB": "#837f79",
    "RISER_L": "#6a6864",
    "STEPS": "#7f7c77",
    "PLASTER": "#a29a8e",
    "CREAM": "#ded9d2",
    "WOOD": "#c98f42",
    "WOOD_DARK": "#4a3222",
    "WOOD_LIGHT": "#d6ad74",
    "BOX_FRONT": "#8a857d",
    "CEIL": "#d3cbc3",
    "STEEL": "#3a3b3e",
    "FLOOR_RING": "woodLight",
    "HOUSE": 0.25,
    "ROOF": "closed",
    "ROOF_Z": 58.0,
    "CATWALK_Z": 42.0,
    "CLOSED": {
        "across": [(0.0, 58.0), (54.2, 58.0), (54.2, 52.3), (200.0, 52.3)],
        "step": "cream",
        "to": (_REE_WALL + 0.02, 110.2),
        "houseUp": 0.12,
        "lamps": [(x, y) for x in (15.0, 45.0, 75.0) for y in (15.0, 45.0)],
        "wells": [(x, y) for x in (0.0, 30.0, 60.0) for y in (76.0, 99.0)],
    },
    "BANNERS_END": 47.0 + 86.4,
    "BANNERS_END_Z": 57.2,
    "BANNERS_NEXT": 47.0 - 86.4,
    "BANNERS_LONG": 100.0,
    # (More than both ends' walls hold: along the far side's upright face.)
    "BANNERS_BACK": 17.0,
    "BANNERS_Z": 57.2,
    "SPEAKERS": [],
    # (The upper decks' back walls, from under the ceiling; what the lamps
    # and the floor throw up at both ceilings.)
    "WASHES": [((47.0 + x, 25.0, 44.0), (47.0 + x, 25.0, 58.0), (46.0, 70.0), 11000.0) for x in (-58.0, 0.0, 58.0)]
    + [((47.0 + x, 25.0 + s_ * 80.0, 44.0), (47.0 + x, 25.0 + s_ * 80.0, 52.0), (46.0, 30.0), 3600.0) for x in (-58.0, 0.0, 58.0) for s_ in (-1, 1)]
    + [((47.0 + x, 25.0 + s_ * 97.0, 51.6), (47.0 + x, 25.0 + s_ * 110.0, 47.0), (50.0, 3.0), 1600.0) for x in (-58.0, 0.0, 58.0) for s_ in (-1, 1)],
    "DECKS": {
        "at": {"ribbon": 30.0, "ribbons": [(9.5, 9.5), (9.5, 9.5)], "upper": (50.3, 24.8), "top": (85.0, 43.76)},
        "bends": True,
        "aisleW": 3.6,
        "railMat": "trim",
        "stepLights": False,
        "decks": _ree_decks(),
        "strips": _ree_strips(),
        "panels": [*_ree_panels(), *_ree_gates(), *_ree_hung()],
        "cables": _ree_cables(),
        "lamps": [
            {"at": [S(x, 62.0) for x in (0.0, 28.0, 56.0, 80.0)], "D": 62.0, "z": 22.6, "lit": 6.0},
            {"at": [E(x, 46.0) for x in (0.0, 24.0, 44.0)], "D": 46.0, "z": 22.7, "lit": 4.0},
        ],
        "boxes": _ree_boxes(),
    },
}
# (Two copies, as Spanos.)
ARENAS["reese"] = {**REESE, "SEAT": NEUTRAL_SEAT, "TRIM": "#3b4049"}
ARENAS["school-CHN"] = REESE


# REILLY CENTER, St. Bonaventure (1966) - and, in grey, what every school with
# some five thousand seats plays in (bowlData.ts COLLEGE_BOWLS). Measured
# (2026-12-23) off photos of 2021 to 2025, their cameras solved from the
# court's own lines: within a foot or so. Pictures:
# arenas/college/8-small-reilly.
#   A box: two stands only, alike, down the long sides, from one flat end wall
# to the other; each twelve rows of chairs behind a walk nine feet over the
# floor, a cross walk, nine more under a low pale ceiling. Under the walks
# bleachers pulled out over the floor: chairs with backs on the far side, its
# first rows left out behind the benches, planks on the near one and before
# each end wall. The press sits over the middle of the near side. Over the
# floor a flat steel roof, its trusses in squares (bowl.py GRID); two screens
# back to back over center court, a board of the score on each end wall
# (scoreboard.py STYLE fold).
_REI_X = 85.35  # the end walls, from center court
_REI_WALK, _REI_CROSS = 9.4, 24.0
_REI_AISLES = (14.2, 42.4, 70.6)


def _rei_decks():
    up = ("slab", "riserL", "concreteL")
    way_ = {"w": 6.1, "stairs": (), "side": 0, "accent": "plaster", "endMat": "plaster", "h0": 0.7, "h1": 0.7, "rail": 2.6, "sign": 1.4, "signMat": "slab"}
    low = {
        "span": ("side", S(85.2)), "front": 31.0, "rows": 12, "rd": 2.42, "z0": 10.2, "rise": (1.15, 0.0), "foot": _REI_WALK, "on": _REI_CROSS, "rail": 2.3, "wall": "slab", "seatW": 1.7, "mats": up, "handrails": False,
        "aisles": [S(x) for x in _REI_AISLES],
        "ways": [{**way_, "at": [S(28.4)], "rows": (0, 8), "foot": _REI_WALK, "door": 9.9, "lip": 1.6}],
    }
    top = {
        "span": ("side", S(85.2)), "front": 64.6, "rows": 9, "rd": 2.42, "z0": 25.2, "rise": (1.17, 0.0), "foot": _REI_CROSS, "rail": 2.3, "wall": "slab", "seatW": 1.7, "mats": up, "handrails": False,
        "aisles": [{"at": S(x), "rows": (0, 8)} for x in _REI_AISLES],
        "ways": [{**way_, "at": [S(28.4), S(82.1)], "rows": (0, 3), "foot": _REI_CROSS, "door": 4.6, "lip": 1.8, "deep": 5.0}],
        "short": [(("at", S(0.0), 13.5, "nl", "nr"), 6)],
    }
    pulled = {"span": ("side", S(72.2), "far"), "front": 7.0, "rows": 10, "rd": 1.95, "z0": 1.0, "rise": (0.87, 0.0), "wall": "black", "jut": ("riserL", 0.0), "kind": "dark", "seatW": 1.6, "mats": ("tread", "black", "concreteL"), "stepFace": "gold", "ends": [(0.0, "black", 0.0)], "handrails": False, "aisles": [{"at": S(x), "w": 3.6} for x in (0.0, 29.5, 58.2)]}
    return [
        low,
        top,
        # (The first rows left out behind the teams' benches.)
        {**pulled, "late": [(("side", S(52.0), "far"), 3)]},
        # (The near side's: planks, a way out through the middle.)
        {**pulled, "span": ("side", S(72.2), "near"), "front": 8.95, "rows": 9, "kind": "bench", "gaps": [("at", S(0.0), 5.5, "nl", "nr")], "aisles": pulled["aisles"][1:]},
    ]


def _rei_strips():
    side = lambda D=60.0: ("side", S(85.24, D))
    cut_ = [("at", S(x), 2.0, q) for x in _REI_AISLES for q in ("fl", "fr", "nl", "nr")]
    return [
        # The walk over the bleachers: its floor, its edge and rail, what is
        # under it.
        {"span": side(), "mat": "slab", "pts": [(26.5, _REI_WALK), (31.0, _REI_WALK)]},
        {"span": side(), "mat": "slab", "pts": [(26.5, 8.7), (26.5, _REI_WALK)], "rail": 3.0},
        {"span": side(), "mat": "slab", "pts": [(26.5, 8.7), (28.0, 8.7)]},
        {"span": side(), "mat": "cream", "pts": [(28.0, 0.0), (28.0, 8.7)]},
        # The cross walk.
        {"span": side(), "mat": "slab", "pts": [(60.04, _REI_CROSS), (64.6, _REI_CROSS)]},
        {"span": side(), "mat": "slab", "pts": [(60.3, _REI_CROSS - 0.02), (60.3, _REI_CROSS)], "rail": 2.0, "gaps": cut_},
        # The cloth on the rail before the far bleachers' first row left, over the
        # benches: pale, the school's color in the middle of it.
        {"span": ("side", S(52.0), "far"), "mat": "slats", "pts": [(10.9, 2.6), (10.9, 6.6)], "gaps": [("at", S(0.0), 14.0, "fl", "fr")]},
        {"span": ("side", S(14.0), "far"), "mat": "trim", "pts": [(10.9, 2.6), (10.9, 6.6)]},
        # Behind the last row; the low ceiling over the upper rows, its lamps,
        # its face up to the roof.
        {"span": side(), "mat": "slab", "pts": [(86.38, 34.56), (88.2, 34.56)]},
        {"span": side(), "mat": "brick", "pts": [(88.2, 34.56), (88.2, 42.5)]},
        {"span": side(), "mat": "panel", "pts": [(57.5, 40.0), (72.8, 41.3), (88.2, 42.5)], "spots": 15.5},
        {"span": side(), "mat": "panel", "pts": [(57.5, 40.0), (57.5, 52.0)]},
    ]


def _rei_panels():
    out = []
    for s_ in (-1, 1):
        x = lambda off=0.0, s_=s_: 47.0 + s_ * (_REI_X - off)
        wall = lambda mat, y0, y1, z0, z1, off=0.0, x=x, s_=s_: out.append({"mat": mat, "pts": [(x(off), y0, z0), (x(off), y1, z0), (x(off), y1, z1), (x(off), y0, z1)], "out": (-s_, 0, 0)})
        # The end wall: pale block, a dark stripe of the school's color round
        # it at the walk.
        for y0, y1, top in ((-88.2, -57.5, 42.5), (-57.5, 25.0, 52.0), (25.0, 107.5, 52.0), (107.5, 138.2, 42.5)):
            wall("plaster", y0, y1, 11.8, top)
            wall("trim", y0, y1, 9.3, 11.8)
            wall("cream", y0, y1, 0.0, 9.3)
        # Its doors, on the floor and off the walks (none seen at the near left).
        wall("trim", -16.0, -9.6, 0.0, 7.6, 0.06)
        for t in (-1, 1) if s_ > 0 else (-1,):
            wall("trim", 25.0 + t * 52.9 - 2.5, 25.0 + t * 52.9 + 2.5, 11.2, 18.2, 0.06)
        for t in (-1, 1):
            # The floor by the bleachers' ends, on under the walk.
            y = sorted((25.0 + t * 32.0, 25.0 + t * 53.0))
            xs = sorted((x(), 47.0 + s_ * 72.0))
            out.append({"mat": "woodLight", "pts": [(xs[0], y[0], 0.0), (xs[1], y[0], 0.0), (xs[1], y[1], 0.0), (xs[0], y[1], 0.0)], "out": (0, 0, 1)})
        # The doors under the far walk.
        xs = sorted((47.0 + s_ * 75.0, 47.0 + s_ * 84.0))
        out.append({"mat": "trim", "pts": [(xs[0], -27.94, 0.0), (xs[1], -27.94, 0.0), (xs[1], -27.94, 8.2), (xs[0], -27.94, 8.2)], "out": (0, 1, 0)})
        if s_ > 0:
            # The windows over the right end's stripe, a door by the near side.
            wall("trim", 56.0, 62.4, 0.0, 7.6, 0.06)
            for y0, y1 in ((5.1, 8.8), (12.7, 24.2), (26.6, 38.8), (42.0, 46.2)):
                wall("alum", y0 - 0.25, y1 + 0.25, 12.4, 19.3, 0.05)
                wall("black", y0, y1, 12.7, 19.0, 0.1)
    # The way out through the near bleachers.
    out.append({"mat": "woodLight", "pts": [(41.5, 57.0, 0.0), (52.5, 57.0, 0.0), (52.5, 78.0, 0.0), (41.5, 78.0, 0.0)], "out": (0, 0, 1)})
    out.append({"mat": "black", "pts": [(41.5, 77.94, 0.0), (52.5, 77.94, 0.0), (52.5, 77.94, 8.7), (41.5, 77.94, 8.7)], "out": (0, -1, 0)})
    return out


def _rei_boxes():
    out = []
    box = lambda mat, x, y, z: out.append({"mat": mat, "x": tuple(sorted(x)), "y": tuple(sorted(y)), "z": z})
    for t in (-1, 1):
        y = lambda D, t=t: 25.0 + t * (25.0 + D)
        # The back wall's dark posts, its narrow windows between two of them.
        for i in range(12):
            x = 47.0 + 7.75 + 15.5 * (i - 6)
            box("pilaster", (x - 0.75, x + 0.75), (y(87.8), y(88.3)), (34.5, 42.4))
        for x in (31.0, -31.0, 77.5, -77.5):
            box("mullion", (47.0 + x - 1.5, 47.0 + x + 1.5), (y(88.0), y(88.3)), (37.0, 42.4))
        for s_ in (-1, 1):
            # The steps up in the ways in off the walk.
            for i in range(5):
                x = 47.0 + s_ * 28.4
                box("concreteL", (x - 3.0, x + 3.0), (y(50.6 + 1.6 * i), y(59.6)), (_REI_WALK, _REI_WALK + 0.65 * (i + 1)))
            if t < 0 or s_ > 0:
                # The landing by the end wall's door, off the walk.
                for i, x in enumerate((78.0, 79.2, 80.4)):
                    box("slab", (47.0 + s_ * x, 47.0 + s_ * _REI_X), (y(26.6), y(30.95)), (_REI_WALK, _REI_WALK + 0.6 * (i + 1)))
    # The press: its front, its floor, its ends, the posts up to the ceiling, the
    # pale wall behind it.
    box("column", (33.5, 60.5), (129.6, 129.9), (31.0, 37.3))
    box("slab", (33.5, 60.5), (129.9, 138.2), (33.8, 34.3))
    for x in (33.5, 60.2):
        box("column", (x, x + 0.3), (129.9, 138.2), (31.0, 37.3))
    for x in (33.5, 42.4, 51.3, 60.2):
        box("column", (x, x + 0.3), (129.6, 129.9), (37.3, 41.8))
    box("suiteWall", (33.8, 60.2), (137.7, 138.0), (34.3, 42.4))
    box("counterTop", (33.8, 60.2), (129.9, 131.6), (36.5, 36.7))
    return out


REILLY = {
    "END_BACK": 38.35,
    "SIDE_BACK": 7.0,
    "RC": 0.1,
    "WALL": "plain",
    "SEAT": "#a8402a",
    "SEAT_DARK": "#1b2a4f",
    "TRIM": "#3a2418",
    "SLAB": "#8a9093",
    "RISER_L": "#7b8084",
    "STEPS": "#727d88",
    "PLASTER": "#dfd9cd",
    "CREAM": "#d8d2c4",
    "PANEL": "#d6cdbd",
    "BRICK": "#8f9aa0",
    "PILASTER": "#2b2a2c",
    "CEIL": "#a89a82",
    "COLUMN": "#6f6a60",
    "STEEL": "#837b6e",
    "WOOD_LIGHT": "#d9b67c",
    "GOLD": "#8a7434",
    "SLATS": "#a7a098",
    "TUNNEL_WALL": "#b7b0a2",
    "FLOOR_RING": "woodLight",
    "HOUSE": 0.2,
    "ROOF": "grid",
    "ROOF_Z": 52.0,
    "CATWALK_Z": 36.0,
    "GRID": {
        "x": (0.0, 31.0, 62.0), "y": (15.5, 46.5), "out": (_REI_X, 82.5), "foot": 40.9, "top": 50.3, "chord": (1.1, 1.2), "web": (0.5, 0.5), "webMat": "steel", "purlins": (5.2, 0.45, 0.9), "lampZ": 43.2,
        "lamps": [(x, y) for x in (9.0, 26.5, 44.0) for y in (7.5, 22.0, 37.0)],
        "cases": [(21.4, 46.4, 39.2, 270.0, 4.6, 3.6, 3.2), (1.7, 0.0, 39.0, 90.0, 1.9, 4.3, 2.6)],
        "ducts": [((-_REI_X, 42.0), (_REI_X, 42.0), 45.6, 5.0, 4.4)],
        "lit": [(0.0, 92.0, 39.7, 160.0, 20.0)],
    },
    "LAMP_COLOR": (1.0, 0.97, 0.93),
    # (What the lamps throw up at the roof.)
    "WASHES": [((47.0 + x, 25.0 + y, 42.0), (47.0 + x, 25.0 + y, 52.0), (44.0, 44.0), 7000) for x in (-56.0, 0.0, 56.0) for y in (-55.0, 0.0, 55.0)]
    # (And what they throw at the end walls, over the heads of the bleachers.)
    + [((47.0 + s_ * 45.0, 25.0, 39.0), (47.0 + s_ * _REI_X, 25.0, 30.0), (6.0, 90.0), 15000) for s_ in (-1, 1)],
    "BANNERS_END": 47.0 + 34.5,
    "BANNERS_NEXT": 47.0 - 34.5,
    "BANNERS_END_Z": 40.2,
    "BANNERS_LONG": 92.0,
    "DECKS": {
        "at": {"ribbon": 26.5, "ribbons": [(_REI_WALK, _REI_WALK)] * 2, "upper": (64.6, 25.2), "top": (86.38, 34.56)},
        "bends": True,
        "aisleW": 2.9,
        "railMat": "alum",
        "stepLights": False,
        "decks": _rei_decks(),
        "strips": _rei_strips(),
        "panels": _rei_panels(),
        "boxes": _rei_boxes(),
        "walls": [{"at": S(5.5), "only": ("nl", "nr"), "mat": "black", "pts": [(8.95, 0.0), (26.5, 0.0), (26.5, 8.7), (8.95, 1.0)]}],
        "blocks": [{"at": (47.0 + s_ * 70.5, 25.0), "face": 90.0 + 90.0 * s_, "w": 35.2, "rows": 8, "pitch": 1.85, "z0": 0.9, "rise": 0.9, "aisles": (0.0,), "aisleW": 4.0, "kind": "bench", "seatW": 1.6, "mats": ("tread", "black"), "rail": (3.0, "black")} for s_ in (-1, 1)],
    },
}
# (Grey: any school's of its size. Its own seats and brown: Team Info's.)
ARENAS["reilly"] = {**REILLY, "SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#26282c", "TRIM": "#3b4049"}
ARENAS["school-OLE"] = REILLY


# CHARLES E. SMITH CENTER, Washington (1975), George Washington's - and, in
# grey, what a school with some five thousand seats plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-23) off six photos, their cameras solved
# together from the court's own lines: within a foot or so. Pictures:
# arenas/college/8-small-smith.
#   A cross: four straight stands, nothing round the corners but the white
# walls between them. The sides alike below: nine rows on the floor up to a
# walk 13 ft over it, the upper rows behind that back into a recess under a
# long white beam (fourteen rows the far side, windows over them; twenty the
# near). The ends over the floor, on a wall: two short rows over the ribbon
# board, three over a parapet, eight more over another (four at the left end).
# The left end's wall stands back under them, a few pulled-out rows before it;
# the right end's is open, a lounge between white pillars. At the four corners
# a platform for the press. A low white ceiling of concrete ribs, round ducts
# and lamps hung under it; the board in the middle in a black hood
# (scoreboard.py STYLE hood), a small one on the wall by two corners.
_SMI_WALK = 13.2
_SMI_TOP = 46.5  # the ceiling
_SMI_X = 45.4  # an end's D 0, from the middle of the floor
_SMI_END = {"D": 11.0, "at": [(0.0, 64.0), (_SMI_X + 11.0, 64.0), (_SMI_X + 11.0, 0.0)]}
_SMI_BACK = {"left": 90.0, "right": 99.3}
_SMI_UP = {"left": 4, "right": 8}  # rows over an end's upper parapet
_SMI_Q = [(sx, sy) for sx in (-1, 1) for sy in (-1, 1)]


def _smi_e(y, x):
    # A place at an end: y from its middle, x from the middle of the floor.
    return ("P", x, y)


def _smi_decks():
    side = {"kind": "lower", "seatW": 1.72, "mats": ("tread", "riserL", "concreteL"), "wall": "riserL", "rail": 2.6, "ends": [(0.0, "riser", 0.2)], "handrails": True}
    low = {**side, "front": 11.0, "rows": 9, "rd": 2.75, "z0": 1.35, "rise": (1.185, 0.0), "on": _SMI_WALK}
    up = {**side, "front": 38.9, "rd": 2.75, "z0": 13.25, "rise": (1.123, 0.0), "foot": _SMI_WALK, "wall": "slab"}
    s = lambda x, D, w: ("side", S(x, D), w)
    edge = lambda x, a, b: [(a, S(x, a)), (b, S(x, b))]
    out = [
        {**low, "span": s(49.0, 11.0, "far"), "edge": edge(49.0, 11.0, 35.75), "aisles": [S(12.85), S(38.2)]},
        {**low, "span": s(46.0, 11.0, "near"), "edge": edge(46.0, 11.0, 35.75), "aisles": [S(11.15), S(33.5)]},
        {**up, "rows": 14, "span": s(60.7, 38.9, "far"), "edge": edge(60.7, 38.9, 77.4), "aisles": [S(0.0), S(23.9), S(46.2)], "on": 29.0},
        {**up, "rows": 20, "span": s(60.7, 38.9, "near"), "edge": edge(60.7, 38.9, 93.9), "aisles": [S(0.0), S(22.3), S(43.1)], "on": 35.7},
    ]
    for w in ("left", "right"):
        end = lambda y, x0, x1, w=w: {"plan": _SMI_END, "span": ("end", _smi_e(y, x0), w), "edge": [(x0 - _SMI_X, _smi_e(y, x0)), (x1 - _SMI_X, _smi_e(y, x1))], "front": x0 - _SMI_X, "kind": "lower", "seatW": 1.72, "mats": ("slab", "slab", "concreteL"), "handrails": False}
        aisles = lambda x: [_smi_e(11.4, x), _smi_e(36.9, x), _smi_e(50.4, x)]
        out += [
            {**end(28.0, 56.8, 61.0), "rows": 1, "rd": 4.2, "z0": 12.4, "rise": (1.2, 0.0), "wall": "plaster", "foot": 8.9, "rail": 2.4, "ends": [(0.0, "plaster", 0.1)], "aisles": [_smi_e(11.4, 56.8)], "on": 14.6},
            {**end(36.0, 61.0, 67.0), "rows": 1, "rd": 6.0, "z0": 14.6, "rise": (1.2, 0.0), "wall": "plaster", "foot": 11.0, "rail": 2.4, "ends": [(0.0, "plaster", 0.1)], "aisles": [_smi_e(11.4, 61.0)], "kinds": [(("end", _smi_e(36.0, 61.0), w), 0, 0, "none")]},
            {**end(52.4, 67.0, 76.0), "rows": 3, "rd": 3.0, "z0": 18.7, "rise": (1.4, 0.0), "wall": "plaster", "foot": 11.0, "aisles": aisles(67.0), "on": 23.4},
            {**end(52.4, 77.2, 77.2 + 2.72 * _SMI_UP[w]), "rows": _SMI_UP[w], "rd": 2.72, "z0": 25.2, "rise": (1.4, 0.0), "wall": "plaster", "foot": 21.5, "aisles": aisles(77.2)},
        ]
    return out


def _smi_strips():
    s = lambda x, D, w: ("side", S(x, D), w)
    w = _SMI_WALK
    out = []
    for name, low, back, top in (("far", 49.0, 84.0, 29.0), ("near", 46.0, 96.5, 35.7)):
        last = {"far": 77.4, "near": 93.9}[name]
        gaps = [("at", S(x, 35.9), 2.2, q) for x in ((12.85, 38.2) if name == "far" else (11.15, 33.5)) for q in ((name[0] + "l", name[0] + "r"))]
        out += [
            # The walk between the rows, its low white wall over the lower ones.
            {"span": s(60.9, 36.0, name), "mat": "slab", "pts": [(35.75, w), (38.9, w)]},
            {"span": s(low, 35.8, name), "mat": "plaster", "pts": [(35.75, w - 0.8), (35.75, 14.2), (36.1, 14.2), (36.1, w)], "gaps": gaps},
            # Behind the last of them.
            {"span": s(60.9, last, name), "mat": "slab", "pts": [(last, top), (back, top)]},
        ]
    return out


def _smi_walls(own):
    out = []

    def up(mat, a, b, z0, z1, n=1, m=1, inside=None):
        # An upright from a to b on the plan (from the middle of the floor),
        # seen from over the floor - or from `inside`, a point; in n by m.
        nx, ny = b[1] - a[1], a[0] - b[0]
        ix, iy = inside or (0.0, 0.0)
        if nx * (ix - a[0]) + ny * (iy - a[1]) < 0:
            nx, ny = -nx, -ny
        for i in range(n):
            p, q = (tuple(a[k] + (b[k] - a[k]) * f for k in (0, 1)) for f in (i / n, (i + 1) / n))
            for j in range(m):
                za, zb = (z0 + (z1 - z0) * f for f in (j / m, (j + 1) / m))
                out.append({"mat": mat, "pts": [(47 + p[0], 25 + p[1], za), (47 + q[0], 25 + q[1], za), (47 + q[0], 25 + q[1], zb), (47 + p[0], 25 + p[1], zb)], "out": (nx, ny, 0)})

    def flat(mat, x, y, z, up_=1):
        out.append({"mat": mat, "pts": [(47 + x[0], 25 + y[0], z), (47 + x[1], 25 + y[0], z), (47 + x[1], 25 + y[1], z), (47 + x[0], 25 + y[1], z)], "out": (0, 0, up_)})

    def holed(at, c0, c1, z0, z1, holes, inside, deep, foot=(), step=16.0):
        # A wall from c0 to c1 (at: where so far along it, so far back, is on
        # the plan), openings (from, to, foot, head, what is behind) in it,
        # each `deep` through; foot [(from, z), ...]: where rows climb along
        # it, its foot from there on, in under them. (In pieces no longer than
        # `step`: the near side's light is at their corners.)
        cs = sorted({c0, c1, *(c for h in holes for c in h[:2]), *(c for c, _ in foot if c0 < c < c1)})
        cs = sorted({a + (b - a) * i / n for a, b in zip(cs, cs[1:]) for n in (math.ceil((b - a) / step),) for i in range(n)} | {c1})
        for a, b in zip(cs, cs[1:]):
            here = sorted((h for h in holes if h[0] <= a + 1e-6 and b <= h[1] + 1e-6), key=lambda h: h[2])
            z = ([z0] + [f for c, f in foot if c <= a + 1e-6])[-1]
            for h in here:
                if h[2] > z + 0.01:
                    up("plaster", at(a, 0), at(b, 0), z, h[2], inside=inside)
                z = h[3]
            up("plaster", at(a, 0), at(b, 0), z, z1, m=max(1, math.ceil((z1 - z) / (step * 1.5))), inside=inside)
        for a, b, za, zb, mat in holes:
            up(mat, at(a, deep), at(b, deep), za, zb, inside=inside)
            m = at((a + b) / 2, deep / 2)
            for c in (a, b):
                up("plaster", at(c, 0), at(c, deep), za, zb, inside=m)
            for z, d in ((za, 1), (zb, -1)):
                p, q = at(a, 0), at(b, deep)
                flat("plaster", sorted((p[0], q[0])), sorted((p[1], q[1])), z, d)

    for sx, sy in _SMI_Q:
        w = "left" if sx < 0 else "right"
        back = 109.0 if sy < 0 else 121.5
        # The side of the recess: a door off the walk, a window over it.
        near = 16.0 if sy < 0 else 8.0
        rows = [(63.9 + 2.75 * k, 12.4 + 1.123 * k) for k in range(0, 14 if sy < 0 else 20, 3)]
        holed(lambda c, d: (sx * (61.0 + d), sy * c), 54.0, back, 0.0, _SMI_TOP, [(61.2, 66.6, _SMI_WALK, 21.0, "concourse"), (54.6, 60.2, 25.0, 36.0, "glowWhite"), (60.5, 66.0, 25.0, 36.0, "glowWhite")], (0.0, sy * 80.0), 1.2, rows, near)
        # The end's: a door, a window, too.
        holed(lambda c, d: (sx * c, sy * (52.5 + d)), 62.0, _SMI_BACK[w], 11.0, _SMI_TOP, [(63.6, 66.8, 11.0, 19.0, "concourse"), (64.0, 69.3, 25.0, 39.0, "glowWhite"), (69.6, 75.0, 25.0, 39.0, "glowWhite")], (sx * 80.0, 0.0), 1.2, [(67.0, 18.0), (77.2, 24.6), (85.4, 28.8)], near)
        # The white wall under the end's corner, a dark doorway in it; the
        # press's platform over it, its front in the school's color.
        holed(lambda c, d: (sx * (56.4 + d), sy * c), 28.0, 49.0, 0.0, 11.0, [(37.0, 40.6, 0.0, 7.4, "black")] if sy < 0 or sx < 0 else [], (0.0, sy * 38.0), 1.0)
        up("trim", (sx * 56.3, sy * 28.3), (sx * 56.3, sy * 49.0), 11.0, 14.2)
        up("trim", (sx * 57.6, sy * 28.3), (sx * 57.6, sy * 49.0), 11.0, 14.2, inside=(sx * 90.0, sy * 38.0))
        flat("trim", sorted((sx * 56.3, sx * 57.6)), sorted((sy * 28.3, sy * 49.0)), 14.2)
        flat("slab", sorted((sx * 57.6, sx * 67.0)), sorted((sy * 28.0, sy * 52.5)), 11.0)
        # Behind the corner, under the walk: a white wall over a dark way out.
        a, b = (49.0 if sy < 0 else 46.0), 61.0
        up("plaster", (sx * a, sy * 61.0), (sx * b, sy * 61.0), 9.4, 14.2)
        up("plaster", (sx * a, sy * 61.4), (sx * b, sy * 61.4), _SMI_WALK, 14.2, inside=(sx * 55.0, sy * 90.0))
        flat("plaster", sorted((sx * a, sx * b)), sorted((sy * 61.0, sy * 61.4)), 14.2)
        up("black", (sx * a, sy * 62.5), (sx * b, sy * 62.5), 0.0, 9.4)
        flat("woodLight", sorted((sx * a, sx * 62.0)), sorted((sy * 36.0, sy * 62.5)), 0.0)
        # The corner's column, its haunch out to the beam.
        up("plaster", (sx * 58.0, sy * 48.8), (sx * 62.0, sy * 48.8), 0.0, _SMI_TOP, m=2)
        up("plaster", (sx * 58.0, sy * 48.8), (sx * 58.0, sy * 54.0), 0.0, 34.3, m=2)
        up("plaster", (sx * 58.0, sy * 54.0), (sx * 61.0, sy * 54.0), 0.0, _SMI_TOP, m=2, inside=(sx * 58.0, sy * 80.0))
        for y, o in ((49.3, -sy), (51.3, sy)):
            out.append({"mat": "plaster", "pts": [(47 + sx * 58.0, 25 + sy * y, 28.5), (47 + sx * 58.0, 25 + sy * y, 34.3), (47 + sx * 53.0, 25 + sy * y, 34.3)], "out": (0, o, 0)})
        out.append({"mat": "plaster", "pts": [(47 + sx * 58.0, 25 + sy * 49.3, 28.5), (47 + sx * 58.0, 25 + sy * 51.3, 28.5), (47 + sx * 53.0, 25 + sy * 51.3, 34.3), (47 + sx * 53.0, 25 + sy * 49.3, 34.3)], "out": (-sx, 0, -1)})
    for sy in (-1, 1):
        # The long beam before the recess, dark panels at its two ends.
        up("plaster", (-58.0, sy * 49.3), (58.0, sy * 49.3), 34.3, _SMI_TOP, n=6)
        up("plaster", (-58.0, sy * 51.3), (58.0, sy * 51.3), 34.3, _SMI_TOP, n=12, inside=(0.0, sy * 90.0))
        for i in range(12):
            flat("plaster", (-58.0 + 116.0 * i / 12, -58.0 + 116.0 * (i + 1) / 12), sorted((sy * 49.3, sy * 51.3)), 34.3, -1)
        for sx in (-1, 1):
            for a, b in ((57.8, 51.2), (50.4, 49.3), (48.8, 48.1)):
                up("trim", (sx * a, sy * 49.2), (sx * b, sy * 49.2), 34.6, 41.6)
    # The recesses' back walls: windows along the far one's top.
    wins = []
    for a, b, n in ((-56.5, -42.6, 2), (-41.2, -12.3, 4), (-11.2, 12.2, 3), (13.4, 36.2, 3), (37.4, 56.5, 3)):
        wins += [(a + (b - a) * i / n + 0.12, a + (b - a) * (i + 1) / n - 0.12, 36.3, 39.6, "glowWhite") for i in range(n)]
    holed(lambda c, d: (c, -109.0 - d), -61.0, 61.0, 29.0, _SMI_TOP, wins, (0.0, 0.0), 0.5)
    up("plaster", (-61.0, 121.5), (61.0, 121.5), 35.7, _SMI_TOP, n=12)
    for w, sx in (("left", -1), ("right", 1)):
        x = _SMI_BACK[w]
        up("plaster", (sx * x, -52.5), (sx * x, 52.5), 25.2 + 1.4 * _SMI_UP[w] - 1.4, _SMI_TOP, n=5)
        # Under the ribbon board, and the cloths on the two parapets.
        up("plaster", (sx * 56.4, -28.0), (sx * 56.4, 28.0), 8.9, 12.4, n=2)
        for x1, z0, z1 in ((66.8, 16.6, 20.05), (77.0, 23.6, 27.2)):
            for a, b in ((-48.6, -38.8), (-35.0, -13.4), (-9.6, 9.6), (13.4, 35.0), (38.8, 48.6)):
                up("cream", (sx * x1, a), (sx * x1, b), z0, z1)
                up("plaster", (sx * (x1 + 0.3), a), (sx * (x1 + 0.3), b), z0, z1, inside=(sx * 95.0, 0.0))
                flat("cream", sorted((sx * x1, sx * (x1 + 0.3))), (a, b), z1)
    # The left end's wall, back under its rows; the ceiling over what is there.
    up("plaster", (-70.4, -28.0), (-70.4, 28.0), 0.0, 8.9, n=2)
    flat("suiteCeil", (-70.4, -56.4), (-28.0, 28.0), 8.9, -1)
    flat("woodLight", (-70.4, -62.0), (-28.0, 28.0), 0.0)
    # The right end's lounge.
    up("suiteWall", (75.0, -28.0), (75.0, 28.0), 0.0, 8.9, n=2)
    flat("suiteCeil", (56.4, 75.0), (-28.0, 28.0), 8.9, -1)
    flat("woodLight", (62.0, 75.0), (-28.0, 28.0), 0.0)
    for s_, x, mat in ((-1, 70.4, "plaster"), (1, 75.0, "suiteWall")):
        for sy in (-1, 1):
            up(mat, (s_ * 57.4, sy * 28.0), (s_ * x, sy * 28.0), 0.0, 8.9, inside=(s_ * 60.0, 0.0))
    return out


def _smi_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(47.0 + v for v in x)), "y": tuple(sorted(25.0 + v for v in y)), "z": z}
    out = [
        # The lounge's pillars, the counter along its left half, the wood along
        # its head.
        *(box("plaster", (60.0, 61.8), (y - 0.9, y + 0.9), (0.0, 8.9)) for y in (-6.0, 14.0)),
        box("trim", (58.6, 60.4), (-26.6, -7.4), (0.0, 3.1)),
        box("woodLight", (56.2, 57.2), (-28.0, 28.0), (8.5, 9.4)),
        # The cameras' platform over the far side.
        box("plaster", (-11.0, 12.0), (-109.0, -102.5), (30.8, 31.6)),
        # The white speakers under the ceiling.
        *(box("cream", (x - 1.2, x + 1.2), (y - 1.3, y + 1.3), (36.6, 41.4)) for x in (-27.0, 27.0) for y in (-24.0, 24.0)),
    ]
    for sx in (-1, 1):
        # The steps up through the parapets.
        for y in (-50.4, -36.9, -11.4, 11.4, 36.9, 50.4):
            out.append(box("concreteL", (sx * 65.4, sx * 67.0), (y - 1.7, y + 1.7), (11.0 if abs(y) > 36 else 14.6, 14.9 if abs(y) > 36 else 16.7)))
        for sy in (-1, 1):
            # The press's tables.
            out.append(box("trim", (sx * 58.4, sx * 60.4), (sy * 38.0, sy * 47.0), (13.2, 13.6)))
    return out


def _smi_blocks():
    out = []
    # The left end's pulled-out rows.
    for a, b in ((-30.0, -4.0), (2.0, 25.0)):
        a, b = max(a, -27.4), min(b, 27.4)
        out.append({"at": (47.0 - 62.6, 25.0 + (a + b) / 2), "face": 0, "w": b - a, "rows": 3, "pitch": 2.4, "z0": 0.9, "rise": 0.95, "kind": "bench", "seatW": 1.6, "mats": ("trim", "trim")})
    # The lounge's chairs.
    for a, b in ((-4.0, 12.4), (15.8, 27.0)):
        out.append({"at": (47.0 + 63.4, 25.0 + (a + b) / 2), "face": 180, "w": b - a, "rows": 2, "pitch": 3.0, "z0": 0.3, "rise": 0.6, "kind": "dark", "seatW": 1.9, "mats": ("riser", "riser")})
    return out


def _smi_words(pieces, x0, x1):
    # One line in more than one color: [(text, material), ...] from x0 to x1:
    # (text, material, middle, how wide) of each.
    wide = {"I": 0.5, " ": 0.45, "1": 0.7, "M": 1.25, "W": 1.4}
    ln = lambda t: sum(wide.get(c, 1.0) for c in t)
    whole = sum(ln(t) for t, _ in pieces)
    out, at = [], 0.0
    for t, mat in pieces:
        a = at + (ln(t) - ln(t.lstrip()))
        b = at + ln(t.rstrip())
        out.append((t.strip(), mat, x0 + (x1 - x0) * (a + b) / 2 / whole, (x1 - x0) * (b - a) / whole))
        at += ln(t)
    return out


def _smi_letters():
    out = []
    for t, mat, x, w in _smi_words([("RAISE HIGH ", "gold"), ("THE BUFF AND BLUE", "trim")], -42.6, 43.2):
        out.append({"text": t, "at": (47.0 + x, 25.0 - 49.3, 37.95), "facing": (0, 1), "w": w, "h": 3.9, "mat": mat, "bold": 0.05, "edge": ("trim", 0.02) if mat == "gold" else ("gold", 0.02)})
    for sx in (-1, 1):
        # (Read from the floor: its left is the far side at the right end, the
        # near one at the left.)
        for x, z, y0, y1, words in (
            (77.0, 25.4, -32.0, -16.4, [("HAIL TO ", "trim"), ("THE BUFF", "gold")]),
            (77.0, 25.4, -7.6, 7.6, [("FOUNDED IN 1821", "trim")]),
            (77.0, 25.4, 16.4, 32.0, [("HAIL TO ", "gold"), ("THE BLUE", "trim")]),
            (66.8, 18.3, -29.6, -18.8, [("RAISE HIGH", "trim")]),
            (66.8, 18.3, -6.2, 6.2, [("ONLY AT GW", "gold")]),
            (66.8, 18.3, 18.8, 29.6, [("RAISE HIGH", "trim")]),
        ):
            for t, mat, y, w in _smi_words(words, y0, y1):
                out.append({"text": t, "at": (47.0 + sx * x, 25.0 + sx * y, z), "facing": (-sx, 0), "w": w, "h": 1.5, "mat": mat, "bold": 0.05})
    return out


def _smith(own):
    return {
        **({"LETTERS": _smi_letters()} if own else {}),
        "SIDE_BACK": 11.0,
        "END_BACK": 15.0,
        "RC": 2.0,
        "FACETS": [(62.0, 36.0)],
        "WALL": "plain",
        "SEAT": "#1b2a4d",
        "SEAT_DARK": "#17181a",
        "TRIM": "#0e1f42",
        "GOLD": "#b89a68",
        "PLASTER": "#cfcdc8",
        "CREAM": "#e4e2dd",
        "PILASTER": "#cbc9c4",
        "CEIL": "#c9c7c1",
        "SLAB": "#838386",
        "TREAD": "#3c3d42",
        "RISER_L": "#4b4c51",
        "STEPS": "#77777a",
        "SUITE_WALL": "#8b8075",
        "STEEL": "#26272b",
        "WOOD_LIGHT": "#cda878",
        "FLOOR_RING": "woodLight",
        "HOUSE": 0.3,
        "ROOF": "closed",
        "ROOF_Z": _SMI_TOP,
        "CATWALK_Z": 33.0,
        "SPEAKERS": [],
        "CLOSED": {
            "across": [(0.0, _SMI_TOP), (200.0, _SMI_TOP)],
            "to": (99.4, 121.6),
            "houseUp": 0.1,
            "stems": {"every": 10.0, "w": 0.9, "deep": 2.3},
            "ducts": [
                (2.1, 40.9, [(-57.0, -44.6), (57.0, -44.6), (57.0, 38.0), (-57.0, 38.0), (-57.0, -44.6)]),
                *((2.3, 40.6, [(s * 57.0, -1.0), (s * 19.6, -1.0)]) for s in (-1, 1)),
                (2.3, 40.6, [(4.0, 13.6), (4.0, 38.0)]),
                *((2.1, 39.6, [(s * 80.0, -52.0), (s * 80.0, 52.0)]) for s in (-1, 1)),
            ],
            "pendants": (38.6, [(x, y) for x in (10.0, 30.0, 50.0) for y in (15.5, 28.0)]),
        },
        "LAMP_COLOR": (1.0, 0.98, 0.95),
        "WASHES": [
            # (In under the ends' rows; what the lamps and the white walls throw
            # up at the ceiling.)
            ((47.0 + 58.5, 25.0, 8.2), (47.0 + 70.0, 25.0, 2.5), (2.0, 50.0), 700.0),
            ((47.0 - 58.0, 25.0, 8.2), (47.0 - 70.0, 25.0, 3.0), (2.0, 50.0), 900.0),
            *(((47.0 + x, 25.0 + y, 34.0), (47.0 + x, 25.0 + y, 46.0), (44.0, 36.0), 6000.0) for x, y in ((0.0, 0.0), (-46.0, 0.0), (46.0, 0.0), (-78.0, 0.0), (78.0, 0.0), (-30.0, -78.0), (30.0, -78.0), (-30.0, 82.0), (30.0, 82.0))),
            # (On the long beams' faces.)
            *(((47.0 + x, 25.0 + sy * 30.0, 33.0), (47.0 + x, 25.0 + sy * 49.0, 39.5), (52.0, 2.0), 1700.0) for x in (-29.0, 29.0) for sy in (-1, 1)),
        ],
        "BANNERS_END": 47.0 + 50.0,
        "BANNERS_NEXT": 47.0 - 50.0,
        "BANNERS_END_Z": 43.4,
        "BANNERS_Z": 43.4,
        "BANNERS_LONG": 62.0,
        "BANNERS_BACK": 21.0,
        "DECKS": {
            "at": {"ribbon": 11.0, "ribbons": [(9.5, 9.5), (9.5, 12.5)], "upper": (38.9, 13.25), "top": (93.9, 35.7)},
            "bends": True,
            "aisleW": 3.2,
            "railMat": "black",
            "stepLights": False,
            "decks": _smi_decks(),
            "strips": [
                *_smi_strips(),
                *({"plan": _SMI_END, "span": ("end", _smi_e(27.4, 56.3), w), "mat": "ribbon", "pts": [(56.25 - _SMI_X, 9.5), (56.25 - _SMI_X, 12.4)]} for w in ("left", "right")),
            ],
            "panels": _smi_walls(own),
            "boxes": _smi_boxes(),
            "blocks": _smi_blocks(),
        },
    }


# (Grey: any school's of its size. Its own words, buff and blue: Team Info's.)
ARENAS["smith"] = {**_smith(False), "SEAT": NEUTRAL_SEAT, "TRIM": "#3b4049"}
ARENAS["school-FOG"] = _smith(True)


# GERSTEN PAVILION, Los Angeles (1981), Loyola Marymount's - and, in grey, what
# a school with some three to four thousand seats plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-24) off ten photos and TV pictures of 2021
# to 2025, their cameras solved together from the court's own lines: within a
# foot or so. Pictures: arenas/college/9-gym-gersten.
#   A white gym, its two end walls close behind the baskets, big shapes in one
# color painted over the left one and in another over the right one, a
# ribbon board along each; the building goes on far past the floor both ways,
# its middle not the court's. The far side seventeen rows on the floor, plank
# seats but for the ones by its middle, up to a white wall of offices with a
# window in it; the near side sixteen rows of chairs up to a walk, more
# bleachers folded up behind it. Sawtooth windows up under a flat roof of
# open steel trusses all one way (bowl.py GRID), two long round ducts through
# them; two screens back to back over center court (scoreboard.py STYLE slab).
_GER_X = (-12.0, 113.0)  # the end walls
_GER_Y = (-90.4, 145.2)  # the long ones
_GER_ROOF = 47.5
_GER_WALK = 16.4  # the near side's walk, the far side's ledge
_GER_FRONT = 7.0  # the far rows
_GER_RD, _GER_RISE, _GER_Z0 = 2.5, 0.78, 1.4
_GER_FAR = (-7.0, 108.0)
_GER_NEAR = (-7.0, 103.0)
_GER_AISLES = ((6.3, 4.2), (24.85, 4.3), (40.1, 4.0), (60.0, 4.0), (75.4, 4.2), (93.6, 4.0))
_GER_AISLES_N = ((3.5, 4.1), (33.15, 3.9), (61.65, 4.3), (91.5, 4.0))

# (An end's D: the path's ends are END_BACK out where its sides are SIDE_BACK.)
_GER_BACK = 19.0
_GER_RIB = {"left": 7.0 + (10.6 - _GER_BACK), "right": 7.0 + (111.7 - 94.0 - _GER_BACK)}


def _ger_x(x, *D):
    # A place along a side: so many feet from the left baseline.
    return {"fl": S(47.0 - x, *D), "nl": S(47.0 - x, *D), "fr": S(x - 47.0, *D), "nr": S(x - 47.0, *D)}


def _ger_far(a, b):
    return ("from", "fl", _ger_x(a), "fr", _ger_x(b))


def _ger_near(a, b):
    return ("from", "nr", _ger_x(b), "nl", _ger_x(a))


def _ger_gap(x, w, side):
    # (A gap so wide there.)
    return ("at", S(abs(x - 47.0)), w / 2, side + ("l" if x < 47.0 else "r"))


def _ger_at(x, side):
    # (In the one quarter it is in.)
    return {"at": _ger_x(x), "only": (side + ("l" if x < 47.0 else "r"),)}


def _ger_decks():
    # (The far rows: which have a chair - by the middle all of them, two
    # nearly at the front the rest of the way - and the bare floor behind the
    # first two.)
    chairs = [(_ger_far(42.0, 58.0), 0, 16, "dark")]
    for a, b, kind in ((*(_GER_FAR[0], 42.0), "lower"), (*(58.0, _GER_FAR[1]), "third")):
        chairs += [(_ger_far(a, b), 0, 1, "plank"), (_ger_far(a, b), 2, 2, "none"), (_ger_far(a, b), 3, 4, kind), (_ger_far(a, b), 5, 16, "plank")]
    far = {
        "span": _ger_far(*_GER_FAR), "front": _GER_FRONT, "rows": 17, "rd": _GER_RD, "z0": _GER_Z0, "rise": (_GER_RISE, 0.0), "wall": "black", "kind": "plank", "seatW": 1.65, "mats": ("woodLight", "concreteL", "concreteL"), "handrails": "loops",
        "ends": [(0.0, "black", 0.0)],
        "aisles": [{**_ger_at(x, "f"), "w": w} for x, w in _GER_AISLES],
        "kinds": chairs,
        # (The last section's first rows left out: a platform there.)
        "late": [(_ger_far(95.6, _GER_FAR[1]), 3)],
    }
    near = {
        "span": _ger_near(*_GER_NEAR), "front": 8.4, "rows": 16, "rd": 2.97, "z0": 0.5, "rise": (0.89, 0.0), "wall": "black", "kind": "dark", "seatW": 1.75, "mats": ("tread", "riserL", "concreteL"), "handrails": "loops", "on": _GER_WALK,
        "ends": [(0.0, "black", 0.0)],
        "aisles": [{**_ger_at(x, "n"), "w": w} for x, w in _GER_AISLES_N],
        "kinds": [(_ger_near(_GER_NEAR[0], 33.0), 0, 15, "lower"), (_ger_near(61.6, _GER_NEAR[1]), 0, 15, "third")],
    }
    return [far, near]


def _ger_strips():
    out = []
    gaps = [_ger_gap(x, w, "f") for x, w in _GER_AISLES]
    for r in (0, 1, *range(5, 17)):
        # The plank seats of a row: their front and their top.
        d, z = _GER_FRONT + _GER_RD * (r + 1), _GER_Z0 + _GER_RISE * r
        for a, b, mat in ((_GER_FAR[0], 40.1, "leather"), (60.0, 95.6 if r < 3 else _GER_FAR[1], "slats")):
            out.append({"span": _ger_far(a, b), "mat": mat, "step": 40.0, "pts": [(d - 1.15, z + 0.75), (d - 1.2, z + 1.4), (d - 0.05, z + 1.45)], "gaps": gaps})
    top = _GER_FRONT + 17 * _GER_RD
    ztop = _GER_Z0 + 16 * _GER_RISE
    nback = 8.4 + 16 * 2.97
    return out + [
        # Behind the far rows: the dark gap, the ledge the wall stands on.
        {"span": _ger_far(*_GER_X), "mat": "black", "step": 40.0, "pts": [(top, ztop), (top + 1.6, ztop), (top + 1.6, _GER_WALK - 0.9)]},
        {"span": _ger_far(*_GER_X), "mat": "cream", "step": 24.0, "pts": [(top + 0.9, _GER_WALK - 0.9), (top + 0.9, _GER_WALK), (52.0, _GER_WALK)]},
        # The near side's walk, the bleachers folded up behind it, the floor
        # over them.
        {"span": _ger_near(*_GER_X), "mat": "slab", "step": 24.0, "pts": [(nback, _GER_WALK), (61.0, _GER_WALK)]},
        {"span": _ger_near(*_GER_X), "mat": "black", "step": 40.0, "pts": [(61.02, _GER_WALK), (61.02, 17.3)]},
        {"span": _ger_near(6.8, 101.0), "mat": "riserL", "step": 24.0, "pts": [p for i in range(14) for p in ((61.0, 17.3 + i * 0.735), (61.22, 17.3 + i * 0.735 + 0.62))] + [(61.0, 27.6)], "gaps": [_ger_gap(x, 3.4, "n") for x in (20.6, 45.5, 61.0, 85.0)]},
        {"span": _ger_near(*_GER_X), "mat": "black", "step": 40.0, "pts": [(63.5, _GER_WALK), (63.5, 27.0)]},
        {"span": _ger_near(*_GER_X), "mat": "slab", "step": 24.0, "pts": [(61.3, 27.0), (95.2, 27.0)]},
        # (Its rail at the walk's edge, over the last row's heads.)
        {"span": _ger_near(*_GER_NEAR), "mat": "slab", "pts": [(nback + 0.3, _GER_WALK), (nback + 0.3, _GER_WALK + 0.02)], "rail": 3.2, "gaps": [_ger_gap(x, w, "n") for x, w in _GER_AISLES_N]},
        {"span": _ger_near(*_GER_X), "mat": "slab", "pts": [(62.0, 27.0), (62.0, 27.02)], "rail": 3.4},
        # The end walls' ribbon boards.
        *({"span": ("end", E(32.2), w), "mat": "ribbon", "pts": [(_GER_RIB[w], 11.65), (_GER_RIB[w], 14.75)]} for w in ("left", "right")),
    ]


def _ger_clip(poly, a, b):
    # What of a shape is between two lengths along the wall.
    for v, s in ((a, 1), (b, -1)):
        out = []
        for p, q in zip(poly, poly[1:] + poly[:1]):
            ip, iq = s * (p[0] - v) >= -1e-9, s * (q[0] - v) >= -1e-9
            if ip:
                out.append(p)
            if ip != iq:
                t = (v - p[0]) / (q[0] - p[0])
                out.append((v, p[1] + (q[1] - p[1]) * t))
        poly = [p for i, p in enumerate(out) if math.dist(p, out[i - 1]) > 1e-6]
        if len(poly) < 3:
            return []
    return poly


def _ger_inside(poly, y, z):
    hit = False
    for (y0, z0), (y1, z1) in zip(poly, poly[1:] + poly[:1]):
        if (z0 > z) != (z1 > z) and y < y0 + (y1 - y0) * (z - z0) / (z1 - z0):
            hit = not hit
    return hit


# What is painted on the end walls, in order, one over another: (material,
# [(y, z), ...]) - plaster is the white they are all of underneath.
_GER_PAINT = {
    "left": [
        ("trim", [(-7.7, 14.3), (-28.0, 37.0), (-28.0, 47.0), (89.5, 47.0), (89.5, 41.0), (82.0, 34.0), (76.0, 29.0), (68.0, 20.0), (60.4, 13.2), (-6.7, 13.2)]),
        ("trim", [(22.9, 13.2), (60.4, 13.2), (56.5, 9.7), (45.6, 0.0), (15.9, 0.0)]),
        ("trim", [(0.0, 11.5), (-3.5, 9.0), (-6.0, 11.5)]),
        ("plaster", [(16.9, 14.7), (9.4, 22.6), (1.5, 14.7)]),
        ("plaster", [(27.0, 14.8), (38.0, 25.5), (46.0, 33.4), (46.0, 31.4), (38.0, 23.5), (29.0, 14.8)]),
        ("plaster", [(4.4, 28.5), (-1.3, 34.4), (-5.0, 38.0), (-6.9, 38.0), (-2.4, 33.4), (3.4, 27.5)]),
        ("plaster", [(68.0, 34.0), (72.0, 38.0), (74.0, 38.0), (69.0, 33.0)]),
    ],
    "right": [
        ("boxFront", [(7.0, 14.0), (7.0, 17.0), (13.5, 21.5), (19.0, 21.5), (22.0, 17.5), (20.0, 14.0)]),
        ("boxFront", [(20.6, 14.0), (28.0, 21.5), (48.0, 21.5), (40.8, 14.0)]),
        ("boxFront", [(11.0, 0.0), (19.5, 12.5), (39.5, 12.5), (39.5, 10.5), (32.0, 3.0), (32.0, 0.0)]),
        ("boxFront", [(33.5, 4.0), (38.5, 10.0), (44.0, 4.0)]),
        ("boxFront", [(63.6, 0.0), (63.6, 8.5), (75.5, 21.0), (80.0, 21.0), (80.0, 0.0)]),
        ("boxFront", [(63.0, 17.0), (68.5, 21.0), (68.5, 17.0)]),
        ("boxFront", [(-8.8, 0.0), (-8.8, 8.5), (-20.7, 21.0), (-25.2, 21.0), (-25.2, 0.0)]),
        ("boxFront", [(-8.2, 17.0), (-13.7, 21.0), (-13.7, 17.0)]),
    ],
}


def _ger_panels():
    out = []
    X0, X1 = _GER_X
    Y0, Y1 = _GER_Y
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": pts, "out": o})

    def flat(mat, x0, x1, y0, y1, z, up=1):
        put(mat, [(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], (0, 0, up))

    pil = [21.2 + 12.4 * n for n in range(-9, 11)]
    for w, wall, s in (("left", X0, 1), ("right", X1, -1)):
        paint = _GER_PAINT[w]
        at = lambda off, y, z, wall=wall, s=s: (wall + s * off, y, z)
        for i, (a, b) in enumerate(zip(pil, pil[1:])):
            # Between two of its ribs: white, what is painted on it, a window
            # up under the roof whose foot goes up and down like a saw.
            for z0, z1 in ((0.0, _GER_WALK), (_GER_WALK, 32.0), (32.0, _GER_ROOF)):
                put("plaster", [at(0, a, z0), at(0, b, z0), at(0, b, z1), at(0, a, z1)], (s, 0, 0))
            for j, (mat, poly) in enumerate(paint):
                p = _ger_clip(poly, a, b)
                if p:
                    put(mat, [at(0.13 if mat != "plaster" else 0.26, y, z) for y, z in p], (s, 0, 0))
            lo, hi = (a, b) if round((a - 21.2) / 12.4) % 2 == 0 else (b, a)
            t = 1 if hi > lo else -1
            for m, off, e in (("black", 0.32, 0.0), ("pilaster", 0.45, 0.32)):
                q = lambda f, z: at(off, lo + t * f, z)
                put(m, [q(0.9 + e, 37.1 + e * 2.4), q(7.6, 43.7 + e), q(7.6, 46.3 - e), q(0.9 + e, 46.3 - e)], (s, 0, 0))
                put(m, [q(7.6, 43.7 + e), q(11.5 - e, 43.7 + e), q(11.5 - e, 46.3 - e), q(7.6, 46.3 - e)], (s, 0, 0))
        for y in pil:
            # A rib: its face and its sides, painted as the wall there is.
            color = lambda z: next((m for m, p in reversed(paint) if _ger_inside(p, y, z)), "plaster")
            zs = [0.0]
            while zs[-1] < _GER_ROOF - 1e-6:
                z = zs[-1]
                m = color(z + 0.25)
                e = z
                while e < _GER_ROOF - 1e-6 and color(e + 0.25) == m and e - z < 16.0:
                    e += 0.5
                e = min(e, _GER_ROOF)
                put(m, [at(1.1, y - 0.9, z), at(1.1, y + 0.9, z), at(1.1, y + 0.9, e), at(1.1, y - 0.9, e)], (s, 0, 0))
                for t in (-1, 1):
                    put(m, [at(0, y + 0.9 * t, z), at(1.1, y + 0.9 * t, z), at(1.1, y + 0.9 * t, e), at(0, y + 0.9 * t, e)], (0, t, 0))
                zs.append(e)
    # The long walls: the same ribs and windows.
    for wall, s in ((Y0, 1), (Y1, -1)):
        at = lambda off, x, z, wall=wall, s=s: (x, wall + s * off, z)
        xs = [X0 + 12.5 * i for i in range(11)]
        for i, (a, b) in enumerate(zip(xs, xs[1:])):
            put("plaster", [at(0, a, 26.0), at(0, b, 26.0), at(0, b, _GER_ROOF), at(0, a, _GER_ROOF)], (0, s, 0))
            lo, hi = (a, b) if i % 2 == 0 else (b, a)
            t = 1 if hi > lo else -1
            for m, off, e in (("black", 0.32, 0.0), ("pilaster", 0.45, 0.32)):
                q = lambda f, z: at(off, lo + t * f, z)
                put(m, [q(0.9 + e, 37.1 + e * 2.4), q(7.6, 43.7 + e), q(7.6, 46.3 - e), q(0.9 + e, 46.3 - e)], (0, s, 0))
                put(m, [q(7.6, 43.7 + e), q(11.5 - e, 43.7 + e), q(11.5 - e, 46.3 - e), q(7.6, 46.3 - e)], (0, s, 0))
    # The floor out to the walls: beside the far rows and the near ones, and
    # what is under them.
    for x0, x1, y0, y1 in ((X0, -7.0, -52.0, -7.0), (108.0, X1, -52.0, -7.0), (X0, -7.0, 57.0, 111.0), (103.0, X1, 57.0, 111.0)):
        flat("woodLight", x0, x1, y0, (y0 + y1) / 2, 0.0)
        flat("woodLight", x0, x1, (y0 + y1) / 2, y1, 0.0)
    # The doors in the end walls.
    X = {"left": (X0, 1), "right": (X1, -1)}

    def door(w, y0, y1, z0, z1, mat, frame="black", off=0.2):
        wall, s = X[w]
        for m, o, e in ((frame, off, 0.25), (mat, off + 0.13, 0.0)):
            put(m, [(wall + s * o, y0 - e, z0), (wall + s * o, y1 + e, z0), (wall + s * o, y1 + e, z1 + e), (wall + s * o, y0 - e, z1 + e)], (s, 0, 0))

    door("left", 26.2, 29.4, 0.0, 7.3, "trim")
    door("left", 29.9, 33.1, 0.0, 7.3, "trim")
    for y in (-2.0, 1.9, 7.4, 11.3):
        door("left", y, y + 3.5, 0.0, 7.3, "cream")
    door("right", 51.0, 54.5, 0.0, 7.2, "cream")
    door("right", 60.5, 63.5, 0.0, 7.2, "cream")
    door("right", -6.9, -3.6, 0.0, 7.2, "cream")
    door("right", 5.0, 8.4, 0.0, 7.2, "trim")
    door("left", 111.0, 119.0, _GER_WALK, 26.0, "black", "cream")
    return out + _ger_offices()


def _ger_offices():
    # The white wall over the far rows: a window along the middle of it, a dark
    # one, a blind down before a third; its left end cut in two colors and its
    # right end a walk, open.
    out = []
    y = -52.0
    top, foot = 32.3, _GER_WALK
    put = lambda mat, pts, o=(0, 1, 0): out.append({"mat": mat, "pts": pts, "out": o})
    face_ = lambda mat, x0, x1, z0, z1, off=0.0: put(mat, [(x0, y + off, z0), (x1, y + off, z0), (x1, y + off, z1), (x0, y + off, z1)])
    head, deep = 27.3, 2.4
    a, b = 16.3, 71.9
    for x0, x1, z0, z1 in ((-9.6, 3.0, foot, top), (3.0, a, foot, top), *((a + (b - a) * i / 4, a + (b - a) * (i + 1) / 4, head, top) for i in range(4)), (b, 85.2, foot, top), (85.2, 98.5, foot, top)):
        face_("cream", x0, x1, z0, z1)
    put("trim", [(-9.0, y + 0.13, 32.0), (1.2, y + 0.13, 22.8), (1.2, y + 0.13, 19.0), (-9.0, y + 0.13, 27.5)])
    put("boxFront", [(-9.0, y + 0.13, 26.6), (1.2, y + 0.13, 18.1), (3.0, y + 0.13, foot), (-9.0, y + 0.13, foot)])
    # The way in behind it: its floor is the ledge's, its sides, its head.
    yb = y - deep
    for x, s in ((a, 1), (b, -1)):
        put("wood", [(x, y, foot), (x, yb, foot), (x, yb, head), (x, y, head)], (s, 0, 0))
    put("wood", [(a, y, head), (b, y, head), (b, yb, head), (a, yb, head)], (0, 0, -1))
    put("cream", [(a, y, foot), (b, y, foot), (b, yb, foot), (a, yb, foot)], (0, 0, 1))
    back = lambda mat, x0, x1, z0, z1, off=0.0: put(mat, [(x0, yb + off, z0), (x1, yb + off, z0), (x1, yb + off, z1), (x0, yb + off, z1)])
    for x0, x1, mat in ((a, 18.0, "wood"), (18.0, 33.0, "panel"), (33.0, 34.6, "wood"), (34.6, 56.4, "glass"), (56.4, 58.2, "wood"), (58.2, b, "suiteWall")):
        back(mat, x0, x1, foot, head)
    # (What shows through the glass: the school's colors on the wall in there.)
    for x0, x1, z0, z1, mat in ((39.4, 43.4, foot + 0.4, 25.2, "boxFront"), (43.4, 49.6, 18.2, 24.0, "trim"), (50.4, 52.8, foot + 1.0, 22.4, "boxFront"), (53.6, 56.0, foot + 0.4, 25.6, "suiteWall")):
        back(mat, x0, x1, z0, z1, 0.13)
    for x0, x1, n, mat in ((18.0, 33.0, 6, "alum"), (34.6, 56.4, 6, "mullion"), (58.2, b, 4, "alum")):
        for i in range(n + 1):
            x = x0 + (x1 - x0) * i / n
            back(mat, x - 0.12, x + 0.12, foot, head, 0.26)
    for z0, z1 in ((foot, foot + 0.35), (head - 0.45, head)):
        back("wood", a, b, z0, z1, 0.39)
    # The flat top of the rooms, back to the building's own wall.
    for i in range(4):
        x0, x1 = -9.6 + 122.6 * i / 4, -9.6 + 122.6 * (i + 1) / 4
        put("cream", [(x0, y, top), (x1, y, top), (x1, _GER_Y[0], top), (x0, _GER_Y[0], top)], (0, 0, 1))
    # (On to the end wall, dark, behind its left end.)
    put("black", [(_GER_X[0], y - 0.4, foot), (-9.6, y - 0.4, foot), (-9.6, y - 0.4, top), (_GER_X[0], y - 0.4, top)])
    # The left end's wood edge; the walk at the right end, its wood soffit.
    put("tanEdge", [(-9.1, y + 0.13, foot), (-10.4, y + 0.13, foot), (-10.4, y + 0.13, top), (-9.1, y + 0.13, top)])
    put("black", [(98.5, y - 9.0, foot), (113.0, y - 9.0, foot), (113.0, y - 9.0, 27.0), (98.5, y - 9.0, 27.0)])
    put("slab", [(98.5, y, foot), (113.0, y, foot), (113.0, y - 9.0, foot), (98.5, y - 9.0, foot)], (0, 0, 1))
    put("cream", [(98.5, y, foot), (98.5, y - 9.0, foot), (98.5, y - 9.0, 27.0), (98.5, y, 27.0)], (1, 0, 0))
    put("wood", [(98.5, y, 27.0), (113.0, y, 27.0), (113.0, y - 9.0, 27.0), (98.5, y - 9.0, 27.0)], (0, 0, -1))
    put("wood", [(98.5, y, 27.0), (113.0, y, 27.0), (113.0, y, top), (98.5, y, top)])
    return out


def _ger_cables():
    # The black rails down the far rows' two ends, and before the platform at
    # the right one: bars, one a row.
    out = []
    pipe = lambda *line: out.append({"mat": "black", "line": list(line), "r": 0.07})
    n = 17
    for x, r0 in ((_GER_FAR[0] + 0.15, 0), (_GER_FAR[1] - 0.15, 3)):
        at = lambda r, h: (x, -_GER_FRONT - _GER_RD * r, _GER_Z0 + _GER_RISE * r + h)
        for h in (0.5, 3.3):
            pipe(at(r0, h), at(n, h))
        for r in range(r0, n + 1):
            pipe(at(r, 0.5), at(r, 3.3))
    for h in (0.3, 3.2):
        pipe((95.8, -8.1, 3.4 + h), (108.0, -8.1, 3.4 + h))
        pipe((95.8, -8.1, 3.4 + h), (95.8, -14.0, 3.4 + h))
    for i in range(9):
        pipe((95.8 + 12.2 * i / 8, -8.1, 3.4), (95.8 + 12.2 * i / 8, -8.1, 6.6))
    return out


def _ger_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(x)), "y": tuple(sorted(y)), "z": z}
    X0, X1 = _GER_X
    out = [
        # The cases behind the ribbon boards.
        box("black", (X0, -10.75), (-7.6, 57.6), (11.4, 15.0)),
        box("black", (111.85, X1), (-7.6, 57.6), (11.4, 15.0)),
        # The platform before the last section, its front rail's foot.
        box("black", (96.0, 108.0), (-14.0, -8.0), (0.0, 3.4)),
    ]
    # The number of each section over its rows.
    for x, mat in ((-2.0, "trim"), (14.5, "trim"), (32.5, "trim"), (50.0, "black"), (67.7, "boxFront"), (84.5, "boxFront"), (101.5, "boxFront")):
        out.append(box(mat, (x - 0.8, x + 0.8), (-50.4, -50.25), (15.75, 16.7)))
    # The air's long white cases along the right wall, dark grilles in them.
    for a, b in ((-41.0, -11.0), (-2.9, 23.6), (26.9, 55.6), (66.0, 96.0)):
        out.append(box("plaster", (110.0, X1 + 0.3), (a, b), (21.7, 25.0)))
        n = 3
        for i in range(n):
            m = a + (b - a) * (i + 0.5) / n
            out.append(box("black", (109.9, 110.0), (m - 2.0, m + 2.0), (23.4, 24.3)))
    return out


def _ger_letters():
    out = [{"text": n, "at": (x, -50.5, 16.22), "facing": (0, 1), "w": 1.05, "h": 0.55, "mat": "cream", "bold": 0.03} for n, x in (("107", -2.0), ("106", 14.5), ("105", 32.5), ("104", 50.0), ("103", 67.7), ("102", 84.5), ("101", 101.5))]
    for y in (74.5, -21.8):
        out.append({"text": "LIONS", "at": (_GER_X[1] - 1.0, y, 13.4), "facing": (-1, 0), "w": 7.8, "h": 2.4, "mat": "cream", "bold": 0.08})
    return out


def _gersten(own):
    return {
        **({"LETTERS": _ger_letters(), "GREEN": "#143f86"} if own else {}),
        "SIDE_BACK": 7.0,
        "END_BACK": _GER_BACK,
        "RC": 0.1,
        "WALL": "plain",
        "SEAT": "#8e1226",
        "SEAT_DARK": "#2b2c30",
        "SEAT_THIRD": "#155a9e",
        "LEATHER": "#9c1a2c",
        "SLATS": "#2368ab",
        "TRIM": "#8c1022",
        "BOX_FRONT": "#1557a0",
        "PLASTER": "#d6d4ce",
        "CREAM": "#e6e5e1",
        "PILASTER": "#3a3d42",
        "PANEL": "#cfc7b4",
        "SLAB": "#8f8e8a",
        "TREAD": "#55565a",
        "RISER_L": "#3d3e42",
        "STEPS": "#8d8f92",
        "CEIL": "#bdb6a4",
        "STEEL": "#d0cbbd",
        "COLUMN": "#4c4d50",
        "SUITE_WALL": "#cfc6bb",
        "WOOD": "#c2a06a",
        "WOOD_LIGHT": "#d2ab74",
        "TAN_EDGE": "#b99a62",
        "FLOOR_RING": "woodLight",
        "HOUSE": 0.3,
        "ROOF": "grid",
        "ROOF_Z": _GER_ROOF,
        "CATWALK_Z": 36.0,
        "GRID": {
            "mid": (3.5, 2.4), "x": (), "y": tuple(6.2 + 12.4 * i for i in range(9)), "out": (62.5, 117.6), "foot": 41.6, "top": 45.9, "bars": 11.4,
            "chord": (0.7, 0.6), "web": (0.32, 0.32), "webMat": "steel", "lampZ": 40.7, "lamps": (),
            "lampsAt": [(x - 47.0, y - 25.0) for x in (15.0, 33.6, 52.2, 70.8, 89.4) for y in (-57.0, -38.4, -19.8, -1.2, 17.4, 36.0, 54.6, 73.2, 91.8, 110.4)],
            "tubes": [((-57.0, y - 25.0), (64.0, y - 25.0), 37.0, 1.35) for y in (-1.0, 50.0)],
            "arrays": [(x, y, 34.0, 24.8, 4.6, 2.6) for x in (-34.0, 34.0) for y in (-26.0, 24.4)],
        },
        "LAMP_COLOR": (1.0, 0.98, 0.95),
        # (What the lamps throw up at the roof.)
        "WASHES": [((47.0 + x, 25.0 + y, 38.0), (47.0 + x, 25.0 + y, 47.0), (40.0, 40.0), 7000) for x in (-38.0, 38.0) for y in (-88.0, -44.0, 0.0, 44.0, 92.0)]
        # (And at the end walls, over the heads by the baskets.)
        + [((47.0 + s * 28.0, 25.0, 38.0), (_GER_X[0] if s < 0 else _GER_X[1], 25.0, 26.0), (6.0, 90.0), 9000) for s in (-1, 1)],
        # (Over the wall behind the far rows, as its own.)
        "BANNERS_BACK": 49.0,
        "BANNERS_Z": 40.5,
        "DECKS": {
            "at": {"ribbon": 26.5, "ribbons": [(11.65, 11.65), (11.65, 14.75)], "upper": (55.9, _GER_WALK), "top": (61.0, 17.3)},
            "bends": True,
            "aisleW": 4.1,
            "railMat": "black",
            "stepLights": False,
            "decks": _ger_decks(),
            "strips": _ger_strips(),
            "panels": _ger_panels() + (own_art("WCH") if own else []),
            "boxes": _ger_boxes(),
            "cables": _ger_cables(),
            # (The bleachers pulled out of the right wall.)
            "blocks": [{"at": (101.6, 39.75), "face": 180.0, "w": 24.5, "rows": 5, "pitch": 2.0, "z0": 0.9, "rise": 0.75, "kind": "bench", "seatW": 1.6, "mats": ("woodLight", "black")}],
        },
    }


# (Grey: any school's of its size. Its own words, crimson and blue: Team
# Info's.)
_GER_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#26282c", "SEAT_THIRD": "#565a62", "LEATHER": "#4a4d55", "SLATS": "#62666e", "TRIM": "#3b4049", "BOX_FRONT": "#5a6069"}
ARENAS["gersten"] = {**_gersten(False), **_GER_GREY}
ARENAS["school-WCH"] = _gersten(True)


# LEVIEN GYMNASIUM, New York (1974), Columbia's - and, in grey, what a school
# with some two to three thousand seats plays in (bowlData.ts COLLEGE_BOWLS).
# Measured (2026-12-24) off eight photos and TV pictures of 2003 to 2026, their
# cameras solved together from the court's own lines: within a foot or so.
# Pictures: arenas/college/9-gym-levien.
#   A low flat ceiling of white tiles over all of it, lamps let into it in
# pairs, a divider curtain rolled up under it along either side of the floor.
# The two sides alike: twenty-one rows of benches on the floor in five blocks
# between four stepped aisles, up to a walk with signs along its rail and
# windows behind it; the near side's lower rows chairs. White end walls close
# behind the baskets, padded along their feet, doors in half of each, and over
# them a deep dark beam from one side's stands to the other's.
_LEV_X = (-12.4, 106.4)  # the end walls
_LEV_DOORS = 0.7  # (how far back the halves with the doors are)
_LEV_SPLIT = {"left": 14.6, "right": 12.1}
_LEV_Y = (-66.0, 116.0)
_LEV_TOP = 27.0
_LEV_BEAM = {"left": -2.3, "right": 96.7}
_LEV_FOOT = 22.25  # the beams', and the soffit behind them
_LEV_RD, _LEV_RISE, _LEV_Z0, _LEV_ROWS = 2.06, 0.917, 1.78, 21
_LEV_FRONT = {"f": 14.4, "n": 13.0}
_LEV_ENDS = {"f": (-9.3, 103.7), "n": (-3.6, 104.0)}
_LEV_AISLES = ((5.4, 4.6), (32.2, 4.6), (62.4, 4.5), (89.9, 4.9))
_LEV_WALK = 21.0
_LEV_SIGNS = 59.8  # (how far out the signs over the top rows are)


def _lev_run(side, a, b):
    return (_ger_far if side == "f" else _ger_near)(a, b)


def _lev_decks():
    out = []
    for side in "fn":
        run = lambda a, b, side=side: _lev_run(side, a, b)
        out.append({
            "span": run(*_LEV_ENDS[side]), "front": _LEV_FRONT[side], "rows": _LEV_ROWS, "rd": _LEV_RD, "z0": _LEV_Z0, "rise": (_LEV_RISE, 0.0), "wall": "black", "kind": "plank", "seatW": 1.55,
            "mats": ("tread", "black", "concreteL"), "stepFace": "black", "handrails": "loops", "on": _LEV_WALK, "rail": 3.0, "railMat": "black",
            "ends": [(0.0, "black", 0.0)],
            "aisles": [{**_ger_at(x, side), "w": w} for x, w in _LEV_AISLES],
            # (The near side's three middle blocks: chairs down low.)
            "kinds": [(run(5.4, 89.9), 0, 5, "dark")] if side == "n" else [],
        })
    return out


def _lev_strips():
    out = []
    for side in "fn":
        gaps = [_ger_gap(x, w, side) for x, w in _LEV_AISLES]
        front, (a, b) = _LEV_FRONT[side], _LEV_ENDS[side]
        for r in range(_LEV_ROWS):
            # The benches of a row: their front and their top.
            d, z = front + _LEV_RD * (r + 1), _LEV_Z0 + _LEV_RISE * r
            for x0, x1 in ((a, 5.4), (89.9, b)) if side == "n" and r < 6 else ((a, b),):
                out.append({"span": _lev_run(side, x0, x1), "mat": "leather", "step": 40.0, "pts": [(d - 1.15, z + 0.62), (d - 1.2, z + 1.4), (d - 0.05, z + 1.45)], "gaps": gaps})
        top = front + _LEV_ROWS * _LEV_RD
        out += [
            # Behind them: the walk, up a step; the wall under its windows.
            {"span": _lev_run(side, *_LEV_X), "mat": "slab", "step": 24.0, "pts": [(top, _LEV_WALK - 0.92), (top, _LEV_WALK), (66.0, _LEV_WALK)]},
            {"span": _lev_run(side, *_LEV_X), "mat": "plaster", "step": 24.0, "pts": [(66.0, _LEV_WALK), (66.0, 21.9)]},
        ]
    return out


def _lev_panels():
    out = []
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": pts, "out": o})

    def flat(mat, x0, x1, y0, y1, z, up=1):
        put(mat, [(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], (0, 0, up))

    cut = lambda a, b, n: [(a + (b - a) * i / n, a + (b - a) * (i + 1) / n) for i in range(n)]
    for w, s in (("left", 1), ("right", -1)):
        X, split, beam = _LEV_X[s < 0], _LEV_SPLIT[w], _LEV_BEAM[w]
        # (The half with the doors toward the near side at the left, toward the
        # far side at the right.)
        doors = lambda y, split=split, s=s: (y - split) * s > 0
        x_at = lambda y, s=s, X=X: X - s * (_LEV_DOORS if doors(y) else 0.0)

        def wall(mat, y0, y1, z0, z1, off=0.0, s=s):
            x = x_at((y0 + y1) / 2) + s * off
            put(mat, [(x, y0, z0), (x, y1, z0), (x, y1, z1), (x, y0, z1)], (s, 0, 0))

        # Padded along its foot, by the stands' ends dark; white over that, up
        # to the beam's soffit, and past the beam's ends to the ceiling.
        far, near = (-8.0, 60.0) if w == "left" else (-8.0, 58.0)
        ys = sorted({_LEV_Y[0], -49.0, -39.0, -24.0, far, 3.0, split, 25.0, 36.0, 47.0, near, 74.0, 89.0, 99.0, _LEV_Y[1]})
        for a, b in zip(ys, ys[1:]):
            m = (a + b) / 2
            wall("boxFront" if far < m < near else "pilaster", a, b, 0.0, 6.5)
            x = x_at(m)
            top = lambda y: _LEV_FOOT + (_LEV_TOP - _LEV_FOOT) * min(1.0, max(0.0, (abs(y - 25.0) - 64.0) / 10.0))
            put("plaster", [(x, a, 6.5), (x, b, 6.5), (x, b, 14.5), (x, a, 14.5)], (s, 0, 0))
            put("plaster", [(x, a, 14.5), (x, b, 14.5), (x, b, top(b)), (x, a, top(a))], (s, 0, 0))
        # Where its two halves meet.
        o = 1 if w == "left" else -1
        for mat, z0, z1 in (("boxFront", 0.0, 6.5), ("plaster", 6.5, 14.5), ("plaster", 14.5, _LEV_FOOT)):
            put(mat, [(X, split, z0), (X - s * _LEV_DOORS, split, z0), (X - s * _LEV_DOORS, split, z1), (X, split, z1)], (0, o, 0))
        # The beam: its face cut off aslant at its two ends, the soffit behind.
        for a, b in cut(-39.0, 89.0, 8):
            put("trim", [(beam, a, _LEV_FOOT), (beam, b, _LEV_FOOT), (beam, b, _LEV_TOP), (beam, a, _LEV_TOP)], (s, 0, 0))
            flat("plaster", *sorted((beam, X - s * _LEV_DOORS)), a, b, _LEV_FOOT, -1)
        for y, e in ((-39.0, -1), (89.0, 1)):
            put("trim", [(beam, y, _LEV_FOOT), (beam, y + 10.0 * e, _LEV_TOP), (beam, y, _LEV_TOP)], (s, 0, 0))
            put("plaster", [(beam, y, _LEV_FOOT), (X, y, _LEV_FOOT), (X, y + 10.0 * e, _LEV_TOP), (beam, y + 10.0 * e, _LEV_TOP)], (0, e, -1))
        # The doors, in two bays under their own heads: each a pair of leaves.
        bays = ((14.6, 32.2, 7.9), (34.5, 52.1, 7.9)) if w == "left" else ((-6.5, 12.1, 8.3),)
        for y0, y1, z in bays:
            wall("boxFront", y0, y1, 6.5, z, 0.13)
            n = 4 if w == "left" else 4
            for i, (a, b) in enumerate(cut(y0, y1, n)):
                if w == "left" and i == 0 and y0 < 20.0:
                    # (The way out to the hall, open.)
                    wall("concourse", a + 0.4, b - 0.3, 0.0, 7.2, 0.13)
                    continue
                wall("black", a + 0.25, b - 0.25, 0.0, 7.2, 0.13)
                m = (a + b) / 2
                for p, q in ((a + 0.35, m - 0.05), (m + 0.05, b - 0.35)):
                    wall("trim", p, q, 0.05, 7.1, 0.26)
        # (Lit signs over them.)
        for y in (23.2, 41.0) if w == "left" else (3.0,):
            wall("plaster", y - 0.75, y + 0.75, 8.6, 9.5, 0.2)
            wall("exitSign", y - 0.65, y + 0.65, 8.7, 9.4, 0.33)
    # The left wall's windows, dark, blue round them.
    for y0, y1, z0, z1, n in ((20.4, 25.5, 15.4, 20.4, 2), (35.6, 50.0, 15.6, 20.4, 4)):
        X = _LEV_X[0] - _LEV_DOORS
        for mat, off, e in (("trim", 0.13, 0.35), ("black", 0.26, 0.0)):
            put(mat, [(X + off, y0 - e, z0 - e), (X + off, y1 + e, z0 - e), (X + off, y1 + e, z1 + e), (X + off, y0 - e, z1 + e)], (1, 0, 0))
        for i in range(1, n):
            y = y0 + (y1 - y0) * i / n
            put("mullion", [(X + 0.39, y - 0.1, z0), (X + 0.39, y + 0.1, z0), (X + 0.39, y + 0.1, z1), (X + 0.39, y - 0.1, z1)], (1, 0, 0))
    # The pictures of the city by the stands' ends: here one dark shade.
    for x, o, pts in (
        (_LEV_X[0] + 0.13, 1, [(-10.6, 9.8), (-18.6, 9.8), (-41.5, 21.7), (-10.6, 21.7)]),
        (_LEV_X[1] + _LEV_DOORS - 0.13, -1, [(-13.9, 10.0), (-24.2, 10.0), (-47.9, 20.4), (-47.9, 21.9), (-13.9, 21.9)]),
        (_LEV_X[1] - 0.13, -1, [(60.0, 9.8), (66.0, 9.8), (84.0, 20.2), (84.0, 21.6), (60.0, 21.6)]),
    ):
        put("boxFront", [(x, y, z) for y, z in pts], (o, 0, 0))
    # The long walls: windows all along over the walk, posts between them.
    for y, s in ((_LEV_Y[0], 1), (_LEV_Y[1], -1)):
        up = lambda mat, x0, x1, z0, z1, off: put(mat, [(x0, y + s * off, z0), (x1, y + s * off, z0), (x1, y + s * off, z1), (x0, y + s * off, z1)], (0, s, 0))
        bays = cut(_LEV_X[0], _LEV_X[1], 8)
        for a, b in bays:
            up("panel", a, b, 21.9, _LEV_TOP, 0.0)
            up("tread", a - 0.7, a + 0.7, 21.9, _LEV_TOP, 0.26)
            for i in range(1, 4):
                x = a + (b - a) * i / 4
                up("plaster", x - 0.12, x + 0.12, 21.9, _LEV_TOP, 0.13)
        up("tread", bays[-1][1] - 0.7, bays[-1][1], 21.9, _LEV_TOP, 0.26)
    # The floor: grey between the apron and the rows, and in the corners.
    for y0, y1 in ((-14.4, -6.6), (57.6, 63.0)):
        for a, b in cut(_LEV_X[0], _LEV_X[1], 6):
            flat("slab", a, b, y0, y1, 0.06)
    for x0, x1, y0, y1 in ((_LEV_X[0], -9.3, -58.0, -14.4), (103.7, _LEV_X[1] + 0.7, -58.0, -14.4), (_LEV_X[0] - 0.7, -3.6, 63.0, 84.0), (104.0, _LEV_X[1], 63.0, 107.0)):
        flat("slab", x0, x1, y0, (y0 + y1) / 2, 0.06)
        flat("slab", x0, x1, (y0 + y1) / 2, y1, 0.06)
    # The ceiling's dark grilles.
    for y in (-32.0, -3.0, 26.0, 55.0, 84.0):
        for x in (11.0, 29.2, 47.2, 65.2, 83.4):
            flat("black", x - 1.7, x + 1.7, y - 0.65, y + 0.65, _LEV_TOP - 0.06, -1)
    # The curtains rolled up along both sides, on their rods: folds of pale
    # cloth, their dark hem at the foot of them.
    n = 24
    for s in (-1, 1):
        y_at = lambda v, s=s: 25.0 + s * v
        line = lambda x, i: [(27.6, 26.15), (28.4, 24.95 + 0.25 * math.sin(x * 0.31)), (30.2, 24.0 + 0.28 * math.sin(x * 0.23 + 1.0)), (32.4, 23.62 + 0.22 * math.sin(x * 0.29)), (32.75, 23.72 + 0.22 * math.sin(x * 0.29)), (33.4, 24.4 + 0.2 * math.sin(x * 0.37)), (33.6, 26.6)][i]
        xs = [1.0 + 92.0 * i / n for i in range(n + 1)]
        for a, b in zip(xs, xs[1:]):
            for i in range(6):
                (p0, z0), (p1, z1), (q1, w1), (q0, w0) = line(a, i), line(a, i + 1), line(b, i + 1), line(b, i)
                m = "suiteWall" if i == 3 else "cream"
                put(m, [(a, y_at(p0), z0), (a, y_at(p1), z1), (b, y_at(q1), w1), (b, y_at(q0), w0)], (0, -s if i < 2 else s if i > 4 else 0, -1 if i < 5 else 0))
        for x, o in ((1.0, -1), (93.0, 1)):
            put("cream", [(x, y_at(line(x, i)[0]), line(x, i)[1]) for i in range(7)], (o, 0, 0))
    # The platform by the near stands' left end: its front over a door, the
    # wall up along the rows beside it.
    x0, x1, y = _LEV_X[0] - _LEV_DOORS, _LEV_ENDS["n"][0], 84.0
    front = lambda mat, a, b, z0, z1, off=0.0: put(mat, [(a, y - off, z0), (b, y - off, z0), (b, y - off, z1), (a, y - off, z1)], (0, -1, 0))
    front("boxFront", x0, x1, 0.0, 6.5)
    front("plaster", x0, x1, 6.5, 9.9)
    front("black", x0 + 1.0, x0 + 5.2, 0.0, 6.5, 0.13)
    flat("slab", x0, x1, y, 87.4, 9.9)
    put("plaster", [(x1 - 0.13, y, 9.9), (x1 - 0.13, 106.3, 20.4), (x1 - 0.13, 106.3, 21.6), (x1 - 0.13, y, 11.1)], (-1, 0, 0))
    put("plaster", [(x1 + 0.13, y, 9.0), (x1 + 0.13, 106.3, 19.9), (x1 + 0.13, 106.3, 21.6), (x1 + 0.13, y, 11.1)], (1, 0, 0))
    put("plaster", [(x1 - 0.13, y, 11.1), (x1 + 0.13, y, 11.1), (x1 + 0.13, 106.3, 21.6), (x1 - 0.13, 106.3, 21.6)], (0, -0.4, 1))
    return out


def _lev_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(x)), "y": tuple(sorted(y)), "z": z}
    out = []
    # The signs along the walks' rails, one over each block of rows.
    for side in "fn":
        a, b = _LEV_ENDS[side]
        ends = [a, *(x + o * w / 2 for x, w in _LEV_AISLES for o in (-1, 1)), b]
        y0, y1 = (50.0 + _LEV_SIGNS, 50.3 + _LEV_SIGNS) if side == "n" else (-0.3 - _LEV_SIGNS, -_LEV_SIGNS)
        for x0, x1 in zip(ends[::2], ends[1::2]):
            out.append(box("boxFront", (x0 + 0.3, x1 - 0.3), (y0, y1), (22.55, 25.5)))
            for x in (x0 + 1.2, x1 - 1.2):
                out.append(box("steel", (x - 0.08, x + 0.08), (y0 + 0.07, y1 - 0.07), (_LEV_WALK, 22.55)))
    # What hangs from the ceiling: the two big speakers, the two small ones.
    for x, y, h, z0, z1 in ((46.8, 60.3, 1.3, 22.7, 25.2), (78.0, 66.0, 1.3, 22.7, 25.2)):
        out.append(box("concreteL", (x - h, x + h), (y - 1.0, y + 1.0), (z0, z1)))
    for x, y in ((17.5, 0.4), (76.9, -1.0)):
        out.append(box("plaster", (x - 0.45, x + 0.45), (y - 0.45, y + 0.45), (23.1, 24.7)))
    return out


def _lev_cables():
    out = []
    pipe = lambda mat, r, *line: out.append({"mat": mat, "line": list(line), "r": r})
    # The hoops down the stands' outer ends, one a row.
    for side, x in (("f", _LEV_ENDS["f"][0] + 0.12), ("f", _LEV_ENDS["f"][1] - 0.12), ("n", _LEV_ENDS["n"][1] - 0.12)):
        at = lambda d, z, side=side, x=x: (x, -d if side == "f" else 50.0 + d, z)
        for r in range(_LEV_ROWS):
            d, z = _LEV_FRONT[side] + _LEV_RD * r, _LEV_Z0 + _LEV_RISE * r
            hoop = [(d + 0.15, z), (d + 0.15, z + 3.6), (d + 1.9, z + 3.6), (d + 1.9, z + 0.9)]
            for p, q in zip(hoop, hoop[1:]):
                pipe("black", 0.065, at(*p), at(*q))
            pipe("black", 0.04, at(d + 0.73, z), at(d + 0.73, z + 3.6))
            pipe("black", 0.04, at(d + 1.31, z), at(d + 1.31, z + 3.6))
    # The white gates at the aisles' heads.
    for side in "fn":
        y = 50.15 + _LEV_SIGNS if side == "n" else -0.15 - _LEV_SIGNS
        for x, w in _LEV_AISLES:
            for z in (21.3, 24.4):
                pipe("plaster", 0.06, (x - w / 2, y, z), (x + w / 2, y, z))
            for i in range(7):
                a = x - w / 2 + w * i / 6
                pipe("plaster", 0.045, (a, y, 21.3), (a, y, 24.4))
    # The curtains' rods, what they and the speakers hang by.
    for y in (-2.6, 52.6):
        pipe("steel", 0.09, (0.0, y, 26.2), (94.0, y, 26.2))
        for i in range(8):
            pipe("steel", 0.06, (3.0 + 12.57 * i, y, 26.2), (3.0 + 12.57 * i, y, _LEV_TOP))
    for x, y, z in ((46.8, 60.3, 25.2), (78.0, 66.0, 25.2), (17.5, 0.4, 24.7), (76.9, -1.0, 24.7)):
        pipe("steel", 0.04, (x, y, z), (x, y, _LEV_TOP))
    # What the baskets hang by (bowlData.ts "hung"): a mast back up from behind
    # each board to the ceiling, a brace from it up over the floor, a thinner
    # one either side of it up to a bar across, all white.
    for at in (lambda d, y, z: (d, y, z), lambda d, y, z: (94.0 - d, y, z)):
        for o in (-0.36, 0.36):
            pipe("plaster", 0.3, at(3.45, 25.0 + o, 9.6), at(0.0, 25.0 + o, 26.6))
        pipe("plaster", 0.17, at(2.5, 25.0, 14.6), at(11.6, 25.0, 26.6))
        pipe("plaster", 0.1, at(0.0, 19.4, 26.1), at(0.0, 30.6, 26.1))
        for s in (-1, 1):
            pipe("plaster", 0.1, at(2.6, 25.0 + s * 1.7, 14.2), at(0.0, 25.0 + s * 5.0, 26.1))
            pipe("plaster", 0.07, at(1.6, 25.0 + s * 2.9, 18.6), at(1.0, 25.0, 21.7), at(0.1, 25.0 + s * 4.8, 25.6))
            pipe("plaster", 0.08, at(0.0, 25.0 + s * 5.6, 26.1), at(0.0, 25.0 + s * 5.6, _LEV_TOP))
        pipe("plaster", 0.07, at(3.3, 23.2, 13.6), at(2.6, 23.3, 14.2), at(2.6, 26.7, 14.2), at(3.3, 26.8, 13.6))
    # The rail up along the platform by the near rows, and across its front.
    x0, x1 = _LEV_X[0] - _LEV_DOORS, _LEV_ENDS["n"][0]
    pipe("steel", 0.09, (x1, 84.0, 13.0), (x1, 106.3, 23.8))
    pipe("steel", 0.05, (x1, 84.0, 12.1), (x1, 106.3, 22.8))
    for i in range(6):
        t = i / 5
        pipe("steel", 0.06, (x1, 84.0 + 22.3 * t, 11.1 + 10.5 * t), (x1, 84.0 + 22.3 * t, 13.0 + 10.8 * t))
    for z in (10.3, 12.9):
        pipe("steel", 0.07, (x0, 84.0, z), (x1, 84.0, z))
    for i in range(13):
        x = x0 + (x1 - x0) * i / 12
        pipe("steel", 0.04, (x, 84.0, 9.9), (x, 84.0, 12.9))
    return out


# (Where the lamps are: in pairs, aslant one way over one half of the floor and
# the other way over the other.)
_LEV_LAMPS = [
    ((x - 0.95, y - o * 1.1), (x + 0.95, y + o * 1.1))
    for x in (2.0, 20.0, 38.0, 56.0, 74.0, 92.0)
    for y, o in ((-53.5, 1), (-39.0, 1), (-24.4, 1), (-9.8, 1), (4.7, 1), (19.2, 1), (32.4, -1), (47.7, -1), (62.4, -1), (77.0, -1), (91.6, -1), (106.0, -1))
]


def _levien(own):
    return {
        # (Its art's: the lighter blues of its words, its lion and the city.)
        **({"GOLD": "#7fa6d6", "GREEN": "#2b5687", "SLATS": "#5682ad"} if own else {}),
        "WALLED": _LEV_X,
        "SIDE_BACK": 13.0,
        "END_BACK": 12.4,
        "RC": 0.1,
        "WALL": "plain",
        "SEAT": "#1c2a4c",
        "SEAT_DARK": "#1c2a4c",
        "LEATHER": "#5f97d2",
        "TRIM": "#23437f",
        "BOX_FRONT": "#1f3a6e",
        "SUITE_WALL": "#1b2438",
        "PLASTER": "#d9d5cd",
        "CREAM": "#c9bfa9",
        "PILASTER": "#4b4f56",
        "PANEL": "#cfdbe6",
        "SLAB": "#8d8f93",
        "TREAD": "#3d3e42",
        "STEPS": "#54565b",
        "CEIL": "#dcd4c4",
        "STEEL": "#a9a8a4",
        "WOOD_LIGHT": "#d9bd92",
        "FLOOR_RING": "woodLight",
        "HOUSE": 0.0,
        "ROOF": "closed",
        "ROOF_Z": _LEV_TOP,
        # (What is over this goes with the ceiling for a camera above it: see
        # bowlChunks.ts.)
        "CATWALK_Z": 22.7,
        "SPEAKERS": [],
        "CLOSED": {
            "across": [(0.0, _LEV_TOP), (200.0, _LEV_TOP)],
            "to": (60.1, 91.0),
            "houseUp": 0.0,
            "downs": {"at": _LEV_LAMPS, "r": 0.8},
        },
        "LAMP_COLOR": (1.0, 0.985, 0.96),
        "LAMP_POWER": 5200,
        # (What the floor and the white walls throw up at the ceiling; and daylight's
        # worth on the windows, over the signs.)
        "WASHES": [((47.0 + x, 25.0 + y, 20.0), (47.0 + x, 25.0 + y, 27.0), (38.0, 34.0), 2600.0) for x in (-38.0, 0.0, 38.0) for y in (-72.0, -36.0, 0.0, 36.0, 72.0)]
        + [((47.0 + x, 25.0 + s * 87.0, 22.6), (47.0 + x, 25.0 + s * 91.0, 24.6), (36.0, 1.5), 900.0) for x in (-38.0, 0.0, 38.0) for s in (-1, 1)],
        "BANNERS_END": _LEV_X[0] - 0.2,
        "BANNERS_END_Z": 21.6,
        "BANNERS_LONG": 32.0,
        "BANNERS_BACK": 51.0,
        "BANNERS_Z": 26.4,
        "DECKS": {
            "at": {"ribbon": 8.0, "ribbons": [(0.35, 0.35), (0.35, 2.95)], "upper": (57.7, _LEV_WALK), "top": (66.0, _LEV_WALK)},
            "bends": True,
            "aisleW": 4.6,
            "railMat": "black",
            "stepLights": False,
            "decks": _lev_decks(),
            "strips": _lev_strips(),
            "panels": _lev_panels() + (own_art("MSD") if own else []),
            "boxes": _lev_boxes(),
            "cables": _lev_cables(),
            "blocks": [
                # The benches up on the platform.
                {"at": (-8.4, 87.4), "face": -90.0, "w": 8.6, "rows": 10, "pitch": _LEV_RD, "z0": 10.3, "rise": _LEV_RISE, "kind": "bench", "seatW": 1.55, "mats": ("tread", "black")},
            ],
        },
    }


# (Grey: any school's of its size. Its own words, blues and pictures: Team
# Info's.)
_LEV_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#33363d", "LEATHER": "#7d828c", "TRIM": "#3b4049", "BOX_FRONT": "#4a4f59"}
ARENAS["levien"] = {**_levien(False), **_LEV_GREY}
ARENAS["school-MSD"] = _levien(True)


# HAMMEL COURT, North Andover (1972), Merrimack's - and, in grey, what a school
# with under 2,500 seats plays in (bowlData.ts COLLEGE_BOWLS). Measured
# (2026-12-24) off five photos and three TV pictures of 2025, their cameras
# solved from the court's own lines: within half a foot or so. Pictures:
# arenas/college/10-gym-hammel.
#   A white block hall with the court lengthwise down it: ten rows of benches
# pulled out along either side to a plywood walk, one more along the wall behind
# it; dark posts up the long walls; the end walls padded, a band of yellow over
# that. Open steel joists right across under a flat deck, long flat lamps in
# rows under them, the baskets hung from them - two more folded up over each
# side's rows. A scoreboard of bulbs on each end's wall.
_HAM_X = (-11.9, 105.5)  # the end walls
_HAM_Y = (-32.2, 82.2)  # the long ones
_HAM_ROOF = 25.0
_HAM_STEEL = 21.4  # the joists' foot
_HAM_FRONT, _HAM_RD, _HAM_RISE, _HAM_ROWS = 7.2, 2.23, 0.787, 10  # (the first bench's)
_HAM_BENCH = 1.58  # its top
_HAM_ENDS = (0.7, 92.6)
_HAM_BLOCKS = ((4.0, 29.2), (33.6, 59.9), (64.3, 89.0))
_HAM_AISLES = ((2.35, 3.3), (31.4, 4.4), (62.1, 4.4), (90.8, 3.6))
_HAM_WALK = _HAM_RISE * _HAM_ROWS
_HAM_BACK = _HAM_FRONT + _HAM_RD * (_HAM_ROWS - 1)  # where the walk starts
_HAM_WALL = 32.2  # (feet past the sideline)
_HAM_POSTS = (6.0, 26.3, 46.7, 67.1, 87.1)
_HAM_JOIST = 46.8  # the middle one
_HAM_DRUMS = (5.6, 22.3, 38.8, 55.3, 72.0, 88.6)
_HAM_CAP = 1.65  # the bright end of each bench, by an aisle


def _ham_run(side, a, b):
    return (_ger_far if side == "f" else _ger_near)(a, b)


def _ham_at(side, d):
    # (So many feet past that side's sideline.)
    return -d if side == "f" else 50.0 + d


def _ham_decks():
    out = []
    for side in "fn":
        run = lambda a, b, side=side: _ham_run(side, a, b)
        # (A row here is where its people's feet are: the floor for the first,
        # then the deck behind the bench in front; its bench on the edge of the
        # next one up.)
        out.append({
            "span": run(*_HAM_ENDS), "front": _HAM_FRONT - _HAM_RD, "rows": _HAM_ROWS, "rd": _HAM_RD, "z0": 0.0, "rise": (_HAM_RISE, 0.0), "wall": None, "kind": "plank", "seatW": 1.5, "sit": -0.5,
            "mats": ("wood", "riserL", "concreteL"), "stepFace": "riserL", "stepLow": False, "handrails": False, "on": _HAM_WALK,
            "ends": [(0.0, "black", 0.0)],
            "aisles": [{**_ger_at(x, side), "w": w} for x, w in _HAM_AISLES],
        })
        # The walk, the bench along the wall behind it (none at the posts).
        out.append({
            "span": run(*_HAM_ENDS), "front": _HAM_BACK, "rows": 1, "rd": 31.2 - _HAM_BACK, "z0": _HAM_WALK, "rise": (0.0, 0.0), "wall": None, "kind": "plank", "seatW": 1.5, "sit": -0.5,
            "mats": ("wood", "riserL", "concreteL"), "handrails": False, "ends": [(0.0, "black", 0.0)], "aisles": [],
            "kinds": [(run(_HAM_ENDS[0], 4.0), 0, 0, "none"), (run(89.0, _HAM_ENDS[1]), 0, 0, "none")] + [(run(x - 1.2, x + 1.2), 0, 0, "none") for x in _HAM_POSTS],
        })
    return out


def _ham_strips():
    out = []
    # A bench: a molded one, its front down over the edge of the deck, its top
    # a little hollow - in one color, bright at its ends by the aisles.
    def bench(side, a, b, d, z, mat, deep=1.05, drop=0.7):
        out.append({"span": _ham_run(side, a, b), "mat": mat, "step": 40.0, "pts": [(d + 0.04, z - drop), (d, z - 0.13), (d + 0.1, z), (d + 0.5, z - 0.05), (d + deep, z)]})

    for side in "fn":
        for r in range(_HAM_ROWS):
            d, z = _HAM_FRONT + _HAM_RD * r, _HAM_BENCH + _HAM_RISE * r
            for a, b in _HAM_BLOCKS:
                bench(side, a + _HAM_CAP, b - _HAM_CAP, d, z, "leather")
                bench(side, a, a + _HAM_CAP, d, z, "slats")
                bench(side, b - _HAM_CAP, b, d, z, "slats")
        ends = [4.0, *(x + o * 1.15 for x in _HAM_POSTS for o in (-1, 1) if 4.4 < x + o * 1.15), 89.0]
        for a, b in zip(ends[::2], ends[1::2]):
            if b - a < 1.5:
                continue
            bench(side, a, b, 31.2, 9.28, "leather", 0.98, 1.1)
        # (The deck under it, on to the wall.)
        out.append({"span": _ham_run(side, *_HAM_ENDS), "mat": "wood", "step": 24.0, "pts": [(31.2, _HAM_WALK), (_HAM_WALL, _HAM_WALK)]})
    return out


# What is painted on the pads behind the baskets, from one side: (material,
# [(y, z), ...]) - the bright panels either side of the dark one with the words,
# a white line aslant between them.
_HAM_PAD = 6.1
_HAM_PADS = {
    "left": {"span": (-5.6, 52.0), "slants": ((8.4, 10.8, -1), (38.2, 40.4, 1)), "door": (20.6, 23.8)},
    "right": {"span": (-2.45, 56.0), "slants": ((11.1, 8.9, -1), (42.9, 40.7, 1)), "door": (36.0, 39.75)},
}


def _ham_panels():
    out = []
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": pts, "out": o})

    def flat(mat, x0, x1, y0, y1, z, up=1):
        put(mat, [(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], (0, 0, up))

    cut = lambda a, b, n: [(a + (b - a) * i / n, a + (b - a) * (i + 1) / n) for i in range(n)]
    for w, s in (("left", 1), ("right", -1)):
        X, P = _HAM_X[s < 0], _HAM_PADS[w]

        def wall(mat, y0, y1, z0, z1, off=0.0, s=s, X=X):
            x = X + s * off
            put(mat, [(x, y0, z0), (x, y1, z0), (x, y1, z1), (x, y0, z1)], (s, 0, 0))

        for a, b in cut(*_HAM_Y, 9):
            wall("pilaster", a, b, 0.0, 7.0)
            wall("gold", a, b, 7.0, 8.35)
            wall("plaster", a, b, 8.35, 16.5)
            wall("plaster", a, b, 16.5, _HAM_ROOF)
        # The pads: their face, their top and ends.
        a, b = P["span"]
        d0, d1 = P["door"]
        x = X + s * 0.32
        (t0, f0, _), (t1, f1, _) = P["slants"]
        dark = [(t0, _HAM_PAD), (f0, 0.0), (f1, 0.0), (t1, _HAM_PAD)]
        for mat, poly in (("boxFront", dark), ("slats", [(a, 0.0), (f0, 0.0), (t0, _HAM_PAD), (a, _HAM_PAD)]), ("slats", [(f1, 0.0), (b, 0.0), (b, _HAM_PAD), (t1, _HAM_PAD)])):
            ys = [p[0] for p in poly]
            n = max(1, round((max(ys) - min(ys)) / 7.5))
            for y0, y1 in cut(min(ys), max(ys), n):
                piece = _ger_clip(poly, y0, y1)
                if len(piece) > 2:
                    put(mat, [(x, y, z) for y, z in piece], (s, 0, 0))
        for t, f, o in P["slants"]:
            # (The white line on the bright side of where they meet.)
            e = 0.42 * o
            put("plaster", [(x + s * 0.13, f, 0.0), (x + s * 0.13, f + e, 0.0), (x + s * 0.13, t + e, _HAM_PAD), (x + s * 0.13, t, _HAM_PAD)], (s, 0, 0))
        for y0, y1 in cut(a, b, 6):
            put("boxFront" if t0 < (y0 + y1) / 2 < t1 else "slats", [(X, y0, _HAM_PAD), (x, y0, _HAM_PAD), (x, y1, _HAM_PAD), (X, y1, _HAM_PAD)], (0, 0, 1))
        for y, o in ((a, -1), (b, 1)):
            put("slats", [(X, y, 0.0), (x, y, 0.0), (x, y, _HAM_PAD), (X, y, _HAM_PAD)], (0, o, 0))
        # A door's head behind them; the seams of its pads.
        wall("boxFront", d0, d1, _HAM_PAD, 7.4, 0.2)
        for y in (d0, d1):
            wall("black", y - 0.05, y + 0.05, 0.0, _HAM_PAD, 0.45)
    # The doors in the end walls beside the pads: at the right the far one, at
    # the left the near one, dark in dark.
    for X, s, y0, y1 in ((_HAM_X[1], -1, -8.4, -3.0), (_HAM_X[0], 1, 53.0, 56.4)):
        for mat, off, e, z in (("black", 0.13, 0.0, 7.35), ("pilaster", 0.26, 0.14, 7.2)):
            put(mat, [(X + s * off, y0 + e, 0.0), (X + s * off, y1 - e, 0.0), (X + s * off, y1 - e, z), (X + s * off, y0 + e, z)], (s, 0, 0))
    for side, s in (("f", 1), ("n", -1)):
        Y = _HAM_Y[side == "n"]

        def up(mat, x0, x1, z0, z1, off=0.0, Y=Y, s=s):
            put(mat, [(x0, Y + s * off, z0), (x1, Y + s * off, z0), (x1, Y + s * off, z1), (x0, Y + s * off, z1)], (0, s, 0))

        # The long walls, white from the walk up, their dark posts.
        xs = [_HAM_X[0], *_HAM_POSTS, _HAM_X[1]]
        for x0, x1 in zip(xs, xs[1:]):
            for z0, z1 in ((0.0 if x0 < 0 or x1 > 94 else _HAM_WALK, 16.5), (16.5, _HAM_ROOF)):
                up("plaster", x0, x1, z0, z1)
        for x in _HAM_POSTS:
            for z0, z1 in ((_HAM_WALK, 16.5), (16.5, _HAM_ROOF)):
                up("pilaster", x - 1.05, x + 1.05, z0, z1, 0.9)
                for o in (-1, 1):
                    put("pilaster", [(x + o * 1.05, Y, z0), (x + o * 1.05, Y + s * 0.9, z0), (x + o * 1.05, Y + s * 0.9, z1), (x + o * 1.05, Y, z1)], (o, 0, 0))
        # Beside the rows: double doors under a dark head, a lit sign over them.
        for x0, x1 in ((_HAM_X[0] + 0.4, _HAM_ENDS[0]), (93.6, _HAM_X[1] - 0.4)):
            up("pilaster", x0, x1, 0.0, 10.2, 0.13)
            m = (x0 + x1) / 2
            for a, b in ((m - 3.3, m - 0.06), (m + 0.06, m + 3.3)):
                up("black", a - 0.12, b + 0.12, 0.0, 7.12, 0.26)
                up("boxFront", a, b, 0.05, 7.0, 0.39)
                up("steel", a + 0.35, b - 0.35, 3.2, 3.38, 0.52)
            up("plaster", m - 0.8, m + 0.8, 11.05, 11.95, 0.2)
            up("exitSign", m - 0.65, m + 0.65, 11.2, 11.8, 0.33)
    # The air's grille high on the near wall.
    for mat, off, e in (("concreteL", 0.13, 0.25), ("panel", 0.26, 0.0)):
        put(mat, [(73.2 - e, _HAM_Y[1] - off, 15.0 - e), (80.8 + e, _HAM_Y[1] - off, 15.0 - e), (80.8 + e, _HAM_Y[1] - off, 18.0 + e), (73.2 - e, _HAM_Y[1] - off, 18.0 + e)], (0, -1, 0))
    # The floor on past the stands' ends, to the walls.
    for x0, x1 in ((_HAM_X[0], _HAM_ENDS[0]), (_HAM_ENDS[1], _HAM_X[1])):
        for y0, y1 in ((_HAM_Y[0], -_HAM_FRONT + 0.4), (50.0 + _HAM_FRONT - 0.4, _HAM_Y[1])):
            flat("woodLight", x0, x1, y0, (y0 + y1) / 2, 0.02)
            flat("woodLight", x0, x1, (y0 + y1) / 2, y1, 0.02)
    return out


def _ham_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(x)), "y": tuple(sorted(y)), "z": z}
    out = []
    for side in "fn":
        y = lambda d, side=side: _ham_at(side, d)
        # The low step out in front of each aisle; the rows' steel front.
        for x, w in _HAM_AISLES:
            out.append(box("concreteL", (x - w / 2 + 0.1, x + w / 2 - 0.1), (y(5.2), y(_HAM_FRONT)), (0.0, 0.5)))
        for a, b in _HAM_BLOCKS:
            out.append(box("slab", (a, b), (y(_HAM_FRONT + 0.06), y(_HAM_FRONT + 0.5)), (0.0, 0.7)))
    # The big dark board on the left wall, off, as it was in every picture.
    out.append(box("concreteL", (_HAM_X[0] - 0.3, _HAM_X[0] + 0.3), (-14.25, 6.35), (10.45, 20.8)))
    out.append(box("black", (_HAM_X[0] - 0.3, _HAM_X[0] + 0.45), (-14.05, 6.15), (10.65, 20.6)))
    # The shot clocks beside the baskets' masts, to a shooter's right (their
    # faces the game's: bowlData.ts `clock`), a bracket each side of the mast.
    for X, s in ((lambda d: d, -1), (lambda d: 94.0 - d, 1)):
        y = lambda o, s=s: 25.0 + s * o
        out.append(box("black", (X(2.52), X(3.4)), (y(1.05), y(2.95)), (13.38, 15.54)))
        for z in (13.85, 14.95):
            out.append(box("black", (X(2.8), X(2.95)), (y(-0.55), y(1.05)), (z - 0.05, z + 0.05)))
    return out


def _ham_cables():
    out = []
    pipe = lambda mat, r, *line: out.append({"mat": mat, "line": list(line), "r": r})
    for side in "fn":
        at = lambda x, d, z, side=side: (x, _ham_at(side, d), z)
        # Up each aisle between two blocks a hoop at every other row: its post,
        # and out over the row before, down, and back in.
        for x, _w in _HAM_AISLES[1:3]:
            for r in range(1, _HAM_ROWS, 2):
                d, z = _HAM_FRONT + _HAM_RD * (r - 1) + 0.5, _HAM_RISE * r
                loop = [(d, z), (d, z + 3.0), (d - 0.2, z + 3.15), (d - 1.45, z + 3.15), (d - 1.65, z + 2.95), (d - 1.65, z + 2.1), (d - 1.45, z + 1.9), (d - 0.5, z + 1.9)]
                pipe("black", 0.07, *(at(x, *p) for p in loop))
        # The rails down the rows' two ends, a frame each row, bars in it.
        for x in (_HAM_ENDS[0] + 0.1, _HAM_ENDS[1] - 0.1):
            for r in range(2, _HAM_ROWS + 1):
                d, z = _HAM_FRONT + _HAM_RD * (r - 1), _HAM_RISE * r
                deep = _HAM_RD if r < _HAM_ROWS else 31.0 - _HAM_BACK
                a, b, top = d + 0.12, d + deep - 0.12, z + 3.4
                pipe("black", 0.065, at(x, a, z), at(x, a, top - 0.2), at(x, a + 0.2, top), at(x, b - 0.2, top), at(x, b, top - 0.2), at(x, b, z))
                pipe("black", 0.05, at(x, a, z + 0.45), at(x, b, z + 0.45))
                n = 3 if r < _HAM_ROWS else 6
                for i in range(1, n):
                    m = a + (b - a) * i / n
                    pipe("black", 0.035, at(x, m, z + 0.45), at(x, m, top))
        # Two baskets folded up over the rows: the rails under the joists they
        # hang from, their arms down, the glass at the end of them.
        for x in (19.2, 74.8):
            up = lambda u, d, z, x=x, at=at: at(x + u, d, z)
            for d, w in ((21.8, 6.2), (24.8, 4.9), (27.6, 4.9)):
                pipe("black", 0.14, up(-w, d, 19.7), up(w, d, 19.7))
                for u in (-w + 0.9, w - 0.9):
                    pipe("black", 0.07, up(u, d, 19.7), up(u, d, _HAM_STEEL - 0.2))
            for u in (-3.6, 3.6):
                pipe("black", 0.12, up(u, 21.2, 19.55), up(u, 28.2, 19.55))
            for u in (-1, 1):
                pipe("black", 0.13, up(u * 3.1, 24.8, 19.5), up(u * 2.75, 16.6, 14.5))
                pipe("black", 0.09, up(u * 2.2, 27.4, 19.6), up(u * 2.6, 18.9, 16.6))
            for d, z in ((24.0, 19.0), (18.9, 16.55), (17.8, 15.35)):
                pipe("black", 0.1, up(-3.0, d, z), up(3.0, d, z))
            pipe("black", 0.09, up(0.0, 24.4, 19.2), up(0.4, 18.7, 16.2))
            # (Its frame, pale, a dark pad along its foot; the square on it; the
            # rim, folded with it.)
            g = lambda u, v: up(u, 16.05 + 2.65 * v, 14.4 + 2.75 * v)
            pipe("alum", 0.1, g(-3, 0), g(-3, 1), g(3, 1), g(3, 0))
            pipe("boxFront", 0.17, g(-3.1, 0.32), g(-3.1, -0.03), g(3.1, -0.03), g(3.1, 0.32))
            pipe("plaster", 0.07, g(-1, 0.1), g(-1, 0.5), g(1, 0.5), g(1, 0.1), g(-1, 0.1))
            ring = [(0.75 * math.cos(math.pi * i / 4), 0.75 * math.sin(math.pi * i / 4)) for i in range(9)]
            pipe("tanEdge", 0.06, *(up(u, 14.95 + v * 0.72, 14.05 + v * -0.69 + 0.1) for u, v in ring))
    # What the two real ones hang by (bowlData.ts "hung"): a dark mast straight
    # up behind each board to a rail across, a brace either side of it, a long
    # one back from the board's foot up toward the wall.
    for at in (lambda d, y, z: (d, y, z), lambda d, y, z: (94.0 - d, y, z)):
        head = _HAM_STEEL - 0.35
        pipe("black", 0.32, at(2.85, 25.0, 9.9), at(2.95, 25.0, head))
        pipe("black", 0.13, at(2.95, 22.0, head), at(2.95, 28.0, head))
        pipe("black", 0.13, at(0.4, 21.4, head), at(0.4, 28.6, head))
        for s in (-1, 1):
            pipe("black", 0.11, at(2.95, 25.0 + s * 0.3, 15.2), at(2.95, 25.0 + s * 2.7, head))
            for d in (2.95, 0.4):
                pipe("black", 0.07, at(d, 25.0 + s * 2.6, head), at(d, 25.0 + s * 2.6, _HAM_STEEL + 0.1))
        pipe("black", 0.15, at(2.4, 25.0, 10.7), at(-6.0, 25.0, head))
        pipe("black", 0.13, at(-6.0, 23.0, head), at(-6.0, 27.0, head))
        for y in (24.4, 25.6):
            pipe("black", 0.09, at(2.9, y, 10.7), at(3.7, y, 10.5))
            pipe("black", 0.09, at(2.9, y, 12.4), at(3.7, y, 12.4))
    # The thin rods from joist to joist, crossed between them.
    for y in (-14.0, 0.0, 25.0, 50.0, 64.0):
        for z in (_HAM_STEEL + 0.1, 24.5):
            pipe("steel", 0.06, (_HAM_X[0], y, z), (_HAM_X[1], y, z))
        for i in range(-11, 11):
            x = _HAM_JOIST + 5.1 * i
            for a, b in ((_HAM_STEEL + 0.1, 24.5), (24.5, _HAM_STEEL + 0.1)):
                pipe("steel", 0.05, (x, y + 0.12, a), (x + 5.1, y + 0.12, b))
    # What the round lamps, off, by the far wall hang by.
    for x in _HAM_DRUMS:
        for i in range(3):
            t = 2 * math.pi * i / 3
            pipe("steel", 0.02, (x + 0.8 * math.cos(t), -21.0 + 0.8 * math.sin(t), 22.8), (x, -21.0, 24.6))
    return out


def _hammel(own):
    return {
        "FINE": 64,
        "WALLED": _HAM_X,
        "SIDE_BACK": _HAM_FRONT,
        "END_BACK": 11.9,
        "RC": 0.1,
        "WALL": "plain",
        "SEAT": "#1d2449",
        "SEAT_DARK": "#1d2449",
        "LEATHER": "#1f264d",
        "SLATS": "#bc8c0a",
        "TRIM": "#1d2449",
        "BOX_FRONT": "#23284f",
        "PILASTER": "#1f2246",
        "GOLD": "#cfc408",
        "PLASTER": "#dcdad4",
        "PANEL": "#8f9296",
        "SLAB": "#a5a8ab",
        "STEPS": "#8b8e92",
        "RISER_L": "#5f6266",
        "WOOD": "#b9804a",
        "WOOD_LIGHT": "#d2ab74",
        "TAN_EDGE": "#c25a2a",
        "CEIL": "#c9bfa4",
        "STEEL": "#d3c9ad",
        "FLOOR_RING": "woodLight",
        "HOUSE": 0.0,
        "ROOF": "grid",
        "ROOF_Z": _HAM_ROOF,
        "CATWALK_Z": 19.0,
        "SPEAKERS": [],
        "GRID": {
            # (A joist at each post, three between each two.)
            "mid": (-0.2, 0.0), "x": tuple(5.1 * i for i in range(12)), "y": (), "out": (58.7, 57.2), "foot": _HAM_STEEL + 0.15, "top": _HAM_ROOF - 0.2, "bars": 4.4, "short": 4.7,
            "chord": (0.72, 0.3), "web": (0.34, 0.2), "webMat": "steel", "lampZ": 20.1, "lamps": (),
            "strips": {"at": [(x - 0.1, y - 25.0) for x in (-45.6, -21.6, 0.0, 21.6, 45.6) for y in (-12.5, 2.5, 17.5, 32.5, 47.5, 62.5)], "z": 20.1, "size": (4.2, 0.8, 0.28), "power": 4200.0, "up": 0.25},
        },
        "LAMP_COLOR": (1.0, 0.985, 0.96),
        # (Its league's titles by the left basket, where its own hang; the
        # numbers along the far wall.)
        "BANNERS_END": _HAM_X[0] + 0.45,
        "BANNERS_END_Z": 20.0,
        "BANNERS_LONG": 13.0,
        "BANNERS_BACK": 23.7,
        "BANNERS_Z": 20.6,
        "BANNERS_FAR": 78.0,
        "DECKS": {
            "at": {"ribbon": 8.0, "ribbons": [(0.35, 0.35), (0.35, 2.95)], "upper": (_HAM_BACK, _HAM_WALK), "top": (_HAM_WALL, _HAM_WALK)},
            "bends": True,
            "aisleW": 4.4,
            "railMat": "black",
            "stepLights": False,
            "decks": _ham_decks(),
            "strips": _ham_strips(),
            "panels": _ham_panels() + (own_art("NAN") if own else []),
            "boxes": _ham_boxes(),
            "rounds": [{"at": (x, -21.0), "r": 0.9, "z": (22.15, 22.8), "mat": "panel", "n": 12, "foot": True} for x in _HAM_DRUMS],
            "cables": _ham_cables(),
        },
    }


# ALLEN FIELDHOUSE, Lawrence (1955, its boards and corners of 2024), Kansas's -
# and, in grey, one of the two buildings a school with 15,000 seats or more plays
# in (bowlData.ts COLLEGE_BOWLS). Measured (2026-12-24) off the architects' plans
# of 2023 and eight photos and TV pictures, their cameras solved from the court's
# own lines and held against each other: within a foot or so.
# Pictures: arenas/college/2-big-allen. North is the left end, the side the TV
# cameras look at (east) the far one.
#   Benches nearly everywhere, painted: on the floor a stand along each side and
# behind each basket, blue, its ends cut off aslant along a way out to the floor
# at each corner; over them eleven red rows all round in eight flats, a walk, and
# sixteen blue ones up to the walls; wooden chairs in the sides' five middle
# sections, to the nineteenth row. Aisles in the other color. Dark blue frames of
# steel plate across the building 32 ft apart, up from the sides' last rows to a
# low ridge along the court; between their legs windows. The end walls brick, in
# four bays between columns, three bands of windows. Flat dark walls across the
# upper corners, a wide screen on two of them, words on the others.
def _aln_x(D, back=0.0):
    # Where a side's flat turns into the corner's, along the court, D out.
    return 90.2 + 0.41421 * (D - 32.9) - back


def _aln_c(t, D):
    # A point on a corner's flat, t ft along it from its middle toward the end.
    n, m = D + 71.82, 33.23 + t
    return ("P", round((n + m) / math.sqrt(2), 3), round((n - m) / math.sqrt(2), 3))


def _aln_roof(y):
    return 82.4 - 0.264 * abs(y)


_ALN_WALK = 11.4
_ALN_A = {"front": 32.9, "rows": 11, "rd": 2.26, "z0": 12.3, "rise": (1.0, 0.0)}
_ALN_B = {"front": 59.9, "rows": 16, "rd": 2.25, "z0": 24.4, "rise": (0.967, 0.0)}
_ALN_CROSS = 23.3
_ALN_WAY = {"stairs": (), "exit": False, "sign": 1.6, "signMat": "black", "accent": "boxFront", "wayMat": "boxFront", "endMat": "concourse", "h0": 2.6, "h1": 2.6, "hb": 2.6}
# (The walls across the upper corners: how far out, from where to where.)
_ALN_BOX = (237.2, -27.7, 26.8)


def _aln_low():
    # The stands on the floor along the sides. (The far one's first two rows
    # give way to the benches and the table: farFloor.ts.)
    edge = [(8.3, S(73.2, 8.3)), (14.2, S(73.2, 14.2)), (14.4, S(76.5, 14.4)), (30.1, S(89.0, 30.1))]
    low = {
        "front": 8.3, "rows": 11, "rd": 1.982, "z0": 1.35, "rise": (0.945, 0.0), "edge": edge, "kind": "bench2", "seatW": 1.4, "mats": ("tread", "tread", "leather"),
        "wall": "tread", "ends": [(0.0, "boxFront", 0.1)], "handrails": False, "aisles": [S(16.0), S(48.0), S(71.2)], "aisleW": 3.6, "on": _ALN_WALK,
    }
    return [
        {**low, "span": ("side", S(73.2, 8.3), "near")},
        {**low, "span": ("side", S(73.2, 8.3), "far"), "late": [(("side", S(53.5), "far"), 2)]},
    ]


def _aln_ring():
    # The two decks all round: red, then blue; chairs in the sides' middle.
    a = {**_ALN_WAY, "w": 6.6, "rows": (0, 7), "door": 6.9}
    b = {**_ALN_WAY, "w": 6.6, "rows": (0, 6), "door": 7.4, "foot": _ALN_CROSS}
    return [
        {
            **_ALN_A, "span": ("ring",), "kind": "bench", "seatW": 1.4, "mats": ("pilaster", "pilaster", "trim"), "wall": "leather", "foot": _ALN_WALK, "lip": 1.2, "cap": "leather",
            "handrails": False, "aisles": [S(16.0), S(48.0), S(80.0), E(0.0), E(32.5), _aln_c(0.0, 45.0)], "aisleW": 3.6, "on": _ALN_CROSS,
            "kinds": [(("side", S(78.2)), 0, 11, "third")],
            "ways": [{**a, "at": [S(0.0), S(64.0), E(16.6)]}],
        },
        {
            **_ALN_B, "span": ("ring",), "kind": "bench2", "seatW": 1.4, "mats": ("tread", "tread", "leather"), "wall": "tread", "foot": _ALN_CROSS,
            "handrails": False, "aisles": [S(16.0), S(48.0), S(80.0), E(0.0), E(32.5), _aln_c(-15.4, 70.0), _aln_c(15.4, 70.0)], "aisleW": 3.6,
            "kinds": [(("side", S(78.2)), 0, 8, "third")],
            "ways": [{**b, "at": [S(0.0), S(64.0), E(16.6), _aln_c(0.0, 66.0)]}],
        },
    ]


def _aln_ends():
    # The stands on the floor behind the baskets: an aisle down each side, a few
    # shorter rows past it.
    return [
        {
            "at": (47.0 + s * 73.4, 25.0), "face": 180.0 if s > 0 else 0.0, "w": 48.6, "rows": 14, "pitch": 2.022, "z0": 1.3, "seatW": 1.4, "mats": ("tread", "tread"), "stepMat": "leather", "aisleW": 3.4,
            "bent": {
                "front": [(0.0, 0.0), (60.0, 0.0)], "back": [(0.0, 28.3), (60.0, 28.3)], "rises": [(1, 0.745)],
                "edge": [(0, 24.6), (4, 24.6), (5, 28.0), (14, 42.0)], "aisles": [[(0, 22.6), (14, 22.6)]], "kinds": [(0, "bench2")], "side": "boxFront",
            },
        }
        for s in (-1, 1)
    ]


def _aln_strips():
    n = 40.0
    out = [
        # The walk between the stands on the floor and the red rows.
        {"span": ("side", S(89.0, 31.0)), "mat": "slab", "pts": [(30.1, _ALN_WALK), (32.9, _ALN_WALK)], "step": n},
        {"span": ("end", E(42.6, 31.0)), "mat": "slab", "pts": [(29.7, _ALN_WALK), (32.9, _ALN_WALK)], "step": n},
        # The one between the decks.
        {"span": ("ring",), "mat": "slab", "pts": [(57.76, _ALN_CROSS), (59.9, _ALN_CROSS)], "step": n},
        # Behind the last row.
        {"span": ("ring",), "mat": "slab", "pts": [(95.9, 38.9), (95.9, 40.4), (99.5, 40.4)], "step": n},
        # The way out to the floor at each corner: a floor over it with a rail, a
        # board along the front of that, dark under it.
        {"span": ("corner", _aln_c(-9.4, 18.3), _aln_c(8.0, 18.3)), "mat": "slab", "pts": [(18.3, 10.7), (18.3, _ALN_WALK), (32.9, _ALN_WALK)], "rail": 3.2},
        {"span": ("corner", _aln_c(-7.7, 18.2), _aln_c(7.3, 18.2)), "mat": "ribbon", "pts": [(18.2, 7.3), (18.2, 10.65)]},
        {"span": ("corner", _aln_c(-9.4, 18.3), _aln_c(8.0, 18.3)), "mat": "black", "pts": [(46.0, 0.0), (46.0, 7.3), (18.35, 7.3)]},
        {"span": ("corner", _aln_c(-10.4, 32.9), _aln_c(10.4, 32.9)), "mat": "slab", "pts": [(18.3, 0.05), (46.0, 0.05)]},
        # The boards along the near sideline.
        {"span": ("side", S(38.0, 6.2), "near"), "mat": "ribbon", "pts": [(6.2, 0.35), (6.2, 2.75)]},
    ]
    return out


def _aln_slants():
    # The walls beside the ways out to the floor.
    r = []
    for a, b, Da, Db in ((-9.4, -10.4, 18.3, 32.9), (8.0, 10.4, 18.3, 32.9)):
        r.append({"mat": "boxFront", "thick": 0.5, "from": (_aln_c(a, Da), Da), "to": (_aln_c(b, Db), Db), "z": ((0.0, 10.7), (0.0, _ALN_WALK))})
    return r


def _aln_panels(own):
    out = []
    P3 = lambda x, y, z: (47.0 + x, 25.0 + y, z)
    X, Y = 171.0, 124.5

    # The end walls: four bays between columns, windows in three bands, brick.
    cols = [-124.5, -93.0, -62.0, -31.0, 0.0, 31.0, 62.0, 93.0, 124.5]
    bands = [(38.0, 43.5, "brick"), (43.5, 48.0, "panel"), (48.0, 52.6, "brick"), (52.6, 57.4, "panel"), (57.4, 61.9, "brick"), (61.9, 65.5, "panel"), (65.5, 90.0, "brick")]
    for e in (-1, 1):
        for y0, y1 in zip(cols, cols[1:]):
            for a, b in ((y0, (y0 + y1) / 2), ((y0 + y1) / 2, y1)):
                for z0, z1, m in bands:
                    lo = min(_aln_roof(a), _aln_roof(b))
                    if abs(a + b) / 2 > 93.0 and z0 > 40.0:
                        m = "brick"
                    if m == "panel" and z1 > lo:
                        m = "brick"
                    q = [(a, z0), (b, z0), (b, min(z1, _aln_roof(b))), (a, min(z1, _aln_roof(a)))]
                    if min(q[2][1], q[3][1]) <= z0 + 0.05:
                        continue
                    out.append({"mat": m, "pts": [P3(e * X, y, z) for y, z in q], "out": (-e, 0, 0)})

    # The side walls, between the frames' legs: two windows a bay.
    fr = [-171.0, *(16.0 + 32.0 * k for k in range(-5, 5)), 171.0]
    top = _aln_roof(Y)
    for s in (-1, 1):
        y = s * Y
        for x0, x1 in zip(fr, fr[1:]):
            put = lambda m, a, b, z0, z1, y=y, s=s: out.append({"mat": m, "pts": [P3(a, y, z0), P3(b, y, z0), P3(b, y, z1), P3(a, y, z1)], "out": (0, -s, 0)})
            put("boxFront", x0, x1, 38.0, 43.6)
            put("boxFront", x0, x1, 48.0, top)
            if x1 - x0 < 30:
                put("boxFront", x0, x1, 43.6, 48.0)
                continue
            for a, b, m in ((0.0, 4.1, 0), (4.1, 13.8, 1), (13.8, 19.1, 0), (19.1, 28.5, 1), (28.5, 32.0, 0)):
                put("panel" if m else "boxFront", x0 + a, x0 + b, 43.6, 48.0)

    # Across the upper corners: flat walls, back to the outer ones at their ends.
    sm, t0, t1 = _ALN_BOX
    at = lambda t, sx, sy, up=0.0: (sx * (sm + 33.23 * math.sqrt(2) + t * math.sqrt(2)) / 2, sy * (sm - 33.23 * math.sqrt(2) - t * math.sqrt(2)) / 2)
    for sx in (-1, 1):
        for sy in (-1, 1):
            n = 4
            for i in range(n):
                a, b = (at(t0 + (t1 - t0) * k / n, sx, sy) for k in (i, i + 1))
                out.append({"mat": "boxFront", "pts": [P3(*a, 38.0), P3(*b, 38.0), P3(*b, _aln_roof(b[1]) - 0.1), P3(*a, _aln_roof(a[1]) - 0.1)], "out": (-sx, -sy, 0)})
            a, b = at(t0, sx, sy), at(t1, sx, sy)
            c = (a[0] + sx * (Y - abs(a[1])), sy * Y)
            d = (sx * X, b[1] + sy * (X - abs(b[0])))
            out.append({"mat": "boxFront", "pts": [P3(*a, 38.0), P3(*c, 38.0), P3(*c, _aln_roof(c[1]) - 0.1), P3(*a, _aln_roof(a[1]) - 0.1)], "out": (-sx, sy, 0)})
            out.append({"mat": "boxFront", "pts": [P3(*b, 38.0), P3(*d, 38.0), P3(*d, _aln_roof(d[1]) - 0.1), P3(*b, _aln_roof(b[1]) - 0.1)], "out": (sx, -sy, 0)})
    return out + (own_art("LAW") if own else [])


def _aln_boxes():
    B = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted((47.0 + x[0], 47.0 + x[1]))), "y": tuple(sorted((25.0 + y[0], 25.0 + y[1]))), "z": z}
    out = []
    for e in (-1, 1):
        # The end walls' columns; a board over the head of each bay's way in.
        for y in (-62.0, -31.0, 0.0, 31.0, 62.0):
            out.append(B("steel", (e * 169.4, e * 170.9), (y - 0.95, y + 0.95), (38.5, _aln_roof(y) - 0.2)))
        for y in (-46.5, -15.5, 15.5, 46.5):
            out.append(B("boxFront", (e * 168.8, e * 170.9), (y - 2.9, y + 2.9), (42.0, 50.8)))
        # The padded front of the stands behind the baskets.
        out.append(B("trim", (e * 72.6, e * 73.1), (-20.8, 20.8), (0.0, 3.0)))
    # The backs of the boards along the near sideline.
    for a, b in ((-38.0, -0.3), (0.3, 38.0)):
        out.append(B("trim", (a, b), (31.35, 32.5), (0.05, 3.0)))
    # The screens' cases in two of the upper corners are the board's (scoreboard.py).
    return out


def _aln_cables():
    # The ladders of lights hung under the catwalks.
    out = []
    for sx in (-1, 1):
        for sy in (-1, 1):
            x, y = 47.0 + sx * 32.0, 25.0 + sy * 35.0
            for o in (-1.6, 1.6):
                out.append({"mat": "steel", "line": [(x + o, y, 60.8), (x + o, y, 44.0)], "r": 0.12})
            for i in range(8):
                z = 58.6 - 2.05 * i
                out.append({"mat": "steel", "line": [(x - 1.6, y, z), (x + 1.6, y, z)], "r": 0.08})
    return out


def _allen(own):
    return {
        "SIDE_BACK": 8.3,
        "END_BACK": 33.3,
        "RC": 0.3,
        "FACETS": [(80.0, 33.3), (80.3, 33.0)],
        "WALL": "plain",
        "SEAT": "#1c53b4",
        "BENCH": "#a5202f",
        "SEAT_DARK": "#17181a",
        "SEAT_THIRD": "#a8803f",
        "TREAD": "#15357a",
        "LEATHER": "#a5262c",
        "PILASTER": "#76202a",
        "TRIM": "#1a4a9e",
        "BOX_FRONT": "#17305c",
        "BRICK": "#857a66",
        "PANEL": "#8fa1b3",
        "SLAB": "#77777a",
        "CEIL": "#1d3a66",
        "STEEL": "#2c5288",
        "HOUSE": 0.3,
        "ROOF_Z": 82.4,
        "ROOF_GABLE": 0.264,
        "ROOF_EDGE": (171.0, 124.5),
        "TRUSS_AT": [16.0 + 32.0 * k for k in range(-5, 5)],
        "TRUSS_DEEP": 2.2,
        "TRUSS_PLATE": {"leg": [(108.0, 49.7), (112.0, 48.0), (114.4, 45.4), (115.6, 42.2), (116.4, 36.6)], "wall": 124.4, "flange": 1.1, "purlins": 7.6, "arches": [(30.4, 3.6, 9.0), (60.8, 3.6, 9.0), (91.2, 3.6, 9.0), (106.4, 3.6, 9.0), (121.6, 4.4, 8.0)]},
        "DECK_MAT": "ceiling",
        "CATWALK": (-73.0, 167.0, -10.0, 60.0),
        "CATWALK_Z": 61.3,
        "CATWALK_STEP": 16,
        "LAMP_GROUPS": {"side": [(m, 3, 6.0) for m in (-96.0, -64.0, -32.0, 0.0, 32.0, 64.0, 96.0)], "end": [(0.0, 3, 9.0)]},
        "LAMP_LONG": 1.6,
        "ROOF_WASH": 0.12,
        # (What the floor and the crowd throw up at the walls across the corners.)
        "WASHES": [((47.0 + sx * 120.0, 25.0 + sy * 90.0, 47.0), (47.0 + sx * 138.0, 25.0 + sy * 99.0, 52.0), (34.0, 6.0), 2800.0, (0.92, 0.95, 1.0)) for sx in (-1, 1) for sy in (-1, 1)],
        "HOUSE_OUT": (140.0, 92.0),
        "SPEAKERS": [(47.0 + x, 25.0 + s * 31.0, 0.0, s, 66.5, 9) for x in (-52.0, 52.0) for s in (-1, 1)] + [(47.0 + s * 66.0, 25.0, s, 0.0, 68.0, 9) for s in (-1, 1)],
        "SPEAKER": {"w": 3.6, "h": 1.0, "d": 1.9, "curl": 40.0},
        "FLOOR_RING": "trim",
        "BANNERS_BACK": 26.4,
        "BANNERS_Z": 59.8,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 18.2, "ribbons": [(0.35, 2.75), (7.3, 10.65)], "upper": (59.9, 24.4), "top": (95.9, 38.9)},
            "bends": True,
            "aisleW": 3.6,
            "railMat": "alum",
            "stepLights": False,
            "decks": [*_aln_low(), *_aln_ring()],
            "strips": _aln_strips(),
            "slants": _aln_slants(),
            "panels": _aln_panels(own),
            "boxes": _aln_boxes(),
            "cables": _aln_cables(),
            "blocks": _aln_ends(),
        },
    }


# (Grey: any school's of its size. Its own words, blue and yellow: Team Info's.)
_HAM_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#33363d", "LEATHER": "#4a4f59", "SLATS": "#8d929c", "TRIM": "#3b4049", "BOX_FRONT": "#454a54", "PILASTER": "#3a3f48", "GOLD": "#a5a9b0"}
ARENAS["hammel"] = {**_hammel(False), **_HAM_GREY}
ARENAS["school-NAN"] = _hammel(True)
# (Grey: any school's of its size. Its own red and blue, its words: Team Info's.)
_ALN_GREY = {
    "SEAT": NEUTRAL_SEAT, "BENCH": "#5d626b", "SEAT_DARK": "#26282c", "SEAT_THIRD": "#8a7350", "TREAD": "#33363d", "LEATHER": "#6a6f79", "PILASTER": "#474b53",
    "TRIM": "#3b4049", "BOX_FRONT": "#2b2f37", "CEIL": "#34383f", "STEEL": "#565b64",
}
ARENAS["allen"] = {**_allen(False), **_ALN_GREY}
ARENAS["school-LAW"] = _allen(True)


# SIMON SKJODT ASSEMBLY HALL, Bloomington (1971), Indiana's - and, in grey,
# what a school with some seventeen thousand seats plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-24) off nine photos of one game, their
# cameras solved together from the court's own lines and the building's:
# within a foot or so. Pictures: arenas/college/2-big-assembly-hall.
#   A theater: two huge stands face each other over the floor and hardly
# anything is behind the baskets. Each stand is a slice of a circle about a
# point 171.5 ft in front of its own sideline, 26.8 degrees to each side:
# forty-six level rows, and a steep balcony of sixteen more hung over their
# upper half - cut off at the foot by one long straight wall along the floor,
# so that wall climbs toward the ends as the rows it cuts are higher ones.
# Their outer ends are concrete, straight up to the roof, and lean together
# behind each basket over a three-cornered concrete face; under it nineteen
# rows of benches up to a walk, a striped wall behind it - at the left end a
# balcony of its own, a ribbon board along it. Along the floor four rows of
# benches on a platform. A roof of concrete slabs between pale ribs, hung from
# side to side and lowest in the middle; a black oval truss of lamps under it.
_ASM_T = 26.8  # a stand's ends, degrees round from its middle
_ASM_R = 146.5  # how far past the middle of the floor its circle's is
_ASM_WALL = 43.5  # the long walls, from the middle of the floor
_ASM_LOW = {"front": 22.0, "rd": 2.5, "rows": 46, "z0": 4.7, "rise": (1.24, 0.0092)}
_ASM_UP = {"front": 97.6, "rd": 2.42, "rows": 16, "z0": 66.7, "rise": (1.73, 0.01)}
_ASM_AISLES = (4.45, 13.35, 22.3)
_ASM_WALK = 16.6  # the walks behind the baskets
_ASM_END = {"front": 62.6, "rd": 1.85, "rise": 0.92, "rows": 19}
_ASM_BACK = 113.0  # the walls behind them, from the middle of the floor
# (How high the long wall is, so far from its middle.)
_ASM_TOP = [(0.0, 6.9), (20.0, 7.6), (33.0, 8.8), (43.0, 9.8), (53.0, 11.0), (63.0, 12.4), (73.0, 14.3), (82.0, 16.2), (90.0, 17.7), (96.1, 18.4)]
_asm_roof = lambda y: 84.0 + 0.0022 * y * y
_asm_top = lambda x: next(a[1] + (b[1] - a[1]) * (abs(x) - a[0]) / (b[0] - a[0]) for a, b in zip(_ASM_TOP, _ASM_TOP[1:]) if abs(x) <= b[0] + 1e-6)
# (Where the middle of the wall is as far out as D: the way round to it.)
_ASM_IN = _ASM_WALL + 0.5
_asm_cut = lambda D: math.degrees(math.acos(min(1.0, (_ASM_IN + _ASM_R) / (D + 25.0 + _ASM_R))))
# (Out on a stand's end, D: x and y from the middle of the floor.)
_asm_side = lambda D: (math.sin(math.radians(_ASM_T)) * (D + 25.0 + _ASM_R), math.cos(math.radians(_ASM_T)) * (D + 25.0 + _ASM_R) - _ASM_R)
_ASM_LEAN = 92.4  # where the two sides of an end's face meet: z at y 0, a foot down for each out
_ASM_FACE = 45.4  # its foot
_ASM_STRIPES = (-28.0, -14.0, 0.0, 14.0, 28.0)


# (The lamps' truss: the foot of it, how many pieces round, and where.)
_ASM_RING, _ASM_RINGS = 79.0, 36
_asm_ring = lambda i: (lambda c, s: (74.0 * math.copysign(abs(c) ** 0.7, c), 45.0 * math.copysign(abs(s) ** 0.7, s)))(math.cos(2 * math.pi * i / _ASM_RINGS), math.sin(2 * math.pi * i / _ASM_RINGS))


def _asm_z(dk, r):
    a, b = dk["rise"]
    return dk["z0"] + a * r + b * r * (r - 1) / 2


def _asm_decks():
    low, up = _ASM_LOW, _ASM_UP
    span = ("side", A(_ASM_T))
    corner = (_ASM_IN + _ASM_R) / math.cos(math.radians(_ASM_T)) - 25.0 - _ASM_R
    ds = [low["front"] + low["rd"] * r for r in range(low["rows"] + 1)]
    edge = [(D, A(_asm_cut(D))) for D in ds if D < corner] + [(corner, A(_ASM_T)), (ds[-1], A(_ASM_T))]
    # (19 inches a chair, a little under upstairs: the power at each pitch along
    # the rows of nine photos.)
    seats = {"mats": ("tread", "riser", "concreteL"), "seatW": 1.61, "aisles": [A(a) for a in _ASM_AISLES]}
    way = {"w": 6.4, "side": 0, "accent": "slab", "endMat": "concourse", "signMat": "trim", "sign": 1.6, "door": 7.4, "stairs": (-1, 1), "stairW": 2.8, "h0": 2.4, "h1": 1.0}
    return [
        {
            **low, **seats, "span": span, "edge": edge, "slant": 6.0, "kind": "lower", "foot": 2.4, "wall": "slab",
            "ends": [(0.0, None, 0.0), (corner, "cream", 1.6), (57.0, "slab", 0.0)],
            "ways": [{**way, "at": [A(a) for a in _ASM_AISLES], "rows": (25, 30)}],
            # (The press's counter stands on the far side's first three rows.)
            "kinds": [(("side", A(5.1), "far"), 0, 2, "none")],
        },
        {
            **up, **seats, "seatW": 1.57, "span": span, "kind": "upper", "foot": 66.0, "wall": "black", "rail": 2.6,
            "ways": [{**way, "at": [A(a) for a in _ASM_AISLES], "rows": (8, 12), "door": 7.0}],
            # (On the far side none past the walk across its middle, as its
            # seating chart has it: whatever stands there, left bare.)
            "kinds": [(("side", A(5.8), "far"), 8, 15, "none")],
        },
    ]


def _asm_strips():
    span = ("side", A(_ASM_T))
    lo = _ASM_LOW["front"] + _ASM_LOW["rd"] * _ASM_LOW["rows"]
    up = _ASM_UP["front"] + _ASM_UP["rd"] * _ASM_UP["rows"]
    ztop = _asm_z(_ASM_UP, _ASM_UP["rows"] - 1)
    return [
        # The balcony's front, leaning out, a ledge back from its top to the
        # first row's rail; its underside.
        {"span": span, "mat": "cream", "pts": [(97.6, 62.5), (92.9, 65.8), (92.9, 66.0)]},
        {"span": span, "mat": "slab", "pts": [(92.9, 66.0), (96.0, 66.7), (96.0, 67.9), (96.4, 67.9), (96.4, 66.7), (97.6, 66.7)]},
        {"span": span, "mat": "suiteCeil", "pts": [(97.6, 62.5), (lo, 79.0)]},
        # Behind the last rows.
        {"span": span, "mat": "black", "pts": [(lo, _asm_z(_ASM_LOW, 45)), (lo, 79.0)]},
        {"span": span, "mat": "slab", "pts": [(up, ztop), (up, 118.0), (up, _asm_roof(162.0))]},
    ]


def _asm_panels():
    out = []
    P3 = lambda p: (47.0 + p[0], 25.0 + p[1], p[2])
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": [P3(p) for p in pts], "out": o})
    cuts = lambda a, b, step: [a + (b - a) * i / n for n in (max(1, math.ceil(abs(b - a) / step)),) for i in range(n + 1)]
    pairs = lambda v: list(zip(v, v[1:]))

    def flat(mat, x0, x1, y0, y1, z, up=1, step=40.0):
        for a, b in pairs(cuts(x0, x1, step)):
            for c, d in pairs(cuts(y0, y1, step)):
                put(mat, [(a, c, z), (b, c, z), (b, d, z), (a, d, z)], (0, 0, up))

    def up_x(mat, x, y0, y1, z0, z1, o, step=30.0):
        for a, b in pairs(cuts(y0, y1, step)):
            put(mat, [(x, a, z0), (x, b, z0), (x, b, z1), (x, a, z1)], (o, 0, 0))

    def up_y(mat, y, x0, x1, z0, z1, o):
        put(mat, [(x0, y, z0), (x1, y, z0), (x1, y, z1), (x0, y, z1)], (0, o, 0))

    for sy in (-1, 1):
        # ---- The long wall: a door toward each end, a rail in the school's
        # color along its top, the walk behind it to the first row; at the
        # near one's middle a way down to the floor, at the far one's the
        # press's counter.
        W = sy * _ASM_WALL
        gap = (-3.0, 3.2) if sy > 0 else (-6.9, -1.9)
        xs = sorted({x for x, _ in _ASM_TOP} | {-x for x, _ in _ASM_TOP} | {s * v for s in (-1, 1) for v in (60.1, 66.0)} | set(gap))
        for a, b in pairs(xs):
            m = (a + b) / 2
            hole = 60.1 < abs(m) < 66.0
            opened = gap[0] < m < gap[1]
            za, zb = _asm_top(a), _asm_top(b)
            if opened and sy > 0:
                continue
            foot = 7.0 if hole else 6.1 if opened else 0.0
            put("cream", [(a, W, foot), (b, W, foot), (b, W, zb - 0.55), (a, W, za - 0.55)], (0, -sy, 0))
            put("trim", [(a, W, za - 0.55), (b, W, zb - 0.55), (b, W, zb), (a, W, za)], (0, -sy, 0))
            put("trim", [(a, W, za), (b, W, zb), (b, W + sy * 0.9, zb), (a, W + sy * 0.9, za)], (0, 0, 1))
            back = lambda x: max(3.4, _asm_z(_ASM_LOW, max(0.0, (math.hypot(x, _ASM_WALL + _ASM_R) - 25.0 - _ASM_R - 24.0) / 2.5)) - 1.2)
            put("cream", [(a, W + sy * 0.9, max(foot, back(a))), (b, W + sy * 0.9, max(foot, back(b))), (b, W + sy * 0.9, zb), (a, W + sy * 0.9, za)], (0, sy, 0))
        for s in (-1, 1):
            # (The doors' ways through.)
            a, b = s * 60.1, s * 66.0
            up_y("concourse", W + sy * 9.0, min(a, b), max(a, b), 0.0, 7.0, -sy)
            flat("suiteCeil", min(a, b), max(a, b), min(W, W + sy * 9.0), max(W, W + sy * 9.0), 7.0, -1)
            flat("tunnelFloor", min(a, b), max(a, b), min(W, W + sy * 9.0), max(W, W + sy * 9.0), 0.02)
            for x, o in ((a, s), (b, -s)):
                up_x("cream", x, min(W, W + sy * 9.0), max(W, W + sy * 9.0), 0.0, 7.0, o)
            # (The small scoreboard over each, a sign at each of its ends.)
            y = W - sy * 0.75
            x0, x1 = sorted((s * 55.6, s * 72.4))
            for m, u0, u1, z0, z1, off in (("trim", x0, x1, 8.75, 11.45, 0.0), ("black", x0 + 2.9, x1 - 2.9, 8.95, 11.25, 0.13), ("plaster", x0 + 0.3, x0 + 2.6, 8.95, 11.25, 0.13), ("plaster", x1 - 2.6, x1 - 0.3, 8.95, 11.25, 0.13)):
                up_y(m, y - sy * off, u0, u1, z0, z1, -sy)
            flat("trim", x0, x1, min(y, W), max(y, W), 11.45)
            flat("trim", x0, x1, min(y, W), max(y, W), 8.75, -1)
            for x, o in ((x0, -1), (x1, 1)):
                up_x("trim", x, min(y, W), max(y, W), 8.75, 11.45, o)
        # (The walk, to where the wall cuts the first row's front.)
        reach = math.sqrt((_ASM_LOW["front"] + 25.0 + _ASM_R) ** 2 - (_ASM_WALL + _ASM_R) ** 2)
        ws = sorted({*cuts(-reach, reach, 13.0), *(gap if sy > 0 else ())})
        yb = lambda x: math.sqrt((_ASM_LOW["front"] + 25.0 + _ASM_R + 0.05) ** 2 - x * x) - _ASM_R
        for a, b in pairs(ws):
            if sy > 0 and gap[0] <= a and b <= gap[1]:
                # (Steps down through it.)
                n = 5
                for i in range(n):
                    z = 3.4 * (i + 1) / n
                    y0, y1 = W + 3.4 * i / n, W + 3.4 * (i + 1) / n
                    up_y("concreteL", y0, a, b, z - 3.4 / n, z, -1)
                    flat("concreteL", a, b, y0, y1, z)
                for x, o in ((a, 1), (b, -1)):
                    if x in gap:
                        up_x("cream", x, W, W + 3.4, 0.0, 3.4, o)
                        up_x("cream", x, W, W + 0.9, 3.4, _asm_top(x), o)
                continue
            put("slab", [(a, W + sy * 0.9, 3.4), (b, W + sy * 0.9, 3.4), (b, sy * yb(b), 3.4), (a, sy * yb(a), 3.4)], (0, 0, 1))
        if sy < 0:
            # (Under the counter: the pale door.)
            up_y("alum", W - 0.4, gap[0], gap[1], 0.0, 6.1, 1)
        # ---- The platform along the floor, its four rows of benches in two
        # runs (the seats: _asm_blocks).
        for x0, x1 in ((-57.5, -4.6), (4.6, 57.5)):
            y0, y1 = sorted((sy * 33.0, sy * 35.2))
            flat("slab", x0, x1, y0, y1, 0.6)
            up_y("wood", sy * 33.0, x0, x1, 0.0, 0.6, -sy)
            for x, o in ((x0, -1), (x1, 1)):
                up_x("black", x, y0, y1, 0.0, 0.6, o)
            for r in range(4):
                y, z = 35.2 + 2.075 * (r + 1), 0.6 + 1.02 * r
                up_y("wood", sy * (y - 1.05), x0, x1, z + 0.95, z + 1.4, -sy)
                flat("wood", x0, x1, *sorted((sy * (y - 1.05), sy * (y - 0.1))), z + 1.4)
        # ---- The pale balcony front's dark slots.
        for i in range(-22, 23):
            t0 = 0.0145 * (i * 2 + 0.36) / 1.0
            t1 = t0 + 0.0082
            for t in (t0,):
                if abs(math.degrees(t1)) > _ASM_T - 0.4 or abs(math.degrees(t0)) > _ASM_T - 0.4:
                    continue
                at = lambda th, D, z: ((D + 25.0 + _ASM_R) * math.sin(th), sy * ((D + 25.0 + _ASM_R) * math.cos(th) - _ASM_R), z)
                put("black", [at(t0, 96.55, 63.13), at(t1, 96.55, 63.13), at(t1, 95.85, 63.62), at(t0, 95.85, 63.62)], (0, -sy, -1))
    for sx in (-1, 1):
        # ---- The stands' concrete ends, up to the roof and in to where the
        # two of them meet over the basket.
        for sy in (-1, 1):
            n = (-sx * math.cos(math.radians(_ASM_T)), sy * math.sin(math.radians(_ASM_T)), 0)
            up_z = lambda D: _asm_z(_ASM_LOW, max(0.0, (D - _ASM_LOW["front"]) / _ASM_LOW["rd"] - 1.0)) - 0.6
            meet = _ASM_R / math.cos(math.radians(_ASM_T)) - 25.0 - _ASM_R
            corner = (56.4 + _ASM_R) / math.cos(math.radians(_ASM_T)) - 25.0 - _ASM_R
            for a, b in pairs([*cuts(meet, corner, 16.0), *cuts(corner, 137.2, 16.0)[1:]]):
                (xa, ya), (xb, yb_) = _asm_side(a), _asm_side(b)
                za, zb = (_ASM_LEAN - ya, _ASM_LEAN - yb_) if b <= corner + 0.1 else (up_z(a), up_z(b))
                ta, tb = _asm_roof(ya) + 0.3, _asm_roof(yb_) + 0.3
                if za > ta:
                    # (All of its foot over the roof but the last of it.)
                    if zb > tb:
                        continue
                    f = (za - ta) / ((za - ta) - (zb - tb))
                    xa, ya = xa + (xb - xa) * f, ya + (yb_ - ya) * f
                    za = ta = _ASM_LEAN - ya
                m = cuts(0.0, 1.0, 20.0 / max(20.0, tb - zb))
                for g, h in pairs(m):
                    q = [(xa, ya, za + (ta - za) * g), (xb, yb_, zb + (tb - zb) * g), (xb, yb_, zb + (tb - zb) * h), (xa, ya, za + (ta - za) * h)]
                    if math.dist(q[0], q[3]) < 0.01:
                        q = q[:3]
                    put("pilaster", [(sx * x, sy * y, z) for x, y, z in q], n)
        # ---- The face between them, leaning out over the walk.
        fx = lambda z: (_ASM_LEAN - z + _ASM_R) * math.tan(math.radians(_ASM_T))
        half = lambda z: _ASM_LEAN - z
        zs = [_ASM_FACE, 51.0, 57.0, 63.0, 69.0, 75.0, 80.0, 84.3]
        for a, b in pairs(zs):
            k = 5 if a < 60 else 3
            for i in range(k):
                f, g = -1 + 2 * i / k, -1 + 2 * (i + 1) / k
                put("plaster", [(sx * fx(a), f * half(a), a), (sx * fx(a), g * half(a), a), (sx * fx(b), g * half(b), b), (sx * fx(b), f * half(b), b)], (-sx, 0, -0.5))
        # (Its dark slots, in a line low down.)
        for y in (-39.7, -36.4, -29.0, -16.6, -12.9, -5.8, -2.4, 1.0, 7.5, 11.3, 14.4, 21.0, 24.5, 31.2, 34.4):
            z = 51.8
            put("black", [(sx * (fx(z + dz) - 0.12), y + dy, z + dz) for dy, dz in ((-1.15, -0.3), (1.15, -0.3), (1.15, 0.3), (-1.15, 0.3))], (-sx, 0, -0.5))
        # ---- The walk behind the baskets, its floor, the walls round it.
        k = _ASM_BACK
        x0 = _ASM_END["front"] + _ASM_END["rd"] * _ASM_END["rows"]
        bx, by = (56.4 + _ASM_R) * math.tan(math.radians(_ASM_T)), 56.4
        put("slab", [(sx * x0, -_ASM_WALL, _ASM_WALK), (sx * x0, _ASM_WALL, _ASM_WALK), (sx * k, 33.0, _ASM_WALK), (sx * k, -33.0, _ASM_WALK)], (0, 0, 1))
        for sy in (-1, 1):
            for a in ((96.0, _ASM_WALL), (k, 33.0)):
                put("slab", [(sx * a[0], sy * a[1], _ASM_WALK), (sx * bx, sy * by, _ASM_WALK), (sx * x0, sy * _ASM_WALL, _ASM_WALK)], (0, 0, 1))
        zt = _ASM_FACE if sx > 0 else 30.0
        ys = sorted({-33.0, 33.0, *(y + o for y in _ASM_STRIPES for o in (-3.4, 3.4))})
        for a, b in pairs(ys):
            m = (a + b) / 2
            striped = any(abs(m - y) < 3.4 for y in _ASM_STRIPES)
            up_x("trim" if striped else "cream", sx * k, a, b, _ASM_WALK, zt, -sx)
        for sy in (-1, 1):
            # (Beside it, back from the foot of the stand's end.)
            t = (47.0 - 33.0) / (by - 33.0)
            mx = k + (bx - k) * t
            put("cream", [(sx * k, sy * 33.0, _ASM_WALK), (sx * bx, sy * by, _ASM_WALK), (sx * bx, sy * by, _ASM_LEAN - by), (sx * mx, sy * 47.0, _ASM_FACE), (sx * k, sy * 33.0, _ASM_FACE)], (-sx, -sy * 0.45, 0))
            put("cream", [(sx * fx(_ASM_FACE), sy * 47.0, _ASM_FACE), (sx * bx, sy * by, _ASM_LEAN - by), (sx * mx, sy * 47.0, _ASM_FACE)], (0, 0, -1))
            put("cream", [(sx * fx(_ASM_FACE), sy * 47.0, _ASM_FACE), (sx * mx, sy * 47.0, _ASM_FACE), (sx * k, sy * 33.0, _ASM_FACE), (sx * fx(_ASM_FACE), sy * 33.0, _ASM_FACE)], (0, 0, -1))
        flat("cream", *sorted((sx * fx(_ASM_FACE), sx * k)), -33.0, 33.0, _ASM_FACE, -1)
        # (Past the benches' ends, on from the long walls to the walk.)
        for sy in (-1, 1):
            way = sx > 0 and sy > 0
            up_y("cream", sy * _ASM_WALL, *sorted((sx * 96.0, sx * (x0 + 0.02))), 0.0 if way else _ASM_WALK - 5.0, _ASM_WALK, -sy)
            if not way:
                up_x("riser", sx * (x0 + 0.02), *sorted((sy * 42.0, sy * _ASM_WALL)), _ASM_WALK - 5.0, _ASM_WALK, -sx)
        # (Its low front over the last row, open at the aisles; at the right
        # end on over the way in under it.)
        for a, b in ((-42.0, -25.2), (-20.4, -2.5), (2.5, 20.4), (25.2, 42.0)):
            up_x("cream", sx * (x0 + 0.02), a, b, _ASM_WALK - 0.8, _ASM_WALK + 1.5, -sx)
            up_x("cream", sx * (x0 + 0.5), a, b, _ASM_WALK, _ASM_WALK + 1.5, sx)
            flat("cream", *sorted((sx * (x0 + 0.02), sx * (x0 + 0.5))), a, b, _ASM_WALK + 1.5)
        # ---- The benches' planks (their seats: _asm_blocks).
        for y0, y1, r0 in _ASM_BENCHES[sx]:
            for r in range(r0, _ASM_END["rows"]):
                x, z = _ASM_END["front"] + _ASM_END["rd"] * (r + 1), _ASM_END["rise"] * r
                up_x("wood", sx * (x - 0.98), y0, y1, z + 0.95, z + 1.4, -sx, 90.0)
                flat("wood", *sorted((sx * (x - 0.98), sx * (x - 0.08))), y0, y1, z + 1.4, 1, 90.0)
        # The floor out to the walls: wood, a carpet in the school's color
        # before the first row and off to the doors.
        flat("woodLight", *sorted((sx * 60.0, sx * 98.0)), -_ASM_WALL, _ASM_WALL, 0.0)
        flat("trim", *sorted((sx * 59.6, sx * 62.7)), -_ASM_WALL, _ASM_WALL, 0.07)
        for sy in (-1, 1):
            flat("trim", *sorted((sx * 57.6, sx * 66.0)), *sorted((sy * 33.2, sy * _ASM_WALL)), 0.09)
    for sy in (-1, 1):
        flat("woodLight", -60.0, 60.0, *sorted((sy * 37.0, sy * _ASM_WALL)), 0.0)
    # ---- The way in under the right end's walk, by the near wall: open
    # behind the benches' end, dark red walls in under it.
    x0 = _ASM_END["front"] + _ASM_END["rd"] * _ASM_END["rows"]
    up_x("cream", x0 + 0.02, 29.6, _ASM_WALL + 0.2, 14.4, _ASM_WALK + 1.5, -1)
    up_x("trim", x0 + 14.0, 29.6, _ASM_WALL, 0.0, 14.4, -1)
    up_y("trim", _ASM_WALL, x0, x0 + 14.0, 0.0, 14.4, -1)
    up_y("trim", 29.6, x0, x0 + 14.0, 0.0, 14.4, 1)
    flat("suiteCeil", x0, x0 + 14.0, 29.6, _ASM_WALL, 14.4, -1)
    flat("trim", 62.7, x0 + 14.0, 30.4, _ASM_WALL, 0.05)
    # ---- The press's counter over the far wall.
    y = -_ASM_WALL + 0.55
    put("trim", [(-15.7, y, 6.1), (16.3, y, 6.1), (16.3, y, 10.1), (-15.7, y, 10.1)], (0, 1, 0))
    flat("alum", -15.7, 16.3, y - 2.6, y, 10.1)
    flat("trim", -15.7, 16.3, -_ASM_WALL, y, 6.1, -1)
    up_y("trim", y - 2.6, -15.7, 16.3, 7.3, 10.1, -1)
    for x, o in ((-15.7, -1), (16.3, 1)):
        up_x("trim", x, -54.4, y, 3.4, 10.1, o)
        up_x("trim", x - o * 0.1, -54.4, y, 7.3, 10.1, -o)
    flat("slab", -15.6, 16.2, -54.6, y - 2.6, 7.3)
    # ---- The left end's balcony: its front (the ribbon board on it is
    # _asm_boards), five rows, dark rooms behind them between pale posts.
    X, z0 = -91.5, 30.0
    flat("cream", -_ASM_BACK, X, -45.6, 45.6, z0, -1)
    for r in range(5):
        a, b, z = X - 1.0 - 2.7 * r, X - 1.0 - 2.7 * (r + 1), 31.6 + 1.25 * r
        flat("tread", b, a, -45.6, 45.6, z, 1, 50.0)
        if r:
            up_x("riser", a, -45.6, 45.6, z - 1.25, z, 1, 50.0)
    up_x("trim", X, -45.6, 45.6, 33.25, 33.6, 1, 50.0)
    up_x("black", X - 1.0, -45.6, 45.6, 31.6, 33.6, -1, 50.0)
    flat("trim", X - 1.0, X, -45.6, 45.6, 33.6, 1, 50.0)
    xb = X - 1.0 - 2.7 * 5
    flat("suiteFloor", -_ASM_BACK - 9.0, xb, -45.6, 45.6, 36.6)
    up_x("suiteWall", -_ASM_BACK - 9.0, -45.6, 45.6, 36.6, _ASM_FACE, 1)
    flat("suiteCeil", -_ASM_BACK - 9.0, -_ASM_BACK, -33.0, 33.0, _ASM_FACE, -1)
    for s in (-1, 1):
        up_y("cream", s * 45.6, -_ASM_BACK - 9.0, X, 30.0, 33.6, s)
        put("cream", [(X - 1.0, s * 45.35, 31.6), (xb, s * 45.35, 36.6), (xb, s * 45.35, 39.0), (X - 1.0, s * 45.35, 33.6)], (0, -s, 0))
        up_y("cream", s * 45.35, -_ASM_BACK - 9.0, xb, 36.6, _ASM_FACE, -s)
    # (The black cloth from the lamps' truss up to the roof.)
    for i in range(_ASM_RINGS):
        (xa, ya), (xb, yb_) = _asm_ring(i), _asm_ring(i + 1)
        q = [(xa, ya, _ASM_RING + 5.5), (xb, yb_, _ASM_RING + 5.5), (xb, yb_, _asm_roof(yb_)), (xa, ya, _asm_roof(ya))]
        for o in (-1, 1):
            put("black", q, (o * (xa + xb), o * (ya + yb_) * 2.7, 0))
    # (The dark hatch in the left end's face, its ladder's cage.)
    for a, b in ((72.0, 80.0),):
        put("black", [(-(fx(a) - 0.13), -2.4, a), (-(fx(a) - 0.13), 2.4, a), (-(fx(b) - 0.13), 2.4, b), (-(fx(b) - 0.13), -2.4, b)], (1, 0, -0.5))
    return out


# (The benches behind the baskets, from the middle: from, to, the first row -
# the outer ones start over the doors; the right end's near one leaves the way
# in open.)
_ASM_BENCHES = {
    -1: [(-41.6, -25.0, 4), (-20.5, -2.4, 0), (2.4, 20.5, 0), (25.0, 41.6, 4)],
    1: [(-41.6, -25.0, 4), (-20.5, -2.4, 0), (2.4, 20.5, 0), (25.0, 29.6, 0)],
}


def _asm_blocks():
    out = []
    e = _ASM_END
    for sx in (-1, 1):
        face = 180 if sx > 0 else 0
        for y0, y1, r0 in _ASM_BENCHES[sx]:
            out.append({"at": (47.0 + sx * (e["front"] + e["rd"] * r0), 25.0 + (y0 + y1) / 2), "face": face, "w": y1 - y0, "rows": e["rows"] - r0, "pitch": e["rd"], "z0": max(0.03, e["rise"] * r0), "rise": e["rise"], "kind": "plank", "seatW": 1.55, "mats": ("tread", "black")})
        for y in (-22.75, 0.0, 22.75):
            # (An aisle between: two steps to a row, pale.)
            w = 4.5 if y else 4.8
            out.append({"at": (47.0 + sx * e["front"], 25.0 + y), "face": face, "w": w, "rows": e["rows"] * 2, "pitch": e["rd"] / 2, "z0": 0.03, "rise": e["rise"] / 2, "kind": None, "mats": ("treadL", "riserL")})
    for sy in (-1, 1):
        for x in (-31.05, 31.05):
            out.append({"at": (47.0 + x, 25.0 + sy * 35.2), "face": -90.0 * sy, "w": 52.9, "rows": 4, "pitch": 2.075, "z0": 0.6, "rise": 1.02, "kind": "plank", "seatW": 1.55, "mats": ("tread", "black")})
    # The left end's balcony (its floors: _asm_panels).
    for a, b in ((-45.0, -23.0), (-19.0, 19.0), (23.0, 45.0)):
        for r in range(5):
            out.append({"at": (47.0 - 92.5 - 2.7 * r, 25.0 + (a + b) / 2), "face": 0, "w": b - a, "rows": 1, "pitch": 2.7, "z0": 31.6 + 1.25 * r, "foot": 31.6 + 1.25 * r, "rise": 0.0, "kind": "lower", "seatW": 1.75})
    return out


def _asm_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(47.0 + v for v in x)), "y": tuple(sorted(25.0 + v for v in y)), "z": z}
    # The posts behind the left end's balcony.
    out = [box("cream", (-108.8, -106.8), (y - 1.1, y + 1.1), (36.6, _ASM_FACE)) for y in (-33.0, -11.0, 11.0, 33.0)]
    # The speakers along the truss's long sides: three curved runs of boxes to
    # each, a big square one between them.
    for sy in (-1, 1):
        for x in (-42.0, 0.0, 39.0):
            for i in range(6):
                z, o = 75.5 - 2.15 * i, 0.09 * i * i
                out.append(box("black", (x - 2.0, x + 2.0), (sy * (43.5 - o) - 1.3, sy * (43.5 - o) + 1.3), (z - 2.05, z)))
        for x in (-57.0, 19.0):
            out.append(box("black", (x - 2.4, x + 2.4), (sy * 43.0 - 1.5, sy * 43.0 + 1.5), (63.5, 71.5)))
    return out


def _asm_cables():
    out = []
    pipe = lambda mat, r, *line: out.append({"mat": mat, "line": [(47.0 + x, 25.0 + y, z) for x, y, z in line], "r": r})
    # The rail along each platform's front, open at its ends.
    for sy in (-1, 1):
        for x0, x1 in ((-55.0, -7.0), (7.0, 55.0)):
            for z in (2.0, 3.9):
                pipe("black", 0.07, (x0, sy * 33.3, z), (x1, sy * 33.3, z))
            for i in range(9):
                x = x0 + (x1 - x0) * i / 8
                pipe("black", 0.06, (x, sy * 33.3, 0.6), (x, sy * 33.3, 3.9))
    # Round the open ends of the outer benches, and up along the way in by the
    # right end's.
    e = _ASM_END
    for sx in (-1, 1):
        for sy in (-1, 1):
            if (sx, sy) == (1, 1):
                continue
            x = sx * (e["front"] + e["rd"] * 4 - 0.2)
            for z in (0.3, 7.0):
                pipe("black", 0.07, (x, sy * 25.2, z), (x, sy * 41.4, z))
            for i in range(14):
                y = sy * (25.2 + 16.2 * i / 13)
                pipe("black", 0.05, (x, y, 0.0), (x, y, 7.0))
    for i in range(e["rows"]):
        x, z = e["front"] + e["rd"] * i, e["rise"] * i
        pipe("black", 0.06, (x, 29.75, z), (x, 29.75, z + 3.6), (x + e["rd"], 29.75, z + 3.6))
    # The rails over the walks' fronts, the left end's balcony's.
    x0 = e["front"] + e["rd"] * e["rows"] + 0.25
    for sx in (-1, 1):
        for a, b in ((-42.0, -25.2), (-20.4, -2.5), (2.5, 20.4), (25.2, 42.0)):
            pipe("steel", 0.07, (sx * x0, a, _ASM_WALK + 2.9), (sx * x0, b, _ASM_WALK + 2.9))
    # ---- The black oval truss under the roof: two chords, the web between.
    ring = lambda i, z: (*_asm_ring(i), z)
    for i in range(_ASM_RINGS):
        for z in (_ASM_RING, _ASM_RING + 5.5):
            pipe("black", 0.35, ring(i, z), ring(i + 1, z))
        pipe("black", 0.2, ring(i, _ASM_RING), ring(i, _ASM_RING + 5.5))
        pipe("black", 0.2, ring(i, _ASM_RING + 5.5 * (i % 2)), ring(i + 1, _ASM_RING + 5.5 * ((i + 1) % 2)))
    return out


def _assembly():
    return {
        "OVAL": {"side": 190.0, "end": 20.836},
        "SIDE_BACK": 18.5,
        "END_BACK": 58.418,
        "WALLED": (-44.0, 138.0),
        "WALL": "plain",
        "SEAT": "#a5141f",
        "TRIM": "#8f1420",
        "CREAM": "#d2cabd",
        "PLASTER": "#c2b7a2",
        "PILASTER": "#988d7d",
        "SLAB": "#77736d",
        "TREAD": "#55534f",
        "RISER": "#4a4845",
        "RISER_L": "#6f7577",
        "STEPS": "#565250",
        "WOOD": "#c0913a",
        "WOOD_LIGHT": "#d9b373",
        "SUITE_WALL": "#3a3632",
        "CEIL": "#6a5f50",
        "STEEL": "#3c3c3e",
        "HOUSE": 0.3,
        "ROOF": "closed",
        "ROOF_Z": 84.0,
        "CATWALK_Z": 70.0,
        "SPEAKERS": [],
        "CLOSED": {
            "across": [(y, _asm_roof(y)) for y in (0.0, 20.0, 40.0, 60.0, 80.0, 100.0, 120.0, 140.0, 165.0)],
            "to": (142.0, 163.0),
            "houseUp": 0.12,
            "stems": {"every": 9.0, "w": 1.7, "deep": 0.5, "mat": "cream"},
            "lamps": [(x, y) for x, y in ((8.0, 44.0), (24.0, 44.0), (40.0, 42.0), (56.0, 36.0), (70.0, 24.0), (75.0, 8.0))],
        },
        "LAMP_COLOR": (1.0, 0.985, 0.95),
        "BANNERS_END": 47.0 - 86.6,
        "BANNERS_END_Z": 66.6,
        "BANNERS_NEXT": 47.0 + 97.0,
        "BANNERS_NEXT_Z": 44.6,
        "BANNERS_LONG": 50.0,
        # (Any more of them along the lamps' truss.)
        "BANNERS_BACK": 1.5,
        "BANNERS_Z": 78.6,
        "DECKS": {
            "at": {"ribbon": 97.6, "ribbons": [(30.0, 30.0), (30.0, 33.2)], "upper": (97.6, 66.7), "top": (136.3, _asm_z(_ASM_UP, 15))},
            "aisleW": 4.0,
            "railMat": "trim",
            "stepLights": True,
            "decks": _asm_decks(),
            "strips": _asm_strips(),
            "panels": [
                *_asm_panels(),
                *({"mat": "ribbon", "pts": [(47.0 - 91.5, 25.0 + a, 30.0), (47.0 - 91.5, 25.0 + b, 30.0), (47.0 - 91.5, 25.0 + b, 33.25), (47.0 - 91.5, 25.0 + a, 33.25)], "out": (1, 0, 0)} for a, b in ((-45.6, 45.6),)),
            ],
            "blocks": _asm_blocks(),
            "boxes": _asm_boxes(),
            "cables": _asm_cables(),
        },
    }


# (Grey: any school's of its size.)
ARENAS["assembly"] = {**_assembly(), "SEAT": NEUTRAL_SEAT, "TRIM": "#3b4049"}
ARENAS["school-BLO"] = _assembly()


# PAULEY PAVILION, Los Angeles (1965, all but rebuilt in 2012), UCLA's - and, in
# grey, one of the three buildings a school with 12,500 seats or more plays in
# (bowlData.ts COLLEGE_BOWLS). Measured (2026-12-24) off eight photos from its
# seats, their cameras solved from the court's own lines and held against each
# other: within a foot or so. Pictures: arenas/college/3-large-pauley. North is
# the far side, west (the students and the band) the left end.
#   One bowl of eight flats: stands pulled out to the floor along the sides and
# behind the baskets, the corners open between them down to the floor; behind
# them fifteen rows all round over a low wall, chairs with black backs, the
# first six rows blue, the rest and the deck over them black; a walk with a
# parapet over it, doors out through that; eleven rows more. Over the last ones
# a low yellow ceiling, its edge a yellow band with a ribbon board all round;
# from there up dark, a flat roof on grey trusses both ways. A board on the wall
# across each corner, over a way out.
def _pau_x(D, back=0.0):
    # Where a side's flat turns into the corner's, along the court, D out.
    return 82.63 + 0.41421 * D - back


def _pau_y(D, back=0.0):
    # And an end's, across it.
    return 31.1 + 0.41421 * D - back


def _pau_c(t, D):
    # A point on a corner's flat, t ft along it from its middle toward the end.
    n, m = D + 76.1, 36.4 + t
    return ("P", round((n + m) / math.sqrt(2), 3), round((n - m) / math.sqrt(2), 3))


_PAU_END = 29.5  # an end's rows, so much further past the baseline
_PAU_A = {"front": 38.1, "rows": 15, "rd": 2.8, "z0": 10.6, "rise": (1.21, 0.016)}
_PAU_B = {"front": 89.0, "rows": 11, "rd": 2.84, "z0": 34.5, "rise": (1.5, 0.0)}
_PAU_WALK = 29.7
_PAU_TOP = 51.0
_PAU_SOFFIT = 53.9
_PAU_WASH = 12.0  # (a foot of it)
_PAU_WAY = {"stairs": (), "exit": True, "sign": 0.4, "signMat": "boxFront", "accent": "boxFront", "wayMat": "slab", "endMat": "boxFront", "foot": _PAU_WALK, "door": 8.6, "h0": 2.0, "h1": 2.0, "hb": 0.3, "deep": 3.0}


def _pau_decks():
    # The stands pulled out along the sides: the far one a walk nearer.
    low = {"kind": "lower", "mats": ("tread", "riser", "concreteL"), "wall": "riser", "ends": [(0.0, "riser", 0.0)], "handrails": "loops", "aisles": [S(19.4), S(55.2), S(66.9)], "aisleW": 3.4, "on": 10.6, "z0": 1.0, "rise": (0.955, 0.0)}
    at_bend = [(38.0, S(_pau_x(38.0, 2.3))), (90.0, S(_pau_x(90.0, 2.3)))], [(38.0, E(_pau_y(38.0, 2.3))), (90.0, E(_pau_y(90.0, 2.3)))]
    over = [(80.0, S(_pau_x(80.0, 2.3))), (125.0, S(_pau_x(125.0, 2.3)))], [(80.0, E(_pau_y(80.0, 2.3))), (125.0, E(_pau_y(125.0, 2.3)))]
    # (Rows 14 and 15 give way to a platform: along the near side but for its
    # middle, behind the baskets, round the right end's near half.)
    flat = [
        ("from", "nr", S(80.8), "nr", S(57.2)), ("from", "nr", S(53.2), "nr", S(21.4)), ("from", "nl", S(21.4), "nl", S(53.2)), ("from", "nl", S(57.2), "nl", S(80.8)),
        ("end", E(30.4)),
    ]
    decks = [
        {**low, "span": ("side", S(68.7), "far"), "front": 12.0, "rows": 9, "rd": 2.88},
        {**low, "span": ("side", S(68.7), "near"), "front": 20.0, "rows": 7, "rd": 2.56, "z0": 1.3, "rise": (0.93, 0.0), "kinds": [(("side", S(68.7), "near"), 6, 7, "third")]},
        {
            **_PAU_A, "span": ("ring",), "kind": "lower", "mats": ("tread", "riser", "concreteL"), "wall": "slab", "lip": 0.35, "cap": "alum",
            "handrails": "loops", "aisleW": 3.6, "on": _PAU_WALK,
            "aisles": [S(19.4), S(55.2), S(82.8), E(0.0), E(32.4), *at_bend, {"at": _pau_c(0.0, 60.0), "rows": (6, 15)}],
            "kinds": [(("ring",), 6, 15, "dark")],
            "short": [(g, 13) for g in flat],
        },
        {
            **_PAU_B, "span": ("ring",), "kind": "dark", "mats": ("tread", "riser", "concreteL"), "wall": "slab", "foot": _PAU_WALK, "lip": 2.0, "cap": "slab", "jut": ("boxFront", 0.3),
            "handrails": False, "aisleW": 3.6, "on": _PAU_TOP,
            "aisles": [S(22.2), S(56.5), S(96.0), E(52.3), *over, _pau_c(-13.7, 105.0), _pau_c(13.7, 105.0)],
            "late": [(("from", q, S(98.0, 95.0), q, S(_pau_x(95.0, 4.2), 95.0)) if q in ("fr", "nl") else ("from", q, S(_pau_x(95.0, 4.2), 95.0), q, S(98.0, 95.0)), 4) for q in ("fl", "fr", "nl", "nr")]
            + [(("corner", _pau_c(-11.8, 95.0), _pau_c(11.8, 95.0)), 4)],
            "ways": [{**_PAU_WAY, "at": [S(43.8)], "w": 11.4, "rows": (0, 4)}, {**_PAU_WAY, "at": [E(36.8)], "w": 15.4, "rows": (0, 4)}],
        },
    ]
    return decks


def _pau_strips():
    n = 40.0
    out = [
        # The walk between the two, and behind the last row.
        {"span": ("ring",), "mat": "slab", "pts": [(80.1, _PAU_WALK), (89.0, _PAU_WALK)], "step": n},
        {"span": ("ring",), "mat": "slab", "pts": [(120.24, _PAU_TOP), (122.0, _PAU_TOP)], "step": n},
        # The yellow over it: the wall, the ceiling, its edge; the ribbon board.
        {"span": ("ring",), "mat": "cream", "pts": [(122.0, _PAU_TOP), (122.0, 58.0), (85.4, _PAU_SOFFIT), (85.4, 61.6)], "step": n, "n": 1},
        {"span": ("ring",), "mat": "black", "pts": [(85.4, _PAU_SOFFIT), (84.7, 54.2), (84.7, 54.6)], "step": n},
        {"span": ("ring",), "mat": "ribbon", "pts": [(84.7, 54.6), (84.7, 57.7)]},
        {"span": ("ring",), "mat": "black", "pts": [(84.7, 57.7), (85.4, 57.9)], "step": n},
        # And on up: dark, back to the building's own walls.
        {"span": ("ring",), "mat": "fascia", "pts": [(85.4, 61.6), (120.0, 61.6), (120.0, 79.4)], "step": n},
        # The boards on the walls across the corners.
        {"span": ("corner", _pau_c(-10.7, 37.4), _pau_c(10.7, 37.4)), "mat": "black", "pts": [(37.4, 8.6), (37.4, 12.3)]},
        {"span": ("corner", _pau_c(-10.9, 37.4), _pau_c(10.9, 37.4)), "mat": "black", "pts": [(37.9, 8.55), (37.45, 8.55), (37.45, 12.35), (37.9, 12.35), (37.9, 8.55)], "ends": "black"},
    ]
    return out


def _pau_platforms():
    # The platforms in the last two rows' place, a rail along each.
    out = []
    for a, b, q in ((57.3, 80.7, "nl"), (21.5, 53.1, "nl"), (57.3, 80.7, "nr"), (21.5, 53.1, "nr")):
        g = ("from", q, S(a), q, S(b)) if q == "nl" else ("from", q, S(b), q, S(a))
        out += [{"span": g, "mat": "slab", "pts": [(75.0, 25.4), (75.0, _PAU_WALK), (80.1, _PAU_WALK)], "step": 40.0, "ends": "slab", "endPts": [(75.0, 25.4), (75.0, _PAU_WALK), (80.1, _PAU_WALK), (80.1, 27.0)]}]
        out += [{"span": g, "mat": "slab", "pts": [(75.0, _PAU_WALK), (75.25, _PAU_WALK)], "rail": 2.8, "step": 8.0}]
    for a, b in ((-30.3, -1.9), (1.9, 30.3)):
        for e in ("l", "r"):
            q0, q1 = (("f" if a < 0 else "n") + e, ("f" if b < 0 else "n") + e)
            g = ("from", q0, E(abs(a)), q1, E(abs(b))) if e == "r" else ("from", q1, E(abs(b)), q0, E(abs(a)))
            out += [{"span": g, "mat": "slab", "pts": [(75.0, 25.4), (75.0, _PAU_WALK), (80.1, _PAU_WALK)], "step": 40.0, "ends": "slab", "endPts": [(75.0, 25.4), (75.0, _PAU_WALK), (80.1, _PAU_WALK), (80.1, 27.0)]}]
            out += [{"span": g, "mat": "slab", "pts": [(75.0, _PAU_WALK), (75.25, _PAU_WALK)], "rail": 2.8, "step": 8.0}]
    return out


def _pau_openings():
    # The parapet where the rows over it start higher: its wall and the floor
    # behind it, the way out through it.
    out, walls = [], []
    side = lambda q, a, b: ("from", q, a, q, b) if q in ("fr", "nl") else ("from", q, b, q, a)
    # (An opening's side: up to its ceiling, and the wall's end over that.)
    jambs = [(89.0, _PAU_WALK), (100.36, _PAU_WALK), (100.36, 34.6), (89.0, 34.6)], [(89.0, 34.6), (89.6, 34.6), (89.6, 36.5), (89.0, 36.5)]
    for q in ("fl", "fr", "nl", "nr"):
        x0, x1 = 98.0, _pau_x(95.0, 4.2)
        for a, b in ((x0, 104.9), (112.0, x1)):
            out += [{"span": side(q, S(a, 95.0), S(b, 95.0)), "mat": "slab", "pts": [(89.0, _PAU_WALK), (89.0, 36.5), (89.6, 36.5), (89.6, 34.6), (100.36, 34.6)], "step": 40.0}]
        out += [{"span": side(q, S(104.9, 95.0), S(112.0, 95.0)), "mat": "slab", "pts": [(89.0, _PAU_WALK), (100.36, _PAU_WALK)], "step": 40.0}]
        walls += [{"at": S(x), "only": (q,), "mat": "boxFront", "pts": pts} for x in (104.9, 112.0) for pts in jambs]
        walls += [{"at": S(x), "only": (q,), "mat": "slab", "pts": [(89.0, 34.5), (100.36, 34.5), (100.36, 40.5), (89.0, 36.5)]} for x in (x0, x1)]
    for a, b in ((-11.8, -4.9), (4.9, 11.8)):
        out += [{"span": ("corner", _pau_c(a, 95.0), _pau_c(b, 95.0)), "mat": "slab", "pts": [(89.0, _PAU_WALK), (89.0, 36.5), (89.6, 36.5), (89.6, 34.6), (100.36, 34.6)], "step": 40.0}]
    out += [{"span": ("corner", _pau_c(-4.9, 95.0), _pau_c(4.9, 95.0)), "mat": "slab", "pts": [(89.0, _PAU_WALK), (100.36, _PAU_WALK)], "step": 40.0}]
    walls += [{"at": _pau_c(t, 95.0), "mat": "boxFront", "pts": pts} for t in (-4.9, 4.9) for pts in jambs]
    return out, walls


def _pau_panels():
    P3 = lambda x, y, z: (47.0 + x, 25.0 + y, z)
    out = []
    flat = lambda m, x0, x1, y0, y1, z: out.append({"mat": m, "pts": [P3(x0, y0, z), P3(x1, y0, z), P3(x1, y1, z), P3(x0, y1, z)], "out": (0, 0, 1)})
    # The floor out to the stands: wood, carpet over it along the near side and
    # across each end, on out at the corners.
    flat("woodLight", -72.7, 72.7, 37.0, 45.2, 0.02)
    flat("trim", -98.0, 98.0, 35.8, 43.7, 0.05)
    for e in (-1, 1):
        x0, x1 = sorted((e * 64.3, e * 72.7))
        flat("trim", x0, x1, -46.0, 35.8, 0.05)
        for s in (-1, 1):
            # (A corner's: from its stands' two ends out to the wall.)
            q = [(66.0, 34.4), (114.0, 34.4), (114.0, 46.6), (98.4, 62.6), (68.7, 62.6), (66.0, 40.0)]
            out.append({"mat": "woodLight", "pts": [P3(e * x, s * y, 0.03) for x, y in q], "out": (0, 0, 1)})
            # The way out under its board: dark, brown doors in it.
            pt = lambda t, z, o=0.12: P3(e * (114.2 - o + 36.4 + t) / math.sqrt(2), s * (114.2 - o - 36.4 - t) / math.sqrt(2), z)
            for a, b, z1, m, o in ((-6.4, 6.4, 8.3, "black", 0.12), (-3.2, -0.1, 7.6, "woodDark", 0.2), (0.1, 3.2, 7.6, "woodDark", 0.2)):
                out.append({"mat": m, "pts": [pt(a, 0.03, o), pt(b, 0.03, o), pt(b, z1, o), pt(a, z1, o)], "out": (-e, -s, 0)})
            # (A plain door in the wall beside it.)
            y = s * (25.0 + 38.1 - 0.12)
            out.append({"mat": "woodDark", "pts": [P3(e * 82.0, y, 0.03), P3(e * 88.4, y, 0.03), P3(e * 88.4, y, 7.6), P3(e * 82.0, y, 7.6)], "out": (0, -s, 0)})
    return out


def _pau_rails():
    # White pickets down the ends of the stands on the floor.
    out = []
    ln = lambda a, b, r=0.09: out.append({"mat": "plaster", "line": [(47.0 + a[0], 25.0 + a[1], a[2]), (47.0 + b[0], 25.0 + b[1], b[2])], "r": r})

    def run(at, n, z0, rise, pitch, h=3.7, per=3):
        for r in range(n):
            z, a, b = z0 + rise * r, pitch * r, pitch * (r + 1) - 0.12
            ln(at(a, z + h), at(b, z + h))
            ln(at(a, z + 0.35), at(b, z + 0.35))
            for i in range(per + 1):
                d = a + (b - a) * i / per
                ln(at(d, z if i in (0, per) else z + 0.35), at(d, z + h), 0.08 if i in (0, per) else 0.05)

    for e in (-1, 1):
        run(lambda d, z, e=e: (e * 68.9, -(37.0 + d), z), 9, 1.0, 0.955, 2.88)
        run(lambda d, z, e=e: (e * 68.9, 45.0 + d, z), 7, 1.3, 0.93, 2.56)
        for s in (-1, 1):
            if e > 0:
                run(lambda d, z, s=s: (72.7 + d, s * 34.5, z), 14, 0.35, 0.64, 2.93)
            else:
                run(lambda d, z, s=s: (-(79.5 + d), s * 34.5, z), 12, 0.35, 0.7, 2.9)
    return out


def _pau_blocks():
    end = {"aisles": (0.0, -32.5, 32.5), "aisleW": 3.6, "w": 68.8, "stepMat": "concreteL", "z0": 0.35}
    row = {"kind": "third", "seatW": 1.75, "rows": 2, "pitch": 3.0, "z0": 0.02, "rise": 0.0}
    return [
        # Behind the baskets: chairs at the right end, the students' and the
        # band's blue benches at the left.
        {**end, "at": (47.0 + 72.7, 25.0), "face": 180.0, "rows": 14, "pitch": 2.93, "rise": 0.64, "kind": "lower", "mats": ("tread", "riser")},
        {**end, "at": (47.0 - 79.5, 25.0), "face": 0.0, "rows": 12, "pitch": 2.9, "rise": 0.7, "kind": "bench", "seatW": 1.5, "mats": ("concreteL", "riser")},
        # Black folding chairs on the floor, along the walk on the near side. (The
        # two rows behind each basket: the game's own.)
        {**row, "at": (47.0, 25.0 + 41.4), "face": 270.0, "w": 137.0, "rows": 1, "aisles": (-55.2, -19.4, 19.4, 55.2), "aisleW": 3.4},
    ]


def _pau_boxes():
    B = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted((47.0 + x[0], 47.0 + x[1]))), "y": tuple(sorted((25.0 + y[0], 25.0 + y[1]))), "z": z}
    out = []
    for e in (-1, 1):
        for y in (-32.5, 0.0, 32.5):
            # (Up from the stands on the floor behind the baskets to the rows
            # behind them.)
            out.append(B("concreteL", (e * 113.0, e * 114.6), (y - 1.8, y + 1.8), (7.0, 9.7)))
    return out


def _pau_washes():
    # The yellow band's own light, from over its foot all round.
    out = []
    at = lambda f, w: out.append(((*f(78.0), 64.5), (*f(85.4), 59.8), (w, 1.0), _PAU_WASH * w))
    for e in (-1, 1):
        for x in (-100.0, -60.0, -20.0, 20.0, 60.0, 100.0):
            at(lambda D: (47.0 + x, 25.0 + e * (25.0 + D)), 38.0)
        for y in (-43.0, 0.0, 43.0):
            at(lambda D: (47.0 + e * (47.0 + _PAU_END + D), 25.0 + y), 40.0)
        for g in (-1, 1):
            for t in (-18.0, 18.0):
                at(lambda D: (47.0 + e * _pau_c(t, D)[1], 25.0 + g * _pau_c(t, D)[2]), 34.0)
    return out


def _pauley():
    opens, walls = _pau_openings()
    return {
        "SIDE_BACK": 12.0,
        "END_BACK": 12.0 + _PAU_END,
        "RC": 0.3,
        "FACETS": [(87.6, 37.0), (88.5, 36.07)],
        "SEAT_W": 1.78,
        "WALL": "plain",
        "SEAT": "#1d59c4",
        "SEAT_SHELL": "#17181b",
        "SEAT_DARK": "#1a1b21",
        "SEAT_THIRD": "#17181a",
        "BENCH": "#2a6fc9",
        "TREAD": "#3b3b3e",
        "STEPS": "#8b8a86",
        "SLAB": "#6b6a6b",
        "BOX_FRONT": "#1c3f9e",
        "CREAM": "#c99b45",
        "TRIM": "#585e63",
        "WOOD_LIGHT": "#c79a62",
        "WOOD_DARK": "#4a3022",
        "PLASTER": "#d5d6d8",
        "CEIL": "#77787b",
        "STEEL": "#77797c",
        "HOUSE": 0.05,
        "ROOF": "grid",
        "ROOF_Z": 79.6,
        "CATWALK_Z": 51.5,
        "GRID": {
            "x": (0.0, 34.6, 69.2, 103.8, 138.4, 173.0), "y": (17.3, 51.9, 86.5, 121.1), "out": (196.0, 145.0), "foot": 62.3, "top": 77.4, "chord": (1.2, 1.4), "web": (0.7, 0.7), "webMat": "steel", "purlins": (8.65, 0.5, 1.0), "lampZ": 60.6,
            "lamps": [(6.0, 49.6), (20.0, 49.6), (36.0, 49.6), (50.0, 49.6), (62.0, 17.3)],
        },
        "LIGHT_TRUSS": [((47.0 + x, 25.0 - w), (47.0 + x, 25.0 + w), 60.0, False) for x, w in ((-69.2, 53.0), (-18.0, 47.0), (18.0, 47.0), (69.2, 53.0))],
        "ROOF_WASH": 0.12,
        "WASHES": _pau_washes(),
        "SPEAKERS": [],
        "FLOOR_RING": "woodLight",
        "BANNERS_BACK": 26.0,
        "BANNERS_Z": 61.5,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 84.7, "ribbons": [(54.6, 57.7)], "upper": (89.0, 34.5), "top": (120.24, _PAU_TOP)},
            "bends": True,
            "aisleW": 3.6,
            "railMat": "alum",
            "stepLights": False,
            "decks": _pau_decks(),
            "strips": [*_pau_strips(), *_pau_platforms(), *opens],
            "walls": walls,
            "panels": _pau_panels(),
            "boxes": _pau_boxes(),
            "cables": _pau_rails(),
            "blocks": _pau_blocks(),
        },
    }


# (Grey: any school's of its size. Its own blues and yellow, its words: Team
# Info's.)
_PAU_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#1e2025", "BENCH": "#4d525b", "BOX_FRONT": "#2f343d", "CREAM": "#8d8f93", "TRIM": "#4b525a"}
ARENAS["pauley"] = {**_pauley(), **_PAU_GREY}
ARENAS["school-WWD"] = _pauley()


# KIRBY SPORTS CENTER, Easton (1973), Lafayette's - and, in grey, what a school
# with some two to three thousand seats plays in (bowlData.ts COLLEGE_BOWLS).
# Measured (2026-12-24) off fifteen photos and TV pictures of 2009 to 2025, their
# cameras solved together from the court's own lines: within a foot or so.
# Pictures: arenas/college/10-gym-kirby.
#   A field house, far longer than the stands round its floor: tan block walls,
# the one behind the right basket painted, white steel up their inside with
# braces between; a deep white space frame of trusses both ways under the roof
# (bowl.py GRID), bell lamps in rows under it. The two sides alike, fifteen rows
# of chairs on the floor in five blocks; behind each basket a stand of benches
# pulled out, fourteen rows at the left, twelve at the right. A long picture on
# the wall over the far rows, another over the near ones with a balcony beside it.
_KIR_X = (-117.7, 133.0)  # the end walls
_KIR_Y = (-53.3, 101.5)  # the long ones
_KIR_ROOF = 44.0
_KIR_STEEL = (-82.7, -47.7, -12.7, 22.3, 57.3, 92.3)  # the trusses across the floor
_KIR_FRONT, _KIR_RD, _KIR_RISE, _KIR_Z0, _KIR_ROWS = 12.1, 2.6, 0.98, 0.96, 15
_KIR_SPAN = (-2.8, 96.1)
_KIR_AISLES = ((14.55, 5.1), (34.3, 5.0), (59.05, 5.1), (78.8, 5.2))
# Each end's: where its first row's front is, the way it goes back, how deep a
# row is and how much higher the next, how many, its blocks' ends.
_KIR_ENDS = {
    "left": (-17.27, -1, 2.33, 0.98, 14, ((-22.8, -12.6), (-8.3, 11.4), (15.8, 34.2), (38.5, 58.6), (62.9, 74.5))),
    "right": (106.75, 1, 2.15, 0.95, 12, ((-15.3, -3.9), (0.0, 22.4), (26.0, 48.5), (52.5, 61.8))),
}
_KIR_BENCH0 = 0.06  # (their first row's feet: on the floor)
_KIR_MURAL = (-5.9, 94.3, 16.9, 30.0)
_KIR_MURAL_N = (42.0, 88.7, 16.4, 29.4)  # (on under the balcony, so far along)
_KIR_UNDER = (30.6, 19.8)
_KIR_TRACK = ((51.2, 24.1), 60.0, 70.0)  # (its bend's middle, its inner and outer edge)
_KIR_BALCONY = (22.3, 42.0, 21.5, 28.0)


def _kir_cut(a, b, ft):
    n = max(1, round((b - a) / ft))
    return [(a + (b - a) * i / n, a + (b - a) * (i + 1) / n) for i in range(n)]


def _kir_blocks():
    out = []
    for x, s, rd, rise, rows, parts in _KIR_ENDS.values():
        y0, y1 = parts[0][0], parts[-1][1]
        way = -s  # (the way they look, along the court)
        gaps = [((a[1] + b[0]) / 2, b[0] - a[1]) for a, b in zip(parts, parts[1:])]
        mid = (y0 + y1) / 2
        look = {"face": 0.0 if way > 0 else 180.0, "pitch": rd, "seatW": 1.5, "kind": "plank", "mats": ("tread", "black")}
        out.append({**look, "at": (x, mid), "w": y1 - y0, "rows": rows, "z0": _KIR_BENCH0, "rise": rise, "aisles": [(y - mid) * way for y, _ in gaps], "aisleW": sum(w for _, w in gaps) / len(gaps)})
        # (The last row's bench runs on across the aisles' heads.)
        z = _KIR_BENCH0 + (rows - 1) * rise
        for y, w in gaps:
            out.append({**look, "at": (x + s * rd * (rows - 1), y), "w": w + 0.2, "rows": 1, "z0": z, "foot": z})
    return out


def _kir_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(x)), "y": tuple(sorted(y)), "z": z}
    out = []
    for x, s, rd, rise, rows, parts in _KIR_ENDS.values():
        for r in range(rows):
            # A row's benches, and between them the half steps up to the next.
            front, z = x + s * (rd * r + rd - 1.5), _KIR_BENCH0 + rise * r
            for y0, y1 in parts if r < rows - 1 else ((parts[0][0], parts[-1][1]),):
                out.append(box("leather", (front, front + s * 0.95), (y0, y1), (z + 0.5, z + 1.42)))
                if r == 0:
                    out.append(box("wood", (front + s * 0.12, front + s * 0.4), (y0, y1), (0.0, z + 0.5)))
            if r < rows - 1:
                for a, b in zip(parts, parts[1:]):
                    out.append(box("concreteL", (x + s * (rd * (r + 0.5)), x + s * rd * (r + 1)), (a[1] + 0.05, b[0] - 0.05), (z, z + rise / 2)))
    # The white steel up the walls (where a picture runs over it, none).
    X0, X1 = _KIR_X
    (Y0, Y1), top = _KIR_Y, 43.0
    for x in _KIR_STEEL:
        if not _KIR_MURAL[0] < x < _KIR_MURAL[1]:
            out.append(box("steel", (x - 0.45, x + 0.45), (Y0 - 0.3, Y0 + 0.8), (0.0, top)))
        if not _KIR_BALCONY[0] < x < _KIR_MURAL_N[1]:
            out.append(box("steel", (x - 0.45, x + 0.45), (Y1 - 0.8, Y1 + 0.3), (0.0, top)))
    out.append(box("steel", (129.9, 130.9), (Y0 - 0.3, Y0 + 0.8), (0.0, top)))
    for y in (-22.4, 8.2, 38.9, 69.5):
        out.append(box("steel", (X0 - 0.3, X0 + 0.8), (y - 0.45, y + 0.45), (0.0, top)))
    out.append(box("steel", (X0 - 0.3, X0 + 0.55), (Y0, Y1), (29.6, 30.5)))
    # (The right end's, painted as its wall is.)
    for y in (-14.9, 23.45, 61.8):
        out.append(box("boxFront", (X1 - 0.7, X1 + 0.3), (y - 0.45, y + 0.45), (0.0, top)))
    out.append(box("boxFront", (X1 - 0.5, X1 + 0.3), (-14.9, 61.8), (16.5, 17.3)))
    # The block piers.
    for x0, x1 in ((-79.0, -72.0), (-15.6, -13.3), (101.0, 107.5)):
        out.append(box("pilaster", (x0, x1), (Y0 - 0.3, Y0 + 1.1), (0.0, 30.0)))
    out.append(box("pilaster", (-15.6, -13.3), (Y1 - 1.1, Y1 + 0.3), (0.0, 30.0)))
    # The balcony's floor and the platform up at the trusses' feet.
    x0, x1, z, _ = _KIR_BALCONY
    out.append(box("cream", (x0, x1), (Y1 - 0.5, Y1 + 0.3), (z - 1.0, z)))
    out.append(box("cream", (-12.7, 57.3), (92.0, Y1 - 0.9), (30.95, 31.5)))
    return out


def _kir_panels():
    out = []
    (X0, X1), (Y0, Y1) = _KIR_X, _KIR_Y
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": pts, "out": o})

    def flat(mat, x0, x1, y0, y1, z, up=1):
        put(mat, [(x0, y0, z), (x1, y0, z), (x1, y1, z), (x0, y1, z)], (0, 0, up))

    def side(mat, wall, x0, x1, z0, z1, off=0.0):
        # (On one of the long walls.)
        s = 1 if wall == Y0 else -1
        y = wall + s * off
        put(mat, [(x0, y, z0), (x1, y, z0), (x1, y, z1), (x0, y, z1)], (0, s, 0))

    def end(mat, wall, y0, y1, z0, z1, off=0.0):
        s = 1 if wall == X0 else -1
        x = wall + s * off
        put(mat, [(x, y0, z0), (x, y1, z0), (x, y1, z1), (x, y0, z1)], (s, 0, 0))

    # The walls: tan block; the right end's painted.
    zs = ((0.0, 15.0), (15.0, 30.0), (30.0, _KIR_ROOF))
    bx0, bx1, bz0, bz1 = _KIR_BALCONY
    for a, b in ((X0, -82.7), (-82.7, -47.7), (-47.7, -12.7), (-12.7, 4.8), (4.8, bx0), (bx0, bx1), (bx1, 57.3), (57.3, 74.8), (74.8, 92.3), (92.3, 110.8), (110.8, 126.6), (126.6, X1)):
        for z0, z1 in zs:
            if a != 110.8 or z0 > 0.0:
                side("plaster", Y0, a, b, z0, z1)
            if a != bx0 or z0 != 15.0:
                side("plaster", Y1, a, b, z0, z1)
    side("plaster", Y1, bx0, bx1, 15.0, bz0 - 1.0)
    side("plaster", Y1, bx0, bx1, bz1, 30.0)
    for z0, z1 in zs:
        for a, b in _kir_cut(Y0, Y1, 26.0):
            end("plaster", X0, a, b, z0, z1)
            end("boxFront", X1, a, b, z0, z1)
    # The far wall's door by its right end, its painted frame.
    a, b, h = 110.8, 126.6, 10.1
    side("trim", Y0, a, a + 1.8, 0.0, h)
    side("trim", Y0, b - 1.0, b, 0.0, h)
    side("trim", Y0, a + 1.8, b - 1.0, 8.3, h)
    side("plaster", Y0, a, b, h, 15.0)
    y = Y0 - 6.0
    put("black", [(a + 1.8, y, 0.0), (b - 1.0, y, 0.0), (b - 1.0, y, 8.3), (a + 1.8, y, 8.3)], (0, 1, 0))
    put("slab", [(a + 1.8, y, 0.0), (b - 1.0, y, 0.0), (b - 1.0, Y0, 0.0), (a + 1.8, Y0, 0.0)], (0, 0, 1))
    put("black", [(a + 1.8, y, 8.3), (b - 1.0, y, 8.3), (b - 1.0, Y0, 8.3), (a + 1.8, Y0, 8.3)], (0, 0, -1))
    for x, s in ((a + 1.8, 1), (b - 1.0, -1)):
        put("plaster", [(x, y, 0.0), (x, Y0, 0.0), (x, Y0, 8.3), (x, y, 8.3)], (s, 0, 0))
    # The near wall's, toward the left.
    side("trim", Y1, -35.0, -17.0, 0.0, 8.5, 0.13)
    side("black", Y1, -34.0, -18.0, 0.0, 7.6, 0.26)
    # The balcony: how it goes in, dark windows along its back.
    y = Y1 + 7.0
    put("cream", [(bx0, Y1, bz0), (bx1, Y1, bz0), (bx1, y, bz0), (bx0, y, bz0)], (0, 0, 1))
    put("cream", [(bx0, Y1, bz1), (bx1, Y1, bz1), (bx1, y, bz1), (bx0, y, bz1)], (0, 0, -1))
    for x, s in ((bx0, 1), (bx1, -1)):
        put("plaster", [(x, Y1, bz0), (x, y, bz0), (x, y, bz1), (x, Y1, bz1)], (s, 0, 0))
    put("plaster", [(bx0, y, bz0), (bx1, y, bz0), (bx1, y, bz1), (bx0, y, bz1)], (0, -1, 0))
    for x0, x1 in _kir_cut(bx0 + 0.8, bx1 - 0.8, 4.2):
        put("black", [(x0 + 0.2, y - 0.13, bz0 + 0.6), (x1 - 0.2, y - 0.13, bz0 + 0.6), (x1 - 0.2, y - 0.13, bz1 - 0.6), (x0 + 0.2, y - 0.13, bz1 - 0.6)], (0, -1, 0))
    # The long pictures: here a pale ground, a line along its foot and head.
    for wall, (x0, x1, z0, z1) in ((Y0, _KIR_MURAL), (Y1, _KIR_MURAL_N)):
        for a, b in _kir_cut(x0, x1, 17.0):
            side("cream", wall, a, b, z0, z0 + 0.45, 0.13)
            side("panel", wall, a, b, z0 + 0.45, z1 - 0.3, 0.13)
            side("cream", wall, a, b, z1 - 0.3, z1, 0.13)
    x, z = _KIR_UNDER
    side("panel", Y1, x, bx1, _KIR_MURAL_N[2], z, 0.13)
    # The right wall's windows, up between its posts.
    for y0, y1 in ((-14.4, 23.0), (23.9, 61.35)):
        for a, b in _kir_cut(y0, y1, 9.4):
            end("cream", X1, a + 0.15, b - 0.15, 28.6, 32.0, 0.13)
            end("suiteWall", X1, a + 0.45, b - 0.45, 28.9, 31.7, 0.26)
    # The signs over the left wall's doors.
    for y in (-7.9, 23.1, 54.2, 85.0):
        end("cream", X0, y - 1.8, y + 1.8, 22.95, 25.45, 0.13)
    side("cream", Y1, -27.8, -24.2, 9.4, 11.9, 0.13)
    # The floor: grey rubber, out to the walls all round.
    ys = (Y0, -33.0, -6.0, 25.0, 56.0, 80.0, Y1)
    for y0, y1 in zip(ys, ys[1:]):
        for x0, x1 in (*_kir_cut(X0, -12.1, 27.0), *(((-12.1, 12.0), (12.0, 47.0), (47.0, 82.0), (82.0, 106.1)) if y1 <= -6.0 or y0 >= 56.0 else ()), (106.1, X1)):
            flat("slab", x0, x1, y0, y1, 0.0)
    # The running track, round the hall and on under the stands: as much of it
    # as is in sight from the floor, the lines between its lanes.
    (cx, cy), r0, r1 = _KIR_TRACK
    way = [(-52.0, cy, 90.0), (-2.8, cy, 90.0), (cx, cy, 90.0)] + [(cx, cy, 90.0 - 9.0 * k) for k in range(1, 10)]
    for (xa, ya, a), (xb, yb, b) in zip(way, way[1:]):
        for mat, i, o, z in (("leather", r0, r1, 0.125), *(("cream", r0 + d, r0 + d + 0.17, 0.1875) for d in (0.1, 2.6, 5.1, 7.6))):
            at = lambda x, y, d, r: (x + r * math.cos(math.radians(d)), y - r * math.sin(math.radians(d)), z)
            put(mat, [at(xa, ya, a, i), at(xb, yb, b, i), at(xb, yb, b, o), at(xa, ya, a, o)], (0, 0, 1))
    # The low curtains by the far stand's ends.
    for (xa, ya), (xb, yb) in (((-32.0, -44.0), (-23.0, -41.1)), ((-15.6, -27.6), (-2.95, -28.6)), ((96.6, -27.0), (109.0, -30.0)), ((109.0, -30.0), (120.3, -34.3))):
        ln = math.hypot(xb - xa, yb - ya)
        nx, ny = -(yb - ya) / ln, (xb - xa) / ln
        for s in (1, -1):
            put("trim", [(xa + nx * 0.06 * s, ya + ny * 0.06 * s, 0.3), (xb + nx * 0.06 * s, yb + ny * 0.06 * s, 0.3), (xb + nx * 0.06 * s, yb + ny * 0.06 * s, 6.1), (xa + nx * 0.06 * s, ya + ny * 0.06 * s, 6.1)], (nx * s, ny * s, 0))
    return out


def _kir_cables():
    out = []
    pipe = lambda mat, r, *line, n=4: out.append({"mat": mat, "line": list(line), "r": r, "n": n})

    def hoops(at, rows, rd, rise, z0, h):
        # The dark screen up a stand's end: a hoop a row, a bar down its middle.
        for r in range(rows):
            z = z0 + rise * r
            hoop = [(rd * r + 0.1, z), (rd * r + 0.1, z + h), (rd * (r + 1) - 0.15, z + h), (rd * (r + 1) - 0.15, z)]
            pipe("black", 0.08, *(at(*p) for p in hoop), n=3)
            pipe("black", 0.05, at(rd * (r + 0.52), z), at(rd * (r + 0.52), z + h), n=3)

    for side in "fn":
        for x in (_KIR_SPAN[0] - 0.12, _KIR_SPAN[1] + 0.12):
            at = lambda d, z, side=side, x=x: (x, -_KIR_FRONT - d if side == "f" else 50.0 + _KIR_FRONT + d, z)
            hoops(at, _KIR_ROWS, _KIR_RD, _KIR_RISE, _KIR_Z0, 4.3)
    for x, s, rd, rise, rows, parts in _KIR_ENDS.values():
        for y in (parts[0][0] - 0.12, parts[-1][1] + 0.12):
            hoops(lambda d, z, x=x, s=s, y=y: (x + s * d, y, z), rows, rd, rise, _KIR_BENCH0, 4.2)
        # The rail along the top, and the loops up the aisles.
        back, z = x + s * (rd * rows - 0.15), _KIR_BENCH0 + rise * (rows - 1)
        y0, y1 = parts[0][0], parts[-1][1]
        for h in (0.9, 4.2):
            pipe("black", 0.07, (back, y0, z + h), (back, y1, z + h))
        n = round((y1 - y0) / 2.4)
        for i in range(n + 1):
            y = y0 + (y1 - y0) * i / n
            pipe("black", 0.05, (back, y, z + 0.9), (back, y, z + 4.2), n=3)
        for a, b in zip(parts, parts[1:]):
            y = (a[1] + b[0]) / 2
            for r in range(1, rows - 2, 2):
                u = lambda d, h, r=r, x=x, s=s, y=y, rd=rd, rise=rise: (x + s * (rd * r + d), y, _KIR_BENCH0 + rise * (r + d / rd) + h)
                pipe("black", 0.07, u(0.4, 0.3), u(0.4, 3.0), u(2.3, 3.0), u(2.3, 2.1), u(0.4, 2.1))
    # The braces between the walls' posts.
    (X0, X1), (Y0, Y1) = _KIR_X, _KIR_Y
    for y in (Y0 + 0.4, Y1 - 0.4):
        a, b, m, z = -82.7, -47.7, -65.2, 14.5
        pipe("steel", 0.35, (a, y, z), (b, y, z))
        for x in (a, b):
            pipe("steel", 0.22, (x, y, 30.0), (m, y, z))
            pipe("steel", 0.22, (x, y, 0.5), (m, y, z))
    for a, b in ((-14.9, 23.45), (23.45, 61.8)):
        for y in (a, b):
            pipe("steel", 0.2, (X1 - 0.75, y, 27.5), (X1 - 0.75, (a + b) / 2, 16.9))
            pipe("steel", 0.2, (X1 - 0.75, y, 4.5), (X1 - 0.75, (a + b) / 2, 16.9))
    ends = (Y0, -22.4, 8.2, 38.9, 69.5, Y1)
    for a, b in zip(ends, ends[1:]):
        for y, o in ((a, 1), (b, -1)):
            pipe("steel", 0.22, (X0 + 0.5, y, 30.0), (X0 + 0.5, y + o * (b - a) / 2, 17.0))
    # The rails of the platform and the balcony.
    x0, x1, z, _ = _KIR_BALCONY
    runs = [
        ((x0, Y1 - 0.4), (x1, Y1 - 0.4), z),
        ((-12.7, 92.1), (57.3, 92.1), 31.5),
    ]
    for (xa, ya), (xb, yb), z in runs:
        for h in (1.2, 2.3, 3.4):
            pipe("steel", 0.07, (xa, ya, z + h), (xb, yb, z + h))
        n = max(1, round(math.hypot(xb - xa, yb - ya) / 5.0))
        for i in range(n + 1):
            t = i / n
            pipe("steel", 0.07, (xa + (xb - xa) * t, ya + (yb - ya) * t, z), (xa + (xb - xa) * t, ya + (yb - ya) * t, z + 3.4))
    return out


def _kir_letters():
    # (The left wall's signs, the near wall's.)
    sign = {"text": "EXIT", "w": 2.9, "h": 1.6, "mat": "exitSign", "bold": 0.05}
    return [{**sign, "at": (_KIR_X[0] + 0.3, y, 24.2), "facing": (1, 0)} for y in (-7.9, 23.1, 54.2, 85.0)] + [{**sign, "at": (-26.0, _KIR_Y[1] - 0.3, 10.65), "facing": (0, -1)}]


def _kirby(own):
    chairs = lambda side: {
        "span": _lev_run(side, *_KIR_SPAN), "front": _KIR_FRONT, "rows": _KIR_ROWS, "rd": _KIR_RD, "z0": _KIR_Z0, "rise": (_KIR_RISE, 0.0), "wall": "black", "kind": "lower", "seatW": 1.75,
        "mats": ("tread", "riserL", "concreteL"), "handrails": "loops",
        "ends": [(0.0, "black", 0.0)],
        "aisles": [{**_ger_at(x, side), "w": w} for x, w in _KIR_AISLES],
    }
    lamps = [(x, y) for x in (13.55 + 17.5 * k for k in range(-3, 7)) for y in (-5.1 + 19.3 * k for k in range(-2, 6))]
    lamps += [(x, y) for x in (-73.95, -108.95) for y in (-24.4, 14.2, 52.8, 91.4)]
    return {
        # (Its art's: the leopard's tan.)
        **({"GOLD": "#a88f64"} if own else {}),
        "LETTERS": _kir_letters(),
        "WALLED": _KIR_X,
        "SIDE_BACK": 12.1,
        "END_BACK": 12.1,
        "RC": 0.1,
        "WALL": "plain",
        "SEAT": "#4a1019",
        "SEAT_DARK": "#4a1019",
        "LEATHER": "#7a3438",
        "TRIM": "#8a2a2a",
        "BOX_FRONT": "#742424",
        "PLASTER": "#aea789",
        "CREAM": "#d9d8d2",
        "PILASTER": "#bdb08a",
        "PANEL": "#b4b6b6",
        "SUITE_WALL": "#6f6a58",
        "SLAB": "#535a55",
        "TREAD": "#7b7d80",
        "RISER_L": "#5b5d60",
        "STEPS": "#868a8c",
        "CEIL": "#c4c3bc",
        "STEEL": "#d3d2cb",
        "COLUMN": "#cfcfca",
        "WOOD": "#b07a3c",
        "WOOD_LIGHT": "#d9b987",
        "FLOOR_RING": "slab",
        "HOUSE": 0.0,
        "ROOF": "grid",
        "ROOF_Z": _KIR_ROOF,
        "CATWALK_Z": 29.7,
        "SPEAKERS": [],
        "GRID": {
            "mid": (-42.2, -1.5), "x": (17.5, 52.5, 87.5), "y": (15.35, 46.0), "out": (128.2, 78.0), "foot": 30.3, "top": 40.9, "vee": True,
            "chord": (0.95, 1.1), "web": (0.55, 0.55), "webMat": "steel", "cross": (31.1, 0.5, 0.5), "purlins": (6.2, 0.3, 1.3, 64.2), "lampZ": 30.0, "lamps": (),
            "lampsAt": [(x - 47.0, y - 25.0) for x, y in lamps],
            "ducts": [((x, 0.0), (x, 77.0), 35.85, 4.0, 2.7) for x in (-2.0 + 35.0 * k for k in range(-3, 4))],
            "drums": [(x - 47.0, y - 25.0, 32.0, 37.0, 2.4) for x in (4.8, 39.8, 74.8) for y in (-37.9, -7.0, 23.5, 54.2, 84.8)],
            "cases": [(23.0, 15.8, 28.9, 215.0, 2.4, 4.0, 2.2)],
        },
        "LAMP_COLOR": (1.0, 0.985, 0.95),
        # (What the lamps throw up at the roof.)
        "WASHES": [((x, y, 29.0), (x, y, 44.0), (50.0, 40.0), 7000) for x in (-90.0, -30.0, 20.0, 74.0, 120.0) for y in (-30.0, 23.5, 77.0)],
        "BANNERS_END": -12.0,
        "BANNERS_END_Z": 29.5,
        "BANNERS_LONG": 92.0,
        "BANNERS_BACK": 52.0,
        "BANNERS_Z": 41.0,
        "DECKS": {
            "at": {"ribbon": 8.0, "ribbons": [(0.35, 0.35), (0.35, 2.95)], "upper": (51.1, 15.6), "top": (53.0, 15.6)},
            "bends": True,
            "aisleW": 5.1,
            "railMat": "black",
            "stepLights": False,
            "decks": [chairs("f"), chairs("n")],
            "strips": [{"span": _lev_run(side, *_KIR_SPAN), "mat": "wood", "step": 40.0, "pts": [(_KIR_FRONT - 0.05, 0.0), (_KIR_FRONT - 0.05, 0.4)]} for side in "fn"],
            "panels": _kir_panels() + (own_art("EAS") if own else []),
            "boxes": _kir_boxes(),
            "cables": _kir_cables(),
            "blocks": _kir_blocks(),
        },
    }


# (Grey: any school's of its size. Its own words, maroon and pictures: Team
# Info's.)
_KIR_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#33363d", "LEATHER": "#6b7079", "TRIM": "#3b4049", "BOX_FRONT": "#4a4f59"}
ARENAS["kirby"] = {**_kirby(False), **_KIR_GREY}
ARENAS["school-EAS"] = _kirby(True)


# THE DEAN E. SMITH CENTER, Chapel Hill (1986), North Carolina's - and, in grey,
# what a school with eighteen thousand seats and more plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-24) off seven seat views, their cameras
# solved from the court's corners, and two game photos solved the same way (the
# photos win: heights there are 4% over the seat views'); its boards the size
# their maker gives. Pictures: arenas/college/1-mega-dean-dome.
#   An eight-sided bowl, every row keeping its eight sides from the floor to the
# roof. The lower one's first twelve rows are pulled out over the floor, on
# wood, up to nineteen more on concrete behind them, the last four in under the
# balcony (at seven sections a wall stands there instead); at the left end they
# stop short of a stage of low steps, a way out to the floor through each corner
# there. Over a ribbon board all the way round four rows in short blocks, a
# walk, a wall with a door to each section and twenty-one rows up to a blue
# wall. The roof: bowl.py's HIP. No board over center court: one over each corner.
_DEA_BEND = (0.3699, 0.46)  # (how much longer a side, an end, for each foot further out)


def _dea_v(D):
    # The bowl's two bends in a quarter, so far out: from the middle of the floor.
    return (72.0 + (D - 77.0) * _DEA_BEND[0], 25.0 + D), (47.0 + D, 57.5 + (D - 77.0) * _DEA_BEND[1])


_DEA_RING, _DEA_FRONT, _DEA_RD, _DEA_RC = 11.0, 14.5, 2.75, 5.0
_DEA_FACETS = list(_dea_v(_DEA_RING))
_DEA_B = [_facet_c(_DEA_FACETS, _DEA_RC, i) for i in range(2)]
_DEA_0, _DEA_1 = C(_DEA_B[0]), C(_DEA_B[1])
_dea_d = lambda r: _DEA_FRONT + _DEA_RD * r  # noqa: E731
_DEA_OUT = 12  # the rows pulled out over the floor
_DEA_RISE = (0.8, 0.955)  # theirs, and the ones' behind them
_dea_z = lambda r: 0.55 + _DEA_RISE[0] * r if r < _DEA_OUT else 10.55 + _DEA_RISE[1] * (r - _DEA_OUT)  # noqa: E731
_DEA_SHORT, _DEA_TOP = 27, 31  # rows in all: in front of a wall, in under the balcony
_DEA_LATE = 5  # the first of them at the left end and its corners
_DEA_UP = {"front": 97.0, "rows": 21, "rd": 2.5, "z0": 45.0, "rise": (1.45, 0.0)}
_DEA_BACK = 97.0 + 21 * 2.5
_DEA_STAGE = 14.4
_DEA_WALK = 41.5
_DEA_LEDGE = 84.0
# The doors of the upper sections, and the aisles between them.
_DEA_DOORS = [S(12.6, 95.0), S(37.8, 95.0), S(63.0, 95.0), F(0.0, 95.0), F(27.5, 95.0), F(-27.5, 95.0), E(0.0, 95.0), E(25.7, 95.0), E(51.4, 95.0)]
_DEA_AISLES = [S(0.0), S(25.2), S(50.4), S(76.2), F(13.75), F(-13.75), E(12.9), E(38.6), E(64.3)]
_DEA_LEFT = ("from", "nl", S(52.6, 29.0), "fl", S(52.6, 29.0))


def _dea_low(first, last):
    """The lower bowl's rows first to last: the ones pulled out, the ones behind."""
    out = first < _DEA_OUT
    rows = lambda a, b: (max(a, first) - first, min(b, last) - first)
    way = lambda st, a=0, **own: {"at": st, "rows": rows(a, _DEA_TOP), **own}
    dk = {
        "span": ("ring",),
        "front": _dea_d(first),
        "rows": last - first,
        "rd": _DEA_RD,
        "z0": _dea_z(first),
        "rise": (_DEA_RISE[0 if out else 1], 0.0),
        "kind": "lower",
        "seatW": 1.65,
        "mats": ("woodDark", "black", "woodDark") if out else ("slab", "riserL", "concreteL"),
        "wall": "woodDark" if out else None,
        "accent": "riserL",
        "wayMat": "riserL",
        "handrails": not out,
        "aisles": [
            way(S(0.0)),
            way(S(25.2)),
            way(S(50.4)),
            way(_DEA_0, 7),
            way(F(13.9), _DEA_LATE + 1),
            way(F(-13.9), _DEA_LATE + 1),
            way(_DEA_1, 7),
            way(E(37.3)),
            way(E(12.9)),
        ],
    }
    if out:
        return {
            **dk,
            "on": _dea_z(_DEA_OUT),
            "late": [(_DEA_LEFT, _DEA_LATE)],
            "ways": [{"at": [F(0.0, 40.0)], "w": 8.0, "rows": (_DEA_LATE, _DEA_OUT), "only": ("fl", "nl"), "foot": 0.05, "door": 9.2, "sign": 2.5, "signMat": "panel", "endMat": "black", "lip": 2.6, "h0": 1.0, "h1": 2.0, "stairs": (), "exit": False}],
        }
    return {
        **dk,
        "stepFace": "gold",
        "pens": [
            {"from": S(23.0), "to": S(0.0), "rows": rows(_DEA_SHORT, _DEA_TOP), "only": ("nl", "nr"), "wall": "black", "lip": 0.4},
            {"from": S(48.0), "to": S(27.6), "rows": rows(_DEA_SHORT, _DEA_TOP), "only": ("fl",), "wall": "black", "lip": 0.4},
            {"from": E(35.2), "to": E(15.0), "rows": rows(_DEA_SHORT, _DEA_TOP), "wall": "black", "lip": 0.4},
        ],
    }


def _dea_decks():
    near = lambda st, ft: (st[0], st[1] + ft, 85.0)
    short = {"front": 79.0, "rows": 4, "rd": 2.75, "z0": 36.5, "rise": (1.6, 0.0)}
    seats = {"span": ("ring",), "seatW": 1.65, "mats": ("slab", "riserL", "concreteL"), "stepFace": "gold", "accent": "slab", "wayMat": "slab"}
    door = {"w": 5.6, "door": 6.6, "foot": _DEA_WALK, "sign": 0.7, "signMat": "slab", "lip": 0.3, "h0": 0.9, "h1": 0.9, "stairs": (-1, 1), "stairW": 3.0, "exit": False}
    return [
        _dea_low(0, _DEA_OUT),
        _dea_low(_DEA_OUT, _DEA_TOP),
        {
            **seats, **short, "kind": "bal", "wall": "slab", "foot": 35.6, "lip": 1.0, "handrails": False, "on": _DEA_WALK,
            "aisles": [{"at": near(st, ft), "w": 3.0} for st in _DEA_DOORS for ft in ((0.0,) if abs(st[1]) > 26.0 and st[1] != 37.8 else (-4.8, 4.8))],
        },
        {
            **seats, **_DEA_UP, "kind": "upper", "wall": "slab", "foot": _DEA_WALK, "lip": 0.6, "rail": 1.6,
            "aisles": [*_DEA_AISLES, {"at": _DEA_0, "rows": (3, 21)}, {"at": _DEA_1, "rows": (3, 21)}],
            "ways": [{"at": _DEA_DOORS, "rows": (0, 3), **door}],
            # (A section with its seats out, bare steps.)
            "kinds": [(("corner", F(14.0, 110.0), _DEA_0, "fl"), 0, 11, "none")],
        },
    ]


def _dea_strips():
    ring = ("ring",)
    back = _dea_d(_DEA_TOP)
    press = ("side", S(18.5, 77.0), "near")
    left = ("end", E(37.0, 29.0), "left")
    out = [
        # The floor under the benches and the chairs along the sides, dark.
        {"span": ("side", S(47.0), "far"), "mat": "fascia", "pts": [(9.0, 0.3), (_DEA_FRONT + 0.1, 0.3)]},
        # The floor on in to the first row, at the left end to the ways out.
        {"span": ("from", "fr", S(47.0), "nr", S(47.0)), "mat": "woodLight", "pts": [(_DEA_RING, 0.06), (_DEA_FRONT + 0.1, 0.06)]},
        {"span": ("side", S(47.0), "near"), "mat": "woodLight", "pts": [(_DEA_RING, 0.06), (_DEA_FRONT + 0.1, 0.06)]},
        {"span": _DEA_LEFT, "mat": "woodLight", "pts": [(_DEA_RING, 0.06), (_dea_d(_DEA_LATE), 0.06)]},
        # Behind the last row a wall, the balcony's underside down to the ribbon.
        {"span": ring, "mat": "fascia", "pts": [(back, _dea_z(_DEA_TOP - 1)), (back, 37.5), (79.0, 32.2), (76.9, 31.9), (76.9, 32.3)]},
        # The ribbon board; the front over it.
        {"span": ring, "mat": "ribbon", "pts": [(76.6, 32.3), (76.6, 35.3)], "gaps": [press]},
        {"span": ring, "mat": "slab", "pts": [(76.6, 35.3), (76.6, 35.6), (79.1, 35.6)]},
        # The press's box over the near side's middle, out from it.
        {"span": press, "mat": "fascia", "pts": [(76.9, 31.6), (70.0, 31.6), (70.0, 35.5), (76.6, 35.5)], "ends": "fascia"},
        # The walk, the top rows' back wall, the ledge over it.
        {"span": ring, "mat": "slab", "pts": [(90.0, _DEA_WALK), (97.0, _DEA_WALK)]},
        {"span": ring, "mat": "boxFront", "pts": [(_DEA_BACK, 74.0), (_DEA_BACK, _DEA_LEDGE)]},
        {"span": ring, "mat": "cream", "pts": [(_DEA_BACK, _DEA_LEDGE), (138.0, _DEA_LEDGE)]},
        {"span": ring, "mat": "column", "pts": [(138.0, _DEA_LEDGE), (138.0, _DEA_LEDGE + 0.9)]},
        {"span": ring, "mat": "black", "pts": [(138.0, _DEA_LEDGE + 0.9), (_DEA_BACK, _DEA_LEDGE + 0.9), (_DEA_BACK, 98.0)]},
        # The rail along the left end's first row, its corners'.
        {"span": _DEA_LEFT, "mat": "slab", "pts": [(_dea_d(_DEA_LATE) - 0.3, _dea_z(_DEA_LATE)), (_dea_d(_DEA_LATE), _dea_z(_DEA_LATE))], "rail": 2.6, "gaps": [("at", F(0.0, 29.0), 4.6, "fl", "nl")]},
    ]
    # (A section with its seats out: broad steps in their place.)
    f, rd, z0, up = _DEA_UP["front"], _DEA_UP["rd"], _DEA_UP["z0"], _DEA_UP["rise"][0]
    for i in range(1, 6):
        D, z = f + 2 * i * rd, z0 + 2 * i * up
        out.append({"span": ("corner", F(16.2, D), ("C", _DEA_B[0], D, -2.6), "fl"), "mat": "panel", "pts": [(D - 0.1, z - 0.3), (D - 0.1, z + 0.5), (D + 1.4, z + 0.5)]})
    return out


def _dea_steps():
    # The steps up beside the stage to the left end's first row.
    n, x1, z = 8, -_dea_d(_DEA_LATE), _dea_z(_DEA_LATE)
    return [
        {"mat": "alum", "x": (x1 - 1.0, x1 + 10.0 * (n - i) / n), "y": (25.0 + s * 36.4 - 2.3, 25.0 + s * 36.4 + 2.3), "z": (z * i / n, z * (i + 1) / n)}
        for s in (-1, 1)
        for i in range(n)
    ]


def _dean(own):
    return {
        "SIDE_BACK": _DEA_RING,
        "END_BACK": _DEA_RING,
        "RC": _DEA_RC,
        "FACETS": _DEA_FACETS,
        "WALL": "plain",
        "SEAT": "#7bafd4",
        "TRIM": "#5b93bd",
        "BOX_FRONT": "#1d3557",
        "COLUMN": "#8fb4d2",
        "STEEL": "#7d9ab4",
        "SLAB": "#77736b",
        "RISER_L": "#5c5a55",
        "STEPS": "#8b877e",
        "GOLD": "#8c7c48",
        "WOOD_DARK": "#4c3b2c",
        "WOOD_LIGHT": "#c69a5e",
        "PANEL": "#d9dce0",
        "CREAM": "#b9ae98",
        "CEIL": "#8d8270",
        "FLOOR_RING": "woodLight",
        "ROOF": "hip",
        "ROOF_Z": 131.0,
        "CATWALK_Z": 104.0,
        "ROOF_WASH": 0.0,
        "HIP": {
            "sky": (67.0, 72.0, 115.5, 131.0),
            "eave": (*_dea_v(_DEA_BACK), 97.5),
            "foot": (108.0, 92.5, 0.87),
            "post": _DEA_LEDGE + 0.9,
            "web": 12.0,
            "lamps": 14,
            "cluster": 0.36,
            "joists": (7, 5.5),
            "duct": (_dea_v(140.4), 88.7, 1.6, 9.3),
            "frame": (-112.0, -5.0, -40.0, 40.0, 92.0, 13.4),
            "arrays": [(-38.0, -19.5, 63.0, 270.0, 8), (-38.0, 19.5, 63.0, 90.0, 8)],
            "heart": (-38.5, 0.0, 49.5, 61.0, 8.4),
        },
        "BANNERS_BACK": 118.0,
        "BANNERS_Z": 99.0,
        "DECKS": {
            "at": {"ribbon": 76.6, "ribbons": [(32.3, 35.3), (32.3, 35.3)], "upper": (97.0, _DEA_WALK), "top": (_DEA_BACK, 74.0)},
            "bends": True,
            "aisleW": 3.8,
            "stepLights": False,
            "decks": _dea_decks(),
            "strips": _dea_strips(),
            "boxes": _dea_steps(),
            # The stage at the left end: five low steps up to the wall, the
            # students stood on them.
            "blocks": [{"at": (-_DEA_STAGE, 25.0), "face": 0.0, "w": 62.0, "rows": 5, "pitch": (_dea_d(_DEA_LATE) - _DEA_STAGE) / 5, "z0": 0.7, "rise": 0.7, "kind": "stood", "seatW": 1.7, "mats": ("alum", "alum")}],
            "posts": [
                # A column at each aisle along the back wall, each section's
                # number lit between them.
                {"at": [*_DEA_AISLES, _DEA_0, _DEA_1], "D": 148.8, "z": (74.0, _DEA_LEDGE), "half": (0.8, 0.5), "mat": "column"},
                {"at": [(st[0], st[1], 149.0) for st in _DEA_DOORS], "D": 149.2, "z": (80.6, 82.2), "half": (1.7, 0.15), "mat": "tv"},
            ],
        },
    }


# (Grey: any school's of its size. Its blue: Team Info's.)
_DEA_GREY = {"SEAT": NEUTRAL_SEAT, "TRIM": "#4a4e56", "BOX_FRONT": "#2b2f37", "COLUMN": "#9aa0a8", "STEEL": "#878c94"}
ARENAS["deanDome"] = {**_dean(False), **_DEA_GREY}
ARENAS["school-CHH"] = _dean(True)


# THE BRESLIN CENTER, East Lansing (1989), Michigan State's - and, in grey,
# what a school with some fifteen thousand seats plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-24) off fifty of 2014's seat views, their
# cameras solved together from the court's own lines and the building's (within
# a foot or so), and off five photos of 2025 for what has been hung since. The
# roof's upper chords and deck are the one guess: about right, not measured.
# Pictures: arenas/college/3-large-breslin.
#   A bowl of sixteen flats, every row and wall the same line further out: black
# steps of grey benches pulled out on the floor all round; fifteen rows of green
# chairs over a dark wall, a rail along its top, two ways in through it at the
# right end's corners; an open concourse behind them, glass along the sides'
# middles; a ribbon board right round, a walk behind it; nineteen steep rows,
# the last six of them benches, a pale way in beside nearly every aisle. A black
# curtain rolled up all round over the upper rows. The roof white steel both
# ways, pale panels under a dark deck; a lower frame of it over the right end.

# (The line the ribbon runs on, a quarter of it from a side's middle to an
# end's, from the middle of the floor; which way each of its flats faces, 0 a
# side's way out, and how far off it is.)
_BRE_LINE = [(49.5, 94.4), (82.8, 85.5), (107.3, 58.9), (119.4, 32.4)]
_BRE_FACE = [0.0, 15.0, 47.2, 65.4, 90.0]
_BRE_OUT = [94.4, *(x * math.sin(math.radians(a)) + y * math.cos(math.radians(a)) for a, (x, y) in zip(_BRE_FACE[1:4], _BRE_LINE[1:])), 119.4]
_BRE_D = 69.4  # (its D: past a side's line)


def _bre_bend(i, D):
    # Where flats i and i + 1 meet, D out: feet from the middle of the floor.
    (a, h), (b, k) = ((math.radians(_BRE_FACE[j]), _BRE_OUT[j] + D - _BRE_D) for j in (i, i + 1))
    det = math.sin(a) * math.cos(b) - math.cos(a) * math.sin(b)
    return ((h * math.cos(b) - k * math.cos(a)) / det, (k * math.sin(a) - h * math.sin(b)) / det)


def _bre_pt(i, s, D):
    # A point on flat i, s ft along it toward the end's from the foot of the
    # line square to it through the middle of the floor.
    a, h = math.radians(_BRE_FACE[i]), _BRE_OUT[i] + D - _BRE_D
    return (h * math.sin(a) + s * math.cos(a), h * math.cos(a) - s * math.sin(a))


def _bre_p(i, s, D):
    return ("P", *(round(v, 3) for v in _bre_pt(i, s, D)))


def _bre_ring(D, ft):
    # The whole line, D out, cut into pieces about so long: [(x, y), ...].
    q = [_bre_bend(i, D) for i in range(4)]
    v = [(x, -y) for x, y in q] + [(x, y) for x, y in q[::-1]]
    v += [(-x, y) for x, y in q] + [(-x, -y) for x, y in q[::-1]]
    out = []
    for (xa, ya), (xb, yb) in zip(v, v[1:] + v[:1]):
        n = max(1, round(math.hypot(xb - xa, yb - ya) / ft))
        out += [(xa + (xb - xa) * k / n, ya + (yb - ya) * k / n) for k in range(n)]
    return [(47.0 + x, 25.0 + y) for x, y in out]


_BRE_FLOOR = {"front": 14.7, "rows": 8, "rd": 2.2, "z0": 1.3, "rise": (0.79, 0.0)}
_BRE_LOWER = {"front": 34.7, "rows": 15, "rd": 2.7, "z0": 11.6, "rise": (1.24, 0.0)}
_BRE_UPPER = {"front": 72.8, "rows": 19, "rd": 2.6, "z0": 41.1, "rise": (1.74, 0.0)}
_BRE_BACK = 75.2  # (the lower rows')
_BRE_HALL = 32.7  # (the concourse's floor)
_BRE_TOP = 122.2
_BRE_ROOF = 84.0


def _bre_miter(i, Da, Db):
    # An aisle along a bend.
    return {"line": [tuple(round(v, 3) for v in _bre_bend(i, D)) for D in (Da, Db)]}


def _bre_flat(i, sa, sb, Da=74.0, Db=121.0):
    # One across flat i.
    return {"line": [tuple(round(v, 3) for v in _bre_pt(i, s, D)) for s, D in ((sa, Da), (sb, Db))]}


# (The upper aisles, and the ways in beside them: which flat, how far along.)
_BRE_AISLES = [S(14.3), S(43.6), _bre_flat(1, 34.7, 34.7), _bre_flat(1, 56.0, 59.0), _bre_flat(2, 4.2, 0.7), _bre_flat(2, 26.4, 27.8), _bre_flat(3, 4.4, 4.9), _bre_miter(3, 74.0, 121.0), E(11.5)]
_BRE_WAYS = [(0, 19.9), (1, 26.2), (1, 41.0), (2, -12.2), (2, 11.8), (3, -7.4), (3, 11.4), (4, -23.6)]
_BRE_HEADS = [(0, 14.3), (0, 43.6), (1, 34.7), (1, 59.0), (2, 0.7), (2, 27.8), (3, 4.9), (4, -11.5)]
# (The rails along the walk's front before them: from, to.)
_BRE_RAILS = [(0, 17.2), (1, 24.0), (1, 38.0), (2, -14.6), (2, 8.4), (3, -9.0), (3, 8.4), (4, -26.6)]


def _bre_decks():
    way = {"w": 5.6, "rows": (0, 5), "door": 4.0, "sign": 0.5, "signMat": "concreteL", "accent": "concreteL", "wayMat": "concreteL", "endMat": "tunnelWall", "stairs": (), "exit": False, "h0": 2.6, "hb": 1.6, "lip": 1.5}
    # (No rows over the two ways out to the floor at the right end.)
    a, b = ([(D, _bre_p(2, _bre_s(2, D) - w, D)) for D, w in ((14.7, 3.4), (34.7, 3.6))] if k else [(D, _bre_p(3, _bre_s(3, D) + w, D)) for D, w in ((14.7, 3.4), (34.7, 3.6))] for k in (1, 0))
    return [
        {
            **_BRE_FLOOR, "span": ("ring",), "kind": "bench", "seatW": 1.5, "mats": ("leather", "black", "leather"), "wall": "black", "handrails": False, "rail": 3.4, "railMat": "black",
            "aisles": [S(14.5), _bre_miter(1, 14.7, 32.3), _bre_miter(3, 14.7, 32.3)], "aisleW": 3.4,
            "cuts": [{"q": "fr", "rows": (0, 8), "a": a, "b": b}, {"q": "nr", "rows": (0, 8), "a": b, "b": a}],
        },
        {
            **_BRE_LOWER, "span": ("ring",), "seatW": 1.62, "mats": ("tread", "riserL", "concreteL"), "wall": "fascia", "foot": 6.8, "handrails": "loops",
            "aisles": [S(14.5), *(_bre_miter(i, 34.7, 75.2) for i in range(4)), E(0.0)], "aisleW": 3.7,
        },
        {
            **_BRE_UPPER, "span": ("ring",), "kind": "upper", "seatW": 1.62, "mats": ("tread", "riserL", "concreteL"), "wall": "concreteL", "foot": 41.0,
            "aisles": _BRE_AISLES, "aisleW": 3.6, "kinds": [(("ring",), 13, 19, "bench")],
            "ways": [{**way, "at": [_bre_p(i, s, 79.3) for i, s in _BRE_WAYS]}, {**way, "at": [E(5.0)], "only": ("nl", "nr")}],
        },
    ]


def _bre_s(i, D, j=2):
    # How far along flat i bend j (one of its two) is.
    x, y = _bre_bend(j, D)
    a = math.radians(_BRE_FACE[i])
    return x * math.cos(a) - y * math.sin(a)


def _bre_steps(j, Ds, zs, half, mat):
    # Steps up along bend j, a half of each on either flat, square to it: each's
    # front and top, their sides (in all four quarters).
    out = []
    line = lambda D: (_bre_pt(j, _bre_s(j, D, j) - half, D), _bre_bend(j, D), _bre_pt(j + 1, _bre_s(j + 1, D, j) + half, D))
    for sx in (-1, 1):
        for sy in (-1, 1):
            at = lambda q, z: (47.0 + sx * q[0], 25.0 + sy * q[1], z)
            put = lambda pts, o: out.append({"mat": mat, "pts": pts, "out": o})
            mx, my = _bre_bend(j, Ds[0])
            n = math.hypot(mx, my)
            inw = (-sx * mx / n, -sy * my / n, 0)
            for k in range(1, len(zs)):
                a, b = line(Ds[k - 1]), line(Ds[k]) if k < len(Ds) else None
                for i in (0, 1):
                    put([at(a[i], zs[k - 1]), at(a[i + 1], zs[k - 1]), at(a[i + 1], zs[k]), at(a[i], zs[k])], inw)
                    if b:
                        put([at(a[i], zs[k]), at(a[i + 1], zs[k]), at(b[i + 1], zs[k]), at(b[i], zs[k])], (0, 0, 1))
            for i, w in ((0, 1), (2, -1)):
                # (The parapet's cut ends.)
                a, b = line(_BRE_BACK)[i], line(_BRE_BACK + 0.8)[i]
                c = line(_BRE_BACK)
                o = (sx * w * (c[2][0] - c[0][0]), sy * w * (c[2][1] - c[0][1]), 0)
                if mat != "black":
                    put([at(a, 28.9), at(b, 28.9), at(b, 33.6), at(a, 33.6)], o)
                    c = [(Ds[0], zs[1]), (Ds[1], zs[2]), (_BRE_BACK, zs[2])]
                else:
                    c = list(zip(Ds, zs[1:]))
                for k in range(1, len(c)):
                    a, b = line(c[k - 1][0])[i], line(c[k][0])[i]
                    put([at(a, zs[0]), at(b, zs[0]), at(b, c[k - 1][1]), at(a, c[k - 1][1])], tuple(-v for v in o))
    return out


def _bre_strips():
    n = 40.0
    feet = [S(14.5), *(("P", *_bre_bend(i, 34.4)) for i in range(4)), E(0.0)]
    at = lambda sts, ft: [("at", st, ft) for st in sts]
    heads = at([S(14.5), E(0.0)], 1.9) + [("corner", _bre_p(i, _bre_s(i, _BRE_BACK, i) - 1.9, _BRE_BACK), _bre_p(i + 1, _bre_s(i + 1, _BRE_BACK, i) + 1.9, _BRE_BACK)) for i in range(4)]
    out = [
        # Behind the benches on the floor, up to the wall.
        {"span": ("ring",), "mat": "leather", "pts": [(32.3, 6.83), (34.7, 6.83)], "step": n, "gaps": [("corner", _bre_p(2, _bre_s(2, 33.5) - 3.6, 33.5), _bre_p(3, _bre_s(3, 33.5) + 3.6, 33.5), "fr", "nr")]},
        # The curb along the wall's top, its rail.
        {"span": ("ring",), "mat": "concreteL", "pts": [(34.75, 10.3), (34.2, 10.3), (34.2, 11.0), (34.75, 11.0)], "step": n},
        *({"span": ("ring",), "mat": "concreteL", "pts": [(34.3, 11.01), (34.5, 11.01)], "step": n, "gaps": at(feet, 2.0), "rail": h, "railMat": "cream"} for h in (1.8, 0.9)),
        # The parapet behind the last row, a walk behind it.
        {"span": ("ring",), "mat": "concreteL", "pts": [(_BRE_BACK, 28.9), (_BRE_BACK, 33.6), (_BRE_BACK + 0.8, 33.6), (_BRE_BACK + 0.8, _BRE_HALL)], "step": n, "gaps": heads},
        {"span": ("ring",), "mat": "slab", "pts": [(_BRE_BACK + 0.8, _BRE_HALL), (93.0, _BRE_HALL)], "step": n},
        {"span": ("ring",), "mat": "plaster", "pts": [(93.0, _BRE_HALL), (93.0, 40.6)], "step": 24.0},
        {"span": ("ring",), "mat": "concreteL", "pts": [(69.6, 38.6), (93.0, 40.6)], "step": 24.0, "n": 2},
        # The ribbon board, the walk behind it, glass along its front.
        {"span": ("ring",), "mat": "ribbon", "pts": [(_BRE_D, 38.6), (_BRE_D, 42.25)]},
        {"span": ("ring",), "mat": "black", "pts": [(_BRE_D, 38.6), (69.6, 38.6)], "step": n},
        {"span": ("ring",), "mat": "concreteL", "pts": [(_BRE_D, 42.25), (69.9, 42.25), (69.9, 41.1)], "step": n},
        {"span": ("ring",), "mat": "slab", "pts": [(69.9, 41.1), (72.8, 41.1)], "step": n},
        # Behind the last row.
        {"span": ("ring",), "mat": "plaster", "pts": [(_BRE_TOP, 72.4), (_BRE_TOP, _BRE_ROOF)], "step": 20.0},
    ]
    # The rails along the walk's front, before the aisles and the ways in.
    for i, s in _BRE_RAILS:
        out += [{"span": ("at", _bre_p(i, s, 69.6), 7.4), "mat": "concreteL", "pts": [(69.5, 42.26), (69.8, 42.26)], "rail": h, "railMat": "cream"} for h in (3.2, 1.6)]
    out += [{"span": ("at", E(0.0), 15.5), "mat": "concreteL", "pts": [(69.5, 42.26), (69.8, 42.26)], "rail": h, "railMat": "cream"} for h in (3.2, 1.6)]
    # The glass behind the sides' middles.
    out += [{"span": ("side", S(42.0)), "mat": "concreteL", "pts": [(77.8, _BRE_HALL), (77.8, 34.85)], "step": n, "gaps": [("at", S(14.5), 3.2)]}]
    out += [{"span": ("side", S(42.0)), "mat": "mullion", "pts": [(77.8, 34.85), (77.8, 39.3)], "step": n, "gaps": [("at", S(14.5), 3.2), ("at", S(0.0), 0.01)]}]
    return out


# (How far out each of a flight's steps starts, how high they are.)
_BRE_UP = ((74.2, 75.1, 76.0), (28.96, 30.21, 31.46, _BRE_HALL))
_BRE_DOWN = ((32.5, 33.0, 33.5, 34.0, 34.6), (6.83, 7.8, 8.75, 9.7, 10.65, 11.6))


def _bre_posts():
    out = []
    # The steps on up through the parapet; the black ones from the benches on
    # the floor to the lower bowl's (those along a bend: _bre_panels).
    for k, (a, b) in enumerate(zip(_BRE_UP[0], (*_BRE_UP[0][1:], 76.4))):
        out.append({"at": [S(14.5), E(0.0)], "D": (a + b) / 2, "z": (28.9, _BRE_UP[1][k + 1] - 0.01), "half": (1.9, (b - a) / 2), "mat": "concreteL"})
    for k, (a, b) in enumerate(zip(_BRE_DOWN[0], _BRE_DOWN[0][1:])):
        out.append({"at": [S(14.5)], "D": (a + b) / 2, "z": (6.83, _BRE_DOWN[1][k + 1]), "half": (1.7, (b - a) / 2), "mat": "black"})
    # The back wall's columns, one at the head of each aisle.
    out.append({"at": [_bre_p(i, s, _BRE_TOP) for i, s in _BRE_HEADS], "D": _BRE_TOP - 0.5, "z": (72.4, _BRE_ROOF), "half": (1.0, 0.55), "mat": "pilaster"})
    out.append({"at": [("P", *_bre_bend(3, _BRE_TOP))], "D": _BRE_TOP - 0.5, "z": (72.4, _BRE_ROOF), "half": (1.0, 0.55), "mat": "pilaster"})
    return out


def _bre_slants():
    # The dark sides of the ways out to the floor, the roof of canvas over each.
    out = []
    for i, k in ((2, -1), (3, 1)):
        a, b = (_bre_p(i, _bre_s(i, D) + k * w, D) for D, w in ((14.7, 3.4), (34.7, 3.6)))
        out.append({"mat": "black", "thick": 0.3, "from": (a, 14.7), "to": (b, 34.6), "z": ((0.0, 4.6), (0.0, 9.9)), "only": ("fr", "nr")})
    return out


def _bre_panels():
    out = []
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": pts, "out": o})
    for s in (-1, 1):
        # The way out under the wall, and the canvas over it.
        at = lambda D, w, z: [(47.0 + x, 25.0 + s * y, z) for x, y in (_bre_pt(2, _bre_s(2, D) - w, D), _bre_bend(2, D), _bre_pt(3, _bre_s(3, D) + w, D))]
        inw = (-0.83, -0.55 * s, 0)
        lo, hi = at(34.6, 3.5, 0.0), at(34.6, 3.5, 9.6)
        for k in (0, 1):
            put("black", [lo[k], lo[k + 1], hi[k + 1], hi[k]], inw)
        a, b = at(15.2, 3.6, 7.4), at(34.3, 3.8, 9.9)
        for k in (0, 1):
            put("boxFront", [a[k], a[k + 1], b[k + 1], b[k]], (0, 0, 1))
            put("boxFront", [a[k], a[k + 1], b[k + 1], b[k]], (0, 0, -1))
    for i in range(4):
        out += _bre_steps(i, *_BRE_UP, 1.9, "concreteL")
    for i in (1, 3):
        out += _bre_steps(i, *_BRE_DOWN, 1.7, "black")
    # The curtain rolled up round the whole bowl, in swags.
    ring = _bre_ring(70.6, 13.0)
    for (xa, ya), (xb, yb) in zip(ring, ring[1:] + ring[:1]):
        N = 6
        top = [(xa, ya, 73.8), (xb, yb, 73.8)]
        foot = [(xa + (xb - xa) * i / N, ya + (yb - ya) * i / N, 70.2 - 1.75 * (1 - (2 * i / N - 1) ** 2)) for i in range(N, -1, -1)]
        o = (47.0 - (xa + xb) / 2, 25.0 - (ya + yb) / 2, 0)
        put("black", [*top, *foot], o)
        put("black", [*top, *foot], tuple(-v for v in o))
    return out


def _bre_beams():
    # The roof's steel that isn't its two ways of trusses: a level beam between
    # each two of them, the low frame over the right end.
    g, x0, y0 = 14.65, 43.25, 25.0
    out = []
    xs, ys = [x0 + g * k for k in range(-5, 6)], [y0 + g * k for k in range(-3, 4)]
    out += [((x, ys[0], 69.0), (x, ys[-1], 69.0), 0.8, 1.2) for x in xs[1::2]]
    out += [((xs[0], y, 69.06), (xs[-1], y, 69.06), 0.8, 1.2) for y in ys[1::2]]
    z, white = 61.0, "cream"
    X, Y = [57.9, 87.2, 116.5], [-18.95, 10.35, 39.65, 68.95]
    out += [((x, Y[0], z), (x, Y[-1], z), 1.0, 1.3, white) for x in X] + [((X[0], y, z + 0.06), (X[-1], y, z + 0.06), 1.0, 1.3, white) for y in Y]
    out += [((X[0], Y[0] + 29.3 * k / 3, z + 0.4), (X[-1], Y[0] + 29.3 * k / 3, z + 0.4), 0.6, 0.9, white) for k in range(1, 9) if k % 3]
    for i, x in enumerate(X):
        for j, y in enumerate(Y):
            out.append(((x, y, z + 0.7), (x, y, 68.4), 0.5, 0.5, white))
            for dx, dy in ((29.3, 0.0), (0.0, 29.3)):
                if (dx and i < 2 and j in (0, 3)) or (dy and j < 3 and i in (0, 2)):
                    out += [((x, y, 68.4), (x + dx / 3, y + dy / 3, z + 0.7), 0.35, 0.35, white), ((x + dx, y + dy, 68.4), (x + dx * 2 / 3, y + dy * 2 / 3, z + 0.7), 0.35, 0.35, white)]
    return out


def _bre_boxes():
    # The one column of low speakers by the board.
    return [{"mat": "black", "x": (59.6, 63.8), "y": (-6.8, -3.2), "z": (53.2, 65.2)}]


def _breslin(own):
    x0, y0, g = 43.25, 25.0, 14.65
    ends = [_bre_bend(i, _BRE_TOP) for i in range(4)]
    return {
        "SIDE_BACK": 14.4,
        "END_BACK": 17.4,
        "RC": 0.3,
        "FACETS": [tuple(round(v, 3) for v in _bre_bend(i, 14.4)) for i in range(4)],
        "WALL": "plain",
        "SEAT": "#123f30",
        "BENCH": "#85888a",
        "TREAD": "#5f5f5d",
        "RISER_L": "#525251",
        "STEPS": "#7a7975",
        "LEATHER": "#45474b",
        "SLAB": "#5d5e61",
        "PLASTER": "#7a6752",
        "PILASTER": "#8c745a",
        "CREAM": "#d9dadb",
        "STEEL": "#b9bbbd",
        "CEIL": "#c9ccd0",
        "BOX_FRONT": "#164235",
        "TRIM": "#18453b",
        "FLOOR_RING": "apron",
        "HOUSE": 0.3,
        "ROOF": "grid",
        "ROOF_MAT": "roof",
        "ROOF_Z": _BRE_ROOF,
        "CATWALK_Z": 57.0,
        "GRID": {
            "mid": (x0 - 47.0, 0.0), "x": (g, 3 * g, 5 * g, 7 * g), "y": (g, 3 * g, 5 * g), "out": (178.0, 152.0), "foot": 69.0, "top": 81.0,
            "plan": [(round(x, 3), round(y, 3)) for x, y in ends], "slope": ((5 * g, 3 * g), (126.0, 122.0), 79.4),
            "chord": (1.1, 1.5), "web": (0.55, 0.55), "webMat": "steel", "beams": _bre_beams(),
            "boards": {"at": [(x0 - 47.0 + 29.3 * i, 29.3 * (j + 0.5)) for i in range(-5, 6) for j in range(-5, 5)], "size": (26.6, 25.2), "z": 82.6, "mat": "ceiling"},
            "lampZ": 60.0, "lamps": (), "floods": {"at": [(x, 58.6, 71.5, 4, 2.1) for x in (7.3, 22.0, 36.6, 51.3)], "power": 1.0},
            "lit": [],
            "glow": (56.0, 200.0, 150.0, 4.0),
        },
        # (Six long ones round the floor's edges, hung since 2024; two light
        # trusses along it, one across its left end.)
        "SPEAKERS": [(47.0 + x, 25.0 + s * 46.5, x / 60.0, s, 60.0, 12) for x in (-46.0, 0.0, 46.0) for s in (-1, 1)],
        "SPEAKER": {"w": 3.2, "h": 0.88, "d": 1.6, "curl": 80.0},
        "LIGHT_TRUSS": [((-18.6, y, ), (111.4, y), 58.2, 0) for y in (55.5, -5.5)] + [((-18.6, 12.6), (-18.6, 71.7), 53.8, 0)],
        "BANNERS_END": -45.0,
        "BANNERS_END_Z": 72.0,
        "BANNERS_LONG": 98.0,
        "BANNERS_BACK": 61.6,
        "BANNERS_Z": 71.0,
        "DECKS": {
            "at": {"ribbon": _BRE_D, "ribbons": [(38.6, 42.25)], "upper": (72.8, 41.1), "top": (_BRE_TOP, 72.4)},
            "bends": True,
            "aisleW": 3.6,
            "railMat": "cream",
            "stepLights": False,
            "decks": _bre_decks(),
            "strips": _bre_strips(),
            "posts": _bre_posts(),
            "slants": _bre_slants(),
            "panels": _bre_panels(),
            "boxes": _bre_boxes(),
            "lamps": [{"at": [S(29.5), S(0.0), *(_bre_p(i, s, 85.0) for i, s in ((1, 24.0), (1, 45.0), (2, 0.0), (2, 24.0), (3, 6.0))), E(20.0)], "D": 85.0, "z": 39.2, "lit": 0.8}],
        },
    }


# (Grey: any school's of its size.)
_BRE_GREY = {"SEAT": NEUTRAL_SEAT, "BOX_FRONT": "#4a4f59", "TRIM": "#3b4049"}
ARENAS["breslin"] = {**_breslin(False), **_BRE_GREY}
ARENAS["school-ELA"] = _breslin(True)


# MCCARTHEY ATHLETIC CENTER, Spokane (2004), Gonzaga's - and, in grey, what a
# school with some 5,500 to 7,000 seats plays in (bowlData.ts COLLEGE_BOWLS).
# Measured (2026-12-25) off nine photos from its seats and its floor, their
# cameras solved from the court's own lines and held against each other: the
# rows within half a foot, the roof within two. Pictures: arenas/college/
# 7-small-mccarthey. The benches' side is the far one, the suites' end the right.
#   A bowl of eight flats: thirteen rows along the sides, on past the corners,
# sixteen flatter ones behind the baskets, a way out to the floor under the
# end's edge of each corner, its sign over it. Round the ends and the corners an
# open concourse behind the last row; over the sides' own rows eighteen more, up
# under a low white roof, four ways in each. The hall's own roof is higher:
# steel across the building from one great truss of white pipe to the other,
# each on two round columns, a ribbon board under it. Behind the baskets a
# dark ribbed band right across the building, a wide screen before it.
_MCC_END = 15.1  # an end's rows, so much further past the baseline
_MCC_CON = 16.3  # the concourse
_MCC_LOW = {"front": 9.5, "rows": 13, "rd": 2.72, "z0": 1.94, "rises": [(1, 0.96), (9, 1.62), (10, 1.18)]}
_MCC_UP = {"front": 45.6, "rows": 18, "rd": 2.74, "z0": 17.7, "rises": [(1, 1.4)]}
_MCC_TOP = 41.5  # behind the last of those
_MCC_WALL = 99.0
_MCC_SOFFIT = 40.5
_MCC_BAND = (91.0, 52.5)  # (from the middle of the floor; its top)
_MCC_BACK = 118.0  # the concourse's wall behind the baskets
_MCC_ROOF = 75.0
_MCC_EAVE = 66.5  # where the sides' own roof starts, across the floor from its middle


def _mcc_x(D, back=0.0):
    # Where a side's flat turns into the corner's, along the court, D out.
    return 56.3 + 0.41421 * D - back


def _mcc_y(D, back=0.0):
    # And an end's, across it.
    return 19.21 + 0.41421 * D - back


def _mcc_c(t, D):
    # A point on a corner's flat, t ft along it from its own 45 degrees toward
    # the end.
    n = D + 57.5
    return ("P", round((n + t) / math.sqrt(2), 3), round((n - t) / math.sqrt(2), 3))


def _mcc_round(q, a, b):
    # From a (nearer the side) to b (nearer the end) in one corner.
    return ("from", q, a, q, b) if q in ("fr", "nl") else ("from", q, b, q, a)


# The bends themselves: past any flat.
_MCC_S = S(200.0, 50.0)
_MCC_E = E(200.0, 50.0)
_MCC_Q = [(sx, sy, ("f" if sy < 0 else "n") + ("l" if sx < 0 else "r")) for sx in (-1, 1) for sy in (-1, 1)]


def _mcc_decks():
    low = {
        **_MCC_LOW, "kind": "lower", "mats": ("tread", "riser", "concreteL"), "stepMats": [(0, "riserL", "riser"), (9, "concreteL", "slab")],
        "wall": "riser", "handrails": True, "aisleW": 3.6,
        "aisles": [S(17.2), S(50.5), {"at": [(9.5, S(_mcc_x(9.5, 2.3), 9.5)), (44.9, S(_mcc_x(44.9, 2.3), 44.9))], "w": 4.4}],
    }
    # (Its first six rows give way at the end's edge of each corner.)
    cut = lambda q: {
        "q": q, "rows": (0, 6), "open": 7.7,
        **dict(zip(("a", "b"), (lambda c, e: (c, e) if q in ("fr", "nl") else (e, c))([(9.5, _mcc_c(26.6, 9.5)), (25.9, _mcc_c(34.6, 25.9))], [(9.5, _MCC_E), (25.9, _MCC_E)]))),
    }
    way = {"stairs": (), "exit": True, "sign": 1.6, "signMat": "plaster", "accent": "cream", "wayMat": "cream", "endMat": "cream", "foot": _MCC_CON, "door": 9.1, "h0": 1.6, "h1": 1.6, "hb": 0.4, "deep": 3.0}
    up = {
        **_MCC_UP, "kind": "lower", "mats": ("slab", "slab", "concreteL"), "wall": "riser", "foot": 14.0, "lip": 0.3, "cap": "alum", "rail": 2.6,
        "handrails": True, "aisleW": 3.6, "on": _MCC_TOP,
        "edge": [(45.6, S(71.5, 45.6)), (60.0, S(79.2, 60.0)), (95.0, S(94.2, 95.0))],
        "ends": [(0.0, "cream", 1.0)],
        "aisles": [S(15.8), S(46.5), {"at": [(45.6, S(69.4, 45.6)), (60.0, S(77.1, 60.0)), (95.0, S(92.1, 95.0))]}],
        "ways": [{**way, "at": [S(19.5)], "w": 11.0, "rows": (0, 6)}, {**way, "at": [S(48.8)], "w": 11.0, "rows": (0, 6)}],
    }
    return [
        {**low, "span": ("from", "fl", _MCC_E, "fr", _MCC_E), "cuts": [cut("fl"), cut("fr")]},
        {**low, "span": ("from", "nr", _MCC_E, "nl", _MCC_E), "cuts": [cut("nr"), cut("nl")]},
        # (The near side's own first row, on the floor: the game's.)
        # Behind the baskets: their first row too is one of the game's two there.
        {
            "span": ("end", _MCC_E), "front": -1.85, "rows": 16, "rd": 2.75, "z0": 1.415, "rise": (0.691, 0.026), "kind": "lower",
            "mats": ("tread", "riser", "concreteL"), "wall": "alum", "handrails": True, "aisleW": 3.4, "on": 14.95,
            "aisles": [E(0.0), [(-1.85, E(_mcc_y(-1.85, 0.6), -1.85)), (42.2, E(_mcc_y(42.2, 2.6), 42.2))]],
        },
        # (The far side's first rows up there are the press's, in the middle.)
        {**up, "span": ("side", S(94.2, 95.0), "far"), "kinds": [(("side", S(13.4, 50.0), "far"), 0, 2, "none")]},
        {**up, "span": ("side", S(94.2, 95.0), "near"), "kinds": [(("side", S(10.6, 92.0), "near"), 16, 17, "none")]},
    ]


def _mcc_strips():
    n = 40.0
    c = _MCC_CON
    ends = lambda *a, **kw: {"span": ("end", _MCC_E), "step": n, **kw}
    out = [
        # The concourse: behind the ends' last row, a rail along it; behind the
        # corners', their own low wall.
        {"span": ("end", _MCC_E), "mat": "riser", "pts": [(42.15, 14.5), (42.15, c)], "step": n},
        {"span": ("end", _MCC_E), "mat": "slab", "pts": [(42.15, c), (56.2, c)], "step": n},
        {"span": ("end", E(29.6, 42.4)), "mat": "slab", "pts": [(42.2, c), (42.4, c)], "step": n, "rail": 3.2, "railMat": "trim"},
        # Behind the sides' last row: a walk, a rail, the wall up to the roof.
        {"span": ("side", S(94.2, 95.0)), "mat": "slab", "pts": [(94.92, _MCC_TOP), (_MCC_WALL, _MCC_TOP)], "step": n},
        {"span": ("side", S(97.0, 99.0)), "mat": "panel", "pts": [(_MCC_WALL, _MCC_TOP), (_MCC_WALL, 47.2)], "step": n},
        {"span": ("side", S(97.0, 99.0)), "mat": "brick", "pts": [(_MCC_WALL, 47.2), (_MCC_WALL, 53.0)], "step": n},
        # The boards along the two long trusses.
        {"span": ("side", S(35.6, 34.5)), "mat": "black", "pts": [(35.4, 43.3), (34.6, 43.3), (34.6, 46.2), (35.4, 46.2), (35.4, 43.3)], "ends": "black"},
        {"span": ("side", S(35.4, 34.5)), "mat": "ribbon", "pts": [(34.55, 43.5), (34.55, 46.0)]},
        # The press's desks.
        *({"span": ("side", S(13.0, 50.0), "far"), "mat": m, "pts": p, "step": n} for r in range(3) for D, z in ((_MCC_UP["front"] + _MCC_UP["rd"] * r + 0.5, _MCC_UP["z0"] + 1.4 * r),) for m, p in (("black", [(D, z), (D, z + 2.4)]), ("counterTop", [(D, z + 2.4), (D + 1.3, z + 2.4)]))),
    ]
    for _, _, q in _MCC_Q:
        sp = _mcc_round(q, _MCC_S, _MCC_E)
        out += [
            {"span": sp, "mat": "slab", "pts": [(45.5, c), (74.0, c)], "step": n},
            {"span": _mcc_round(q, _mcc_c(5.0, 45.0), _MCC_E), "mat": "cream", "pts": [(44.86, 14.6), (44.86, 18.0), (45.5, 18.0), (45.5, c)], "step": n},
            # The way out under the corner: dark, its lintel and the rail on it.
            {"span": _mcc_round(q, _mcc_c(31.4, 18.2), _MCC_E), "mat": "riser", "pts": [(18.0, 7.9), (18.0, 9.9), (18.5, 9.9), (18.5, 7.75), (25.9, 7.75)], "step": n},
            {"span": _mcc_round(q, _mcc_c(31.4, 18.2), _MCC_E), "mat": "riser", "pts": [(18.0, 9.9), (18.2, 9.9)], "step": n, "rail": 1.2},
            {"span": _mcc_round(q, _mcc_c(31.4, 18.2), _MCC_E), "mat": "black", "pts": [(25.9, 7.45), (18.0, 7.6)], "step": n},
            {"span": _mcc_round(q, _mcc_c(33.0, 25.9), _MCC_E), "mat": "black", "pts": [(25.9, 7.45), (40.0, 7.45), (40.0, 0.03), (25.9, 0.03)], "step": n},
        ]
    return out


def _mcc_walls():
    # The side of each of those ways out: the rows' own.
    out = []
    for sx, sy, q in _MCC_Q:
        n = 6
        for i in range(n):
            D0, D1 = 9.5 + 2.72 * i, 9.5 + 2.72 * (i + 1)
            z = _MCC_LOW["z0"] + 0.96 * i
            pt = lambda D, z_, k=0.0: (lambda p: (47.0 + sx * p[1], 25.0 + sy * p[2], z_))(_mcc_c(26.6 + (34.6 - 26.6) * (D - 9.5) / 16.4 + k, D))
            for k, s_ in ((0.06, 1), (-0.2, -1)):
                out.append({"mat": "riser", "pts": [pt(D0, 0.0 if s_ > 0 else z, k), pt(D1, 0.0 if s_ > 0 else z, k), pt(D1, z + 3.9, k), pt(D0, z + 2.9, k)], "out": (sx * s_, -sy * s_, 0)})
            out.append({"mat": "alum", "pts": [pt(D0, z + 2.9, 0.06), pt(D1, z + 3.9, 0.06), pt(D1, z + 3.9, -0.2), pt(D0, z + 2.9, -0.2)], "out": (0, 0, 1)})
    return out


def _mcc_panels(own):
    P3 = lambda x, y, z: (47.0 + x, 25.0 + y, z)
    out = []
    add = lambda mat, pts, o: out.append({"mat": mat, "pts": [P3(*p) for p in pts], "out": o})
    up = (0, 0, 1)

    def wall(mat, a, b, z, o, n=1, z2=None):
        # Upright from one point of the plan to another, in so many pieces.
        for i in range(n):
            f, g = i / n, (i + 1) / n
            p, q = ((a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t) for t in (f, g))
            add(mat, [(*p, z[0]), (*q, z[0]), (*q, z[1]), (*p, z[1])], o)

    # The floor out to the stands: the team's color; wood at the corners, out
    # through the ways under them.
    for s in (-1, 1):
        y = sorted((s * 25.0, s * 34.4))
        for i in range(4):
            x0, x1 = -59.0 + 29.5 * i, -59.0 + 29.5 * (i + 1)
            add("trim", [(x0, y[0], 0.02), (x1, y[0], 0.02), (x1, y[1], 0.02), (x0, y[1], 0.02)], up)
        add("trim", [(s * 47.0, -25.0, 0.02), (s * 57.4, -25.0, 0.02), (s * 57.4, 25.0, 0.02), (s * 47.0, 25.0, 0.02)], up)
    for sx, sy, q in _MCC_Q:
        for pts in ([(56.6, 17.6), (72.4, 23.4), (57.4, 34.6), (56.6, 34.6)], [(72.4, 23.4), (92.0, 31.5), (87.0, 38.5), (66.2, 28.0)]):
            add("woodLight", [(sx * x, sy * y, 0.03) for x, y in pts], up)
    B0, B1 = _MCC_BAND
    # (How far back the concourse goes: across the corners, less and less.)
    back = lambda y: max(B0, min(_MCC_BACK, _MCC_BACK - (abs(y) - 60.0) * 30.0 / 32.5))
    k, c, n = _MCC_BACK, _MCC_CON, 14
    for s in (-1, 1):
        o = (-s, 0, 0)
        # The dark band right across the building, its foot, the ceiling behind
        # it; the wall over it up to the roof.
        wall("boxFront", (s * B0, -93.0), (s * B0, 93.0), (_MCC_SOFFIT, B1), o, n)
        wall("brick", (s * (B0 + 2.0), -_MCC_EAVE), (s * (B0 + 2.0), _MCC_EAVE), (B1, _MCC_ROOF), o, 9)
        for i in range(n):
            y0, y1 = -93.0 + 186.0 * i / n, -93.0 + 186.0 * (i + 1) / n
            add("cream", [(s * B0, y0, _MCC_SOFFIT), (s * back(y0), y0, _MCC_SOFFIT), (s * back(y1), y1, _MCC_SOFFIT), (s * B0, y1, _MCC_SOFFIT)], (0, 0, -1))
            add("boxFront", [(s * B0, y0, B1), (s * (B0 + 2.0), y0, B1), (s * (B0 + 2.0), y1, B1), (s * B0, y1, B1)], up)
        # The concourse's wall: pale, between brown piers, tan over them.
        for a, b in ((-37.2, -14.1), (-11.5, 11.5), (14.1, 37.2)):
            wall("plaster", (s * k, a), (s * k, b), (c, 32.3), o, 2)
        wall("cream", (s * k, -60.0), (s * k, 60.0), (32.3, _MCC_SOFFIT), o, 8)
        for g in (-1, 1):
            if s > 0:
                wall("plaster", (k, g * 39.8), (k, g * 60.0), (c, 32.3), o, 2)
            else:
                # (The left end's: windows, the night in them.)
                wall("black", (-k, g * 39.8), (-k, g * 60.0), (c, 32.3), o, 1)
                for y in (41.0, 47.2, 53.4, 59.6):
                    wall("pilaster", (-k + 0.3, g * (y - 0.35)), (-k + 0.3, g * (y + 0.35)), (c, 32.3), o)
                for z in (c + 0.2, 22.6, 28.6, 31.6):
                    wall("pilaster", (-k + 0.3, g * 40.0), (-k + 0.3, g * 60.0), (z, z + 0.5), o)
            # From there on across the corner: tan, food stands let in under it.
            a, b = (s * k, g * 60.0), (s * 88.0, g * 92.5)
            oc = (-s * 0.73, -g * 0.68, 0.0)
            wall("cream", a, b, (27.5, _MCC_SOFFIT), oc, 4)
            wall("trim", a, b, (25.2, 27.5), oc, 3)
            a, b = (s * (k + 5.0), g * 63.0), (s * 91.0, g * 98.0)
            wall("black", a, b, (c, 27.5), oc, 2)
            for f0, f1 in ((0.12, 0.42), (0.54, 0.84)):
                p, r = ((a[0] + (b[0] - a[0]) * f + oc[0] * 0.3, a[1] + (b[1] - a[1]) * f + oc[1] * 0.3) for f in (f0, f1))
                wall("concourse", p, r, (c + 6.6, c + 8.6), oc)
                wall("suiteWall", p, r, (c, c + 3.6), oc)
            # And the wall up beside the sides' upper rows, its foot as they rise.
            p, r = (88.0, 92.5), (96.6, 124.0)
            m = lambda f: (p[0] + (r[0] - p[0]) * f, p[1] + (r[1] - p[1]) * f)
            for i in range(4):
                f, h = i / 4, (i + 1) / 4
                add("cream", [(s * m(f)[0], g * m(f)[1], 27.5 + 15.0 * f), (s * m(h)[0], g * m(h)[1], 27.5 + 15.0 * h), (s * m(h)[0], g * m(h)[1], 53.0), (s * m(f)[0], g * m(f)[1], 52.0)], (-s, -g * 0.27, 0))
    # (A long vent high on the far right corner's wall.)
    q0, q1 = (91.6, -88.3), (104.6, -74.4)
    wall("black", q0, q1, (37.2, 39.2), (-0.73, 0.68, 0.0))
    if own:
        # The crucifix on the wall beside the far side's upper rows, its light
        # on it (_mcc_washes).
        m = lambda f: (88.0 + 8.6 * f - 0.3, -92.5 - 31.5 * f + 0.08)
        for f0, f1, z0, z1 in ((0.285, 0.305, 43.2, 50.4), (0.23, 0.36, 48.2, 48.8)):
            wall("woodDark", m(f0), m(f1), (z0, z1), (-1, 0.27, 0))
    return out


def _mcc_boxes():
    B = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted((47.0 + x[0], 47.0 + x[1]))), "y": tuple(sorted((25.0 + y[0], 25.0 + y[1]))), "z": z}
    out = []
    c, k = _MCC_CON, _MCC_BACK
    for s in (-1, 1):
        for y in (-38.5, -12.8, 12.8, 38.5):
            out.append(B("pilaster", (s * (k - 0.7), s * k), (y - 1.3, y + 1.3), (c, 32.3)))
        out.append(B("pilaster", (s * (k - 0.5), s * k), (-39.8, 39.8), (31.5, 32.5)))
        # What holds the wide screen up to the band.
        for y in (-15.0, 0.0, 15.0):
            out.append(B("black", (s * (_MCC_BAND[0] - 0.4), s * _MCC_BAND[0]), (y - 0.3, y + 0.3), (33.8, 47.6)))
    # The cameras' stand on the near side, at the top.
    out.append(B("slab", (-10.4, 10.4), (25.0 + 89.6, 25.0 + 95.2), (38.6, 43.2)))
    return out


def _mcc_cables():
    out = []
    ln = lambda mat, r, *pts: out.append({"mat": mat, "line": [(47.0 + x, 25.0 + y, z) for x, y, z in pts], "r": r})
    W = "column"
    A0, A1 = 55.0, 73.4  # the trusses across the hall, foot and top
    for g in (-1, 1):
        y = g * 65.0
        # Each side's great truss: two pipes, the steel between them.
        ln(W, 1.3, (-78.0, g * 62.6, 46.6), (78.0, g * 62.6, 46.6))
        ln(W, 2.3, (-92.0, y, 55.6), (92.0, y, 55.6))
        for x in (-87.0, 87.0):
            ln(W, 1.75, (x, y, _MCC_CON), (x, y, 54.0))
        xs = [-78.0, -55.0, -34.8, -14.6, 14.6, 34.8, 55.0, 78.0]
        for a, b in zip(xs, xs[1:]):
            ln(W, 0.4, (a, g * 62.6, 46.6), (a, y, 55.6))
            ln(W, 0.4, *(((a, y, 55.6), (b, g * 62.6, 46.6)) if a < 0 else ((a, g * 62.6, 46.6), (b, y, 55.6))))
        ln(W, 0.4, (78.0, g * 62.6, 46.6), (78.0, y, 55.6))
        # The sides' own roof: a beam out from it at each of the hall's, the
        # joists on them.
        for x in (-55.0, -14.6, 14.6, 55.0):
            ln(W, 0.7, (x, g * 62.6, 47.0), (x, g * 123.8, 50.6))
        for i in range(8):
            d = 72.0 + 6.9 * i
            z = 50.0 + 3.0 * (d - _MCC_EAVE) / 57.5
            w = min(95.0, 84.0 + 0.3 * (d - 72.0))
            for dz in (0.5, 2.3):
                ln(W, 0.14, (-w, g * d, z - dz), (w, g * d, z - dz))
    # Across the hall, one to the other.
    for x in (-86.0, -55.0, -14.6, 14.6, 55.0, 86.0):
        ln(W, 0.55, (x, -65.0, A0), (x, 65.0, A0))
        ln(W, 0.5, (x, -65.0, A1), (x, 65.0, A1))
        ys = [-65.0 + 130.0 * i / 8 for i in range(9)]
        for i, (a, b) in enumerate(zip(ys, ys[1:])):
            ln(W, 0.32, (x, a, A0), (x, a, A1))
            ln(W, 0.32, *(((x, a, A1), (x, b, A0)) if i < 4 else ((x, a, A0), (x, b, A1))))
        ln(W, 0.32, (x, 65.0, A0), (x, 65.0, A1))
    # And along it, over them.
    for y in (-48.75, -32.5, -16.25, 0.0, 16.25, 32.5, 48.75):
        ln(W, 0.3, (-92.0, y, 74.0), (92.0, y, 74.0))
    return out


def _mcc_rooms():
    # The boxes over the right end's corners: three open to the floor in a white
    # frame.
    return [
        {"span": _mcc_round(q, _mcc_c(7.8, 46.0), _mcc_c(46.3, 46.0)), "D": (45.7, 57.5), "z": (17.7, 28.2), "every": 12.83, "rows": 2, "kind": "lower", "mats": ("panel", "suiteWall", "panel"), "ends": "panel", "postW": 0.55, "lit": 0.5, "lights": 2}
        for q in ("fr", "nr")
    ]


def _mcc_washes(own):
    out = []
    if own:
        out.append(((47.0 + 84.0, 25.0 - 99.6, 47.6), (47.0 + 90.6, 25.0 - 101.8, 46.4), (1.5, 1.5), 130.0))
    for s in (-1, 1):
        for y in (-25.6, 0.0, 25.6):
            # (The lamps along the concourse's ceiling, on the pale wall.)
            out.append(((47.0 + s * 108.0, 25.0 + y, 39.0), (47.0 + s * _MCC_BACK, 25.0 + y, 24.0), (20.0, 1.5), 900.0))
        for g in (-1, 1):
            out.append(((47.0 + s * 96.0, 25.0 + g * 66.0, 39.0), (47.0 + s * 104.0, 25.0 + g * 76.0, 30.0), (12.0, 1.5), 500.0))
    # What the hall's lamps throw up at its pale roof, and under the sides'.
    for x in (-60.0, 0.0, 60.0):
        out.append(((47.0 + x, 25.0, 57.0), (47.0 + x, 25.0, 75.0), (50.0, 70.0), 5200.0))
        for g in (-1, 1):
            out.append(((47.0 + x, 25.0 + g * 78.0, 43.0), (47.0 + x, 25.0 + g * 98.0, 51.0), (54.0, 6.0), 1300.0))
    return out


def _mccarthey(own):
    # own: Gonzaga's, with what only its walls have.
    return {
        "SIDE_BACK": 7.0,
        "END_BACK": 7.0 + _MCC_END,
        "RC": 12.0,
        "FACETS": [(_mcc_x(7.0), 32.0), (_mcc_x(7.0) + 32.0 - _mcc_y(7.0), _mcc_y(7.0))],
        "SEAT_W": 1.72,
        "WALL": "plain",
        "WALL_H": 0.0,
        "SEAT": "#14213f",
        "TREAD": "#55575b",
        "STEPS": "#8b867c",
        "SLAB": "#7a766e",
        "RISER_L": "#a0a3a7",
        "BOX_FRONT": "#232b3d",
        "CREAM": "#a69a89",
        "PLASTER": "#d6cfbe",
        "PILASTER": "#5d4130",
        "BRICK": "#565b69",
        "PANEL": "#cfcdc8",
        "COLUMN": "#d6d6d2",
        "TRIM": "#12264b",
        "WOOD_LIGHT": "#d3ae7c",
        "SUITE_WALL": "#b08a62",
        "CEIL": "#a9abac",
        "STEEL": "#b9babb",
        "FLOOR_RING": "trim",
        "HOUSE": 0.12,
        "ROOF": "closed",
        "ROOF_Z": _MCC_ROOF,
        "CATWALK_Z": 56.0,
        "SPEAKERS": [],
        "CLOSED": {
            "across": [(0.0, _MCC_ROOF), (_MCC_EAVE, _MCC_ROOF), (_MCC_EAVE, 50.0), (124.2, 53.0)],
            "to": (122.0, 124.2),
            "step": "column",
            "houseUp": 0.12,
            "lampZ": 57.0,
            "lamps": [(8.0, 48.0), (24.0, 48.0), (40.0, 48.0), (55.0, 40.0), (70.0, 28.0)],
        },
        "LAMP_COLOR": (1.0, 0.985, 0.95),
        "WASHES": _mcc_washes(own),
        "BANNERS_BACK": 34.0,
        "BANNERS_Z": 53.0,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 34.55, "ribbons": [(43.5, 46.0)], "upper": (45.6, 17.7), "top": (94.92, _MCC_TOP)},
            "bends": True,
            "aisleW": 3.6,
            "railMat": "trim",
            "stepLights": False,
            "decks": _mcc_decks(),
            "strips": _mcc_strips(),
            "rooms": _mcc_rooms(),
            "panels": [*_mcc_panels(own), *_mcc_walls()],
            "boxes": _mcc_boxes(),
            "cables": _mcc_cables(),
        },
    }


# (Grey: any school's of its size.)
_MCC_GREY = {"SEAT": NEUTRAL_SEAT, "TRIM": "#3b4049", "BOX_FRONT": "#2b2f36", "BRICK": "#5b5e64"}
ARENAS["mccarthey"] = {**_mccarthey(False), **_MCC_GREY}
ARENAS["school-SPO"] = _mccarthey(True)


# BUD WALTON ARENA, Fayetteville (1993), Arkansas's - and, in grey, what a
# school with eighteen thousand seats and more plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-24) off eight seat views of the empty
# building, their cameras solved together from the court's lines and the ribbon
# board, and a game photo solved the same way (rows, ledges, the ways in to a
# few inches). Pictures: arenas/college/1-mega-bud-walton.
#   Eight sides, one ring for all of it. Thirteen rows pulled out over the floor
# (eleven along the near side, chairs on the floor in front; the students'
# benches there and round the corner, the band's bare steps in it), twenty-two
# on concrete behind them - two more at the ends - then suites, a ribbon board
# all the way round, and a steep upper deck of fifteen rows, eleven at the ends
# under a window. White trusses both ways across, an eight-sided one round
# them, a square of catwalk hung in the middle.
_BUD_RING, _BUD_RC = 11.0, 5.0


def _bud_v(D):
    # The bowl's two bends in a quarter, so far out: from the middle of the floor.
    return (82.05 + 0.391 * (D - 92.3), 25.0 + D), (47.0 + D, 63.93 + 0.438 * (D - 92.3))


_BUD_FACETS = list(_bud_v(_BUD_RING))
_BUD_B = [_facet_c(_BUD_FACETS, _BUD_RC, i) for i in range(2)]
_BUD_0, _BUD_1 = C(_BUD_B[0]), C(_BUD_B[1])
_BUD_OUT = {"front": 15.1, "rows": 13, "rd": 2.47, "z0": 0.15, "rise": 0.69}  # pulled out over the floor
_BUD_NEAR = {"front": 20.04, "rows": 11, "rd": 2.47, "z0": 0.25, "rise": 0.82}  # and along the near side
_BUD_LOW = {"front": 47.2, "rows": 22, "rd": 2.73, "z0": 10.45}  # behind them
_BUD_UP = {"front": 94.8, "rows": 15, "rd": 2.7, "z0": 41.0, "rise": 1.5}
_bud_low = lambda r: (47.2 + 2.73 * r, 10.45 + 0.92 * min(r, 11) + 1.01 * max(0, r - 11))  # noqa: E731
_bud_up = lambda r: (94.8 + 2.7 * r, 41.0 + 1.5 * r)  # noqa: E731
_BUD_WALK = _bud_up(2)[1]  # the walk along the front of the upper deck's third row
_BUD_BACK, _BUD_END = _bud_up(15)[0], _bud_up(11)[0]
_BUD_ROOF = 92.0
# (Where the students and the near side's rows start and end, along the path.)
_BUD_SOUTH = ("from", "nr", _BUD_1, "nl", _BUD_0)
_BUD_REST = ("from", "nl", _BUD_0, "nr", _BUD_1)
# (Beside a bend: an aisle that keeps to it, on the corner's flat or the end's.)
_BUD_AT_0 = [(D, ("C", _BUD_B[0], D, -ft)) for D, ft in ((15.0, 1.8), (47.0, 1.9), (108.0, 2.5), (136.0, 2.6))]
_BUD_AT_1 = [(D, ("C", _BUD_B[1], D, -ft)) for D, ft in ((15.0, 1.8), (47.0, 1.8), (113.0, 2.2), (136.0, 2.4))]
# The upper deck's sections with a way in: from one of their aisles to the
# other, the way itself, the two short stairs down to the front rows.
_BUD_WAYS = [
    (S(-14.2, 99.5), S(14.2, 99.5), [S(0.0, 99.5)], [S(10.2, 99.5)]),
    (S(69.7, 99.5), S(42.0, 99.5), [S(59.8, 99.5)], [S(46.2, 99.5), S(66.2, 99.5)]),
    (F(12.5, 99.5), _BUD_0, [F(25.5, 99.5)], [F(16.5, 99.5), F(33.0, 99.5)]),
    (_BUD_1, F(-14.0, 99.5), [F(-28.0, 99.5)], [F(-18.5, 99.5), F(-37.0, 99.5)]),
    (E(14.2, 99.5), E(42.0, 99.5), [E(28.1, 99.5)], [E(18.2, 99.5), E(38.0, 99.5)]),
]


# The press's: half a corner, from its tenth row up, four wide tiers of tables.
_BUD_PRESS = {"span": ("from", "nr", _BUD_1, "nr", F(-2.1, 90.0)), "from": 10, "tiers": 4}


def _bud_press():
    (D0, z0), (D1, z1), n = _bud_low(_BUD_PRESS["from"]), _bud_low(22), _BUD_PRESS["tiers"]
    return [(D0 + (D1 - D0) * i / n, z0 + (z1 - z0) * i / n) for i in range(n + 1)]


def _bud_decks():
    grey = {"mats": ("slab", "riserL", "concreteL"), "accent": "trim", "wayMat": "trim"}
    seat = {"seatW": 1.65, **grey}
    sides = [S(14.2), S(42.0), {"at": _BUD_AT_0}]
    ends = [{"at": _BUD_AT_1}, E(14.3)]
    tunnel = {"at": [E(0.5)], "only": ("fr",), "w": 12.8, "exit": False, "stairs": ()}
    out, near, low, up = _BUD_OUT, _BUD_NEAR, _BUD_LOW, _BUD_UP
    press = _bud_press()
    rd = up["rd"]
    return [
        {
            **seat, "span": _BUD_REST, "front": out["front"], "rows": out["rows"], "rd": out["rd"], "z0": out["z0"], "rise": (out["rise"], 0.0), "kind": "lower",
            "wall": None, "on": low["z0"], "handrails": "loops", "aisles": [*sides, *ends, {"at": F(0.0), "rows": (3, 13)}],
            "gaps": [("at", E(0.5), 6.5, "right")],
            "kinds": [(("from", "nr", E(0.0), "nr", _BUD_1), 0, 12, "bench2")],
        },
        {
            **seat, "span": _BUD_SOUTH, "front": near["front"], "rows": near["rows"], "rd": near["rd"], "z0": near["z0"], "rise": (near["rise"], 0.0), "kind": "lower",
            "wall": None, "on": low["z0"], "handrails": "loops", "aisles": [*sides, {"at": F(0.0), "rows": (4, 11)}],
            "ways": [{"at": [S(1.0)], "only": ("nl",), "w": 4.9, "rows": (0, 11), "foot": 0.05, "door": 7.1, "lip": 0.0, "sign": 1.6, "signMat": "trim", "endMat": "tunnelWall", "h0": 2.6, "hb": 2.4, "exit": False, "stairs": ()}],
            "kinds": [(("from", "nr", S(47.0), "nr", S(0.0)), 0, 10, "bench2"), (("corner", _BUD_0, _BUD_1, "nr"), 0, 10, "stood")],
        },
        {
            **seat, "span": ("ring",), "front": low["front"], "rows": low["rows"], "rd": low["rd"], "z0": low["z0"], "rises": [(0, 0.92), (11, 1.01)], "kind": "lower",
            "wall": "black", "foot": 0.0, "lip": 0.0, "handrails": True, "aisles": [*sides, *ends, {"at": F(0.0), "rows": (4, 22)}, {"at": E(41.9), "rows": (16, 22)}],
            "short": [(_BUD_PRESS["span"], _BUD_PRESS["from"])],
            "ways": [{**tunnel, "rows": (0, 4), "foot": 0.05, "door": 14.0, "lip": 3.4, "sign": 3.2, "signMat": "slab", "accent": "slab", "endMat": "tunnelWall", "h0": 2.6, "hb": 3.4, "deep": 20.0}],
        },
        {
            **grey, "seatW": 2.1, "span": _BUD_PRESS["span"], "front": press[0][0], "rows": _BUD_PRESS["tiers"], "rd": press[1][0] - press[0][0], "z0": press[0][1], "rise": (press[1][1] - press[0][1], 0.0),
            "kind": "dark", "wall": None, "handrails": False, "aisles": [],
        },
        {
            # The ends' last two rows.
            **seat, "span": ("end", _BUD_1), "front": _bud_low(22)[0], "rows": 2, "rd": low["rd"], "z0": _bud_low(22)[1], "rise": (1.01, 0.0), "kind": "lower",
            "wall": None, "handrails": False, "aisles": [*ends, E(41.9)],
        },
        {
            # The upper deck's first two rows, under the walk's front.
            **seat, "span": ("ring",), "front": up["front"], "rows": 2, "rd": rd, "z0": up["z0"], "rise": (up["rise"], 0.0), "kind": "upper", "wall": None, "handrails": False, "on": _BUD_WALK,
            "aisles": [{"at": (*st[:2], 97.0), "w": 3.4} for *_, down in _BUD_WAYS for st in down],
        },
        {
            **seat, "span": ("ring",), "front": _bud_up(2)[0], "rows": 13, "rd": rd, "z0": _BUD_WALK, "rise": (up["rise"], 0.0), "kind": "upper", "wall": None, "handrails": False,
            "short": [(("end", _BUD_1), 9)],
            "late": [
                *((("side", S(14.2, 99.5), w), 1) for w in ("far", "near")),
                *((("corner", a, b), 1) for a, b, *_ in _BUD_WAYS[1:4]),
                *((("from", q, a, q, b), 1) for q in ("fr", "nr", "nl", "fl") for a, b in (((E(42.0, 99.5), E(14.2, 99.5)) if q in ("fr", "nl") else (E(14.2, 99.5), E(42.0, 99.5))),)),
            ],
            "aisles": [S(14.2), S(42.0), S(69.7, 99.5), {"at": _BUD_AT_0}, F(12.5, 99.5), F(-14.0, 99.5), {"at": _BUD_AT_1}, E(42.0), E(14.2)],
            "ways": [{"at": [(*st[:2], 104.0) for *_, ways, _ in _BUD_WAYS for st in ways], "w": 6.2, "rows": (1, 3), "foot": _BUD_WALK, "door": 7.0, "lip": 0.3, "sign": 1.3, "signMat": "slab", "accent": "slab", "wayMat": "slab", "h0": 0.8, "hb": 1.0, "stairs": ()}],
        },
    ]


def _bud_strips():
    ring = ("ring",)
    heads = [("at", (*s, 108.0), 2.7) for s in (S(14.2), S(42.0), F(0.0))] + [("at", ("C", _BUD_B[0], 108.0, -2.5), 2.7)]
    zl, ze = _bud_low(22)[1], _bud_low(24)[1]
    Dl, De = _bud_low(22)[0], _bud_low(24)[0]
    sides, ends = ("corner", _BUD_0, _BUD_1), ("end", _BUD_1)
    rounds = [(("side", _BUD_0), Dl, zl), (sides, Dl, zl)]
    walk = [("at", E(0.5), 6.5, "right")]
    f = _BUD_UP["front"]
    n = 30.0
    return [
        # The ledge over the rows pulled out: a pale edge, dark under it, a rail.
        {"span": ring, "mat": "slab", "pts": [(47.0, 9.5), (47.0, 10.45), (47.25, 10.45)], "rail": 2.7, "step": n, "gaps": [*(("at", (*s, 47.0), 2.4) for s in (S(14.2), S(42.0), E(14.3), F(0.0))), ("at", ("C", _BUD_B[0], 47.0, -1.9), 2.4), ("at", ("C", _BUD_B[1], 47.0, -1.8), 2.4), *walk]},
        # Behind the last rows of the sides and corners a low wall, the suites'
        # floor behind it.
        *({"span": sp, "mat": "slab", "pts": [(D, z - 1.0), (D, 35.5), (D + 0.8, 35.5), (D + 0.8, 33.1)], "gaps": heads, "step": n} for sp, D, z in rounds),
        {"span": ends, "mat": "slab", "pts": [(De, ze - 1.0), (De, 34.2), (De + 0.6, 34.2), (De + 0.6, 33.3)], "gaps": [("at", (*E(ft), 112.0), 2.7) for ft in (14.3, 41.9)], "step": n},
        # Where an aisle comes out at the top: the walk behind, lit.
        *(
            {"span": ("at", (st[0], st[1], D, *st[3:]), 2.7), "mat": m, "pts": p, "step": n}
            for st, D, z, lit in [*((s, Dl, zl + 1.0, lit) for s, lit in ((S(14.2), 1), (S(42.0), 0), (F(0.0), 0), (("C", _BUD_B[0], 108.0, -2.5), 0))), *((s, De, ze + 1.0, lit) for s, lit in ((E(14.3), 1), (E(41.9), 0), (("C", _BUD_B[1], 113.0, -2.2), 0)))]
            for m, p in (("slab", [(D, z), (D + 9.0, z)]), ("tunnelLight" if lit else "tunnelWall", [(D + 9.0, z), (D + 9.0, 40.0)]))
        ),
        # The press's tables: black to the floor of the tier in front.
        *({"span": _BUD_PRESS["span"], "mat": "black", "pts": [(D - 0.05, z - (0.95 if i == 0 else 3.1)), (D - 0.05, z + 2.5), (D + 2.0, z + 2.5), (D + 2.0, z + 2.3)], "step": n} for i, (D, z) in enumerate(_bud_press()[:-1])),
        # The upper deck's underside, the ribbon board along its front.
        {"span": ring, "mat": "plaster", "pts": [(122.0, 40.4), (107.0, 40.4), (93.4, 39.2), (92.4, 39.2), (92.4, 39.4)], "step": n},
        {"span": ring, "mat": "ribbon", "pts": [(92.4, 39.4), (92.4, 42.9)]},
        {"span": ring, "mat": "slab", "pts": [(92.4, 42.9), (92.9, 42.9), (92.9, _BUD_UP["z0"]), (f + 0.1, _BUD_UP["z0"])], "step": n},
        # Along the front of each walk a pale curb with a rail, from one of the
        # section's aisles to the other, open at its two short stairs.
        *_bud_curbs(),
        # Behind the last rows: the walls up to the roof.
        {"span": ("side", _BUD_0), "mat": "fascia", "pts": [(_BUD_BACK, 61.0), (_BUD_BACK, 64.6)], "step": n},
        {"span": ("side", _BUD_0), "mat": "panel", "pts": [(_BUD_BACK, 64.6), (_BUD_BACK, 71.0)], "step": n},
        {"span": ("side", _BUD_0), "mat": "fascia", "pts": [(_BUD_BACK, 71.0), (_BUD_BACK, _BUD_ROOF)], "step": n},
        {"span": sides, "mat": "fascia", "pts": [(_BUD_BACK, 61.0), (_BUD_BACK, 72.0), (_BUD_BACK, _BUD_ROOF)], "step": n},
        {"span": ends, "mat": "fascia", "pts": [(_BUD_END, _bud_up(10)[1]), (_BUD_END, _BUD_ROOF)], "step": n},
    ]


def _bud_curbs():
    out, z, D = [], _BUD_WALK, _bud_up(2)[0]
    at = lambda st: (*st[:2], 99.5)  # noqa: E731

    def edge(st, way):
        # Where an aisle beside a section ends, on the way in's side. (The one at
        # the bend to a side keeps to the corner, the other to the end.)
        if st[0] == "C":
            return (*at(st), -4.6) if st == _BUD_0[:2] else at(st)
        return (st[0], st[1] + math.copysign(2.05, way[1] - st[1]), 99.5)

    for a, b, ways, down in _BUD_WAYS:
        mid = a[0] == b[0] == "S" and a[1] == -b[1]
        curb = ("side", edge(b, ways[0])) if mid else ("corner", edge(a, ways[0]), edge(b, ways[0]))
        walk = ("side", b) if mid else ("corner", at(a), at(b))
        out += [
            {"span": curb, "mat": "slab", "pts": [(D - 0.5, z - 1.5), (D - 0.5, z + 1.45), (D, z + 1.45), (D, z)], "gaps": [("at", at(st), 1.9) for st in down], "rail": 1.2, "step": 30.0},
            {"span": walk, "mat": "slab", "pts": [(D, z + 0.03), (D + 2.7, z + 0.03)], "step": 30.0},
            # (The first row behind the walk, but where the way in comes out.)
            {"span": walk, "mat": "riserL", "pts": [(D + 2.69, z), (D + 2.69, z + 1.5)], "gaps": [("at", (*st[:2], 103.0), 3.3) for st in ways], "step": 30.0},
        ]
    return out


def _bud_slants():
    # The walls of the way in through the rows pulled out behind the right basket.
    z = _BUD_OUT["z0"] + _BUD_OUT["rise"] * 13
    return [{"mat": "trim", "thick": 0.4, "from": (E(ft, 47.0), 15.1), "to": (E(ft, 47.0), 47.0), "z": ((0.0, 2.9), (0.0, z + 2.4)), "only": (q,)} for q, ft in (("fr", 6.0), ("nr", 7.0))]


def _bud_panels():
    # The window over each end's middle, a low wide gable of glass.
    out = []
    x, z0, z1 = 47.0 + _BUD_END - 0.15, _bud_up(10)[1] + 2.6, 70.0
    for e in (-1, 1):
        X = 47.0 + e * x
        top = [(-29.0, z0), (-15.0, z1 - 1.0), (0.0, z1), (15.0, z1 - 1.0), (29.0, z0)]
        for (a, za), (b, zb) in zip(top, top[1:]):
            q = [(X, 25.0 + a, z0), (X, 25.0 + b, z0), (X, 25.0 + b, zb), (X, 25.0 + a, za)]
            out.append({"mat": "panel", "pts": [p for i, p in enumerate(q) if i < 2 or p[2] > z0 + 0.01], "out": (-e, 0, 0)})
    return out


def _bud_steel():
    # The eight-sided truss round the others, its feet over the front of the
    # upper deck; the window's bars.
    V = [(90.5, 114.0), (127.0, 77.0)]
    ring = [(u * x, v * y) for u, v, o in ((1, 1, 1), (-1, 1, -1), (-1, -1, 1), (1, -1, -1)) for x, y in (V[::-1] if o > 0 else V)]
    z0, z1, out = 62.8, _BUD_ROOF - 2.6, []
    P3 = lambda p, z: (47.0 + p[0], 25.0 + p[1], z)
    for a, b in zip(ring, ring[1:] + ring[:1]):
        ln = math.dist(a, b)
        n = 2 * max(1, round(ln / 41.0))
        at = lambda i, a=a, b=b, n=n: tuple(p + (q - p) * i / n for p, q in zip(a, b))
        out += [{"mat": "steel", "line": [P3(at(i), z) for i in range(0, n + 1, 2)], "r": 1.0} for z in (z0, z1)]
        for i in range(n):
            out.append({"mat": "steel", "line": [P3(at(i), z0), P3(at(i), z1)], "r": 0.5})
            out.append({"mat": "steel", "line": [P3(at(i), (z0, z1)[i % 2]), P3(at(i + 1), (z1, z0)[i % 2])], "r": 0.5})
    x = 47.0 + _BUD_END - 0.6
    for e in (-1, 1):
        for y in range(-24, 25, 6):
            out.append({"mat": "steel", "line": [(47.0 + e * x, 25.0 + y, 58.6), (47.0 + e * x, 25.0 + y, 58.6 + min(11.0, 0.72 * (29 - abs(y))))], "r": 0.12})
    return out


def _bud_walton(own):
    return {
        "SIDE_BACK": _BUD_RING,
        "END_BACK": _BUD_RING,
        "RC": _BUD_RC,
        "FACETS": _BUD_FACETS,
        "WALL": "plain",
        "SEAT": "#861226",
        "BENCH": "#8d1c2c",
        "TRIM": "#8c1d2c",
        "BOX_FRONT": "#2a2023",
        "COLUMN": "#85807b",
        "STEEL": "#b3ada2",
        "SLAB": "#7d7b78",
        "RISER_L": "#5f5d5b",
        "STEPS": "#8f8d89",
        "PANEL": "#47525c",
        "CEIL": "#4b4845",
        "FLOOR_RING": "slab",
        "ROOF_Z": _BUD_ROOF,
        "TRUSS_AT": [-94.0, -47.0, 0.0, 47.0, 94.0],
        "TRUSS_DEEP": 19.8,
        "TRUSS_PANEL": 23.0,
        "TRUSS_GRID": True,
        "TRUSS_GRID_AT": [-69.5, 69.5],
        "CATWALK": (-43.3, 137.3, -46.3, 96.3),
        "CATWALK_Z": 61.2,
        "CATWALK_STEP": 12,
        "SPEAKERS": [],
        "BANNERS_BACK": 38.0,
        "BANNERS_Z": 60.5,
        "DECKS": {
            "at": {"ribbon": 92.4, "ribbons": [(39.4, 42.9), (39.4, 42.9)], "upper": (_BUD_UP["front"], _BUD_UP["z0"]), "top": (_BUD_BACK, 62.0)},
            "bends": True,
            "aisleW": 4.0,
            "railMat": "trim",
            "decks": _bud_decks(),
            "strips": _bud_strips(),
            "slants": _bud_slants(),
            "panels": _bud_panels(),
            "cables": _bud_steel(),
            "rooms": [
                {"span": sp, "D": (D, 122.0), "z": (33.1, 40.4), "every": 19.0, "rows": 1, "mats": ("suiteWall", "suiteWall", "column"), "lights": 3, "lit": 1.0, "gaps": gaps}
                for sp, D, gaps in (
                    (("side", _BUD_0), 108.2, [("at", (*s, 108.0), 3.4) for s in (S(14.2), S(42.0))]),
                    (("corner", _BUD_0, _BUD_1), 108.2, [("at", F(0.0, 108.0), 3.4), ("at", ("C", _BUD_B[0], 108.0, -2.5), 3.4)]),
                    (("end", _BUD_1), 113.4, [("at", (*E(ft), 113.0), 3.4) for ft in (14.3, 41.9)]),
                )
            ],
            # The chairs on the floor along the near side, a way through to the
            # way in.
            "blocks": [
                {"at": (x, 60.2), "face": 90.0, "w": w, "rows": 1, "pitch": 3.0, "z0": 0.05, "rise": 0.0, "kind": "dark", "seatW": 2.05, "mats": ("slab", "slab")}
                for x, w in ((21.0, 42.0), (71.5, 43.0))
            ],
        },
    }


# (Grey: any school's of its size. Its red: Team Info's.)
_BUD_GREY = {"SEAT": NEUTRAL_SEAT, "BENCH": "#4d5159", "TRIM": "#4a4e56", "BOX_FRONT": "#2b2f37", "COLUMN": "#80848a"}
ARENAS["budWalton"] = {**_bud_walton(False), **_BUD_GREY}
ARENAS["school-FAY"] = _bud_walton(True)


# MCKALE CENTER, Tucson (1973, its lower bowl, seats and boards of 2014-15),
# Arizona's - and, in grey, one of the buildings a school with 12,500 seats or
# more plays in (bowlData.ts COLLEGE_BOWLS). Measured (2026-12-24) off nine photos
# from its own seats and one from up in the roof, their cameras solved from the
# court's lines and held against each other: within a foot or two.
# Pictures: arenas/college/3-large-mckale. The scorer's table is on the far side,
# the students behind the left basket.
#   One bowl of thirty-two rows round the floor, its corners parts of a circle:
# nine pulled out over the floor on dark steel, seven more, a walk, sixteen up to
# the concourse - open to the bowl, white walls, stairs up along them. At each
# corner a way in from the walk between two flights of steps; at the left ones one
# more under it, out to the floor. Over the concourse a shallow upper level of
# nine rows, red, hung in under a low pale ceiling: along each side's middle a
# block of eleven further in, a ribbon board along its front; eight pale pillars.
# From the ceiling's edge a black one on in to an oval, the roof's dark trusses
# open inside it. A screen hung over each end.
_MCK = {"x": 47.0, "y": 13.5, "r": 11.5}  # a corner's circle: its middle, its radius at D 0


def _mck_at(x, y):
    # The station and how far out, of a point on the plan (from the middle of
    # the floor, whichever quarter's).
    if x <= _MCK["x"]:
        return S(round(x, 3)), y - 25.0
    if y <= _MCK["y"]:
        return E(round(y, 3)), x - _MCK["x"] - _MCK["r"]
    return C(round(math.degrees(math.atan2(y - _MCK["y"], x - _MCK["x"])), 3)), math.hypot(x - _MCK["x"], y - _MCK["y"]) - _MCK["r"]


def _mck_xy(st, D):
    # And back.
    k, v = st[:2]
    r = _MCK["r"] + D
    if k == "S" and v <= _MCK["x"]:
        return v, 25.0 + D
    if k == "E" and v <= _MCK["y"]:
        return _MCK["x"] + r, v
    a = math.asin((v - _MCK["y"]) / r) if k == "E" else math.acos((v - _MCK["x"]) / r) if k == "S" else math.radians(v)
    return _MCK["x"] + r * math.cos(a), _MCK["y"] + r * math.sin(a)


def _mck_st(st, D):
    # A side's or an end's station so far out, round the corner if it's past it.
    return _mck_at(*_mck_xy(st, D))[0]


def _mck_line(a, b, D0, D1, step=5.0):
    # An aisle straight from one point of the plan to another: where it crosses
    # each distance out.
    out = []
    n = max(1, int(math.ceil((D1 - D0) / step)))
    for i in range(n + 1):
        D = D0 + (D1 - D0) * i / n
        lo, hi = -1.0, 2.0
        for _ in range(40):
            m = (lo + hi) / 2
            lo, hi = (m, hi) if _mck_at(a[0] + (b[0] - a[0]) * m, a[1] + (b[1] - a[1]) * m)[1] < D else (lo, m)
        out.append((round(D, 3), _mck_at(a[0] + (b[0] - a[0]) * lo, a[1] + (b[1] - a[1]) * lo)[0]))
    return out


_MCK_1 = {"first": 0, "front": 9.8, "rows": 9, "rd": 2.77, "z0": 1.07, "rise": (0.82, 0.0)}
_MCK_2 = {"first": 9, "front": 35.9, "rows": 7, "rd": 2.67, "z0": 8.4, "rise": (0.9, 0.028)}
_MCK_3 = {"first": 16, "front": 59.35, "rows": 16, "rd": 2.65, "z0": 15.9, "rise": (1.0, 0.0)}
_MCK_WALK = 15.3
_MCK_HALL = 31.05  # the concourse's floor
_MCK_UP = 38.0  # the upper level's walk
_MCK_SOFFIT = 55.9
_MCK_U = {"front": 115.8, "rows": 9, "rd": 2.65, "z0": 40.2, "rise": (1.08, 0.0)}
_MCK_M = {"front": 101.1, "rows": 11, "rd": 2.65, "z0": _MCK_UP, "rise": (1.08, 0.0)}
_MCK_WAY = 43.0  # the left corners' ways out to the floor: which way they run
_MCK_WAYS = (("fl", 42.0), ("nl", 42.0), ("fr", 44.0), ("nr", 44.0))  # the ways in from the walk
_MCK_EDGE = 78.3  # where the upper level's rows start, by the sides' pillars
_MCK_MID = 54.5  # how far the sides' middle blocks go
_MCK_WALL = 144.6
_MCK_POST = 37.4  # how far from an end's middle its two pillars are
_MCK_ROOM = (0.9, 12.1)  # the room up in the right end's seats: from where to where round its near corner


# (The students' seats, red ones let into the blue: a block A. Each a piece of
# it, by feet from the end's middle and rows up.)
_MCK_A = [
    [(0.0, 26.0), (18.0, 26.0), (18.0, 27.0), (0.0, 27.0)],
    [(16.4, 18.6), (18.3, 18.6), (18.3, 26.8), (16.4, 26.8)],
    [(16.4, 18.6), (24.4, 14.8), (26.6, 15.4), (18.3, 19.0)],
    [(24.0, 14.0), (32.4, 14.0), (32.4, 15.0), (24.0, 15.0)],
    [(30.5, 9.0), (32.4, 9.0), (32.4, 15.0), (30.5, 15.0)],
    [(12.4, 8.0), (32.4, 8.0), (32.4, 9.0), (12.4, 9.0)],
    [(12.4, 10.0), (22.5, 10.0), (22.5, 12.0), (12.4, 12.0)],
    [(0.0, 24.0), (9.5, 16.0), (9.5, 25.0), (0.0, 25.0)],
    [(0.0, 11.0), (6.0, 11.0), (6.0, 16.0), (0.0, 20.2)],
]


def _mck_end(dk):
    return round(dk["front"] + dk["rows"] * dk["rd"], 3)


def _mck_row(r):
    # How far out the bowl's rows are, counted from the floor up.
    dk = next(d for d in (_MCK_3, _MCK_2, _MCK_1) if r >= d["first"])
    return dk["front"] + (r - dk["first"]) * dk["rd"]


def _mck_paint(dk):
    # Those pieces over a deck's rows: along each way out where it goes into the
    # piece and out of it again.
    out = []
    ways = [E(v) for v in (0.0, *(0.5 + 1.0 * i for i in range(13)), 13.49)] + [C(0.6 * i) for i in range(1, 52)]
    for piece in _MCK_A:
        pts = []
        for st in ways:
            hit = []
            for (y0, d0), (y1, d1) in zip(piece, piece[1:] + piece[:1]):
                f = lambda t: y0 + (y1 - y0) * t - _mck_xy(st, _mck_row(d0 + (d1 - d0) * t))[1]
                a, b = f(0.0), f(1.0)
                if a * b > 0 or a == b:
                    continue
                lo, hi = 0.0, 1.0
                for _ in range(30):
                    m = (lo + hi) / 2
                    lo, hi = (m, hi) if f(m) * a > 0 else (lo, m)
                hit.append(d0 + (d1 - d0) * lo)
            pts.append((st, *((min(hit) - dk["first"], max(hit) - dk["first"]) if len(hit) > 1 else (0.0, 0.0))))
        if any(hi > 0 and lo < dk["rows"] and hi > lo for _, lo, hi in pts):
            pts = [(st, max(0.0, lo), max(0.0, hi)) for st, lo, hi in pts]
            # (None past the piece's own two ends.)
            pts.append((C(31.5), 0.0, 0.0))
            out.append(("third", [(q, *p) for q in ("fl", "nl") for p in pts]))
    return out


def _mck_aisles(D0, D1, low=False):
    # The bowl's aisles from so far out to so far: straight ones along the sides
    # and the ends, one that turns a little from them past each.
    side = ((58.0, 32.0), (66.0, 49.0)) if low else ((67.5, 51.0), (81.5, 112.0))
    return [S(14.9), S(45.1), E(10.5), _mck_line((81.8, 28.6), (140.0, 46.3), D0, D1), _mck_line(*side, D0, D1)]


def _mck_bowl():
    seats = {"span": ("ring",), "kind": "lower", "seatW": 1.72, "aisleW": 3.7}
    out_ = {"at": [C(_MCK_WAY)], "only": ("fl", "nl"), "w": 7.5, "square": True, "foot": 0.03, "accent": "cream", "wayMat": "cream", "stairs": (), "h0": 0.9, "hb": 1.1, "rail": 2.7, "exit": False}
    d1, d2, d3 = ({**d, **seats} for d in (_MCK_1, _MCK_2, _MCK_3))
    return [
        {
            **d1, "mats": ("fascia", "black", "steel"), "stepMats": [(0, "steel", "black")], "wall": "boxFront", "handrails": False, "on": 8.4,
            "aisles": [*_mck_aisles(d1["front"], _mck_end(d1), True), {"at": C(50.0), "only": ("fr",)}, {"at": C(47.0), "only": ("nr",)}],
            "paint": _mck_paint(d1),
            "ways": [{**out_, "rows": (0, 9), "through": True}],
            # The players' way out, cut into the right end's first four rows.
            "late": [(("from", "fr", E(8.4), "nr", E(2.0)), 4)],
        },
        {
            **d2, "mats": ("tread", "riserL", "concreteL"), "wall": "slab", "foot": 7.0, "handrails": "loops", "railMat": "black", "on": _MCK_WALK,
            "aisles": [
                *_mck_aisles(d2["front"], _mck_end(d2)),
                {"at": C(50.0), "only": ("fr",)}, {"at": [(35.9, C(42.4)), (54.6, C(43.6))], "only": ("nr",)}, {"at": [(35.9, C(58.0)), (54.6, C(55.5))], "only": ("nr",)},
                {"at": C(_MCK_WAY), "only": ("fl", "nl"), "rows": (1, 7)},
            ],
            "paint": _mck_paint(d2),
            "ways": [{**out_, "rows": (0, 1), "door": 7.6, "sign": 1.8, "lip": 1.45, "signMat": "fascia", "lit": "glowWhite", "exit": True, "endMat": "concourse", "deep": 12.0}],
        },
        {
            **d3, "mats": ("tread", "riserL", "concreteL"), "wall": "slab", "foot": _MCK_WALK, "handrails": "loops", "railMat": "black", "on": _MCK_HALL,
            "aisles": [*_mck_aisles(d3["front"], _mck_end(d3)), *({"at": C(v), "only": (q,), "rows": r, "w": w} for q, v in _MCK_WAYS for r, w in (((9, 10), 14.4), ((10, 16), 4.6)))],
            "paint": _mck_paint(d3),
            "ways": [{"at": [C(v)], "only": (q,), "w": 7.7, "rows": (0, 9), "square": True, "foot": _MCK_WALK, "door": 8.6, "sign": 2.6, "lip": 1.75, "signMat": "fascia", "lit": "glowWhite", "accent": "cream", "wayMat": "cream", "endMat": "concourse", "stairs": (-1, 1), "stairW": 3.5, "h0": 0.6, "hb": 1.0, "rail": 2.8, "exit": False, "deep": 13.0} for q, v in _MCK_WAYS],
        },
    ]


def _mck_upper():
    base = {"kind": "third", "seatW": 1.6, "aisleW": 3.7, "mats": ("tread", "riserL", "concreteL"), "wall": "trim", "handrails": False}
    # (Its aisles, all of them read off two photos or more: behind the left
    # basket alike both ways from its middle, not behind the right one, where a
    # pale room stands in the seats on the near side.)
    left, right, near, far = ("fl", "nl"), ("fr", "nr"), ("nr",), ("fr",)
    by_post = {"rows": (0, 2), "w": 7.5}
    aisles = [
        *({"at": C(v), "only": left} for v in (23.0, 37.0, 46.4, 55.0, 64.0)),
        *({"at": C(v), "only": right} for v in (23.1, 36.8, 50.5, 62.7)),
        {"at": C(76.0), "only": far},
        {"at": C(13.0)},
        {"at": _mck_line((162.8, 23.6), (192.0, 23.6), 110.5, 139.7), "only": left},
        {"at": _mck_line((162.8, 22.6), (192.0, 22.6), 110.5, 139.7), "only": far},
        {"at": E(13.4), "only": near},
        # (Where a pillar stands in its first two rows.)
        {"at": _mck_line((174.4, _MCK_POST), (180.0, _MCK_POST), 115.8, 121.1), "only": (*left, *far), **by_post},
    ]
    two = {"on": _MCK_U["z0"], "rows": 2, "rd": 2.65, "front": 110.5, "z0": _MCK_UP + 0.04, "rise": (1.08, 0.0)}
    m = lambda D: _mck_st(S(_MCK_MID), D)
    a, b = _MCK_ROOM
    ends = [("from", "fr", C(_MCK_EDGE), "nr", C(a)), ("from", "nr", C(b), "nr", C(_MCK_EDGE)), ("from", "nl", C(_MCK_EDGE), "fl", C(_MCK_EDGE))]
    return [
        *({**_MCK_U, **base, "span": sp, "foot": _MCK_UP, "aisles": aisles} for sp in ends),
        # (Two rows more before them behind each basket and over the left
        # corners by the sides.)
        *({**two, **base, "span": sp, "foot": _MCK_UP, "aisles": aisles[-4:-1]} for sp in (("from", "fr", C(12.1), "nr", C(6.3)), ("from", "nl", C(12.1), "fl", C(12.1)))),
        *({**two, **base, "span": sp, "foot": _MCK_UP, "aisles": []} for sp in (("corner", C(68.6), C(76.0), "fl", "nl"),)),
        # The sides' middle blocks.
        {
            **_MCK_M, **base, "span": ("side", m(101.1)), "edge": [(101.1, m(101.1)), (130.3, m(130.3))], "foot": _MCK_UP - 0.6,
            "aisles": [S(18.5), _mck_line((52.4, 126.1), (52.4, 155.3), 101.1, 130.3)],
        },
    ]


def _mck_stairs():
    # The stairs up from the concourse along its front, each a dark wall along
    # it, its own slope on top, a red rail: (quarters, where its top is round
    # them, where its foot is, the way it goes down, how far out). (Not alike in
    # every quarter: off the photos from both ends' corners.)
    left, right = ("fl", "nl"), ("fr", "nr")
    runs = [(("fl", "nl", "fr"), 5.6, 1), (("nr",), 1.0, 1), (QUARTERS_, 23.3, -1), (left, 56.1, -1), (left, 78.8, 1), (right, 54.3, 1), (right, 74.8, -1), (right, 80.8, 1)]
    D = 104.7
    return [(qs, t, t + s * math.degrees(8.6 / (_MCK["r"] + D)), s, D) for qs, t, s in runs]


def _mck_round(t, D):
    # A station t degrees round a corner, or so far short of it along the end.
    return C(t) if t >= 0 else E(_MCK["y"] + math.radians(t) * (_MCK["r"] + D))


def _mck_lands():
    # Their landings: 4.4 ft on from the top of each.
    out = []
    for qs, ta, _, s, D in _mck_stairs():
        a, b = sorted((ta, ta - s * math.degrees(4.4 / (_MCK["r"] + D))))
        out.append(("corner", _mck_round(a, D), _mck_round(b, D), *qs))
    return out


def _mck_panels():
    out = []
    n = 6
    for qs, ta, tb, s, D in _mck_stairs():
        for sx in (-1, 1):
            for sy in (-1, 1):
                if ("n" if sy > 0 else "f") + ("r" if sx > 0 else "l") not in qs:
                    continue

                def P3(t, d, z):
                    x, y = _mck_xy(_mck_round(t, D), d)
                    return 47.0 + sx * x, 25.0 + sy * y, z

                for i in range(n):
                    # (Its steps, two real ones to each.)
                    t0, t1 = (tb + (ta - tb) * j / n for j in (i, i + 1))
                    z = _MCK_HALL + (_MCK_UP - _MCK_HALL) * (i + 1) / n
                    zb = z - (_MCK_UP - _MCK_HALL) / n
                    a, b = P3(t0, D + 2.0, 0.0), P3(t1, D + 2.0, 0.0)
                    out.append({"mat": "concreteL", "pts": [P3(t0, D, z), P3(t1, D, z), P3(t1, 109.8, z), P3(t0, 109.8, z)], "out": (0, 0, 1)})
                    out.append({"mat": "riserL", "pts": [P3(t0, D, zb), P3(t0, 109.8, zb), P3(t0, 109.8, z), P3(t0, D, z)], "out": (a[0] - b[0], a[1] - b[1], 0)})
                # The landing at its head.
                t2 = ta - s * math.degrees(4.4 / (_MCK["r"] + D))
                out.append({"mat": "slab", "pts": [P3(ta, D, _MCK_UP), P3(t2, D, _MCK_UP), P3(t2, 109.8, _MCK_UP), P3(ta, 109.8, _MCK_UP)], "out": (0, 0, 1)})
    # The black ceiling from the pale one's edge in to the oval.
    def ring(hx, hy, r, a):
        # (Where the way out at a crosses a rectangle with round corners.)
        c, s = math.cos(a), math.sin(a)
        lo, hi = 0.0, 400.0
        for _ in range(40):
            m = (lo + hi) / 2
            x, y = abs(m * c), abs(m * s)
            ex, ey = max(0.0, x - hx + r), max(0.0, y - hy + r)
            inside = x <= hx and y <= hy and (not (ex and ey) or math.hypot(ex, ey) <= r)
            lo, hi = (m, hi) if inside else (lo, m)
        return 47.0 + lo * c, 25.0 + lo * s

    N = 64
    for i in range(N):
        a, b = 2 * math.pi * i / N, 2 * math.pi * (i + 1) / N
        p, q = ring(118.0, 75.0, 45.0, a), ring(118.0, 75.0, 45.0, b)
        r, t = ring(162.0, 128.5, 114.9, b), ring(162.0, 128.5, 114.9, a)
        m = [((p[j] + t[j]) / 2, (q[j] + r[j]) / 2) for j in (0, 1)]
        u, v = (m[0][0], m[1][0]), (m[0][1], m[1][1])
        z = _MCK_SOFFIT + 0.15
        out.append({"mat": "black", "pts": [(*p, z), (*q, z), (*v, z), (*u, z)], "out": (0, 0, -1)})
        out.append({"mat": "black", "pts": [(*u, z), (*v, z), (*r, z), (*t, z)], "out": (0, 0, -1)})
        out.append({"mat": "black", "pts": [(*p, z), (*q, z), (*q, z + 5.0), (*p, z + 5.0)], "out": (47.0 - p[0], 25.0 - p[1], 0)})
    return out


def _mck_strips():
    d3 = _mck_end(_MCK_3)
    m = lambda D: _mck_st(S(_MCK_MID), D)
    ends = [("from", "fr", C(_MCK_EDGE), "nr", C(_MCK_EDGE)), ("from", "nl", C(_MCK_EDGE), "fl", C(_MCK_EDGE))]
    D = round(_mck_row(17), 3)
    ways = [("at", (*S(v), D), 2.0) for v in (14.9, 45.1)] + [("at", (*E(10.5), D), 2.0), ("at", (*_mck_line((67.5, 51.0), (81.5, 112.0), D, D + 1)[0][1], D), 2.0), ("at", (*_mck_line((81.8, 28.6), (140.0, 46.3), D, D + 1)[0][1], D), 2.0)]
    back = [("at", (*S(v), d3 + 0.2), 2.0) for v in (14.9, 45.1)] + [("at", (*E(10.5), d3 + 0.2), 2.0), ("at", (*_mck_line((67.5, 51.0), (81.5, 112.0), d3, d3 + 1)[0][1], d3 + 0.2), 2.0), ("at", (*_mck_line((81.8, 28.6), (140.0, 46.3), d3, d3 + 1)[0][1], d3 + 0.2), 2.0)]
    # (Each corner's own way: so many feet to either side of its middle.)
    by = lambda D_, ft: [("corner", C(v - math.degrees(ft / (_MCK["r"] + D_))), C(v + math.degrees(ft / (_MCK["r"] + D_))), q) for q, v in _MCK_WAYS]
    ways, back = ways + by(D, 7.8), back + by(d3, 2.4)
    z18 = _MCK_3["z0"] + _MCK_3["rise"][0]
    land = _mck_lands()
    # The dark walls under the upper level: from one stair to the next behind
    # each basket (a lit way out in the middle of the left one's) and across
    # the left corners.
    w = math.degrees(4.4 / (_MCK["r"] + 104.7))
    dark = [("from", "fr", C(5.6 - w), "nr", _mck_round(1.0 - w, 104.7)), ("from", "nl", C(5.6 - w), "nl", E(6.3)), ("from", "fl", E(6.3), "fl", C(5.6 - w)), ("corner", C(56.1 + w), C(78.8 - w), "fl", "nl")]
    return [
        # The walk; the rail behind its own row of seats.
        {"span": ("ring",), "mat": "slab", "pts": [(_mck_end(_MCK_2), _MCK_WALK), (_MCK_3["front"], _MCK_WALK)]},
        {"span": ("ring",), "mat": "black", "pts": [(D, z18), (D, z18 + 0.12)], "gaps": ways, "rail": 2.9, "railMat": "black"},
        # The concourse: its rail over the last row, its floor, its white wall
        # and ceiling.
        {"span": ("ring",), "mat": "slab", "pts": [(d3, _MCK_HALL), (109.4, _MCK_HALL), (125.0, _MCK_HALL)]},
        {"span": ("ring",), "mat": "black", "pts": [(d3 + 0.2, _MCK_HALL), (d3 + 0.2, _MCK_HALL + 0.12)], "gaps": back, "rail": 3.0, "railMat": "black"},
        {"span": ("ring",), "mat": "cream", "pts": [(125.0, _MCK_HALL), (125.0, 37.4)]},
        *({"span": sp, "mat": "suiteCeil", "pts": [(109.4, 37.4), (125.0, 37.4)], "spots": 14.0} for sp in ends),
        *({"span": sp, "mat": "suiteCeil", "pts": [(99.9, 37.4), (112.0, 37.4), (125.0, 37.4)], "spots": 14.0} for sp in (("side", m(99.9)),)),
        {"span": ("corner", C(_MCK_EDGE), m(112.0)), "mat": "suiteCeil", "pts": [(109.4, 37.4), (125.0, 37.4)]},
        {"span": ("corner", _mck_st(S(58.0), 99.7), m(99.9)), "mat": "suiteCeil", "pts": [(99.8, 37.42), (109.5, 37.42)]},
        # What is lit along it: glass doors under the sides' blocks, shops and
        # ways out at the corners.
        *({"span": sp, "mat": "concourse", "pts": [(124.7, _MCK_HALL + 0.3), (124.7, _MCK_HALL + 5.4)]} for sp in (("side", S(12.0)), ("corner", S(20.0), S(42.0)), ("corner", C(27.0), C(33.0)), ("corner", C(60.5), C(67.5)), ("corner", C(12.0), C(17.0)))),
        # The upper level's front, its walk, its rail - none where a stair
        # comes up.
        *({"span": sp, "mat": "trim", "pts": [(109.4, 37.4), (109.4, _MCK_UP + 0.9), (109.8, _MCK_UP + 0.9), (109.8, _MCK_UP)], "gaps": land} for sp in (*ends, ("corner", C(_MCK_EDGE), m(109.4)))),
        *({"span": sp, "mat": "trim", "pts": [(109.6, _MCK_UP + 0.9), (109.6, _MCK_UP + 1.0)], "gaps": land, "rail": 2.3, "railMat": "trim"} for sp in (*ends, ("corner", C(_MCK_EDGE), m(109.4)))),
        *({"span": sp, "mat": "slab", "pts": [(109.8, _MCK_UP), (115.8, _MCK_UP)]} for sp in ends),
        {"span": ("corner", C(_MCK_EDGE), m(109.8)), "mat": "slab", "pts": [(109.8, _MCK_UP), (118.0, _MCK_UP)]},
        *({"span": sp, "mat": "boxFront", "pts": [(104.7, _MCK_HALL), (104.7, 37.35), (109.4, 37.35)]} for sp in dark),
        {"span": ("end", E(12.0), "left"), "mat": "concourse", "pts": [(124.7, _MCK_HALL + 0.3), (124.7, _MCK_HALL + 5.4)]},
        # The room in the right end's seats: its front, a window up in it.
        *({"span": ("corner", C(_MCK_ROOM[0]), C(_MCK_ROOM[1]), "nr"), "mat": mat, "pts": [(116.2, a), (116.2, b)]} for mat, a, b in (("cream", _MCK_UP, 50.8), ("cream", 54.2, _MCK_SOFFIT))),
        *({"span": ("corner", C(a), C(b), "nr"), "mat": mat, "pts": [(116.2, 50.8), (116.2, 54.2)]} for mat, a, b in (("cream", _MCK_ROOM[0], 5.0), ("fascia", 5.0, 8.7), ("cream", 8.7, _MCK_ROOM[1]))),
        # Behind its last row, a red band up to the ceiling.
        *({"span": sp, "mat": "slab", "pts": [(139.65, 48.84), (_MCK_WALL, 48.84)]} for sp in ends),
        *({"span": sp, "mat": "trim", "pts": [(_MCK_WALL, 48.84), (_MCK_WALL, _MCK_SOFFIT)]} for sp in ends),
        # The sides' blocks': the board along the front, black ones past its
        # ends, a rail over them; the pale wall behind.
        # (The first row's knees are two feet and more out in front of their
        # seats: the board is past them.)
        {"span": ("side", _mck_st(S(48.8), 99.7)), "mat": "ribbon", "pts": [(99.7, 37.45), (99.7, 40.7)]},
        {"span": ("corner", _mck_st(S(48.8), 99.7), _mck_st(S(58.0), 99.7)), "mat": "fascia", "pts": [(99.7, 37.45), (99.7, 40.7)]},
        {"span": ("side", m(99.9)), "mat": "black", "pts": [(99.7, 40.7), (100.0, 40.7), (100.0, _MCK_UP)]},
        {"span": ("side", m(101.1)), "mat": "slab", "pts": [(100.0, _MCK_UP), (101.1, _MCK_UP)]},
        {"span": ("side", m(101.1)), "mat": "slab", "pts": [(130.25, 48.8), (131.2, 48.8)]},
        {"span": ("side", m(131.2)), "mat": "cream", "pts": [(131.2, 48.8), (131.2, _MCK_SOFFIT)]},
        # Beside them, back to the pillars: a pale wall, its door.
        {"span": ("corner", C(_MCK_EDGE), m(118.0)), "mat": "cream", "pts": [(118.0, _MCK_UP), (118.0, _MCK_SOFFIT)]},
        {"span": ("corner", C(81.6), C(83.4)), "mat": "black", "pts": [(117.85, _MCK_UP), (117.85, _MCK_UP + 7.0)]},
        # The stairs' walls under their landings.
        *({"span": sp, "mat": "boxFront", "pts": [(104.7, _MCK_HALL), (104.7, _MCK_UP + 0.5)], "rail": 2.9, "railMat": "trim"} for sp in land),
        *({"span": sp, "mat": "slab", "pts": [(109.85, 37.4), (109.85, _MCK_UP)]} for sp in land),
        # The pale ceiling, its little lamps.
        {"span": ("ring",), "mat": "suiteCeil", "pts": [(103.0, _MCK_SOFFIT), (117.0, _MCK_SOFFIT), (131.0, _MCK_SOFFIT), (_MCK_WALL, _MCK_SOFFIT)], "spots": 15.0},
    ]


def _mck_slants():
    # (The wall along each stair, its top the stair's own slope.)
    return [
        {"only": qs, "mat": "boxFront", "from": (C(tb), D), "to": (C(ta), D), "z": ((_MCK_HALL, _MCK_HALL + 0.6), (_MCK_HALL, _MCK_UP + 0.5)), "thick": 0.4, "rail": 2.9, "railMat": "trim"}
        for qs, ta, tb, _, D in _mck_stairs()
    ]


def _mck_lamps():
    # (What the little lamps let into the upper level's ceiling, and the
    # concourse's, throw on the seats and the walk under them.)
    side, turn = [S(v) for v in (8.0, 25.0, 42.0, 57.0)], [C(v) for v in (70.0, 60.0, 50.0, 40.0, 30.0, 20.0)]
    end = [E(v) for v in (8.0, 25.0, 40.0)]
    up, ends = _MCK_SOFFIT - 0.4, ((113.0, 2.8), (129.0, 1.5))
    return [
        *({"at": side, "D": D, "z": up, "lit": lit} for D, lit in ((104.5, 2.8), (120.0, 1.5))),
        *({"at": [*turn, C(8.0), *end], "only": ("fl", "nl", "fr"), "D": D, "z": up, "lit": lit} for D, lit in ends),
        *({"at": [*turn, *end[:2]], "only": ("nr",), "D": D, "z": up, "lit": lit} for D, lit in ends),
        {"at": [*side, *turn, *end], "D": 113.0, "z": 37.0, "lit": 1.2},
    ]


def _mckale():
    u = _MCK_U
    z = lambda D: u["z0"] + u["rise"][0] * (D - u["front"]) / u["rd"]
    notch = [(_mck_row(i), _MCK_1["z0"] + _MCK_1["rise"][0] * i) for i in range(4)]
    # (Each of its walls a piece a row: no hollow outlines.)
    steps = [[(D, 0.03), (D, h + 0.05), (D + _MCK_1["rd"], h + 0.05), (D + _MCK_1["rd"], 0.03)] for D, h in notch]
    top = _MCK_SOFFIT + 0.5  # (Walls, up through the ceiling.)
    side = [
        [(100.0, _MCK_UP - 0.6), (118.0, 45.9), (118.0, _MCK_UP - 0.6)],
        [(118.0, _MCK_UP - 0.6), (118.0, top), (131.7, top), (131.7, _MCK_UP - 0.6)],
    ]
    return {
        "SIDE_BACK": 9.8,
        "END_BACK": 21.3,
        "RC": 21.3,
        "WALL": "plain",
        "SEAT": "#1b2a55",
        "SEAT_DARK": "#17181a",
        "SEAT_THIRD": "#b01226",
        "TRIM": "#9c1428",
        "BOX_FRONT": "#1a2748",
        "TREAD": "#5a5751",
        "STEPS": "#57544e",
        "SLAB": "#7a766e",
        "CREAM": "#cfc6b2",
        "STEEL": "#2b2c30",
        "WOOD_LIGHT": "#c9a26a",
        "HOUSE": 0.3,
        "ROOF_Z": 70.0,
        "TRUSS_AT": [30.0 * k for k in range(-4, 5)],
        "TRUSS_DEEP": 9.8,
        "TRUSS_GRID": True,
        "TRUSS_GRID_AT": [-66.0, -33.0, -16.0, 16.0, 33.0, 66.0],
        "CATWALK": (-52.0, 146.0, -8.0, 58.0),
        "CATWALK_Z": 57.4,
        "CATWALK_SIDES": True,
        "CATWALK_TRUSS": True,
        "LAMP_GROUPS": {"side": [(v, 3, 4.5) for v in (-72.0, -48.0, -24.0, 0.0, 24.0, 48.0, 72.0)], "end": []},
        "HOUSE_OUT": (112.0, 70.0),
        "SPEAKERS": [(47.0 + sx * 36.5, 25.0 + sy * 20.0, sx * 0.6, sy * 0.8, 56.4, 9) for sx in (-1, 1) for sy in (-1, 1)],
        "SPEAKER": {"w": 3.4, "h": 1.0, "d": 1.8, "curl": 34.0},
        "FLOOR_RING": "woodLight",
        "BANNERS_BACK": 34.0,
        "BANNERS_Z": 56.0,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 99.7, "ribbons": [(37.45, 40.7), (37.45, 40.7)], "upper": (109.4, _MCK_UP), "top": (_MCK_WALL, z(_MCK_WALL))},
            "bends": True,
            "aisleW": 3.7,
            "railMat": "black",
            "stepLights": False,
            "decks": [*_mck_bowl(), *_mck_upper()],
            "strips": _mck_strips(),
            "slants": _mck_slants(),
            "panels": _mck_panels(),
            "lamps": _mck_lamps(),
            "posts": [
                {"at": [C(79.6)], "D": 110.6, "z": (_MCK_HALL, _MCK_SOFFIT), "half": (3.85, 2.6), "mat": "cream"},
                {"at": [_mck_st(E(_MCK_POST), 118.4)], "D": 118.4, "z": (_MCK_UP, _MCK_SOFFIT), "half": (3.7, 2.6), "mat": "cream"},
                {"at": [_mck_st(E(19.3), 118.4)], "only": ("nr",), "D": 118.4, "z": (_MCK_UP, _MCK_SOFFIT), "half": (4.2, 2.6), "mat": "cream"},
            ],
            "walls": [
                *({"at": E(v), "only": (q,), "pts": p, "mat": "boxFront", "thick": 0.4} for q, v in (("fr", 8.4), ("nr", 2.0)) for p in steps),
                *({"at": _mck_st(S(_MCK_MID), 116.0), "pts": p, "mat": "cream", "thick": 0.5} for p in side),
                *({"at": C(v), "only": ("nr",), "pts": [(116.2, _MCK_UP), (_MCK_WALL, _MCK_UP), (_MCK_WALL, top), (116.2, top)], "mat": "cream", "thick": 0.5} for v in _MCK_ROOM),
                {"at": C(_MCK_EDGE), "pts": [(115.7, _MCK_UP - 0.6), (_MCK_WALL, _MCK_UP - 0.6), (_MCK_WALL, top), (115.7, top)], "mat": "cream", "thick": 0.5},
            ],
        },
    }


# (Grey: any school's of its size. Its own blue and red: Team Info's.)
_MCK_GREY = {"SEAT": NEUTRAL_SEAT, "SEAT_THIRD": "#5d626b", "TRIM": "#4a4e56", "BOX_FRONT": "#2b2f37"}
ARENAS["mckale"] = {**_mckale(), **_MCK_GREY}
ARENAS["school-TUC"] = _mckale()


# HARRY A. GAMPEL PAVILION, Storrs (1990), Connecticut's - and, in grey, what a
# school with some ten thousand seats plays in (bowlData.ts COLLEGE_BOWLS).
# Measured (2026-12-25) off eight seat views of one afternoon, their cameras
# solved together from the court's own lines, and two photos of games since the
# new screens went up, solved the same way: within a foot or so. Pictures:
# arenas/college/5-mid-gampel.
#   A drum under a white dome of triangles, 320 ft across. On the floor four
# straight stands of twelve rows, cut off square across at each corner to leave
# a way out between them; a walkway along their backs all round; over it a
# concrete front with a stair down it at each aisle, and the upper level: an
# octagon, its far side and ends benches, its near side chairs, each corner's
# rows starting behind a ledge over the way in under it. A block wall behind it
# all - straight along each side, round between pale posts everywhere else -
# and along the top of each end's a screen 120 ft wide. Two catwalks along the
# court, a round duct under each and two more down to the walls from it.
_GAM_LOW = _uta_line(44.8, {0: 69.8, 45: 107.3, 90: 94.1})
_GAM_UP = _uta_line(61.0, {0: 86.0, 45: 119.4, 90: 113.5})
_GAM_WALK = 11.4  # the walkway
_GAM_R = 152.0  # the round wall, from the middle of the floor
_GAM_FLAT = 132.0  # the straight ones along the sides
_GAM_TOP = 57.5  # where the round one ends, the dome's foot
_GAM_LEDGE = 122.6  # the ledges over the corners' ways in, along 45 degrees
_GAM_DOME = {"r": 156.0, "z": _GAM_TOP, "rise": 72.0, "rows": 20, "round": 84, "turn": 2.2, "seam": 0.22}
_GAM_FAR = {"rd": 1.845, "rise": (1.03, 0.0), "z0": 16.6, "late": 2}
_GAM_NEAR = {"rd": 2.51, "rise": (1.64, 0.0), "z0": 15.6, "late": 2}
_GAM_END = {"rd": 1.49, "rise": (1.03, 0.0), "z0": 16.6, "late": 3}
# The upper level's aisles, from the middle; where each one's stair goes down
# to: so far along the wall from it.
_GAM_FAR_AISLES = (15.5, 46.4, 80.5)
_GAM_NEAR_AISLES = (14.0, 45.0, 80.5)
_GAM_END_AISLES = (15.6, 48.2)
_GAM_STAIR = 14.6
# (Where its rows turn, sides and ends: as far along as this at the front, on out
# along the way halfway between the two.)
_GAM_TURN = (119.4 * math.sqrt(2) - 86.0, 119.4 * math.sqrt(2) - 113.5)
_gam_side = lambda D: (_GAM_TURN[0] + 0.41421 * (D - 61.0), 25.0 + D)  # noqa: E731
_gam_end = lambda D: (52.5 + D, _GAM_TURN[1] + 0.41421 * (D - 61.0))  # noqa: E731
_gam_c = lambda d, t: ((d + t) / math.sqrt(2), (d - t) / math.sqrt(2))  # noqa: E731


def _gam_far(side):
    # A side's upper level, on round both its corners to the ends' first
    # aisle: benches along the far one, chairs along the near.
    far = side == "far"
    b = _GAM_FAR if far else _GAM_NEAR
    q0, q1 = ("fl", "fr") if far else ("nr", "nl")
    first = 6 if far else 4
    n = 25 if far else 17
    kind = "bench" if far else "upper"
    front, rd = 61.0, b["rd"]
    aisles = _GAM_FAR_AISLES if far else _GAM_NEAR_AISLES
    st = lambda x, D=61.0: ("S", x, D)
    # (None: out along the bend's line, not square to the rows.)
    turn, last = ("P", *_gam_side(61.0), None), ("P", *_gam_end(61.0))
    past = ("P", 113.5, 40.0, None)
    late = [(("from", q0, past, q0, turn), first), (("from", q1, turn, q1, past), first)]
    for i, a in enumerate(aisles):
        x0, x1 = (a - 2.3, a + _GAM_STAIR) if i < 2 else (a - _GAM_STAIR, a + 2.3)
        for q in (q0, q1):
            late.append((("from", q, st(x1), q, st(x0)) if q == q0 else ("from", q, st(x0), q, st(x1)), b["late"]))
    # (No seats further out than the wall: it goes round past the sides'
    # straight ones, and the rows go on under it.)
    none = []
    for r in range(n):
        D = front + rd * (r + 1) - 0.4
        if far and r >= 23:
            none += [(("from", q0, st(48.2, 105.0), q1, st(48.2, 105.0)), r, r, "none")]
        if not far and r == 16:
            none += [(("from", q0, st(14.0, 103.0), q1, st(14.0, 103.0)), r, r, "none"), *((("from", *((q, st(110.0, 103.0), q, st(45.0, 103.0)) if q == q0 else (q, st(45.0, 103.0), q, st(110.0, 103.0)))), r, r, "none") for q in (q0, q1))]
        y = 25.0 + D
        x = math.sqrt((_GAM_R - 1.0) ** 2 - y * y)
        # (Round the corner, all of a row or none of it.)
        corner = D > 61.0 + (_GAM_R - 1.0 - 119.4) * 0.985
        bend = _gam_side(D)[0]
        if x < bend or corner:
            lo = ("S", min(x, bend) or 0.1, D)
            stop = last if corner else ("P", *_gam_side(D))
            none += [(("from", q0, stop, q0, lo), r, r, "none"), (("from", q1, lo, q1, stop), r, r, "none")]
        # (Its straight rows run on out under the round wall at the ends' side of
        # it: to where a seat's back still clears it.)
        d = 119.4 + D - 61.0
        t = math.sqrt(max(0.0, (_GAM_R - 1.5) ** 2 - d * d))
        if not corner and t < (_gam_end(D)[0] - _gam_end(D)[1]) / math.sqrt(2):
            at = ("P", *_gam_c(d, t))
            none += [(("from", q0, last, q0, at), r, r, "none"), (("from", q1, at, q1, last), r, r, "none")]
    way = {"w": 9.0, "rows": (first, first + (6 if far else 4)), "door": 7.0, "h0": 0.5, "h1": 0.9, "side": 0, "accent": "slab", "wayMat": "slab", "endMat": "concourse", "signMat": "slab", "sign": 0.8, "stairs": (), "exit": False, "lip": 0.4}
    return {
        "span": ("side", last, side), "edge": [(61.0, last), (110.0, ("P", *_gam_end(110.0)))], "plan": _GAM_UP, "front": front, "rd": rd, "rows": n, "z0": b["z0"], "rise": b["rise"],
        "kind": kind, "seatW": 1.5 if far else 1.62, "wall": "slab", "foot": _GAM_WALK, "mats": ("treadL", "riserL", "concreteL"),
        "late": late, "ends": [(0.0, "riserL", 0.1)],
        "aisles": [
            *({"at": S(a), "only": (q0, q1), "w": 3.9} for a in aisles),
            {"line": [(88.7, 97.0), (93.4, 122.0)], "only": (q0, q1), "w": 3.9},
            *({"line": [_gam_c(125.0, t), _gam_c(150.0, t * 1.08)], "only": (q0, q1), "w": 3.6} for t in (10.4, 25.6)),
        ],
        "handrails": "loops", "railMat": "leather",
        "kinds": [(("side", last, side), n - (4 if far else 2), n - (3 if far else 2), "third"), *none],
        "ways": [
            {**way, "at": [("P", *_gam_c(135.0, t)) for t in (4.0, 32.0)], "only": (q0, q1)},
            {"at": [S(0)], "only": (q0,), "w": 14.5, "rows": (0, 5 if far else 4), "foot": _GAM_WALK, "door": 10.6, "h0": 0.9, "h1": 0.4, "side": 0, "accent": "slab", "wayMat": "slab", "endMat": "black", "signMat": "slab", "sign": 0.8, "stairs": (), "lip": 0.4},
        ],
    }


def _gam_ends():
    b = _GAM_END
    late = []
    for i, a in enumerate(_GAM_END_AISLES):
        y0, y1 = (a - 2.3, a + _GAM_STAIR) if i == 0 else (a - _GAM_STAIR, a + 2.3)
        for q0, q1 in (("fl", "nl"), ("fr", "nr")):
            for q in (q0, q1):
                up = q in ("fr", "nl")  # (The path runs toward the middle there.)
                p, r = ("E", y0, 61.0), ("E", y1, 61.0)
                late.append((("from", q, r, q, p) if up else ("from", q, p, q, r), b["late"]))
    return {
        "span": ("end", ("P", *_gam_end(61.0))), "plan": _GAM_UP, "front": 61.0, "rd": b["rd"], "rows": 18, "z0": b["z0"], "rise": b["rise"],
        "edge": [(D, ("P", *_gam_end(D))) for D in (61.0, 90.0)],
        "kind": "bench", "seatW": 1.5, "wall": "slab", "foot": _GAM_WALK, "mats": ("treadL", "riserL", "concreteL"),
        "late": late, "ends": [(0.0, "riserL", 0.1)], "aisles": [{"at": E(a), "w": 3.9} for a in _GAM_END_AISLES] + [{"line": [(D + 52.5, _gam_end(D)[1] - 2.0) for D in (66.0, 90.0)], "w": 3.4, "rows": (4, 18)}],
        "handrails": "loops", "railMat": "leather",
        "kinds": [
            (("end", ("P", *_gam_end(61.0))), 16, 16, "third"),
            # (The last row: none in the middle, nor by the wall.)
            (("end", ("P", *_gam_end(90.0))), 17, 17, "none"),
            (("end", ("E", 56.0, 86.3)), 17, 17, "bench"),
            (("end", ("E", 15.6, 61.0)), 17, 17, "none"),
        ],
    }


def _gam_low():
    # The floor's: twelve rows each, the sides' cut off along the ways out,
    # their outer aisles along the cut.
    seats = {"kind": "lower", "seatW": 1.62, "wall": "trim", "foot": 0.0, "mats": ("tread", "riser", "concrete"), "handrails": "loops", "railMat": "trim", "rows": 12, "front": 12.2, "rd": 2.72, "plan": _GAM_LOW}
    return [
        {
            **seats, "span": ("side", S(77.0)), "z0": 1.0, "rise": (0.93, 0.0),
            "edge": [(12.2, S(59.4)), (18.0, S(60.2)), (25.5, S(66.4)), (38.0, S(77.0)), (44.84, S(77.0))], "slant": 4.0, "ends": [(0.0, "slab", 0.2)],
            "aisles": [{"at": S(13.8), "w": 3.5}, {"at": S(41.3), "w": 3.5}, {"line": [(56.6, 38.0), (65.6, 69.0)], "w": 3.7}],
            # (The TV cameras' floor stands behind the middle of the near one.)
            "kinds": [(("from", "nr", S(13.0), "nl", S(13.0)), 10, 11, "none")],
        },
        {
            **seats, "span": ("end", E(57.0)), "z0": 1.0, "rise": (0.9, 0.0),
            "edge": [(12.2, E(32.4)), (19.8, E(33.0)), (29.1, E(41.0)), (44.84, E(56.4))], "slant": 4.0, "ends": [(0.0, "slab", 0.2)],
            "aisles": [{"at": E(0), "w": 3.8}, {"at": E(29.9), "w": 3.6}],
        },
    ]


def _gam_wall():
    """The plan of the wall behind it all, round from the right end's middle to
    the far side's: [(x, y), ...] from the middle of the floor."""
    step, turn = 360.0 / 84, _GAM_DOME["turn"]
    out = []
    lim = math.degrees(math.asin(_GAM_FLAT / _GAM_R))
    for k in range(84):
        a = turn + step * k
        f = a % 180.0
        if lim < f < 180.0 - lim:
            continue
        out.append((a, _GAM_R * math.cos(math.radians(a)), -_GAM_R * math.sin(math.radians(a)), k % 2 == 0))
    for s in (1, -1):
        for a in (lim, 180.0 - lim):
            a = a if s > 0 else 360.0 - a
            out.append((a, _GAM_R * math.cos(math.radians(a)), -_GAM_R * math.sin(math.radians(a)), False))
    return sorted(out)


def _gam_panels():
    out = []
    put = lambda mat, pts, o: out.append({"mat": mat, "pts": [(47.0 + x, 25.0 + y, z) for x, y, z in pts], "out": o})  # noqa: E731
    pairs = lambda v: list(zip(v, v[1:]))  # noqa: E731
    cuts = lambda a, b, step: [a + (b - a) * i / n for n in (max(1, math.ceil(abs(b - a) / step)),) for i in range(n + 1)]  # noqa: E731

    def up(mat, a, b, z0, z1, o, step=18.0, tall=14.0):
        # Upright, from a to b on the plan.
        for f, g in pairs(cuts(0.0, 1.0, step / max(step, math.dist(a, b)))):
            p, q = ((a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t) for t in (f, g))
            for z, w in pairs(cuts(z0, z1, tall)):
                put(mat, [(*p, z), (*q, z), (*q, w), (*p, w)], (*o, 0))

    # ---- The wall: grey block; the pale posts up it where it is round, a dark
    # band along its top there; the screens' black posts under them.
    w = _gam_wall()
    for (a0, x0, y0, post), (a1, x1, y1, _) in zip(w, w[1:] + w[:1]):
        mx, my = (x0 + x1) / 2, (y0 + y1) / 2
        flat = abs(y0) > _GAM_FLAT - 0.1 and abs(y1) > _GAM_FLAT - 0.1 and abs(x0 - x1) > 20.0
        o = (-mx, -my)
        if flat:
            up("plaster", (x0, y0), (x1, y1), 30.0, 59.2, o)
            put("slab", [(x0, y0, 59.2), (x1, y1, 59.2), (x1, y1 * 1.012, 59.2), (x0, y0 * 1.012, 59.2)], (0, 0, 1))
            continue
        n = math.hypot(mx, my)
        i = (-mx / n * 0.5, -my / n * 0.5)
        up("plaster", (x0, y0), (x1, y1), 30.0, 47.0, o)
        up("boxFront", (x0 + i[0], y0 + i[1]), (x1 + i[0], y1 + i[1]), 47.0, _GAM_TOP, o)
        put("boxFront", [(x0, y0, 47.0), (x1, y1, 47.0), (x1 + i[0], y1 + i[1], 47.0), (x0 + i[0], y0 + i[1], 47.0)], (0, 0, -1))
        # (The dome's foot stands back from it.)
        f = _GAM_DOME["r"] / _GAM_R
        put("slab", [(x0, y0, _GAM_TOP), (x1, y1, _GAM_TOP), (x1 * f, y1 * f, _GAM_TOP), (x0 * f, y0 * f, _GAM_TOP)], (0, 0, -1))
        if post:
            a = math.radians(a0)
            u, v = (math.cos(a), -math.sin(a)), (math.sin(a), math.cos(a))
            at = lambda d, s: (u[0] * d + v[0] * s, u[1] * d + v[1] * s)  # noqa: E731
            up("cream", at(_GAM_R - 1.1, -1.3), at(_GAM_R - 1.1, 1.3), 30.0, 47.0, (-u[0], -u[1]))
            for s in (-1.3, 1.3):
                up("cream", at(_GAM_R - 1.1, s), at(_GAM_R + 0.3, s), 30.0, 47.0, (v[0] * s, v[1] * s))
    # ---- The walkway behind the floor's stands, and its front's edge.
    W = _GAM_WALK
    flat_ = lambda mat, pts, z, o=1: put(mat, [(x, y, z) for x, y in pts], (0, 0, o))  # noqa: E731
    for sy in (-1, 1):
        for a, b in pairs(cuts(-77.0, 77.0, 16.0)):
            flat_("slab", [(a, sy * 69.8), (b, sy * 69.8), (b, sy * 86.1), (a, sy * 86.1)], W)
        for sx in (-1, 1):
            flat_("slab", [(sx * 77.0, sy * 69.8), (sx * 87.1, sy * 86.6), (sx * 77.0, sy * 86.1)], W)
            # The corner's: out over the way to the floor.
            for f, g in ((0.0, 0.5), (0.5, 1.0)):
                p = lambda t: ((sx * (77.0 + 17.1 * t), sy * (69.8 - 12.8 * t)), (sx * (87.1 + 26.8 * t), sy * (86.6 - 26.8 * t)))  # noqa: E731, B023
                (a, b), (c, d) = p(f), p(g)
                flat_("slab", [a, c, d, b], W)
    # (Up to it from the last rows' own floor.)
    for s_ in (-1, 1):
        up("riserL", (-77.0, s_ * 69.8), (77.0, s_ * 69.8), 10.9, W, (0, -s_))
        up("riserL", (s_ * 94.1, -57.0), (s_ * 94.1, 57.0), 10.6, W, (-s_, 0))
    for sx in (-1, 1):
        for a, b in pairs(cuts(-57.0, 57.0, 16.0)):
            flat_("slab", [(sx * 94.1, a), (sx * 94.1, b), (sx * 113.6, b), (sx * 113.6, a)], W)
        for sy in (-1, 1):
            flat_("slab", [(sx * 94.1, sy * 57.0), (sx * 113.6, sy * 57.0), (sx * 113.9, sy * 59.8)], W)
    # ---- The corners.
    r2 = math.sqrt(2)
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = lambda d, t: (lambda p: (sx * p[0], sy * p[1]))(_gam_c(d, t))  # noqa: E731, B023
            inn, back = (-sx, -sy), (sx, sy)
            L_ = _GAM_LEDGE
            t0, t1 = 0.4, 38.6
            # The ledge over the way in: its front, its board let into it, its
            # top and its floor back to the first row.
            board = (9.3, 29.3)
            for a, b, z0, z1 in ((t0, board[0], 19.7, 23.7), (board[1], t1, 19.7, 23.7), (*board, 22.45, 23.7)):
                up("slab", c(L_, a), c(L_, b), z0, z1, inn)
            a, b = c(L_ - 0.25, board[0]), c(L_ - 0.25, board[1])
            put("ribbon", [(*a, 19.95), (*b, 19.95), (*b, 22.45), (*a, 22.45)], (*inn, 0))
            put("black", [(*a, 19.95), (*b, 19.95), (*c(L_, board[1]), 19.95), (*c(L_, board[0]), 19.95)], (0, 0, -1))
            put("black", [(*a, 22.45), (*b, 22.45), (*c(L_, board[1]), 22.45), (*c(L_, board[0]), 22.45)], (0, 0, 1))
            for t, o in ((board[0], -1), (board[1], 1)):
                p, q = c(L_ - 0.25, t), c(L_, t)
                put("black", [(*p, 19.95), (*q, 19.95), (*q, 22.45), (*p, 22.45)], (sx * o, -sy * o, 0))
            up("slab", c(L_, board[0]), c(L_, board[1]), 19.7, 19.95, inn)
            put("slab", [(*c(L_, t0), 23.7), (*c(L_, t1), 23.7), (*c(L_ + 0.9, t1), 23.7), (*c(L_ + 0.9, t0), 23.7)], (0, 0, 1))
            up("slab", c(L_ + 0.9, t0), c(L_ + 0.9, t1), 22.6, 23.7, back)
            D1 = 61.0 + (6 * 1.845 if sy < 0 else 4 * 2.51)
            dc = 119.4 + D1 - 61.0
            g = lambda p: (sx * p[0], sy * p[1])  # noqa: E731, B023
            near_ = [g(_gam_side(61.0)), c(L_ + 0.2, t0), c(L_ + 0.2, 16.5), c(L_ + 0.2, t1), g(_gam_end(61.0))]
            far_ = [g(_gam_side(D1 - 0.15)), g(_gam_side(D1 - 0.15)), c(dc - 0.15, 16.5), g(_gam_end(D1 - 0.15)), g(_gam_end(D1 - 0.15))]
            for (a, b), (e, f) in zip(pairs(near_), pairs(far_)):
                for mat, z, o in (("slab", 22.6, 1), ("suiteCeil", 19.7, -1), ("slab", W, 1)):
                    put(mat, [(*p, z) for p in ((a, b, f) if e == f else (a, b, f, e))], (0, 0, o))
            # Under it the concourse: its walls, bright doors at its back.
            for a, b in pairs(far_[1:4]):
                up("slab", a, b, W, 22.6, inn)
            # (Its two sides: to it below, over it to the rows beside it.)
            for a, b, o in ((near_[0], far_[0], (sx, -sy)), (near_[-1], far_[-1], (-sx, sy))):
                up("slab", a, b, W, 19.7, o)
                # (And from the rows' side, where the notch by a stair is as low.)
                up("slab", (a[0] - o[0] * 0.15, a[1] - o[1] * 0.15), (b[0] - o[0] * 0.15, b[1] - o[1] * 0.15), W, 19.7, (-o[0], -o[1]))
                up("slab", a, b, 19.7, 22.6, (-o[0], -o[1]))
            up("slab", near_[0], near_[1], W, 23.7, (0, -sy))
            up("slab", near_[-1], near_[-2], W, 23.7, (-sx, 0))
            dc -= 0.15
            up("concourse", c(dc - 0.1, 8.5), c(dc - 0.1, 24.5), W + 0.2, 19.0, inn)
            for t in (8.5, 12.5, 16.5, 20.5, 24.5):
                up("black", c(dc - 0.2, t - 0.25), c(dc - 0.2, t + 0.25), W, 19.0, inn)
            # ---- The way out to the floor under it: its walls, its head, dark
            # behind; a board over it on the walkway's edge.
            e0, e1 = (sx * 77.0, sy * 69.8), (sx * 94.1, sy * 57.0)
            g0, g1 = c(121.0, 4.0), c(121.0, 34.0)
            ln = math.dist(e0, e1)
            on = lambda t, h=0.0: (e0[0] + (e1[0] - e0[0]) * t + sx * h, e0[1] + (e1[1] - e0[1]) * t + sy * h)  # noqa: E731, B023
            nrm = (-sx * 12.8 / ln, -sy * 17.1 / ln)
            up("slab", e0, e1, 9.2, 12.0, nrm)
            up("slab", on(0.0, 0.4), on(1.0, 0.4), W, 12.0, back)
            put("slab", [(*e0, 12.0), (*e1, 12.0), (*on(1.0, 0.4), 12.0), (*on(0.0, 0.4), 12.0)], (0, 0, 1))
            m0, m1 = on(0.5 - 5.0 / ln, -0.3), on(0.5 + 5.0 / ln, -0.3)
            put("ribbon", [(*m0, 13.4), (*m1, 13.4), (*m1, 15.9), (*m0, 15.9)], (*nrm, 0))
            b0, b1 = on(0.5 - 5.0 / ln, 0.2), on(0.5 + 5.0 / ln, 0.2)
            up("black", b0, b1, 12.0, 15.9, back)
            up("black", m0, m1, 12.0, 13.4, nrm)
            put("black", [(*m0, 12.0), (*m1, 12.0), (*b1, 12.0), (*b0, 12.0)], (0, 0, -1))
            put("black", [(*m0, 15.9), (*m1, 15.9), (*b1, 15.9), (*b0, 15.9)], (0, 0, 1))
            for p, q, s in ((m0, b0, 1), (m1, b1, -1)):
                put("black", [(*p, 12.0), (*q, 12.0), (*q, 15.9), (*p, 15.9)], (-(m1[0] - m0[0]) * s, -(m1[1] - m0[1]) * s, 0))
            for p, q, o in ((e0, g0, (0.6, -0.8)), (e1, g1, (-0.6, 0.8))):
                up("trim", p, q, 0.0, 9.2, (sx * o[0], sy * o[1]))
            up("concourse", g0, g1, 0.0, 9.2, inn)
            put("suiteCeil", [(*e0, 9.2), (*e1, 9.2), (*g1, 9.2), (*g0, 9.2)], (0, 0, -1))
            put("tunnelFloor", [(*e0, 0.06), (*e1, 0.06), (*g1, 0.06), (*g0, 0.06)], (0, 0, 1))
    # ---- The stairs down from the upper aisles: a landing at each one's foot,
    # its pale face; the steps are blocks (_gam_blocks).
    for a, u_, t_, top in _gam_stairs():
        # a landing: a its middle at the wall, u_ along the wall (the way its
        # stair goes), t_ out over the walkway.
        dep = top["deep"]
        z = top["z"]
        P_ = lambda s, d: (a[0] + u_[0] * s + t_[0] * d, a[1] + u_[1] * s + t_[1] * d)  # noqa: E731, B023
        put("slab", [(*P_(-2.5, 0), z), (*P_(2.3, 0), z), (*P_(2.3, dep + 0.05), z), (*P_(-2.5, dep + 0.05), z)], (0, 0, 1))
        up("alum", P_(-1.5, dep + 0.05), P_(1.5, dep + 0.05), W, z - 0.4, t_)
        for s0, s1 in ((-2.5, -1.5), (1.5, 2.3)):
            up("slab", P_(s0, dep + 0.05), P_(s1, dep + 0.05), W, z, t_)
        up("slab", P_(-1.5, dep), P_(1.5, dep), z - 0.4, z, t_)
        up("slab", P_(2.3, dep + 0.05), P_(2.3, 0), W, z, u_)
        # (The notch it is in: its floor, the rows' ends either side.)
        put("slab", [(*P_(2.3, 0), W), (*P_(_GAM_STAIR, 0), W), (*P_(_GAM_STAIR, dep), W), (*P_(2.3, dep), W)], (0, 0, 1))
        n_ = top["rows"]
        for k in range(n_):
            q0, q1, zz = dep * (1 - k / n_), dep * (1 - (k + 1) / n_), top["z0"] + top["rise"] * k
            up("slab", P_(_GAM_STAIR + 0.15, q0), P_(_GAM_STAIR + 0.15, q1), W, zz, (-u_[0], -u_[1]))
            if zz > z:
                up("slab", P_(-2.3, q0), P_(-2.3, q1), z, zz, u_)
            else:
                up("slab", P_(-2.5, q0), P_(-2.5, q1), zz, z, (-u_[0], -u_[1]))
    # ---- The screens: each end's black back and posts (the pictures on them are
    # the game's board: scoreboard.py STYLE "wall").
    for sx in (-1, 1):
        x = sx * 141.2
        for y in cuts(-54.0, 54.0, 18.0):
            b = (x + sx * 0.3, y)
            for o in (-0.55, 0.55):
                up("black", (b[0] - sx * 0.55, y + o), (b[0] + sx * 0.55, y + o), 30.0, 43.0, (0, o))
            up("black", (b[0] - sx * 0.55, y - 0.55), (b[0] - sx * 0.55, y + 0.55), 30.0, 43.0, (-sx, 0))
    # ---- The speakers' eight runs under their ring: each a curved stack, its
    # foot in toward the middle, looking out and down.
    for k in range(8):
        a = math.radians(22.5 + 45.0 * k)
        u, v = (math.cos(a), math.sin(a)), (-math.sin(a), math.cos(a))
        prof = [(8.9, 53.4, 0.0), (8.8, 50.2, 0.1), (8.1, 47.2, 0.35), (6.8, 44.8, 0.65)]  # (how far out its face is, how high, how it leans)
        at = lambda d, s: (u[0] * d + v[0] * s, u[1] * d + v[1] * s)  # noqa: E731, B023
        rows = [((d, z), (d - 2.4 * math.cos(q), z + 2.4 * math.sin(q))) for d, z, q in prof]
        for (f0, b0), (f1, b1) in pairs(rows):
            put("black", [(*at(f0[0], -1.85), f0[1]), (*at(f0[0], 1.85), f0[1]), (*at(f1[0], 1.85), f1[1]), (*at(f1[0], -1.85), f1[1])], (*u, -0.3))
            put("black", [(*at(b0[0], -1.85), b0[1]), (*at(b0[0], 1.85), b0[1]), (*at(b1[0], 1.85), b1[1]), (*at(b1[0], -1.85), b1[1])], (-u[0], -u[1], 0.3))
            for o in (-1.85, 1.85):
                put("black", [(*at(f0[0], o), f0[1]), (*at(f1[0], o), f1[1]), (*at(b1[0], o), b1[1]), (*at(b0[0], o), b0[1])], (v[0] * o, v[1] * o, 0))
        (f, b) = rows[-1]
        put("black", [(*at(f[0], -1.85), f[1]), (*at(f[0], 1.85), f[1]), (*at(b[0], 1.85), b[1]), (*at(b[0], -1.85), b[1])], (0, 0, -1))
    # The floor behind each end's top row, out to the round wall.
    b_ = _GAM_END
    zt, xt = b_["z0"] + b_["rise"][0] * 17, 113.5 + b_["rd"] * 18
    for sx in (-1, 1):
        for a, b in pairs(cuts(-_gam_end(xt - 52.5)[1] - 4.0, _gam_end(xt - 52.5)[1] + 4.0, 12.0)):
            flat_("treadL", [(sx * xt, a), (sx * xt, b), (sx * math.sqrt(152.6**2 - b * b), b), (sx * math.sqrt(152.6**2 - a * a), a)], zt)
    # The floor from the game's own out to the stands: a strip along each of
    # them, and the ways out at the corners. (In pieces no bigger than this, so
    # that each is looked at by itself: most of one great sheet is under seats.)
    for sx in (-1, 1):
        for a, b in pairs(cuts(-36.0, 36.0, 12.0)):
            flat_("tunnelFloor", [(sx * 59.0, a), (sx * 68.0, a), (sx * 68.0, b), (sx * 59.0, b)], -0.02)
        for sy in (-1, 1):
            # (By the end stand's own corner.)
            flat_("tunnelFloor", [(sx * 68.0, sy * 31.0), (sx * 77.0, sy * 31.0), (sx * 77.0, sy * 36.0), (sx * 68.0, sy * 36.0)], -0.02)
            for a, b in pairs(cuts(50.0, 104.0, 9.0)):
                for c0, c1 in pairs(cuts(36.0, 90.0, 9.0)):
                    flat_("tunnelFloor", [(sx * a, sy * c0), (sx * b, sy * c0), (sx * b, sy * c1), (sx * a, sy * c1)], -0.02)
    for sy in (-1, 1):
        for a, b in pairs(cuts(-50.0, 50.0, 12.0)):
            flat_("tunnelFloor", [(a, sy * 36.0), (b, sy * 36.0), (b, sy * 42.0), (a, sy * 42.0)], -0.02)
    return out


def _gam_stairs():
    """Each upper aisle's stair: (where its landing is on the plan, at the wall
    behind it; the way it goes along the wall; the way out over the walkway;
    how high and how deep it is)."""
    out = []
    for sy, aisles, b in ((-1, _GAM_FAR_AISLES, _GAM_FAR), (1, _GAM_NEAR_AISLES, _GAM_NEAR)):
        deep = b["late"] * b["rd"]
        for i, a in enumerate(aisles):
            for sx in (-1, 1):
                out.append(((sx * a, sy * (86.0 + deep)), (sx if i < 2 else -sx, 0.0), (0.0, -sy), {"z": b["z0"] + b["rise"][0] * (b["late"] - 0.5), "deep": deep, "z0": b["z0"], "rise": b["rise"][0], "rows": b["late"]}))
    b = _GAM_END
    deep = b["late"] * b["rd"]
    for sx in (-1, 1):
        for i, a in enumerate(_GAM_END_AISLES):
            for sy in (-1, 1):
                out.append(((sx * (113.5 + deep), sy * a), (0.0, sy if i == 0 else -sy), (-sx, 0.0), {"z": b["z0"] + b["rise"][0] * (b["late"] - 0.5), "deep": deep, "z0": b["z0"], "rise": b["rise"][0], "rows": b["late"]}))
    return out


def _gam_blocks():
    out = []
    for a, u, t, top in _gam_stairs():
        n = 11
        run = _GAM_STAIR - 2.4
        x = a[0] + u[0] * _GAM_STAIR + t[0] * (top["deep"] - 2.0)
        y = a[1] + u[1] * _GAM_STAIR + t[1] * (top["deep"] - 2.0)
        h = (top["z"] - _GAM_WALK) / (n + 1)
        out.append({"at": (47.0 + x, 25.0 + y), "face": math.degrees(math.atan2(u[1], u[0])), "w": 3.9, "rows": n, "pitch": run / n, "z0": _GAM_WALK + h, "rise": h, "foot": _GAM_WALK, "kind": None, "mats": ("concreteL", "slab")})
    # The folding chairs along the walkway's front, behind the last rows.
    for sy in (-1, 1):
        for x in (-53.0, -27.5, 0.0, 27.5, 53.0) if sy < 0 else (-53.0, -27.5, 27.5, 53.0):
            out.append({"at": (47.0 + x, 25.0 + sy * 71.6), "face": -90.0 * sy, "w": 18.0, "rows": 1, "pitch": 2.4, "z0": _GAM_WALK + 0.02, "rise": 0.0, "foot": _GAM_WALK, "kind": "dark", "seatW": 1.9, "mats": ("slab", "slab")})
    for sx in (-1, 1):
        for y in (-43.0, -15.0, 15.0, 43.0):
            out.append({"at": (47.0 + sx * 95.9, 25.0 + y), "face": 180 if sx > 0 else 0, "w": 20.0, "rows": 1, "pitch": 2.4, "z0": _GAM_WALK + 0.02, "rise": 0.0, "foot": _GAM_WALK, "kind": "dark", "seatW": 1.9, "mats": ("slab", "slab")})
    return out


def _gam_boxes():
    box = lambda mat, x, y, z: {"mat": mat, "x": tuple(sorted(47.0 + v for v in x)), "y": tuple(sorted(25.0 + v for v in y)), "z": z}  # noqa: E731
    out = []
    # The TV cameras' floor, over the last rows of the near side's middle.
    out.append(box("trim", (-12.6, 12.6), (64.6, 77.0), (_GAM_WALK, 12.7)))
    # The catwalks' floors and the beams along them.
    for sy in (-1, 1):
        out += [box("steel", (-79.0, 79.0), (sy * 61.6, sy * 65.4), (80.9, 81.3)), box("steel", (-79.0, 79.0), (sy * 61.2, sy * 61.6), (80.4, 81.6)), box("steel", (-79.0, 79.0), (sy * 65.4, sy * 65.8), (80.4, 81.6))]
    return out


def _gam_cables():
    out = []
    pipe = lambda mat, r, *line, n=4: out.append({"mat": mat, "line": [(47.0 + x, 25.0 + y, z) for x, y, z in line], "r": r, "n": n})  # noqa: E731
    # ---- The catwalks: rails, posts, a bar of lamps over each; the round duct
    # under it, two more from it down to the wall with a walk of their own.
    for sy in (-1, 1):
        for y in (61.4, 65.6):
            for z in (83.0, 84.8):
                pipe("steel", 0.1, (-79.0, sy * y, z), (79.0, sy * y, z))
            for i in range(17):
                x = -79.0 + 158.0 * i / 16
                pipe("steel", 0.12, (x, sy * y, 81.3), (x, sy * y, 86.0 if y < 63 else 84.8))
        pipe("steel", 0.16, (-79.0, sy * 61.4, 86.0), (79.0, sy * 61.4, 86.0))
        for x0, x1 in ((-77.0, -46.0), (-46.0, 0.0), (0.0, 46.0), (46.0, 77.0)):
            pipe("alum", 1.6, (x0, sy * 65.0, 78.2), (x1, sy * 65.0, 78.2), n=12)
        for sx in (-1, 1):
            x = sx * 47.0
            pipe("alum", 1.6, (x, sy * 65.0, 78.2), (x, sy * 98.0, 66.6), (x, sy * 131.5, 54.8), n=12)
            for o in (2.6, 5.0):
                pipe("steel", 0.22, (x + sx * o, sy * 65.6, 81.0), (x + sx * o, sy * 131.6, 58.4))
                for h in (1.9, 3.6):
                    pipe("steel", 0.09, (x + sx * o, sy * 65.6, 81.0 + h), (x + sx * o, sy * 131.6, 58.4 + h))
                for i in range(1, 9):
                    y, z = 65.6 + 66.0 * i / 8, 81.0 - 22.6 * i / 8
                    pipe("steel", 0.09, (x + sx * o, sy * y, z), (x + sx * o, sy * y, z + 3.6))
        # (The wires it hangs from.)
        for i in range(9):
            x = -76.0 + 19.0 * i
            r = math.hypot(x * 0.93, 58.0)
            pipe("black", 0.05, (x, sy * 63.5, 84.8), (x * 0.93, sy * 58.0, _gam_dome(r) - 0.3), n=3)
    # ---- The speakers: a black ring, a truss's under it, eight curved runs.
    ring = lambda r, z, k: (r * math.cos(2 * math.pi * k / 16), r * math.sin(2 * math.pi * k / 16), z)  # noqa: E731
    for k in range(16):
        pipe("black", 0.55, ring(7.4, 61.3, k), ring(7.4, 61.3, k + 1))
        for r, z in ((8.0, 56.0), (8.0, 53.2), (6.6, 54.6)):
            pipe("steel", 0.14, ring(r, z, k), ring(r, z, k + 1))
        pipe("steel", 0.09, ring(8.0, 56.0 if k % 2 else 53.2, k), ring(8.0, 53.2 if k % 2 else 56.0, k + 1))
        if k % 4 == 0:
            pipe("black", 0.18, ring(7.4, 61.3, k), ring(7.6, 55.6, k))
            pipe("black", 0.06, ring(7.4, 61.3, k), ring(7.4, 100.0, k), ring(7.4, _gam_dome(7.4) - 0.2, k), n=3)
    pipe("black", 0.16, (0.0, 0.0, 61.3), (0.0, 0.0, 95.0), (0.0, 0.0, _gam_dome(0.0) - 0.2))
    for a, b in (((-7.4, 0.0), (7.4, 0.0)), ((0.0, -7.4), (0.0, 7.4))):
        pipe("black", 0.2, (*a, 61.3), (*b, 61.3))
    # ---- The rails: along each ledge over the corners, down each stair, along
    # the walkway's front round the ways out.
    for sx in (-1, 1):
        for sy in (-1, 1):
            c = lambda d, t, z: (lambda p: (sx * p[0], sy * p[1], z))(_gam_c(d, t))  # noqa: E731, B023
            pipe("leather", 0.1, c(_GAM_LEDGE + 0.4, 0.4, 26.4), c(_GAM_LEDGE + 0.4, 37.6, 26.4))
            for i in range(9):
                t = 0.4 + 37.2 * i / 8
                pipe("leather", 0.07, c(_GAM_LEDGE + 0.4, t, 23.7), c(_GAM_LEDGE + 0.4, t, 26.4))
            D1 = 61.0 + (6 * 1.845 if sy < 0 else 4 * 2.51)
            for f in (_gam_side, _gam_end):
                (x0, y0), (x1, y1) = f(61.2), f(D1 - 0.3)
                for h in (1.7, 3.3):
                    pipe("leather", 0.08, (sx * x0, sy * y0, 22.6 + h), (sx * x1, sy * y1, 22.6 + h))
                for x, y in ((x0, y0), (x1, y1)):
                    pipe("leather", 0.08, (sx * x, sy * y, 22.6), (sx * x, sy * y, 25.9))
            e0, e1 = (sx * 77.0, sy * 69.8), (sx * 94.1, sy * 57.0)
            for z in (13.6, 15.0):
                for f, g in ((0.0, 0.26), (0.74, 1.0)):
                    pipe("trim", 0.08, *((e0[0] + (e1[0] - e0[0]) * t, e0[1] + (e1[1] - e0[1]) * t, z) for t in (f, g)))
    # (Down the floor's stands, where they are cut off for the ways out, and
    # round the TV cameras' floor.)
    lows = [[(59.6, 37.4), (60.3, 43.0), (66.5, 50.5), (77.0, 62.8), (77.0, 69.6)], [(61.7, 32.6), (69.2, 33.2), (78.5, 41.2), (94.0, 56.8)]]
    for sx in (-1, 1):
        for sy in (-1, 1):
            for line, z0, k in zip(lows, (1.0, 1.0), (0.342, 0.327)):
                d0 = 37.2 if line is lows[0] else 61.5
                pts = [(sx * x, sy * y, z0 + 0.4 + k * ((y if line is lows[0] else x) - d0)) for x, y in line]
                for h in (1.4, 2.5, 3.6):
                    pipe("steel", 0.08, *((x, y, z + h) for x, y, z in pts))
                for (x0, y0, a), (x1, y1, b) in zip(pts, pts[1:]):
                    n = max(1, round(math.dist((x0, y0), (x1, y1)) / 6.0))
                    for i in range(n):
                        f = i / n
                        q = (x0 + (x1 - x0) * f, y0 + (y1 - y0) * f, a + (b - a) * f)
                        pipe("steel", 0.08, q, (q[0], q[1], q[2] + 3.6))
                x, y, z = pts[-1]
                pipe("steel", 0.08, (x, y, z), (x, y, z + 3.6))
    for h in (1.7, 3.3):
        pipe("trim", 0.08, (-12.5, 76.9, 12.7 + h), (12.5, 76.9, 12.7 + h))
        for x in (-12.5, 12.5):
            pipe("trim", 0.08, (x, 64.8, 12.7 + h), (x, 76.9, 12.7 + h))
    for x in (-12.5, -4.2, 4.2, 12.5):
        pipe("trim", 0.08, (x, 76.9, 12.7), (x, 76.9, 16.0))
    for a, u, t, top in _gam_stairs():
        d = top["deep"]
        p = lambda s, o, z: (a[0] + u[0] * s + t[0] * o, a[1] + u[1] * s + t[1] * o, z)  # noqa: E731, B023
        z = top["z"]
        for h in (1.7, 3.3):
            pipe("leather", 0.09, p(-2.2, 0.2, z + h), p(-2.2, d - 0.15, z + h), p(2.4, d - 0.15, z + h), p(_GAM_STAIR, d - 0.15, _GAM_WALK + h))
        for s, zz in ((-2.2, z), (2.4, z), (2.4 + (_GAM_STAIR - 2.4) / 2, (z + _GAM_WALK) / 2), (_GAM_STAIR, _GAM_WALK)):
            pipe("leather", 0.08, p(s, d - 0.15, zz), p(s, d - 0.15, zz + 3.3))
    return out


def _gam_dome(r):
    # How high the dome is so far from the middle of the floor.
    d = _GAM_DOME
    R = (d["r"] ** 2 + d["rise"] ** 2) / (2 * d["rise"])
    return d["z"] + d["rise"] - R + math.sqrt(R * R - r * r)


def _gampel():
    return {
        "SIDE_BACK": 12.2,
        "END_BACK": 14.5,
        "RC": 4.0,
        "FACETS": [(59.4, 37.2), (61.5, 35.1)],
        "WALLED": (-90.0, 184.0),
        "WALL": "plain",
        "SEAT": "#141f3c",
        "SEAT_UPPER": "#141f3c",
        "SEAT_THIRD": "#a51c24",
        "BENCH": "#131b33",
        "TRIM": "#101a33",
        "BOX_FRONT": "#10172a",
        "LEATHER": "#8f1d24",
        "TREAD": "#97928a",
        "RISER": "#8a857d",
        "SLAB": "#7f7b74",
        "RISER_L": "#77736c",
        "STEPS": "#938e85",
        "PLASTER": "#85817b",
        "TUNNEL_FLOOR": "#b39a78",
        "CREAM": "#a89a86",
        "CEIL": "#c9c9c7",
        "SLATS": "#9b9c9d",
        "STEEL": "#8f9092",
        "HOUSE": 0.3,
        "ROOF": "closed",
        "ROOF_Z": 129.5,
        "CATWALK_Z": 80.0,
        "SPEAKERS": [],
        "CLOSED": {
            "dome": _GAM_DOME,
            "houseUp": 0.0,
            "lamps": [(x, 61.4, 85.6) for x in (6.0, 18.0, 30.0, 42.0, 54.0, 66.0)],
            "court": 0.3,
        },
        "LAMP_COLOR": (1.0, 0.985, 0.95),
        # (The dome's: lamps along the catwalks, looking up.)
        "WASHES": [((47.0 + x, 25.0 + sy * 64.0, 87.5), (47.0 + x, 25.0 + sy * 40.0, 130.0), (70.0, 3.0), 26000.0) for x in (-40.0, 40.0) for sy in (-1, 1)],
        "BANNERS_BACK": 40.0 - 12.2,
        "BANNERS_Z": 76.0,
        "BANNERS_FAR": 150.0,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 61.0, "ribbons": [(19.95, 22.45), (19.95, 22.45)], "upper": (61.0, 16.6), "top": (103.4, 41.0)},
            "bends": True,
            "aisleW": 4.0,
            "railMat": "leather",
            "stepLights": True,
            "decks": [*_gam_low(), _gam_far("far"), _gam_far("near"), _gam_ends()],
            "panels": _gam_panels(),
            "blocks": _gam_blocks(),
            "boxes": _gam_boxes(),
            "cables": _gam_cables(),
        },
    }


# (Grey: any school's of its size.)
ARENAS["gampel"] = {**_gampel(), "SEAT": NEUTRAL_SEAT, "SEAT_UPPER": NEUTRAL_SEAT, "BENCH": "#33363d", "SEAT_THIRD": "#5b606b", "TRIM": "#3b4049", "BOX_FRONT": "#2b2f37", "LEATHER": "#5d636d"}
ARENAS["school-STO"] = _gampel()


# THOMPSON-BOLING ARENA, Knoxville (1987), Tennessee's - and, in grey, one of the
# buildings a school with 18,000 seats or more plays in (bowlData.ts
# COLLEGE_BOWLS). Measured (2026-12-25) off ten photos from its seats, their
# cameras solved from the court's own lines and held against each other, and the
# building's outline on the map: within a foot or two. Pictures:
# arenas/college/1-mega-thompson-boling. North (the suites, the benches) is the
# far side, west (the students and the band) the left end.
#   A bowl of eight flats in two decks, its seats black, its low walls in the
# school's color. Below: thirty rows along the sides from a low wall by the
# floor, across the corners a way out under the rows with a cloth hung over it,
# behind the baskets rows pulled out up to the eleventh. A ribbon board all
# round the front of the deck over them, three rows behind it, then the wall the
# upper rows start on, doors through it, stairs up between them; twenty-four
# rows, a lit cove over the last. Along the far side two floors of suites
# instead, rows out in front of each, a plain wall over them. A flat roof on
# white trusses both ways.
#   Here D is feet past the sideline: 25 less than from the court's middle.
_BOL_END = 23.0  # an end's rows, so much further past the baseline
_BOL_A = {"front": 16.4, "rows": 30, "rd": 2.75, "z0": 1.65, "rise": (0.93, 0.0125)}
_BOL_LOGE = {"front": 81.1, "rows": 3, "rd": 2.75, "z0": 39.2, "rise": (2.0, 0.0)}
_BOL_U = {"front": 92.0, "rows": 24, "rd": 2.5, "z0": 51.5, "rise": (1.5, 0.0)}
_BOL_WALK = 43.2
_BOL_TOP = 87.5
_BOL_WALL = 96.0  # the suites' fronts
_BOL_X = 101.0  # how far out from the middle they go, each way
_BOL_ROOF = 112.0
_BOL_FOOT = 97.5


def _bol_x(D, back=0.0):
    # Where a side's flat turns into the corner's, along the court, D out.
    return round(64.16 + 0.41421 * D - back, 3)


def _bol_y(D, back=0.0):
    # And an end's, across it.
    return round(19.16 + 0.41421 * D - back, 3)


def _bol_c(t, D):
    # A point on a corner's flat, t ft along it from its middle toward the end.
    n, m = D + 63.05, 33.0 + t
    return ("P", round((n + m) / math.sqrt(2), 3), round((n - m) / math.sqrt(2), 3))


def _bol_a(r):
    # The lower rows: how far out one starts, how high it is.
    a = _BOL_A
    return a["front"] + a["rd"] * r, a["z0"] + a["rise"][0] * r + a["rise"][1] * r * (r - 1) / 2


_BOL_SIDE = (13.8, 42.3)  # the lower aisles, from a side's middle; an end's
_BOL_ENDS = 16.5
_BOL_STAIRS_S = (13.8, 42.0, 70.0, 98.0)  # the upper ones
_BOL_STAIRS_E = (17.0, 50.0)
_BOL_STAIRS_C = (-38.0, -14.4, 13.2, 36.5)
_BOL_CORNER = 11.3  # half of the few rows' width at a corner's middle
_BOL_DOORS_S = (0.0, 28.0, 56.0, 84.0)
_BOL_DOORS_E = (0.0, 33.7)


def _bol_decks():
    c = _bol_c
    # (Along a bend, so far from it: + toward the side's middle, - the end's.)
    bend_s = lambda D0, D1, off: [(D, ("S", _bol_x(D), D, off)) for D in (D0, D1)]
    bend_e = lambda D0, D1, off: [(D, ("E", _bol_y(D), D, off)) for D in (D0, D1)]
    cc = lambda D: [c(-_BOL_CORNER, D), c(_BOL_CORNER, D)]
    chairs = {"mats": ("tread", "riser", "concreteL"), "seatW": 1.7}
    round_ = [("from", q0, a, q1, b) for q0, a, q1, b in (("fr", c(11.8, 43.0), "nr", c(11.8, 43.0)), ("nl", c(11.8, 43.0), "fl", c(11.8, 43.0)))]
    up = ("from", "fr", S(_bol_x(92.0)), "fl", S(_bol_x(92.0)))
    way = {"stairs": (), "sign": 0.4, "signMat": "trim", "accent": "trim", "wayMat": "trim", "endMat": "cream", "foot": _BOL_WALK, "door": 7.4, "h0": 0.7, "h1": 0.7, "hb": 0.3, "deep": 4.0, "w": 9.4, "rows": (0, 2)}
    return [
        {
            **_BOL_A, **chairs, "span": ("ring",), "kind": "lower", "wall": "trim", "lip": 1.4, "cap": "trim", "jut": ("black", 0.4), "aisleW": 4.2,
            "aisles": [*(S(x) for x in _BOL_SIDE), {"at": S(70.6), "rows": (8, 30)}, E(_BOL_ENDS), {"at": bend_s(44.0, 98.0, 2.4), "rows": (10, 30)}, {"at": bend_e(44.0, 98.0, -4.4), "rows": (10, 30)}, *({"at": c(t, 60.0), "rows": (13, 30)} for t in (-13.6, 13.9))],
            "late": [(("corner", c(-11.5, 40.0), c(11.8, 40.0)), 13), *((g, 10) for g in round_)],
            "short": [(("side", S(42.3 - 2.1)), 27)],
        },
        {
            **_BOL_LOGE, **chairs, "span": ("ring",), "kind": "lower", "wall": None, "rail": 2.6, "railMat": "rail", "handrails": False, "aisleW": 4.4,
            "aisles": [*(S(x) for x in _BOL_DOORS_S), *(E(y) for y in _BOL_DOORS_E), c(0.0, 85.0), c(28.0, 85.0), c(-28.0, 85.0)],
        },
        {
            **_BOL_U, **chairs, "span": up, "edge": [(92.0, S(_bol_x(92.0)), S(_bol_x(92.0))), (152.0, S(_bol_x(152.0)), S(_bol_x(152.0)))], "kind": "lower", "wall": "trim", "foot": _BOL_WALK, "lip": 0.6, "cap": "trim", "aisleW": 4.0, "on": _BOL_TOP,
            "aisles": [*(S(x) for x in _BOL_STAIRS_S), *(E(y) for y in _BOL_STAIRS_E), *(c(t, 100.0) for t in _BOL_STAIRS_C)],
            "short": [(("corner", *cc(120.0)), 9)],
            "ways": [{**way, "at": [S(x) for x in _BOL_DOORS_S], "only": ("nl", "nr")}, {**way, "at": [E(y) for y in _BOL_DOORS_E]}, {**way, "at": [c(0.0, 93.0), c(25.5, 93.0)]}, {**way, "at": [c(-28.0, 93.0)]}],
        },
        # The suites' own rows, out in front of each floor.
        *({"front": 87.0, "rows": 3, "rd": 2.9, "z0": z, "rise": (1.9, 0.0), **chairs, "seatW": 1.9, "span": ("side", S(_BOL_X), "far"), "kind": "lower", "wall": None, "handrails": False, "aisleW": 2.4, "on": z + 5.6, "aisles": [S(14.0 * (i + 0.5)) for i in range(5)] + [S(75.0), S(85.0), S(95.0)]} for z in (52.4, 66.9)),
    ]


def _bol_strips():
    n = 40.0
    out = [
        # The concourse behind the lower rows: its floor, wall and ceiling, the
        # front of the deck over it, its ribbon board.
        {"span": ("ring",), "mat": "slab", "pts": [(98.9, 33.7), (112.0, 33.7)], "step": n},
        {"span": ("ring",), "mat": "tunnelWall", "pts": [(112.0, 33.7), (112.0, 42.0)], "step": n},
        {"span": ("ring",), "mat": "black", "pts": [(112.0, 42.0), (98.0, 41.2), (81.2, 37.4)], "step": n},
        {"span": ("ring",), "mat": "black", "pts": [(81.2, 37.4), (80.5, 37.6), (80.5, 38.0)], "step": n},
        {"span": ("ring",), "mat": "ribbon", "pts": [(80.5, 38.0), (80.5, 40.5)]},
        {"span": ("ring",), "mat": "black", "pts": [(80.5, 40.5), (81.1, 40.8), (81.1, 39.2)], "step": n},
        # The walk behind the three rows, to the wall the upper ones stand on.
        {"span": ("ring",), "mat": "slab", "pts": [(89.35, _BOL_WALK), (92.0, _BOL_WALK)], "step": n},
        # The low wall and the open booths behind the sides' middle rows.
        {"span": ("side", S(40.2)), "mat": "plaster", "pts": [(90.7, 29.6), (90.7, 35.3), (91.4, 35.3), (91.4, 33.7)], "step": n, "ends": "plaster", "endPts": [(90.7, 29.6), (90.7, 35.3), (98.9, 35.3), (98.9, 32.0)]},
        {"span": ("side", S(40.2)), "mat": "slab", "pts": [(91.4, 33.7), (98.9, 33.7)], "step": n},
    ]
    # Behind the last row: the walk, the wall, the lit cove over it; dark over
    # that, up to the roof.
    up = ("from", "fr", S(_bol_x(152.0)), "fl", S(_bol_x(152.0)))
    out += [
        {"span": up, "mat": "slab", "pts": [(152.0, _BOL_TOP), (155.0, _BOL_TOP)], "step": n},
        {"span": up, "mat": "column", "pts": [(155.0, _BOL_TOP), (155.0, 91.0), (154.0, 93.4), (152.0, 94.4)], "step": n},
        {"span": up, "mat": "fascia", "pts": [(152.0, 94.4), (152.0, 95.2), (157.0, 95.2), (157.0, _BOL_ROOF)], "step": n},
    ]
    return out


def _bol_rooms():
    # Each suite's room behind its rows; the lounge under them.
    X = _BOL_X
    out = []
    look = {"D": (_BOL_WALL, 107.0), "rows": 0, "mats": ("suiteWall", "suiteWall", None), "ceil": "suiteCeil", "floor": "suiteFloor", "lights": 2}
    for z in ((58.1, 64.4), (72.6, 80.6)):
        out.append({**look, "span": ("side", S(70.0, _BOL_WALL), "far"), "z": z, "every": 14.0, "lit": 3.0})
        for q0, a, q1, b in (("fl", X, "fl", 70.0), ("fr", 70.0, "fr", X)):
            out.append({**look, "span": ("from", q0, S(a, _BOL_WALL), q1, S(b, _BOL_WALL)), "z": z, "every": 10.33, "lit": 2.6})
    out.append({**look, "span": ("side", S(X, _BOL_WALL), "far"), "z": (_BOL_WALK, 49.9), "every": 400.0, "mats": ("suiteWall", "suiteWall", None), "lights": 21, "lamps": 14, "lit": 2.6, "counter": False})
    return out


def _bol_panels():
    out = []
    P3 = lambda x, y, z: (47.0 + x, 25.0 + y, z)
    put = lambda m, pts, o: out.append({"mat": m, "pts": pts, "out": o})
    r2 = math.sqrt(2)

    # The stairs up from the walk to the rows, one to each side of an aisle's
    # foot: a landing, steps down both ways, a wall in the school's color.
    def stairs(at, out_):
        # (at: along, further out, up -> the plan.)
        top, z0, w, run, d0, d1 = 51.5, _BOL_WALK, 2.7, 8.6, -2.9, 0.0
        n = 5
        put("trim", [at(-w - run, d0, z0), at(w + run, d0, z0), at(w, d0, top), at(-w, d0, top)], out_)
        put("concreteL", [at(-w, d0, top), at(w, d0, top), at(w, d1, top), at(-w, d1, top)], (0, 0, 1))
        for s in (-1, 1):
            for i in range(n):
                a, b = s * (w + run * i / n), s * (w + run * (i + 1) / n)
                za = top - (top - z0) * (i + 0.5) / n
                put("concreteL", [at(a, d0, za), at(b, d0, za), at(b, d1, za), at(a, d1, za)], (0, 0, 1))

    for e in (-1, 1):
        for x in _BOL_STAIRS_S:
            stairs(lambda t, d, z, e=e, x=x: P3(e * x + t, 117.0 + d, z), (0, -1, 0))
        for g in (-1, 1):
            for y in _BOL_STAIRS_E:
                stairs(lambda t, d, z, e=e, g=g, y=y: P3(e * (162.0 + d), g * y + t, z), (-e, 0, 0))
            for c0 in _BOL_STAIRS_C[1:3]:
                stairs(lambda t, d, z, e=e, g=g, c0=c0: (lambda q: P3(e * q[1], g * q[2], z))(_bol_c(c0 + t, 92.0 + d)), (-e, -g, 0))

    # The black floor out to the stands.
    flat = lambda m, x0, x1, y0, y1, z: put(m, [P3(x0, y0, z), P3(x1, y0, z), P3(x1, y1, z), P3(x0, y1, z)], (0, 0, 1))
    for s in (-1, 1):
        y0, y1 = sorted((s * 29.4, s * 41.4))
        flat("black", -72.0, 72.0, y0, y1, 0.03)
        for e in (-1, 1):
            x0, x1 = sorted((e * 59.3, e * 72.4))
            flat("black", x0, x1, min(0.0, s * 34.0), max(0.0, s * 34.0), 0.03)
            # (A corner: from the floor to the way out under its rows.)
            q = [(59.3, 29.4), (72.4, 29.4), (72.4, 33.6), (109.0, 33.6), (110.3, 35.4), (88.0, 57.7), (72.0, 41.4), (59.3, 41.4)]
            put("slab", [P3(e * x, s * y, 0.02) for x, y in q], (0, 0, 1))
            # The way on in the dark behind it, its doors.
            at = lambda t, D, z, e=e, s=s: (lambda q_: P3(e * q_[1], s * q_[2], z))(_bol_c(t, D))
            put("tunnelWall", [at(-11.6, 62.0, 0.0), at(27.0, 62.0, 0.0), at(27.0, 62.0, 15.0), at(-11.6, 62.0, 15.0)], (-e, -s, 0))
            put("slab", [at(-11.6, 40.0, 0.04), at(20.0, 40.0, 0.04), at(20.0, 62.0, 0.04), at(-11.6, 62.0, 0.04)], (0, 0, 1))
            put("concourse", [at(-6.5, 61.8, 0.1), at(1.5, 61.8, 0.1), at(1.5, 61.8, 8.0), at(-6.5, 61.8, 8.0)], (-e, -s, 0))
            # (The cloth hung over it from the rail, down to a slack edge.)
            head = [(-11.3, 51.9, 14.0), (0.0, 51.9, 14.0), (11.8, 51.9, 14.6), (23.6, 41.0, 13.2)]
            foot = [(-11.3, 33.5, 7.2), (-2.0, 32.6, 5.4), (8.5, 32.6, 5.4), (19.0, 33.4, 7.4)]
            for (a0, b0), (a1, b1) in zip(zip(head, foot), zip(head[1:], foot[1:])):
                for k0, k1 in ((0.0, 0.5), (0.5, 1.0)):
                    mix = lambda p, q_, k: tuple(u + (v - u) * k - (0.9 * 4 * k * (1 - k) if i == 2 else 0.0) for i, (u, v) in enumerate(zip(p, q_)))
                    pts = [mix(a0, b0, k0), mix(a1, b1, k0), mix(a1, b1, k1), mix(a0, b0, k1)]
                    # (In threes: a slung cloth isn't flat.)
                    for tri in (pts[:3], (pts[0], pts[2], pts[3])):
                        put("trim", [at(*p) for p in tri], (-e * 0.4, -s * 0.4, 1))
            # (The low wall over it, in front of the corner's first row.)
            put("trim", [at(a, 52.0, z) for a, z in ((-11.5, 12.6), (11.8, 12.6), (11.8, 15.7), (-11.5, 15.7))], (-e, -s, 0))
            put("trim", [at(a, D, 15.7) for a, D in ((-11.5, 52.0), (11.8, 52.0), (11.8, 52.6), (-11.5, 52.6))], (0, 0, 1))
            # The block pier behind the corner's few rows, up past the roof's
            # foot; its board: gpu/scoreboard.ts.
            for a, b, D0, D1, z0, z1, m in ((-12.0, 12.0, 114.5, 122.0, 63.5, 100.0, "column"),):
                put(m, [at(a, D0, z0), at(b, D0, z0), at(b, D0, z1), at(a, D0, z1)], (-e, -s, 0))
                for t, o in ((a, 1), (b, -1)):
                    put(m, [at(t, D0, z0), at(t, 153.0, z0 + 23.0), at(t, 153.0, z1), at(t, D0, z1)], (e * o, -s * o, 0))
    # Behind the baskets: the walk between the rows pulled out and the ones
    # behind them.
    for e in (-1, 1):
        x0, x1 = sorted((e * 105.8, e * 113.8))
        flat("tread", x0, x1, -33.4, 33.4, 11.1)
        for g in (-1, 1):
            put("black", [P3(e * 72.5, g * 33.5, 0.0), P3(e * 113.8, g * 33.5, 0.0), P3(e * 113.8, g * 33.5, 11.1), P3(e * 105.8, g * 33.5, 11.1), P3(e * 72.5, g * 33.5, 1.0)], (0, g, 0))
    # (Doors lit along the concourse behind the last row.)
    for s in (-1, 1):
        for x in (*(28.0 * k for k in range(-3, 4)),):
            y = s * (25.0 + 111.8)
            put("concourse", [P3(x - 5.0, y, 34.0), P3(x + 5.0, y, 34.0), P3(x + 5.0, y, 41.0), P3(x - 5.0, y, 41.0)], (0, -s, 0))
    for e in (-1, 1):
        for y in (-33.0, 0.0, 33.0):
            x = e * (70.0 + 111.8)
            put("concourse", [P3(x, y - 5.0, 34.0), P3(x, y + 5.0, 34.0), P3(x, y + 5.0, 41.0), P3(x, y - 5.0, 41.0)], (-e, 0, 0))
    # The suites' floors: each one's edge pale, a dark front over it, small lamps
    # let in under it; a plain wall over them.
    def along(m, X, D0, z0, D1, z1, o, step=14.4):
        n = math.ceil(2 * X / step)
        xs = [-X + 2 * X * i / n for i in range(n + 1)]
        for a, b in zip(xs, xs[1:]):
            put(m, [P3(a, -25.0 - D0, z0), P3(b, -25.0 - D0, z0), P3(b, -25.0 - D1, z1), P3(a, -25.0 - D1, z1)], (0, *o))

    X, W = _BOL_X, _BOL_WALL
    along("slab", X, 92.0, _BOL_WALK, W, _BOL_WALK, (0, 1))
    for z in (49.9, 64.4):
        along("black", X + 2.6, W, z, 86.0, z, (0, -1))
        along("column", X + 2.6, 86.0, z, 86.0, z + 1.0, (1, 0))
        along("black", X + 2.6, 86.0, z + 1.0, 86.0, z + 4.6, (1, 0))
        along("black", X + 2.6, 86.0, z + 4.6, 86.5, z + 4.6, (0, 1))
        along("black", X + 2.6, 86.5, z + 4.6, 86.5, z + 2.4, (-1, 0))
        along("tread", X + 2.6, 86.5, z + 2.4, 87.0, z + 2.4, (0, 1))
        for s in (-1, 1):
            x = s * (X + 2.6)
            put("black", [P3(x, -111.0, z), P3(x, -111.0, z + 4.6), P3(x, -118.0, z + 9.0), P3(x, -121.0, z + 9.0), P3(x, -121.0, z)], (s, 0, 0))
            put("black", [P3(x, -111.0, z), P3(x, -111.0, z + 4.6), P3(x, -118.0, z + 9.0), P3(x, -121.0, z + 9.0), P3(x, -121.0, z)], (-s, 0, 0))
        for i in range(-10, 11):
            for D in (88.0, 93.0):
                put("suiteLight", [P3(10.2 * i + a, -25.0 - D + b, z - 0.05) for a, b in ((-0.3, -0.3), (0.3, -0.3), (0.3, 0.3), (-0.3, 0.3))], (0, 0, -1))
    along("column", X, W, 80.6, W, 84.9, (1, 0))
    along("column", X, W, 84.9, W, 89.2, (1, 0))
    along("fascia", X + 3.0, W, 89.2, W + 6.0, 89.2, (0, 1), 40.0)
    along("fascia", X + 6.0, W + 6.0, 89.2, W + 6.0, _BOL_ROOF, (1, 0), 40.0)

    # The posts along the suites' fronts, wider where the rooms change size.
    def post(x, w, z0, z1):
        for k in range(2):
            a, b = z0 + (z1 - z0) * k / 2, z0 + (z1 - z0) * (k + 1) / 2
            put("column", [P3(x - w / 2, -120.9, a), P3(x + w / 2, -120.9, a), P3(x + w / 2, -120.9, b), P3(x - w / 2, -120.9, b)], (0, 1, 0))

    for z0, z1 in ((56.6, 64.4), (71.1, 80.6)):
        for i in range(-4, 5):
            post(14.0 * i, 2.4, z0, z1)
        for s in (-1, 1):
            for x, w in ((70.4, 4.4), (80.33 + 0.4, 2.6), (90.66 + 0.4, 2.6), (_BOL_X - 0.3, 1.6)):
                post(s * x, w, z0, z1)
    for s in (-1, 1):
        for x, w in ((9.6, 6.0), (38.4, 6.0), (67.2, 6.0), (97.0, 8.0)):
            post(s * x, w, _BOL_WALK, 49.9)
        # (Thin ones further in, in the school's color.)
        for x in (24.5, 30.5, 54.0, 59.0, 74.0, 86.0):
            put("trim", [P3(s * x + a, -124.5, z) for a, z in ((-0.6, _BOL_WALK), (0.6, _BOL_WALK), (0.6, 49.9), (-0.6, 49.9))], (0, 1, 0))
    # The dark walls between the suites' ends and the upper rows'.
    for e in (-1, 1):
        a, b = (_bol_x(92.0), 117.0), (_bol_x(152.0), 177.0)
        put("fascia", [P3(e * a[0], -a[1], 43.2), P3(e * b[0], -b[1], 87.5), P3(e * b[0], -b[1], 95.2), P3(e * a[0], -a[1], 89.2)], (e, 0.6, 0))
        put("fascia", [P3(e * _BOL_X, -(_BOL_WALL + 25.0), 43.2), P3(e * a[0], -a[1], 43.2), P3(e * a[0], -a[1], 89.2), P3(e * _BOL_X, -(_BOL_WALL + 25.0), 89.2)], (e * 0.3, 1, 0))
    return out


def _bol_rails():
    # White rails along the wall the upper rows stand on, and up its stairs.
    out = []
    ln = lambda pts, r=0.08: out.append({"mat": "alum", "line": pts, "r": r, "n": 3})

    def stairs(at):
        for d in (-2.8,):
            ln([at(-10.9, d, 46.2), at(-2.7, d, 54.4), at(2.7, d, 54.4), at(10.9, d, 46.2)])
            for t, z in ((-10.9, 43.2), (-2.7, 51.5), (2.7, 51.5), (10.9, 43.2)):
                ln([at(t, d, z), at(t, d, z + 3.0)])

    for e in (-1, 1):
        for x in _BOL_STAIRS_S:
            stairs(lambda t, d, z, e=e, x=x: (47.0 + e * x + t, 25.0 + 117.0 + d, z))
        for g in (-1, 1):
            for y in _BOL_STAIRS_E:
                stairs(lambda t, d, z, e=e, g=g, y=y: (47.0 + e * (162.0 + d), 25.0 + g * y + t, z))
            rim = [(47.0 + e * q[1], 25.0 + g * q[2]) for q in (_bol_c(-11.5, 52.3), _bol_c(11.8, 52.3))]
            ln([(*q, 17.1) for q in rim])
            for k in range(5):
                q = [a + (b - a) * k / 4 for a, b in zip(*rim)]
                ln([(*q, 15.7), (*q, 17.1)])
            for c0 in _BOL_STAIRS_C[1:3]:
                stairs(lambda t, d, z, e=e, g=g, c0=c0: (lambda q: (47.0 + e * q[1], 25.0 + g * q[2], z))(_bol_c(c0 + t, 92.0 + d)))
        # The catwalk's, round under the roof.
        for s in (-1, 1):
            for z in (100.9, 102.6):
                ln([(47.0 - 77.0, 25.0 + s * 67.4, z), (47.0 + 77.0, 25.0 + s * 67.4, z)] if e > 0 else [(47.0 + s * 77.0, 25.0 - 67.4, z), (47.0 + s * 77.0, 25.0 + 67.4, z)])
        # Along the walk behind the baskets.
        ln([(47.0 + e * 113.5, 25.0 - 33.0, 14.2), (47.0 + e * 113.5, 25.0 + 33.0, 14.2)])
    return out


def _bol_blocks():
    w = 2 * (33.4 - 16.5 - 2.1)
    end = {"rows": 11, "pitch": 3.04, "z0": 0.9, "rise": 0.93, "stepMat": "concreteL"}
    chairs = {**end, "kind": "lower", "seatW": 1.7, "mats": ("tread", "riser"), "w": 66.8, "aisles": (-16.5, 16.5), "aisleW": 4.2}
    row = {"seatW": 1.75, "rows": 2, "pitch": 3.3, "z0": 0.03, "rise": 0.0}
    return [
        # Behind the baskets: chairs at the right end, the students' benches
        # between chairs at the left.
        {**chairs, "at": (47.0 + 72.4, 25.0), "face": 180.0},
        {**chairs, "at": (47.0 - 72.4, 25.0), "face": 0.0, "w": 28.8, "aisles": (), "kind": "bench"},
        *({**chairs, "at": (47.0 - 72.4, 25.0 + s * (18.6 + w / 4)), "face": 0.0, "w": w / 2, "aisles": ()} for s in (-1, 1)),
        *({**end, "at": (47.0 - 72.4, 25.0 + s * 16.5), "face": 0.0, "kind": None, "mats": ("concreteL", "riser"), "w": 4.2, "aisles": ()} for s in (-1, 1)),
    ]


def _boling():
    return {
        "SIDE_BACK": 12.0,
        "END_BACK": 12.0 + _BOL_END,
        "RC": 0.3,
        "FACETS": [(69.13, 37.0), (82.0, 24.13)],
        "SEAT_W": 1.7,
        "WALL": "plain",
        "SEAT": "#17181b",
        "SEAT_SHELL": "#17181b",
        "SEAT_DARK": "#141518",
        "SEAT_THIRD": "#d8d8d6",
        "BENCH": "#a9adb2",
        "TREAD": "#3a3a3c",
        "STEPS": "#8a8983",
        "SLAB": "#5a5a5c",
        "TRIM": "#e8751a",
        "PLASTER": "#c9c2b0",
        "COLUMN": "#75757a",
        "CREAM": "#d9cdb0",
        "SUITE_WALL": "#cdbf9f",
        "STEEL": "#c9c4b2",
        "CEIL": "#1d1e22",
        "HOUSE": 0.05,
        "ROOF": "grid",
        "ROOF_Z": _BOL_ROOF,
        "CATWALK_Z": 87.0,
        "GRID": {
            # (Both ways every 31.5 ft, one across the court over its middle; the
            # floodlights in groups along the outer edge of the sides' catwalks.)
            "x": tuple(31.5 * i for i in range(7)), "y": tuple(31.5 * (i + 0.5) for i in range(5)), "out": (216.0, 174.0), "foot": _BOL_FOOT + 0.6, "top": _BOL_ROOF - 1.6, "chord": (0.9, 1.0), "web": (0.5, 0.5), "webMat": "steel", "purlins": (21.0, 0.4, 0.8), "lamps": [],
            "banks": {"at": [(4.0 + 8.6 * i, 76.6) for i in range(9)], "z": 97.7, "size": (4.2, 1.7), "court": 1.0},
        },
        # (What the white floor throws up at the trusses.)
        "WASHES": [((47.0 + x, 25.0 + y, 90.0), (47.0 + x, 25.0 + y, 105.0), (60.0, 60.0), 7000.0) for x in (-75.0, 0.0, 75.0) for y in (-45.0, 45.0)],
        "SPEAKERS": [],
        "FLOOR_RING": "black",
        "BANNERS_BACK": 55.0,
        "BANNERS_Z": 97.0,
        "BANNERS_NEAR": True,
        "DECKS": {
            "at": {"ribbon": 80.5, "ribbons": [(38.0, 40.5)], "upper": (92.0, 51.5), "top": (152.0, _BOL_TOP)},
            "bends": True,
            "aisleW": 4.2,
            "railMat": "alum",
            "stepLights": False,
            "decks": _bol_decks(),
            "strips": _bol_strips(),
            "rooms": _bol_rooms(),
            "panels": _bol_panels(),
            "cables": _bol_rails(),
            "blocks": _bol_blocks(),
            # The catwalk, hung from the lower chords: a square of it.
            "boxes": [
                *({"mat": "column", "x": (47.0 - 82.0, 47.0 + 82.0), "y": sorted((25.0 + s * 67.2, 25.0 + s * 72.4)), "z": (99.2, 99.6)} for s in (-1, 1)),
                *({"mat": "column", "x": sorted((47.0 + s * 76.8, 47.0 + s * 82.0)), "y": (25.0 - 67.2, 25.0 + 67.2), "z": (99.2, 99.6)} for s in (-1, 1)),
            ],
        },
    }


# (Grey: any school's of its size.)
ARENAS["boling"] = {**_boling(), "SEAT": NEUTRAL_SEAT, "SEAT_DARK": "#1e2025", "TRIM": "#4b525a"}
ARENAS["school-KNX"] = _boling()
