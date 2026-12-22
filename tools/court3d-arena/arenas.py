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
S, C, E = (lambda v: ("S", v)), (lambda v: ("C", v)), (lambda v: ("E", v))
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


def arena_spec(key):
    if not key:
        return {}
    if key not in ARENAS:
        raise SystemExit(f"no arena {key!r} (arenas.py has {', '.join(sorted(ARENAS))})")
    return ARENAS[key]
