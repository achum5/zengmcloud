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
#   TOP: "rafters" - behind the upper deck's last row a standing bar along
#     a rail, and over it a level of glass-fronted rooms with a row of seats
#     cantilevered out in front of them (see bowl.py).

ARENAS = {
    # TD Garden, Boston (1995-): the Loge all round (16-26 rows), the club
    # and suite levels (5 and 6) each fronted by a ribbon board, the
    # Balcony - 15 steep rows - and over it Level 9: the Back Row Bar behind
    # the last row (2019) and the Rafters, glass studios level with the
    # banners, with a row of seats out in front. All-black seats since the
    # 2019 renovation. Its roof's underside: grey vaults between deep
    # trusses (Alex's photo from under the banners, 2026-12-03).
    "garden": {
        "LR": 22,
        "UR": 15,
        "URD": 2.7,
        "URISE": (2.0, 0.025),
        "SEAT": "#17181b",
        "ROOF_GAP": 44.0,
        "CEILING": "vaults",
        "CEIL": "#80848c",
        "VAULTS": 3,
        "VAULT_RISE": 5.5,
        "TOP": "rafters",
    },
}


def arena_spec(key):
    if not key:
        return {}
    if key not in ARENAS:
        raise SystemExit(f"no arena {key!r} (arenas.py has {', '.join(sorted(ARENAS))})")
    return ARENAS[key]
