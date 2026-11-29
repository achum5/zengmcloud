// THE BUILDING AS IT WAS THAT SEASON: the game's season picks how the arena
// round the floor is built and dressed, the way it picks how long the
// shorts are (see shortsEra.ts). Presentation only - nothing to set.
//
// - "old": the old barns - no suites, no LED anywhere, two steep balconies
//   hung out over the seats under them, the stands lit nearly as the floor
//   is (built from Boston Garden, as it stood till 1995: see
//   tools/court3d-arena/bowl.py STYLE=old).
// - "modern": today's building (suites, LED ribbons and boards, the board
//   over center court).
export type ArenaEra = "old" | "modern";

// The last season played in the old buildings. (By the early 1990s most
// teams had moved into new arenas with suites; one line for every team
// till each building gets its own.)
export const OLD_ARENA_LAST = 1989;

export const arenaEraOf = (season: number | undefined): ArenaEra =>
	season !== undefined && season <= OLD_ARENA_LAST ? "old" : "modern";
