import stats from "./stats.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { processPlayerStats } from "../../util/processPlayerStats.ts";

// How a game's box score line goes into a player's stats row: the pro
// writer's own math (game/writePlayerStats.ts), shared with the college
// level, whose lines are saved as pro stats rows (collegeLevel/sim.ts).

const MAX_STATS = stats.max.map(
	(key) => [key, key.replace("Max", "")] as const,
);
const DERIVED_MAX_STATS = bySport({
	baseball: ["ab", "ip", "tb", "gmsc"],
	basketball: ["2p", "2pa", "trb", "gmsc"],
	hockey: ["g", "a", "pts"],
	football: undefined,
});

// Double doubles and the like, onto the player's and his team's line.
export const countDoubles = (p: any, t: any) => {
	if (__SPORT === "basketball") {
		let numDoubles = 0;
		let numFives = 0;
		const doubleStats = ["pts", "ast", "stl", "blk", "trb"];
		for (const stat of doubleStats) {
			const value = stat === "trb" ? p.stat.orb + p.stat.drb : p.stat[stat];
			if (value >= 5) {
				numFives += 1;
				if (value >= 10) {
					numDoubles += 1;
				}
			}
		}

		if (numDoubles >= 2) {
			p.stat.dd = 1;
			t.stat.dd += 1;
			if (numDoubles >= 3) {
				p.stat.td = 1;
				t.stat.td += 1;
				if (numDoubles >= 4) {
					p.stat.qd = 1;
					t.stat.qd += 1;
				}
			}
		}
		if (numFives >= 5) {
			p.stat.fxf = 1;
			t.stat.fxf += 1;
		}
	}
};

// The game's line added to the row (a generic record: stats are added by the
// box score's own keys). qbgResult is the football QB's or hockey goalie's
// result, if he's the one credited with it.
export const addGameToStatsRow = (
	ps: Record<string, any>,
	p: any,
	t: any,
	gid: number,
	qbgResult?: "W" | "L" | "OTL" | "T",
) => {
	// Update stats
	const playedInGame = p.stat.gp > 0;
	if (playedInGame) {
		// Too many other parts of the codebase use "min", so put a dummy value there
		if (__SPORT === "baseball") {
			p.stat.min = 1;
		}

		for (const key of Object.keys(p.stat)) {
			if (ps[key] === undefined) {
				ps[key] = 0;
			}

			if (__SPORT === "football" && key.endsWith("Lng")) {
				if (p.stat[key] > ps[key]) {
					ps[key] = p.stat[key];
				}
			} else if (stats.byPos && stats.byPos.includes(key)) {
				for (let i = 0; i < p.stat[key].length; i++) {
					const value = p.stat[key][i];
					if (value !== undefined) {
						if (ps[key][i] === undefined) {
							ps[key][i] = 0;
						}
						ps[key][i] += value;
					}
				}
			} else {
				ps[key] += p.stat[key];
			}
		}

		if (__SPORT === "football" || __SPORT === "hockey") {
			if (qbgResult) {
				const key = __SPORT === "football" ? `qb${qbgResult}` : `g${qbgResult}`;
				if (ps[key] === undefined) {
					ps[key] = 0;
				}
				ps[key] += 1;
			}
		}

		const derivedMaxValues: Record<string, number> | undefined =
			DERIVED_MAX_STATS
				? processPlayerStats(p.stat, DERIVED_MAX_STATS)
				: undefined;

		for (const [key, stat] of MAX_STATS) {
			const value = p.stat[stat] ?? derivedMaxValues?.[stat];

			if (value !== undefined) {
				// !ps[key] is for upgraded leagues
				if (!ps[key] || value > ps[key][0]) {
					ps[key] = [value, gid];
				}
			}
		}
	}

	if (
		ps.minAvailable !== undefined &&
		!p.injured &&
		p.injury.gamesRemaining === 0
	) {
		ps.minAvailable += t.stat.min / 5;
	}
};
