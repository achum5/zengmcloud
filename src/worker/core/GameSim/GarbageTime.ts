// (The sim's own helpers, not the worker's: every sport's game sim runs
// this, and basketball's also runs on the college games' second worker,
// which has the sim and g and nothing else of the game's worker -
// util/simHelpers.ts, tools/lib/rolldownConfig.ts SIM_ONLY.)
import { simHelpers as helpers } from "../../util/simHelpers.ts";

export type GarbageTimeParams = {
	// How much the margin typically changes over the rest of the game is modeled like a random walk, with standard deviation sqrt(sdPerSqrtTime^2 * remainingTime + sdNoTime^2). Time is in whatever unit the sport passes to update, like minutes or innings.
	sdPerSqrtTime: number;

	// Even with no time left, the margin can still change a bit, like from a single possession.
	sdNoTime: number;

	// The lead is measured as a z-score, the margin divided by the standard deviation above. The level is 0 below zStart, 1 above zFull, and ramps up linearly in between.
	zStart: number;
	zFull: number;
};

// Once a lead is big enough to rest players, it has to shrink by this much (in z-score units) before the level goes back down. Otherwise players would go in and out of the game after every small run by the trailing team.
const Z_HYSTERESIS = 0.5;

/**
 * Tracks how decided a game is, so teams can rest their starters in blowouts. level is 0 in a competitive game and 1 when the game is out of reach, and each sport decides what to do with it.
 *
 * The same lead means more with less time remaining, so the lead is compared to how much the margin typically changes over the remaining time.
 */
export class GarbageTime {
	level = 0;

	private params: GarbageTimeParams;

	// Whether each team rests its players in garbage time - a user's team can turn it off on its Roster page
	private restInGarbageTime: [boolean, boolean];

	// z-score of the lead, including the effect of Z_HYSTERESIS
	private z = 0;

	constructor(
		params: GarbageTimeParams,
		teams: [{ restInGarbageTime: boolean }, { restInGarbageTime: boolean }],
	) {
		this.params = params;
		this.restInGarbageTime = [
			teams[0].restInGarbageTime,
			teams[1].restInGarbageTime,
		];
	}

	// level for a team that rests its players in garbage time, otherwise 0
	getRestLevel(t: 0 | 1) {
		return this.restInGarbageTime[t] ? this.level : 0;
	}

	update(margin: number, remainingTime: number) {
		const { sdPerSqrtTime, sdNoTime, zStart, zFull } = this.params;

		const sd = Math.sqrt(sdPerSqrtTime ** 2 * remainingTime + sdNoTime ** 2);
		const z = Math.abs(margin) / sd;

		if (z > this.z) {
			this.z = z;
		} else if (z < this.z - Z_HYSTERESIS) {
			this.z = z + Z_HYSTERESIS;
		}

		this.level = helpers.bound((this.z - zStart) / (zFull - zStart), 0, 1);
	}
}
