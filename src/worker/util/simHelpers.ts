import { helpers as commonHelpers } from "../../common/helpers.ts";
import type { LeagueUrlParts } from "../../ui/router/types.ts";
import g from "./g.ts";

// The worker helpers the game sim uses, apart from the rest (helpers.ts), so
// the college games' second worker (src/collegeSim) can have the sim
// without the whole game's worker.

export const leagueUrl = (components: Readonly<LeagueUrlParts>): string => {
	return commonHelpers.leagueUrlBase(g.get("lid"), components);
};

export const overtimeCounter = (n: number): string => {
	switch (n) {
		case 1:
			return "";

		case 2:
			return "double";

		case 3:
			return "triple";

		case 4:
			return "quadruple";

		case 5:
			return "quintuple";

		case 6:
			return "sextuple";

		case 7:
			return "septuple";

		case 8:
			return "octuple";

		default:
			return `a ${commonHelpers.ordinal(n)}`;
	}
};

// x is value, a controls sharpness, b controls center
export const sigmoid = (x: number, a: number, b: number): number => {
	return 1 / (1 + Math.exp(-(a * (x - b))));
};

export const simHelpers = {
	bound: commonHelpers.bound,
	leagueUrl,
	overtimeCounter,
	sigmoid,
};
