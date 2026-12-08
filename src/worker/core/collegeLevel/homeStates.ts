import { homeState, stateName } from "../../../common/college.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { choice } from "../../../common/random.ts";

// HOME STATES (Alex 2026-12-07): a US-born recruit's home state goes by
// where real D1 players are from, not by population as BBGM's names give
// it. ESPN rosters 2022-23 to 2026-27, US-born players by home state (4,686
// of them; bbgmhistoric college/high-schools/d1-hometown-states.csv).
const D1_HOME_STATES: Record<string, number> = {
	TX: 414,
	CA: 405,
	NY: 260,
	FL: 245,
	GA: 232,
	NC: 224,
	IL: 220,
	PA: 182,
	OH: 177,
	MD: 165,
	VA: 151,
	NJ: 140,
	IN: 136,
	TN: 124,
	MI: 114,
	MA: 94,
	MO: 89,
	WI: 89,
	WA: 88,
	MN: 84,
	KY: 82,
	AZ: 76,
	AL: 71,
	SC: 69,
	LA: 67,
	UT: 63,
	OK: 59,
	CT: 57,
	CO: 49,
	MS: 48,
	IA: 45,
	AR: 45,
	OR: 42,
	NE: 41,
	NV: 37,
	DC: 36,
	KS: 35,
	ID: 18,
	SD: 17,
	RI: 16,
	WV: 15,
	DE: 13,
	NH: 10,
	ND: 9,
	ME: 8,
	NM: 8,
	HI: 7,
	AK: 5,
	MT: 3,
	WY: 1,
	VT: 1,
};

// New recruits born in the US: each a home state. Real players keep
// theirs, and so does a son or brother of a player before him, from his
// relative's (BBGM's addRelatives).
export const giveHomeStates = (players: PlayerWithoutKey[]) => {
	for (const p of players) {
		if (
			p.real ||
			p.relatives.length > 0 ||
			homeState(p.born.loc) === undefined
		) {
			continue;
		}
		const name = stateName(
			choice(Object.keys(D1_HOME_STATES), Object.values(D1_HOME_STATES)),
		);
		if (name) {
			p.born.loc = `${name}, USA`;
		}
	}
};
