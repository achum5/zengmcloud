import { cleanPlayerGear, type Hand, type PlayerGear } from "./playerGear.ts";

// REAL GEAR, FROM REAL TEAM INFO: what the real players wore, season by
// season, as a Real Team Info file lists it beside its teams, as "gear" - by
// each player's Basketball Reference id (srID), each season's entry the
// pieces of common/playerGear.ts PlayerGear (a sleeve, tights, his socks'
// height, goggles...), its colors his team's ("team1") so they follow him. A
// season's entry holds from that season until the next one listed, and takes
// the place of the one before; an empty one ({}) is his own gear again. Put
// on in a real players league as its teams' looks are (see applyRealGear in
// worker/util/realGear.ts): over the gear worked out for him, under what
// anyone picks for him in Customize Player.
//
//   "gear": {
//     "players": {
//       "<srID>": {
//         "2001": { "sleeve": { "arm": "shoot", "length": "full", "color": "white" }, "hand": "L" },
//         "2011": {}
//       }
//     },
//     "marks": { "2018": "https://..." },
//     "brands": { "brand": { "name": "...", "mark": "https://..." } }
//   }
//
// "marks": the makers' and the league's marks on everybody's gear - his
// headband, his sleeves, his socks - from that season until the next one
// listed: a sheet of them (see court3d/gearMarks.ts for how it is laid out).
//
// "brands": the makers anyone's gear can be picked from (Customize Player), each
// its mark: a square picture, the mark in the middle of it, the rest
// see-through - all in black, it is a thread that shows on any cloth.

export type RealGear = {
	players: Record<string, Record<string, PlayerGear>>;
	marks?: Record<string, string>;
	brands?: GearBrands;
};
export type GearBrands = Record<string, { name: string; mark: string }>;

// The marks on the league's gear in `season`: the latest listed from that
// season or before.
export const gearMarksFor = (
	marks: Record<string, string> | undefined,
	season: number,
): string | undefined => {
	let best = -Infinity;
	for (const key of Object.keys(marks ?? {})) {
		const s = Number(key);
		if (s <= season && s > best) {
			best = s;
		}
	}
	return marks?.[String(best)];
};

// A player's gear as a league keeps it (see Player.realGear): by the season
// each starts.
export const realGearOf = (
	gear: RealGear,
	srID: string | undefined,
): Record<string, PlayerGear> | undefined =>
	srID === undefined ? undefined : gear.players[srID];

// What he wore in `season`: the latest listed from that season or before
// (undefined: nothing yet, or his own gear again). His hand ("hand": "L")
// is his whatever the season: said in any entry, it holds in all of them,
// before the first too (the last entry that says one, if they differ).
export const realGearFor = (
	seasons: Record<string, PlayerGear> | undefined,
	season: number,
): PlayerGear | undefined => {
	if (!seasons) {
		return undefined;
	}
	let best: number | undefined;
	let hand: Hand | undefined;
	let handAt = -Infinity;
	for (const [key, entry] of Object.entries(seasons)) {
		const s = Number(key);
		if (s <= season && (best === undefined || s > best)) {
			best = s;
		}
		const h = cleanPlayerGear(entry)?.hand;
		if (h !== undefined && s > handAt) {
			hand = h;
			handAt = s;
		}
	}
	const gear =
		best === undefined ? undefined : cleanPlayerGear(seasons[String(best)]);
	return hand === undefined ? gear : { ...gear, hand };
};
