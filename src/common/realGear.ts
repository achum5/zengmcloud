import * as z from "zod";
import { cleanPlayerGear, type PlayerGear } from "./playerGear.ts";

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
//         "2001": { "sleeve": { "arm": "shoot", "length": "full", "color": "white" } },
//         "2011": {}
//       }
//     }
//   }

export type RealGear = {
	players: Record<string, Record<string, PlayerGear>>;
};

const SEASON = /^\d{4}$/;

export const realGearSchema = z
	.object({
		players: z.record(
			z.string().min(1).max(40),
			z.record(
				z.string().regex(SEASON, { message: "A season is a year." }),
				z.unknown(),
			),
		),
	})
	.transform((gear, ctx): RealGear => {
		const players: RealGear["players"] = {};
		for (const [srID, seasons] of Object.entries(gear.players)) {
			const kept: Record<string, PlayerGear> = {};
			for (const [season, raw] of Object.entries(seasons)) {
				if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
					ctx.addIssue({
						code: "custom",
						path: ["players", srID, season],
						message: "gear: a season's gear is an object.",
					});
					return z.NEVER;
				}
				const clean = cleanPlayerGear(raw) ?? {};
				// (Anything in it that can't be worn is a mistake in the file.)
				for (const key of Object.keys(raw)) {
					if (!Object.hasOwn(clean, key)) {
						ctx.addIssue({
							code: "custom",
							path: ["players", srID, season, key],
							message: `gear: "${key}" isn't a piece of gear as the game keeps them.`,
						});
						return z.NEVER;
					}
				}
				kept[season] = clean;
			}
			if (Object.keys(kept).length > 0) {
				players[srID] = kept;
			}
		}
		return { players };
	});

// A player's gear as a league keeps it (see Player.realGear): by the season
// each starts.
export const realGearOf = (
	gear: RealGear,
	srID: string | undefined,
): Record<string, PlayerGear> | undefined =>
	srID === undefined ? undefined : gear.players[srID];

// What he wore in `season`: the latest listed from that season or before
// (undefined: nothing yet, or his own gear again).
export const realGearFor = (
	seasons: Record<string, PlayerGear> | undefined,
	season: number,
): PlayerGear | undefined => {
	if (!seasons) {
		return undefined;
	}
	let best: number | undefined;
	for (const key of Object.keys(seasons)) {
		const s = Number(key);
		if (s <= season && (best === undefined || s > best)) {
			best = s;
		}
	}
	return best === undefined
		? undefined
		: cleanPlayerGear(seasons[String(best)]);
};
