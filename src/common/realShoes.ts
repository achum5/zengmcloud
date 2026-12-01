import * as z from "zod";

// REAL SHOES, FROM REAL TEAM INFO: the shoes a Real Team Info file lists
// beside its teams, as "shoes" - by brand, each a picture of the shoe from
// the side (a flat drawing, its toe to the right, the rest see-through: see
// court3d/shoeArt.ts), painted over a player's 3D shoes - and who wore which,
// season by season, by each player's Basketball Reference id (srID). A
// season's entry holds from that season until the next one listed. Put on in
// a real players league as its teams' looks are (see applyRealShoes in
// worker/util/realShoes.ts), under what anyone picks for him in Customize
// Player.
//
//   "shoes": {
//     "list": {
//       "brand/shoe": { "brand": "...", "name": "...", "picture": "https://..." }
//     },
//     "players": { "<srID>": { "1996": "brand/shoe" } }
//   }
//
// Its pictures are links only (https://...): a league keeps them by link.

export type RealShoe = {
	brand: string;
	name: string;
	picture: string;
};

export type RealShoes = {
	list: Record<string, RealShoe>;
	players: Record<string, Record<string, string>>;
};

const LINK = /^https?:\/\/\S{1,2000}$/;
// "brand/shoe": lower case, digits and dashes.
const SHOE_ID = /^[\da-z][\da-z-]{0,59}\/[\da-z][\da-z-]{0,99}$/;
const SEASON = /^\d{4}$/;

const shoeSchema = z.object({
	brand: z.string().trim().min(1).max(60),
	name: z.string().trim().min(1).max(100),
	picture: z.string().refine((url) => LINK.test(url), {
		message: "A shoe's picture should be a link (https://...).",
	}),
});

export const realShoesSchema = z
	.object({
		list: z.record(
			z.string().regex(SHOE_ID, {
				message: 'A shoe is named "brand/shoe": lower case, digits and dashes.',
			}),
			shoeSchema,
		),
		players: z
			.record(
				z.string().min(1).max(40),
				z.record(
					z.string().regex(SEASON, { message: "A season is a year." }),
					z.string(),
				),
			)
			.exactOptional(),
	})
	.transform((shoes, ctx): RealShoes => {
		const players = shoes.players ?? {};
		for (const [srID, seasons] of Object.entries(players)) {
			for (const [season, id] of Object.entries(seasons)) {
				if (!Object.hasOwn(shoes.list, id)) {
					ctx.addIssue({
						code: "custom",
						path: ["players", srID, season],
						message: `shoes: "${id}" isn't in the list.`,
					});
					return z.NEVER;
				}
			}
		}
		return { list: shoes.list, players };
	});

// A player's shoes as a league keeps them (see Player.realShoes): the
// pictures of those listed for him, by the season each starts.
export const realShoesOf = (
	shoes: RealShoes,
	srID: string | undefined,
): Record<string, string> | undefined => {
	const seasons = srID === undefined ? undefined : shoes.players[srID];
	if (!seasons) {
		return undefined;
	}
	const out: Record<string, string> = {};
	for (const [season, id] of Object.entries(seasons)) {
		const shoe = shoes.list[id];
		if (shoe) {
			out[season] = shoe.picture;
		}
	}
	return Object.keys(out).length > 0 ? out : undefined;
};

// The picture of the shoes he wears in `season`: the latest listed from that
// season or before (undefined: none yet, or none listed).
export const realShoeFor = (
	seasons: Record<string, string> | undefined,
	season: number,
): string | undefined => {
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
	const url = best === undefined ? undefined : seasons[String(best)];
	return url !== undefined && LINK.test(url) ? url : undefined;
};
