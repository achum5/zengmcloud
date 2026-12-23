import * as z from "zod";
import { gearHabit } from "./gearHabit.ts";
import { SHOE_CUTS, type ShoeCutPick } from "./playerGear.ts";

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
//     "players": { "<srID>": { "1996": "brand/shoe" } },
//     "common": { "1996": { "brand/shoe": 5, "brand/other": 2 } }
//   }
//
// Its pictures are links only (https://...): a league keeps them by link.
//
// Beside its picture a shoe may say:
// - "cut": the cut it is made in (low, mid, high, canvas) - his shoes then are
//   too, whatever he would have worn.
// - "paint": true - its picture is not in its own colors but says where each of
//   HIS goes: red as much of the shoe's color, green the stripe's, blue the
//   sole's (and the darker, the darker). One picture then does for every pair
//   he has, home and road, in his team's colors or any other.
// - "colors": the three it is painted in ("#rrggbb"), a pair of its own.
//
// "common": what the rest of the league wore, those not named - so many of one
// for so many of another - from that season until the next one listed. Who is
// in which is a habit of his (see gearHabit), kept for years.

export type RealShoe = {
	brand: string;
	name: string;
	picture: string;
	cut?: ShoeCutPick;
	paint?: true;
	colors?: { color: string; sole: string; stripe: string };
};

export type RealShoes = {
	list: Record<string, RealShoe>;
	players: Record<string, Record<string, string>>;
	common?: ShoesCommon;
};
// By the season each starts: how many wore which, against each other.
export type ShoesCommon = Record<string, Record<string, number>>;

const LINK = /^https?:\/\/\S{1,2000}$/;
// "brand/shoe": lower case, digits and dashes.
const SHOE_ID = /^[\da-z][\da-z-]{0,59}\/[\da-z][\da-z-]{0,99}$/;
const SEASON = /^\d{4}$/;
const HEX = /^#[\da-f]{6}$/i;
const hex = z.string().regex(HEX, { message: 'A color is "#rrggbb".' });

const shoeSchema = z.object({
	brand: z.string().trim().min(1).max(60),
	name: z.string().trim().min(1).max(100),
	picture: z.string().refine((url) => LINK.test(url), {
		message: "A shoe's picture should be a link (https://...).",
	}),
	cut: z.enum(SHOE_CUTS).exactOptional(),
	paint: z.literal(true).exactOptional(),
	colors: z.object({ color: hex, sole: hex, stripe: hex }).exactOptional(),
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
		common: z
			.record(
				z.string().regex(SEASON, { message: "A season is a year." }),
				z.record(z.string(), z.number().positive()),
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
		for (const [season, worn] of Object.entries(shoes.common ?? {})) {
			for (const id of Object.keys(worn)) {
				if (!Object.hasOwn(shoes.list, id)) {
					ctx.addIssue({
						code: "custom",
						path: ["common", season],
						message: `shoes: "${id}" isn't in the list.`,
					});
					return z.NEVER;
				}
			}
		}
		return {
			list: shoes.list,
			players,
			...(shoes.common ? { common: shoes.common } : {}),
		};
	});

// A SHOE AS IT IS WORN AND KEPT: one name for all of it, its picture's link
// with the rest of what it says after a "#" - so whatever keeps or passes on a
// shoe (a player, a replay, a pick) has the whole shoe, not only its picture.
export const wornShoe = (shoe: RealShoe): string => {
	const says = [
		...(shoe.paint ? ["paint"] : []),
		...(shoe.cut ? [`cut=${shoe.cut}`] : []),
		...(shoe.colors
			? [
					`colors=${[shoe.colors.color, shoe.colors.sole, shoe.colors.stripe]
						.map((c) => c.slice(1))
						.join("-")}`,
				]
			: []),
	];
	return says.length > 0 ? `${shoe.picture}#${says.join("&")}` : shoe.picture;
};
export const readShoe = (
	name: string,
): Pick<RealShoe, "picture" | "cut" | "paint" | "colors"> => {
	const at = name.indexOf("#");
	if (at < 0) {
		return { picture: name };
	}
	const out: ReturnType<typeof readShoe> = { picture: name.slice(0, at) };
	for (const says of name.slice(at + 1).split("&")) {
		const [key, value = ""] = says.split("=");
		if (key === "paint") {
			out.paint = true;
		} else if (key === "cut") {
			const cut = SHOE_CUTS.find((c) => c === value);
			if (cut) {
				out.cut = cut;
			}
		} else if (key === "colors") {
			const [color, sole, stripe] = value.split("-").map((c) => `#${c}`);
			if ([color, sole, stripe].every((c) => c !== undefined && HEX.test(c))) {
				out.colors = { color: color!, sole: sole!, stripe: stripe! };
			}
		}
	}
	return out;
};

// The latest season listed that is this one or before it.
const listedBy = (
	seasons: Record<string, unknown>,
	season: number,
): string | undefined => {
	let best: number | undefined;
	for (const key of Object.keys(seasons)) {
		const s = Number(key);
		if (s <= season && (best === undefined || s > best)) {
			best = s;
		}
	}
	return best === undefined ? undefined : String(best);
};

// The shoes of a player nobody named: one of those most of the league wore
// that season, as many in each as wore it.
export const commonShoeFor = (
	shoes: Pick<RealShoes, "list" | "common">,
	pid: number,
	season: number,
): string | undefined => {
	const from = listedBy(shoes.common ?? {}, season);
	if (from === undefined) {
		return undefined;
	}
	const worn = Object.entries(shoes.common![from]!);
	const all = worn.reduce((sum, [, n]) => sum + n, 0);
	let at = gearHabit(pid, "real-shoe", season) * all;
	for (const [id, n] of worn) {
		at -= n;
		if (at < 0 && shoes.list[id]) {
			return wornShoe(shoes.list[id]);
		}
	}
	return undefined;
};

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
			out[season] = wornShoe(shoe);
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
	const from = listedBy(seasons, season);
	const url = from === undefined ? undefined : seasons[from];
	return url !== undefined && LINK.test(url) ? url : undefined;
};
