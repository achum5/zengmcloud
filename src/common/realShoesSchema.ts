import * as z from "zod";
import { SHOE_CUTS } from "./playerGear.ts";
import { HEX, LINK, type RealShoes } from "./realShoes.ts";

// WHAT A REAL TEAM INFO FILE'S SHOES ARE CHECKED BY (see realShoes.ts). A file of
// its own, as only the worker reads such a file: what does the checking (zod)
// is 4 MB of a phone's memory in everything that has it loaded, and the 3D
// game needs the rest.

// "brand/shoe": lower case, digits and dashes.
const SHOE_ID = /^[\da-z][\da-z-]{0,59}\/[\da-z][\da-z-]{0,99}$/;
// The brand alone.
const BRAND_ID = /^[\da-z][\da-z-]{0,59}$/;
const SEASON = /^\d{4}$/;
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
		deals: z
			.record(
				z.string().min(1).max(40),
				z.record(
					z.string().regex(SEASON, { message: "A season is a year." }),
					z.string().regex(BRAND_ID, {
						message: "A deal is a brand: lower case, digits and dashes.",
					}),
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
			...(shoes.deals ? { deals: shoes.deals } : {}),
			...(shoes.common ? { common: shoes.common } : {}),
		};
	});
