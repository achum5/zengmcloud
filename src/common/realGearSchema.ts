import * as z from "zod";
import { cleanPlayerGear, type PlayerGear } from "./playerGear.ts";
import type { RealGear } from "./realGear.ts";

// WHAT A REAL TEAM INFO FILE'S GEAR IS CHECKED BY (see realGear.ts). A file of
// its own, as only the worker reads such a file: what does the checking (zod)
// is 4 MB of a phone's memory in everything that has it loaded, and the 3D
// game needs the rest.

const SEASON = /^\d{4}$/;
const LINK = /^https?:\/\/\S{1,2000}$/;
// "brand": lower case, digits and dashes.
const BRAND = /^[\da-z][\da-z-]{0,59}$/;

export const realGearSchema = z
	.object({
		players: z.record(
			z.string().min(1).max(40),
			z.record(
				z.string().regex(SEASON, { message: "A season is a year." }),
				z.unknown(),
			),
		),
		marks: z
			.record(
				z.string().regex(SEASON, { message: "A season is a year." }),
				z.string().refine((url) => LINK.test(url), {
					message: "gear: its marks should be a link (https://...).",
				}),
			)
			.exactOptional(),
		brands: z
			.record(
				z.string().regex(BRAND, {
					message: "gear: a brand is lower case, digits and dashes.",
				}),
				z.object({
					name: z.string().trim().min(1).max(60),
					mark: z.string().refine((url) => LINK.test(url), {
						message: "gear: a brand's mark should be a link (https://...).",
					}),
				}),
			)
			.exactOptional(),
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
		return {
			players,
			...(gear.marks ? { marks: gear.marks } : {}),
			...(gear.brands ? { brands: gear.brands } : {}),
		};
	});
