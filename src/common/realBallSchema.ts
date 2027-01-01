import * as z from "zod";
import { HEX } from "./realBall.ts";

// WHAT A REAL TEAM INFO FILE'S BALLS ARE CHECKED BY (see realBall.ts). A file of
// its own, as only the worker reads such a file: what does the checking (zod)
// is 4 MB of a phone's memory in everything that has it loaded, and the 3D
// game needs the rest.

const LINK = /^https?:\/\/\S{1,2000}$/;
const SEASON = /^\d{4}$/;

export const realBallsSchema = z.record(
	z.string().regex(SEASON, { message: "ball: a season is a year." }),
	z
		.object({
			print: z
				.string()
				.refine((url) => LINK.test(url), {
					message: "ball: its print should be a link (https://...).",
				})
				.exactOptional(),
			leather: z
				.string()
				.regex(HEX, { message: 'ball: its leather is a color, "#rrggbb".' })
				.exactOptional(),
		})
		.strict(),
);
