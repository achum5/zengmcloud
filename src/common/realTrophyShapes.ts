import * as z from "zod";

// THE CHAMPIONSHIP TROPHY'S SHAPE, FROM REAL TEAM INFO: what the 3D game
// makes the trophy of as it is handed over on the floor (see court3d/
// titleStage.ts), listed beside a Real Team Info file's teams as
// "trophyShapes", by the season each design came in - a season's holding
// from that season until the next one listed. Put on in a real players
// league as its game balls are (see applyRealTrophyShapes in worker/util/
// realTrophyShapes.ts). The game has only a plain one of its own.
//
//   "trophyShapes": {
//     "1978": { "grip": 0.3, "parts": [...] },
//     "2022": { "grip": 0.3, "parts": [...] }
//   }
//
// A shape: what stands on what from its foot up, in feet, and how far up it
// his hands have it.
const num = (lo: number, hi: number) => z.number().min(lo).max(hi);
const trophyPartSchema = z
	.object({
		// "round": a lathe - its outline from its foot up, each [how far out,
		// how high]; "square": the same, square (its corners rounded so much,
		// of its width); "net": a net's cords laid on that outline, crossing
		// each other - so many each way round it, crossing so many times from
		// its foot to its top, each so thick; "ball": a basketball, its middle
		// so high, so far forward and so far to its right, its seams cut in;
		// "cord": one line of its own laid on that outline, each point of it
		// [how far round from the front, degrees, how high].
		kind: z.enum(["round", "square", "net", "ball", "cord"]),
		// What it is made of.
		of: z.enum(["gold", "dark", "silver", "wood"]),
		line: z
			.array(z.tuple([num(0, 1.5), num(0, 4)]))
			.min(2)
			.max(40)
			.exactOptional(),
		corner: num(0, 0.5).exactOptional(),
		wires: num(3, 24).exactOptional(),
		rings: num(1, 14).exactOptional(),
		thick: num(0.003, 0.1).exactOptional(),
		// (A net only so far round each way from the front, degrees.)
		front: num(10, 180).exactOptional(),
		path: z
			.array(z.tuple([num(-180, 180), num(0, 4)]))
			.min(2)
			.max(40)
			.exactOptional(),
		// (Its top on a slant, up to its right, degrees: level at its foot.)
		slant: num(-45, 45).exactOptional(),
		r: num(0.05, 1).exactOptional(),
		at: z
			.tuple([num(0, 4), num(-1, 1), num(-1, 1)])
			.or(z.tuple([num(0, 4), num(-1, 1)]))
			.exactOptional(),
		// (Tipped forward so far, degrees, about its foot.)
		tip: num(-45, 45).exactOptional(),
	})
	.strict()
	.refine(
		(p) =>
			p.kind === "ball" ? p.r && p.at : p.line && (p.kind !== "cord" || p.path),
		{
			message:
				"trophyShapes: a ball has r and at, anything else a line (and a cord its path).",
		},
	);
const trophyShapeSchema = z
	.object({
		grip: num(0, 2).exactOptional(),
		parts: z.array(trophyPartSchema).min(1).max(12),
	})
	.strict();
export type TrophyPart = z.infer<typeof trophyPartSchema>;
export type TrophyShape = z.infer<typeof trophyShapeSchema>;

export const realTrophyShapesSchema = z.record(
	z.string().regex(/^\d{4}$/, { message: "trophyShapes: a season is a year." }),
	trophyShapeSchema,
);
export type RealTrophyShapes = z.infer<typeof realTrophyShapesSchema>;

// The trophy of a season: the last one listed from that season or before.
export const realTrophyShapeOf = (
	shapes: RealTrophyShapes | undefined,
	season: number,
): TrophyShape | undefined => {
	let at: number | undefined;
	for (const key of Object.keys(shapes ?? {})) {
		const s = Number(key);
		if (s <= season && (at === undefined || s > at)) {
			at = s;
		}
	}
	return at === undefined ? undefined : shapes![String(at)];
};
