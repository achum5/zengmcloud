import * as z from "zod";
import {
	BANNER_FONTS,
	BANNER_KINDS,
	BANNER_SHAPE_KEYS,
	type BannerFont,
	type BannerRow,
	type BannerSet,
	type BannerShape,
} from "./realBanners.ts";

// WHAT A REAL TEAM INFO FILE'S BANNERS ARE CHECKED BY (see realBanners.ts). A file of
// its own, as only the worker reads such a file: what does the checking (zod)
// is 4 MB of a phone's memory in everything that has it loaded, and the 3D
// game needs the rest.

const INK = /^(?:#[\dA-Fa-f]{6}|[cn][0-2])$/;
const ink = z.string().regex(INK, {
	message: 'A color is "#rrggbb", or c0/c1/c2 or n0/n1/n2 (the team\'s).',
});
const num = (lo: number, hi: number) => z.number().min(lo).max(hi);
const font = z.enum(Object.keys(BANNER_FONTS) as [BannerFont, ...BannerFont[]]);

const rowSchema: z.ZodType<BannerRow> = z.lazy(() =>
	z.discriminatedUnion("t", [
		z.strictObject({
			t: z.literal("text"),
			text: z.string().max(200),
			y: num(-50, 400),
			size: num(1, 120),
			x: num(-50, 150).exactOptional(),
			w: num(1, 200).exactOptional(),
			fit: z.boolean().exactOptional(),
			stretch: num(0.3, 3).exactOptional(),
			font: font.exactOptional(),
			weight: num(100, 900).exactOptional(),
			color: ink.exactOptional(),
			stroke: ink.exactOptional(),
			strokeW: num(0, 20).exactOptional(),
			upper: z.boolean().exactOptional(),
			italic: z.boolean().exactOptional(),
			align: z.enum(["center", "left", "right"]).exactOptional(),
			rot: num(-360, 360).exactOptional(),
			arc: num(-2000, 2000).exactOptional(),
			spacing: num(-5, 20).exactOptional(),
			join: z.string().max(8).exactOptional(),
			perLine: z.number().int().min(1).max(20).exactOptional(),
			inked: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("logo"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
			w: num(1, 200).exactOptional(),
			now: z.boolean().exactOptional(),
			tint: ink.exactOptional(),
		}),
		z.strictObject({
			t: z.literal("trophy"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("ball"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
			color: ink,
			seams: ink,
			band: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("box"),
			x: num(-50, 150),
			y: num(-50, 400),
			w: num(0, 200),
			h: num(0, 400),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
			r: num(0, 100).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("names"),
			inset: num(0, 50),
			size: num(1, 40),
			font: font.exactOptional(),
			weight: num(100, 900).exactOptional(),
			color: ink.exactOptional(),
			sep: z.string().max(10).exactOptional(),
			upper: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("path"),
			d: z
				.string()
				.max(4000)
				.regex(/^[\d\s,.ACHLMQSTVZachlmqstvz-]+$/),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("poly"),
			pts: z
				.array(z.tuple([num(-50, 150), num(-50, 400)]))
				.min(3)
				.max(40),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("stars"),
			x: num(-50, 150),
			y: num(-50, 400),
			n: z.number().int().min(1).max(20),
			size: num(1, 50),
			gap: num(0, 100),
			color: ink,
			across: z.boolean().exactOptional(),
			ring: num(1, 100).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("jersey"),
			x: num(-50, 150),
			y: num(-50, 400),
			w: num(1, 200),
			h: num(1, 400),
			color: ink,
			trim: ink.exactOptional(),
			stripes: ink.exactOptional(),
		}),
		z.strictObject({
			t: z.literal("each"),
			x: num(-50, 150).exactOptional(),
			y: num(-50, 400),
			dx: num(-200, 200).exactOptional(),
			dy: num(-400, 400).exactOptional(),
			cols: z.number().int().min(1).max(10).exactOptional(),
			rows: z.array(rowSchema).max(20),
		}),
	]),
) as z.ZodType<BannerRow>;

const styleSchema = z.strictObject({
	shape: z.enum(BANNER_SHAPE_KEYS as [BannerShape, ...BannerShape[]]),
	scale: num(0.3, 3).exactOptional(),
	field: ink,
	edges: z
		.array(z.strictObject({ color: ink, w: num(0, 30) }))
		.max(6)
		.exactOptional(),
	pinstripes: ink.exactOptional(),
	back: ink.exactOptional(),
	per: z.number().int().min(1).max(60).exactOptional(),
	rows: z.array(rowSchema).max(30),
});

export const realBannersSchema = z.strictObject({
	title: styleSchema.exactOptional(),
	conf: styleSchema.exactOptional(),
	div: styleSchema.exactOptional(),
	retired: styleSchema.exactOptional(),
	order: z.array(z.enum(BANNER_KINDS)).max(8).exactOptional(),
	from: z.number().int().exactOptional(),
}) as z.ZodType<BannerSet>;
