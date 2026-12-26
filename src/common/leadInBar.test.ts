import { assert, describe, test } from "vitest";
import {
	leadInURLs,
	mapLeadInURLs,
	parseLeadInBars,
	placeWord,
} from "./leadInBar.ts";
import { parseNationalBroadcasts } from "./nationalBroadcasts.ts";

// A network's lead-in bars as a file gives them: the matchup bar with a
// title row, its names fitted together, the number tabs hugging their
// figures, a box whose color slides in inside it.
const bar = {
	width: 2096,
	height: 322,
	span: 0.8,
	bottom: 0.03,
	fonts: [{ name: "Lead In Name", src: "https://example.com/name.woff2" }],
	teamColors: { DUKE: ["#00539b"] },
	pieces: [
		{
			show: "box",
			x: 0,
			y: 68,
			w: 1048,
			h: 254,
			background: "away0",
			in: {
				moves: [
					{ t: 0, x: -1048 },
					{ t: 790, x: -1048, ease: "cubic-bezier(.35,.15,.55,1)" },
					{ t: 1080, x: 0 },
				],
				inside: true,
			},
		},
		{
			show: "text",
			x: 404,
			y: 120,
			w: 444,
			h: 80,
			side: "away",
			text: "{poll} {region}",
			squeeze: 0.65,
			together: "names",
		},
		{
			show: "text",
			x: 568,
			y: 210,
			w: 140,
			h: 36,
			text: "{number}",
			hug: [19, 19],
			background: "#0b0c10",
		},
		{
			show: "head",
			x: 520,
			y: -64,
			w: 460,
			h: 460,
			slot: 2,
			headSpan: 8.4,
			headChin: 0.5,
		},
	],
};

describe("parseLeadInBars", () => {
	test("keeps a network's bars as they are", () => {
		const bars = { matchupTitled: bar, matchup: { ...bar, height: 280 } };
		assert.deepStrictEqual(parseLeadInBars(bars) as unknown, bars);
	});

	test("both sides' fives on one graphic: each starter his side's", () => {
		const lineups = {
			...bar,
			pieces: [
				{ show: "head", x: 0, y: 0, w: 200, h: 200, side: "home", slot: 4 },
				{
					show: "text",
					x: 0,
					y: 200,
					w: 200,
					h: 40,
					side: "away",
					slot: 0,
					text: "{last}",
				},
			],
		};
		assert.deepStrictEqual(parseLeadInBars({ lineups }) as unknown, {
			lineups,
		});
	});

	test("each side's starters a graphic of their own, a man's look while he is called out", () => {
		const card = {
			...bar,
			pieces: [
				{
					show: "head",
					x: 0,
					y: 0,
					w: 200,
					h: 200,
					slot: 2,
					opacity: 0,
					called: { opacity: 1 },
				},
				{
					show: "text",
					x: 0,
					y: 200,
					w: 200,
					h: 40,
					slot: 2,
					text: "{last}",
					color: "home1",
					called: { color: "#ffffff", scale: 1.1, shadow: "0 0 4px #000" },
				},
			],
		};
		const bars = { startersAway: card, startersHome: bar };
		assert.deepStrictEqual(parseLeadInBars(bars) as unknown, bars);
	});

	test("a starter's place on the floor, in full", () => {
		assert.deepStrictEqual(
			["PG", "SG", "G", "GF", "SF", "PF", "F", "FC", "C", "QB", undefined].map(
				placeWord,
			),
			[
				"Guard",
				"Guard",
				"Guard",
				"Guard",
				"Forward",
				"Forward",
				"Forward",
				"Forward",
				"Center",
				"",
				"",
			],
		);
	});

	test("says what's wrong", () => {
		const piece = (p: object) => ({
			matchup: { ...bar, pieces: [{ ...bar.pieces[1], ...p }] },
		});
		for (const [raw, wrong] of [
			[[], /should be an object/],
			[{ opening: bar }, /unknown bar "opening"/],
			[piece({ squeeze: "tight" }), /"squeeze" should be a number/],
			[piece({ together: 2 }), /"together" should be text/],
			[piece({ hug: [19] }), /"hug" should be two numbers/],
			[piece({ slot: 1.5 }), /"slot"/],
			[piece({ headSpan: 0 }), /"headSpan" should be more than 0/],
			[piece({ show: "video" }), /"show" should be one of/],
			[piece({ inkAs: "dots" }), /"inkAs" should be/],
			[piece({ inkLine: 0.5 }), /"inkLine" should be/],
			[piece({ turn: "up" }), /"turn" should be a number/],
			[piece({ called: { opacity: 1 } }), /"called" .* needs his "slot"/],
			[
				piece({ slot: 0, called: { width: 3 } }),
				/"called": unknown field "width"/,
			],
			[piece({ slot: 0, called: { scale: -1 } }), /"scale" should be a number/],
			[
				piece({ in: { moves: [{ t: 500 }, { t: 100 }] } }),
				/"in": move 2 "t" should be ms/,
			],
		] as const) {
			const out = parseLeadInBars(raw);
			assert.isString(out);
			assert.match(out as string, wrong);
		}
	});

	test("an opening of its own: its title, its picture of the teams, over the city", async () => {
		const part = (image: string) => ({
			width: 1920,
			height: 1080,
			ms: 3000,
			pieces: [
				{
					show: "image",
					image,
					x: 0,
					y: 0,
					w: 1920,
					h: 1080,
					bleeds: true,
					in: { moves: [{ t: 0, turn: 20, swing: -40 }, { t: 400 }] },
					loop: { moves: [{ t: 0 }, { t: 5000, scale: 1.05 }] },
				},
				{
					show: "logo",
					side: "home",
					ink: "home1",
					inkAs: "edges",
					x: 0,
					y: 0,
					w: 10,
					h: 10,
				},
			],
		});
		const leadIn = {
			open: {
				title: part("https://example.com/title.webp"),
				hold: part("https://example.com/hold.webp"),
				over: "city",
				image: "https://example.com/arena.webp",
			},
			star: {
				...part("https://example.com/star.webp"),
				pieces: [
					{ show: "portrait", side: "away", slot: 0, x: 0, y: 0, w: 9, h: 9 },
				],
			},
		};
		const out = parseLeadInBars(leadIn);
		assert.deepStrictEqual(out, leadIn as any);
		assert.deepStrictEqual(
			leadInURLs(out as any)
				.map((x) => x.url)
				.sort(),
			["arena", "hold", "title"].map((x) => `https://example.com/${x}.webp`),
		);
		const mapped = await mapLeadInURLs(out as any, async (url) =>
			url.includes("arena") ? undefined : url.replace("example", "kept"),
		);
		assert.strictEqual(
			mapped.open?.title?.pieces[0]!.image,
			"https://kept.com/title.webp",
		);
		assert.strictEqual(
			mapped.open?.hold?.pieces[0]!.image,
			"https://kept.com/hold.webp",
		);
		assert.isUndefined(mapped.open?.image);

		// (Its matchup bar over the city needs nothing more.)
		assert.deepStrictEqual(parseLeadInBars({ open: { over: "city" } }), {
			open: { over: "city" },
		});
		for (const [open, wrong] of [
			[{}, /"title" or a "hold"/],
			[{ over: "sea" }, /"over" should be "city"/],
			[{ intro: bar }, /unknown field "intro"/],
			[{ title: { ...bar, ms: 50 } }, /title: "ms" should be/],
		] as const) {
			assert.match(parseLeadInBars({ open }) as string, wrong);
		}
	});

	test("comes in a network's file", () => {
		const network = {
			network: "SEC Network",
			scoreBug: { width: 100, height: 20, pieces: [] },
			leadIn: { matchup: bar },
		};
		const out = parseNationalBroadcasts([network]);
		assert.notTypeOf(out, "string");
		assert.deepStrictEqual((out as any)[0].leadIn, network.leadIn);
		assert.match(
			parseNationalBroadcasts([
				{ ...network, leadIn: { matchup: { ...bar, width: 0 } } },
			]) as string,
			/"leadIn" matchup: "width"/,
		);
	});
});
