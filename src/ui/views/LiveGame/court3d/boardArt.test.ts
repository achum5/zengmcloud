import { assert, describe, test } from "vitest";
import { type ArenaAd, adsFor } from "./arenaAds.ts";
import type { ArenaTeam, BoardScreen } from "./arena.ts";
import {
	along,
	digitsFace,
	houseFace,
	onBlack,
	type Piece,
} from "./boardArt.ts";
import { paintRibbon, paintStrip } from "./boardScreens.ts";
import type { PicCanvas } from "./canvases.ts";

type Put = { what: string; x: number; w: number };

// Pieces that only say where they were put.
const pieces = () => {
	const put: Put[] = [];
	const piece = (what: string, wide: number): Piece => ({
		wide,
		draw: (x) => {
			put.push({ what, x, w: wide });
		},
	});
	return { put, piece };
};

// A picture that only remembers its words and logos: each letter six tenths
// as wide as its lettering is high.
const recorder = () => {
	const put: Put[] = [];
	const state: Record<string, unknown> = { font: "10px Arial" };
	const wide = (text: string) =>
		text.length *
		Number(/([\d.]+)px/.exec(String(state.font))?.[1] ?? 10) *
		0.6;
	// (Where it has been moved to.)
	let at = 0;
	const kept: number[] = [];
	const own: Record<string, unknown> = {
		measureText: (text: string) => ({ width: wide(text) }),
		fillText: (text: string, x: number) => {
			const w = wide(text);
			put.push({
				what: text,
				x: at + (state.textAlign === "center" ? x - w / 2 : x),
				w,
			});
		},
		drawImage: (_: unknown, x: number, _y: number, w: number) => {
			put.push({ what: "logo", x: at + x, w });
		},
		createLinearGradient: () => ({ addColorStop: () => {} }),
	};
	own.save = () => kept.push(at);
	own.restore = () => {
		at = kept.pop() ?? 0;
	};
	own.translate = (x: number) => {
		at += x;
	};
	const ctx = new Proxy(state, {
		get: (target, key: string) => own[key] ?? target[key] ?? (() => {}),
		set: (target, key: string, v) => {
			target[key] = v;
			return true;
		},
	});
	return { ctx: ctx as unknown as CanvasRenderingContext2D, put };
};

const COLORS: [string, string, string] = ["#89c6df", "#c8102e", "#ffffff"];
const home: ArenaTeam = {
	abbrev: "BAL",
	region: "Baltimore",
	name: "Crabs",
	colors: COLORS,
};
const logo = { width: 100, height: 100 } as unknown as PicCanvas;

describe("laid out along a board", () => {
	test("as many as fit whole, as far from the ends as from each other", () => {
		const { put, piece } = pieces();
		along(1000, 40, piece("name", 200), piece("city", 100));
		assert.deepEqual(
			put.map((p) => p.what),
			["name", "city", "name", "city", "name"],
		);
		const gaps = put.map(
			(p, i) => p.x - (i ? put[i - 1]!.x + put[i - 1]!.w : 0),
		);
		gaps.push(1000 - put.at(-1)!.x - put.at(-1)!.w);
		for (const g of gaps) {
			assert.closeTo(g, gaps[0]!, 1e-6);
			assert.isAtLeast(g, 30);
		}
	});

	test("too short a board: what fits, in the middle of it", () => {
		const { put, piece } = pieces();
		along(260, 40, piece("name", 200), piece("city", 100));
		assert.deepEqual(put, [{ what: "name", x: 30, w: 200 }]);
	});
});

describe("what the boards show", () => {
	const ads: ArenaAd[] = adsFor("BAL", COLORS, undefined);
	const screens: BoardScreen[] = [
		"name",
		"letsGo",
		"noise",
		"defense",
		"defense2",
		"three",
		"dunk",
		"andOne",
		"block",
		"win",
		"ad0",
		"ad1",
		"ad2",
		"ad3",
	];
	// The scorer's table, the wall, the ribbon, the ring under the board over
	// center court.
	for (const [w, h] of [
		[696, 51],
		[2088, 43],
		[1392, 22],
		[549, 48],
	] as const) {
		test(`every word whole on ${w} x ${h}, none over another`, () => {
			for (const screen of screens) {
				for (const mark of [logo, undefined]) {
					const { ctx, put } = recorder();
					paintStrip(ctx, w, h, screen, { home, logo: mark, ads });
					assert.isAbove(put.length, 0, screen);
					put.sort((a, b) => a.x - b.x);
					let end = 0;
					for (const p of put) {
						assert.isAtLeast(p.x, end - 0.01, `${screen}: ${p.what}`);
						end = p.x + p.w;
					}
					assert.isAtMost(end, w + 0.01, screen);
				}
			}
		});
	}

	test("the ribbon's score over none of its words by halves", () => {
		for (const screen of screens) {
			const { ctx, put } = recorder();
			paintRibbon(ctx, 1392, 22, screen, { home, logo, ads }, 352);
			for (const p of put) {
				for (const edge of [520, 872]) {
					assert.isFalse(
						p.x < edge - 0.01 && p.x + p.w > edge + 0.01,
						`${screen}: ${p.what}`,
					);
				}
			}
		}
	});

	test("a neutral floor's boards show the event, whatever the cue", () => {
		const said = (screen: BoardScreen) => {
			const { ctx, put } = recorder();
			paintStrip(ctx, 696, 51, screen, {
				home: { ...home, neutral: true },
				ads,
			});
			return put.map((p) => p.what);
		};
		assert.deepEqual(said("defense"), said("name"));
		assert.include(said("defense"), "CRABS");
	});

	test("a team's lettering always its own, its clock's digits all as wide", () => {
		assert.strictEqual(houseFace(home), houseFace({ abbrev: "BAL" }));
		assert.strictEqual(digitsFace("condensed"), "narrow");
	});

	test("words on black in a color that reads on it", () => {
		assert.strictEqual(onBlack("#0c2340", "#fdb927"), "#fdb927");
		assert.strictEqual(onBlack("#0c2340", "#111111"), "#ffffff");
	});
});
