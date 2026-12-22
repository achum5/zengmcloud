import { afterAll, assert, describe, test, vi } from "vitest";
import { makeCamera } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { kitsFor, type Gear, type Look } from "./figure.ts";
import { facingCamera } from "./gameBall.ts";
import { bodyOf } from "./poses.ts";
import { sculpt } from "./sculpt.ts";

// The gear a player picks in Customize Player, drawn on him where it is
// worn - here on the picture drawn without the GPU (sculpt.ts paint), whose
// sums the GPU's own (sculptGl.ts) match. Each piece in a green nothing
// else on him is, so where it shows on the picture can be counted.

// (No canvas here: a picture's pixels and nothing else.)
vi.stubGlobal(
	"ImageData",
	class {
		data: Uint8ClampedArray;
		width: number;
		height: number;
		constructor(width: number, height: number) {
			this.width = width;
			this.height = height;
			this.data = new Uint8ClampedArray(width * height * 4);
		}
	},
);
afterAll(() => {
	vi.unstubAllGlobals();
});

const W = 240;
const H = 320;
// Close on him, standing at ease, his back to the camera.
const cam = makeCamera({ x: 47, width: 9, y: 40 }, W, H);
const body = bodyOf();
const kit = kitsFor(undefined, undefined)[0];
const GREEN = "#00ff00";

const drawn = (gear: Partial<Gear>, more: Partial<Look> = {}) => {
	const look: Look = {
		kit,
		skin: "#8d5524",
		hair: "#1f1612",
		jerseyNumber: "",
		name: "",
		lastName: "",
		wordmark: "",
		gear: { shoe: "#ffffff", sole: "#ffffff", sock: "#ffffff", ...gear },
		...more,
	};
	const st = {
		pid: 1,
		team: 0,
		shown: true,
		x: 47,
		y: 40,
		z: 0,
		yaw: facingCamera(cam.right),
		anim: "easy",
		phase: 0.1,
		moving: false,
	} as PlayerState;
	return sculpt(cam, st, body, look, 1, 0, 0, W, H).img.data;
};

// Where he is on the picture, and down the middle of him.
const bare = drawn({});
let left = W;
let right = 0;
for (let i = 0; i < W * H; i++) {
	if (bare[i * 4 + 3]! > 0) {
		left = Math.min(left, i % W);
		right = Math.max(right, i % W);
	}
}
const mid = (left + right) / 2;

// The green on him, lit however it is: its rows top and bottom, and how
// many of its pixels are each side of his middle.
const green = (d: Uint8ClampedArray) => {
	let top = H;
	let bottom = -1;
	const sides: [number, number] = [0, 0];
	for (let i = 0; i < W * H; i++) {
		const r = d[i * 4]!;
		const g = d[i * 4 + 1]!;
		const b = d[i * 4 + 2]!;
		const a = d[i * 4 + 3]!;
		if (a > 0 && g > 40 && r < g * 0.35 && b < g * 0.35) {
			const y = Math.floor(i / W);
			top = Math.min(top, y);
			bottom = Math.max(bottom, y);
			sides[i % W < mid ? 0 : 1] += 1;
		}
	}
	return { top, bottom, sides, n: sides[0] + sides[1] };
};

const ON_ARMS = {
	wrist: { color: GREEN },
	elbow: { color: GREEN },
	sleeve: { color: GREEN, elbow: false },
	tape: { fingers: 0b11111, color: GREEN },
} as const;
const ON_LEGS = {
	calf: { color: GREEN },
	ankle: { color: GREEN },
	knee: { color: GREEN },
	tights: { color: GREEN },
} as const;
const on = (piece: string, which: "R" | "L" | "RL"): Partial<Gear> =>
	piece in ON_ARMS
		? {
				[piece]: {
					...ON_ARMS[piece as keyof typeof ON_ARMS],
					[piece === "tape" ? "hands" : "arms"]: which,
				},
			}
		: {
				[piece]: {
					...ON_LEGS[piece as keyof typeof ON_LEGS],
					legs: which,
				},
			};

describe("gear picked in Customize Player, drawn on him", () => {
	test("nothing green on him with none of it", () => {
		assert.strictEqual(green(bare).n, 0);
	});

	test("each piece on the side picked, and both if both", () => {
		for (const piece of [...Object.keys(ON_ARMS), ...Object.keys(ON_LEGS)]) {
			const R = green(drawn(on(piece, "R"))).sides;
			const L = green(drawn(on(piece, "L"))).sides;
			const both = green(drawn(on(piece, "RL"))).sides;
			// (A few pixels across his middle, his fingers on the shorts.)
			const one = (s: number[]) =>
				Math.max(s[0]!, s[1]!) > 20 && Math.min(s[0]!, s[1]!) <= 2;
			assert.isTrue(one(R), `${piece} on his right: ${R}`);
			assert.isTrue(one(L), `${piece} on his left: ${L}`);
			assert.notStrictEqual(R[0]! > R[1]!, L[0]! > L[1]!, piece);
			assert.isTrue(Math.min(both[0]!, both[1]!) > 20, `${piece}: ${both}`);
		}
	});

	test("on his arm, the pad at the elbow, the band under it, the tape under that", () => {
		const elbow = green(drawn(on("elbow", "R")));
		const wrist = green(drawn(on("wrist", "R")));
		const tape = green(drawn(on("tape", "R")));
		assert.isBelow(elbow.bottom, wrist.top + 2);
		assert.isBelow(wrist.bottom, tape.bottom);
		assert.isBelow(wrist.top, tape.top);
	});

	test("on his leg, the knee over the calf sleeve, the calf sleeve over the ankle brace", () => {
		const knee = green(drawn(on("knee", "R")));
		const calf = green(drawn(on("calf", "R")));
		const ankle = green(drawn(on("ankle", "R")));
		assert.isBelow(knee.top, calf.top);
		assert.isBelow(calf.top, ankle.top);
		assert.isBelow(calf.bottom, ankle.bottom + 1);
		// (The sleeve comes down to his sock; the brace is over the sock.)
		assert.isBelow(calf.bottom, ankle.top + 2);
	});

	test("the longer the wristband, the higher up his forearm it starts", () => {
		const [thin, wide, long] = (["thin", "wide", "long"] as const).map(
			(width) => green(drawn({ wrist: { arms: "R", color: GREEN, width } })),
		);
		assert.isBelow(wide!.top, thin!.top);
		assert.isBelow(long!.top, wide!.top);
		assert.isAtMost(Math.abs(thin!.bottom - long!.bottom), 2);
	});

	test("tights stop where their length says, compression shorts over the knee", () => {
		const [full, three, knee, shorts] = (
			["full", "three", "knee", "shorts"] as const
		).map((length) =>
			green(drawn({ tights: { legs: "R", color: GREEN, length } })),
		);
		assert.isAbove(full!.bottom, three!.bottom);
		assert.isAbove(three!.bottom, knee!.bottom);
		assert.isAbove(knee!.bottom, shorts!.bottom);
		// Shorts: a little of them under his own, never past his knee.
		const calfTop = green(drawn(on("calf", "R"))).top;
		assert.isBelow(shorts!.bottom, calfTop);
		assert.isAbove(shorts!.n, 0);
	});

	test("an arm sleeve to the elbow, or from it, or all the way", () => {
		const full = green(drawn(on("sleeve", "R")));
		const fore = green(
			drawn({ sleeve: { arms: "R", color: GREEN, elbow: true } }),
		);
		const upper = green(
			drawn({ sleeve: { arms: "R", color: GREEN, elbow: false, upper: true } }),
		);
		assert.strictEqual(full.top, upper.top);
		// (The two halves meet at the elbow: all of it between them, no part of
		// it in both.)
		assert.isBelow(upper.top, fore.top);
		assert.strictEqual(upper.n + fore.n, full.n);
		assert.isAtMost(Math.abs(full.bottom - fore.bottom), 1);
	});

	test("a sleeve worn up under his jersey: none of his shoulder between", () => {
		const d = drawn(on("sleeve", "RL"));
		const { top } = green(d);
		// (His skin, lit however it is - his neck, down the middle of him, out
		// of the count.)
		let skin = 0;
		for (let y = top; y < top + 20; y++) {
			for (let x = 0; x < W; x++) {
				if (Math.abs(x - mid) < 9) {
					continue;
				}
				const i = (y * W + x) * 4;
				const [r, g, b, a] = [d[i]!, d[i + 1]!, d[i + 2]!, d[i + 3]!];
				if (a > 0 && r > g && g > b && r > 40 && r - b > 30) {
					skin += 1;
				}
			}
		}
		assert.strictEqual(skin, 0);
	});

	test("an old knee pad smaller than a sleeve on the knee", () => {
		const [sleeve, pad] = (["sleeve", "pad"] as const).map((style) =>
			green(drawn({ knee: { legs: "R", color: GREEN, style } })),
		);
		assert.isBelow(pad!.n, sleeve!.n * 0.8);
		assert.isBelow(pad!.bottom - pad!.top, sleeve!.bottom - sleeve!.top);
	});

	test("only one or two fingers taped, less tape than on all of them", () => {
		const all = green(drawn(on("tape", "R")));
		const two = green(
			drawn({ tape: { hands: "R", fingers: 0b0011, color: GREEN } }),
		);
		assert.isAbove(two.n, 0);
		assert.isBelow(two.n, all.n);
	});

	test("none of it on a man in street clothes or a crew outfit", () => {
		for (const piece of ["calf", "ankle", "elbow", "tape"]) {
			assert.strictEqual(
				green(drawn(on(piece, "RL"), { street: true })).n,
				0,
				piece,
			);
			assert.strictEqual(
				green(drawn(on(piece, "RL"), { outfit: { sleeves: "short" } })).n,
				0,
				piece,
			);
		}
	});
});
