import { assert, describe, test } from "vitest";
import { SOCK_TOP } from "./gearEra.ts";
import type { Gear } from "./figure.ts";
import type { RGB } from "./gameBall.ts";
import { sockUpOf } from "./sculpt.ts";
import {
	BRACE_TOP,
	CALF_FROM,
	FABRIC_NAMES,
	FABRICS,
	KNEE,
	SLEEVE,
	SOCK_PIECE,
	TIGHTS_TO,
	UNDERSHIRT,
	WORN_PIECES,
	WRIST,
	wornAt,
	wornBy,
} from "./worn.ts";

const body = { H: 6.6, ankleH: 0.2, shin: 1.35 };
const up = (top: number) => sockUpOf(top, body) / body.shin;
const at = { sock: up(SOCK_TOP.crew), brace: up(BRACE_TOP), hem: 0.8 };
const rgb = (c: string): RGB => [
	Number.parseInt(c.slice(1, 3), 16),
	Number.parseInt(c.slice(3, 5), 16),
	Number.parseInt(c.slice(5, 7), 16),
];
const WHITE = "#ffffff";
const BLACK = "#000000";
const worn = (gear: Partial<Gear>) =>
	wornBy(
		{ shoe: WHITE, sole: WHITE, sock: WHITE, ...gear },
		rgb(WHITE),
		rgb,
		at,
	);

describe("what he wears on his arms and legs", () => {
	test("a place for each piece, on the side it is worn", () => {
		const { arms, legs } = worn({
			sleeve: { arms: "R", color: BLACK, elbow: false },
			wrist: { arms: "L", color: BLACK },
			knee: { legs: "RL", color: BLACK },
		});
		assert.strictEqual(arms[0].length + legs[0].length, WORN_PIECES);
		assert.deepEqual(
			arms.map((a) => a.map(Boolean)),
			[
				[false, true, false, false],
				[false, false, false, true],
			],
		);
		assert.isOk(legs[0][SOCK_PIECE]);
		assert.isOk(legs[0][SOCK_PIECE - 1]);
		assert.isOk(legs[1][SOCK_PIECE - 1]);
		// (Out of his uniform: his socks alone.)
		const plain = wornBy(undefined, rgb(WHITE), rgb, at);
		assert.deepEqual(plain.legs[0].map(Boolean), [
			false,
			false,
			false,
			true,
			false,
		]);
		assert.isTrue(plain.arms.flat().every((p) => p === undefined));
	});

	test("one over the other, the last put on seen", () => {
		const { legs } = worn({
			tights: { legs: "R", color: "#ff0000" },
			ankle: { legs: "R", color: "#0000ff" },
		});
		const seen = (s: number) => wornAt(legs[0], s, 1)?.piece.color;
		assert.deepEqual(seen(0.5), [255, 0, 0]);
		assert.deepEqual(seen(1.3), [255, 0, 0]);
		assert.deepEqual(seen(2 - (at.sock + at.brace) / 2), [255, 255, 255]);
		assert.deepEqual(seen(1.99), [0, 0, 255]);
		assert.isUndefined(wornAt(legs[1], 0.5, 1));
	});

	test("where real ones end", () => {
		// A sleeve and an undershirt's at the middle of his biceps.
		assert.closeTo(SLEEVE.full[0], UNDERSHIRT.to, 0.05);
		// Three-quarter tights over his sock, knee ones just under his knee.
		assert.isBelow(TIGHTS_TO.three, 2 - at.sock);
		assert.isBelow(TIGHTS_TO.knee, TIGHTS_TO.three);
		assert.isAbove(TIGHTS_TO.knee, 1);
		// A calf sleeve from under his kneecap; a long sock under it.
		assert.isAbove(CALF_FROM, 1);
		assert.isBelow(CALF_FROM, 2 - up(SOCK_TOP.high));
		// The longer the band, the higher it starts.
		assert.isBelow(WRIST.long[0], WRIST.wide[0]);
		assert.isBelow(WRIST.wide[0], WRIST.thin[0]);
		for (const [from, to] of Object.values(KNEE)) {
			assert.isBelow(from, 1);
			assert.isAbove(to, 1);
		}
	});

	test("a hem darker just inside its edge, none on terry", () => {
		const { arms } = worn({
			sleeve: { arms: "R", color: WHITE, elbow: false },
			wrist: { arms: "R", color: WHITE },
		});
		const len = 0.9;
		const { hem } = FABRICS.knit;
		const tone = (s: number) => wornAt(arms[0], s, len)!.tone;
		assert.isBelow(tone(SLEEVE.full[0] + (hem * 0.5) / len), 0);
		assert.strictEqual(tone(SLEEVE.full[0] + (hem * 1.5) / len), 0);
		assert.strictEqual(tone(WRIST.wide[0] + 0.001), 0);
		assert.strictEqual(
			FABRIC_NAMES[wornAt(arms[0], 1.8, len)!.piece.fabric],
			"terry",
		);
	});
});
