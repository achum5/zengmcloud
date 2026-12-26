import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { chosen, type FilmPath, PAD, repriced, simd } from "./choose.ts";
import { filmForTests, wayOf } from "./forTests.ts";
import { BALL, BEATS, SHOT_FROM } from "./library.ts";
import { filmIn, setFilm } from "./load.ts";

// THE FILM LOOKED THROUGH, IN WEBASSEMBLY AND PLAINLY: the very same choices, or
// a game would not be the same one on a phone that has none of it.

beforeAll(async () => {
	await filmForTests();
});
afterAll(() => {
	simd.on = true;
	setFilm(undefined);
});

// (On that way, with something to do there from the frame `from` on.)
const doing = (
	p: FilmPath,
	from: number,
	to: number,
	hand: number,
	beat: (i: number) => number,
): FilmPath => {
	for (let i = from; i < to; i++) {
		p.ball[PAD + i] = hand;
		p.beat[PAD + i] = beat(i - from);
	}
	return p;
};
const ways = (): Record<string, FilmPath> => ({
	"off the ball": wayOf(120, 1),
	"on his dribble": doing(
		doing(wayOf(150, -1), 0, 75, BALL.right, (i) => (i / 8) % 1),
		75,
		150,
		BALL.left,
		(i) => (i / 8) % 1,
	),
	"a jump shot": doing(
		doing(wayOf(90, 1), 0, 60, BALL.held, () => 0),
		60,
		60 + BEATS,
		BALL.shot,
		(i) => i / BEATS,
	),
	"a pass, then up for a shot": doing(
		doing(wayOf(90, -1), 20, 20 + BEATS, BALL.goes, (i) => i / BEATS),
		60,
		60 + BEATS,
		BALL.up,
		(i) => i / BEATS,
	),
	"men near him, his chest not to be over them": {
		...wayOf(60, 1),
		lean: wayOf(60, 1).lean.map((_, i) => (i % 7) * 6),
	},
});

describe("3D: the film looked through", () => {
	test("in WebAssembly and plainly: the very same film", () => {
		const lib = filmIn()!;
		const by = (on: boolean) => {
			simd.on = on;
			repriced(lib);
			return Object.entries(ways()).map(([what, p]) => ({
				what,
				...chosen(lib, p),
			}));
		};
		const quick = by(true);
		const plain = by(false);
		assert.deepEqual(quick, plain);
		// (Something chosen for each, and never the one frame over and over.)
		for (const { what, at, film } of quick) {
			assert.strictEqual(at[0], 0, what);
			assert.strictEqual(at.length, film.length, what);
			assert.isBelow(at.length, 40, what);
		}
	}, 60_000);

	test("up for a shot, film of one shot from start to finish", () => {
		const lib = filmIn()!;
		simd.on = true;
		repriced(lib);
		const { at } = chosen(lib, ways()["a jump shot"]!);
		const over = at.filter(
			(i) => i > 60 + SHOT_FROM - 5 && i < 60 + SHOT_FROM + 3,
		);
		assert.deepEqual(over, []);
	});
});
