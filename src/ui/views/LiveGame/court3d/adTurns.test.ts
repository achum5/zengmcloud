import { assert, describe, test } from "vitest";
import { AD_SECONDS, adTurnAt, type Clocks, gameClockAt } from "./clock.ts";
import { makeCanvas } from "./canvases.ts";
import {
	doneWithPicture,
	drawable,
	drawableNow,
	isMadeFrom,
	onCard,
	paintedAgain,
} from "./letGo.ts";

// THE BOARDS CHANGE OVER BY THE GAME'S CLOCK (see clock.ts adTurnAt): on
// film (a 2026-27 game's every board, 24 checks) at :30 and :00 of it, not
// so many seconds of the broadcast apart.

const PERIOD = 720;
// (A game a second of the clock to a second of the picture, stopped a
// minute in the middle of each period.)
const STOP = 60_000;
const clocks = (periods: number, length = PERIOD): Clocks => {
	const marks: { t: number; clock: number; period: number }[] = [];
	let t = 5000;
	for (let period = 1; period <= periods; period++) {
		const long = period > 4 ? 300 : length;
		marks.push({ t, clock: long, period });
		t += (long / 2) * 1000;
		marks.push({ t, clock: long / 2, period });
		t += STOP;
		marks.push({ t, clock: long / 2, period });
		t += (long / 2) * 1000;
		marks.push({ t, clock: 0, period });
		t += 20_000;
	}
	return { marks, resets: [], length };
};

describe("the boards' turns", () => {
	test("the first at the tip, the next at every :30 and :00", () => {
		const c = clocks(5);
		assert.strictEqual(adTurnAt(c, 0), 0);
		let last = adTurnAt(c, 0);
		let changes = 0;
		const end = c.marks.at(-1)!.t;
		const overtime = c.marks.find((m) => m.period === 5)!.t;
		for (let t = 0; t <= end; t += 250) {
			const turn = adTurnAt(c, t);
			assert.isAtLeast(turn, last);
			const left = gameClockAt(c, t);
			// (Into an overtime, on past the quarter it isn't.)
			if (turn !== last && t !== overtime) {
				changes += 1;
				assert.strictEqual(turn, last + 1);
				const off = left! % AD_SECONDS;
				assert.isBelow(Math.min(off, AD_SECONDS - off), 0.3, `${left}`);
			}
			last = turn;
		}
		assert.isAtLeast(changes, 4 * 24 + 10);
	});

	test("none of them while the clock is stopped", () => {
		const c = clocks(1);
		const [, from, to] = c.marks;
		assert.strictEqual(adTurnAt(c, from!.t + 10), adTurnAt(c, to!.t));
	});

	test("a college half's all counted, a new half on from the last", () => {
		const c = clocks(2, 1200);
		assert.strictEqual(adTurnAt(c, c.marks[3]!.t), 40);
		assert.strictEqual(adTurnAt(c, c.marks[4]!.t), 40);
	});
});

test("a picture done with: off every part of the card, and what was made from it", () => {
	const gl = {} as WebGL2RenderingContext;
	const board = { width: 8, height: 8 } as ReturnType<typeof makeCanvas>;
	const shine = { width: 4, height: 4 } as ReturnType<typeof makeCanvas>;
	const off: string[] = [];
	paintedAgain(board, () => {
		board.width = 8;
		board.height = 8;
	});
	onCard(gl, board, () => off.push("floor"), {});
	onCard(gl, board, () => off.push("props"), off);
	// (Sent again by the same part of it: the one copy, let go of once.)
	onCard(gl, board, () => off.push("props again"), off);
	onCard(gl, shine, () => off.push("shine"));
	isMadeFrom(shine, board);
	doneWithPicture(board);
	assert.sameMembers(off, ["floor", "props again", "shine"]);
	assert.isFalse(drawable(board));
	assert.isFalse(drawable(shine));
	assert.isFalse(drawableNow(board));
});
