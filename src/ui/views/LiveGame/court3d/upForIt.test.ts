import { assert, test } from "vitest";
import { goesUp, heldOff } from "./upForIt.ts";

// Three men round a ball coming down, as they are on most misses.
const MEN = [
	{ d: 3.2, held: false },
	{ d: 3.4, held: true },
	{ d: 4.2, held: true },
];
const boards = Array.from({ length: 2000 }, (_, i) =>
	MEN.flatMap((m, k) => {
		const up = goesUp({ ...m, pid: 7 * k + (i % 13) }, 1000 + i * 977);
		return up ? [{ ...up, key: 1000 + i * 977 }] : [];
	}),
);

test("mostly nobody or one more man goes up for it, seldom two", () => {
	const share = (n: number) =>
		boards.filter((b) => b.length === n).length / boards.length;
	assert(share(0) > 0.25 && share(0) < 0.6, `none: ${share(0)}`);
	assert(share(1) > 0.3, `one: ${share(1)}`);
	assert(share(2) < 0.2, `two: ${share(2)}`);
	assert(share(3) < 0.05, `three: ${share(3)}`);
});

test("each in his own time, as high as he gets, on gravity alone", () => {
	const ups = boards.flat();
	const tops = ups.map((u) => (u.off + u.down) / 2 - u.key);
	tops.sort((a, b) => a - b);
	const at = (p: number) => tops[Math.floor(p * tops.length)]!;
	assert(at(0.9) - at(0.1) > 200, "all at once");
	for (const { off, down, peak } of ups) {
		const s = (down - off) / 2000;
		assert(Math.abs(16.1 * s * s - peak) < 0.01);
		assert(peak >= 0.2 && peak <= 1.6);
	}
});

test("a good rebounder more often, one behind a man of theirs less", () => {
	const often = (him: { d: number; reb: number; held: boolean }) => {
		let n = 0;
		for (let i = 0; i < 2000; i++) {
			n += goesUp({ ...him, pid: i % 17 }, i * 977) ? 1 : 0;
		}
		return n / 2000;
	};
	const him = { d: 3, reb: 0.5, held: false };
	assert(often({ ...him, reb: 0.95 }) > often({ ...him, reb: 0.1 }) + 0.15);
	assert(often({ ...him, held: true }) < often(him) / 2);
	assert.strictEqual(often({ ...him, d: 7 }), 0);
});

test("held off by a man between him and the ball, not one beside him", () => {
	const spot = { x: 0, y: 0 };
	const me = { x: 5, y: 0 };
	assert(heldOff(me, spot, [{ x: 3, y: 0.5 }]));
	assert(!heldOff(me, spot, [{ x: 5, y: 2 }]));
	assert(!heldOff(me, spot, [{ x: 7, y: 0 }]));
	assert(!heldOff({ x: 9, y: 0 }, spot, [{ x: 3, y: 0 }]));
});

test("a leaper gets up higher than a man who can't jump, the same ball", () => {
	const him = { pid: 5, d: 2, reb: 0.5, held: false };
	let n = 0;
	for (let i = 0; i < 200; i++) {
		const [poor, good] = [0, 1].map((jmp) => goesUp({ ...him, jmp }, i * 977));
		assert.strictEqual(poor === undefined, good === undefined);
		if (poor && good) {
			assert(good.peak > 1.5 * poor.peak);
			n++;
		}
	}
	assert(n > 50);
});
