import { assert, describe, test } from "vitest";
import { N3 } from "./body.ts";
import { type Carries, carried, newCarriage } from "./carriage.ts";

// HOW HE CARRIES HIMSELF put right, one man the way a reader of film has him: bent over
// on bent knees, his feet wide apart and his elbows out.
const BENT = [
	[0.65, 0.55, 4.4],
	[0.65, -0.55, 4.4],
	[0.5, 1, 3.55],
	[0.5, -1, 3.55],
	[1.2, 0.9, 3],
	[1.2, -0.9, 3],
	[0, 0.28, 2.8],
	[0, -0.28, 2.8],
	[0.65, 0.6, 1.55],
	[0.65, -0.6, 1.55],
	[0, 0.75, 0.33],
	[0, -0.75, 0.33],
	[0.55, 0.9, 0.08],
	[0.55, -0.9, 0.08],
	[-0.13, 0.7, 0.16],
	[-0.13, -0.7, 0.16],
	[0.7, 0, 4.4],
	[0.95, 0, 4.85],
	[1.45, 0.85, 2.9],
	[1.45, -0.85, 2.9],
	[1.3, 0, 4.7],
];
const LEFT = [0, 2, 4];
const him = (says: Partial<Carries>) => {
	const X = new Float64Array(N3);
	const is = newCarriage();
	// (As long as it takes to be all the way into it.)
	for (let i = 0; i < 30; i++) {
		X.set(BENT.flat());
		carried(
			X,
			0,
			{
				vx: 0,
				vy: 0,
				guards: false,
				free: [1, 1],
				kept: 0,
				off: new Float64Array(6),
				all: 1,
				read: 1,
				...says,
			},
			[true, true],
			is,
		);
	}
	const p = (k: number) => [X[k * 3]!, X[k * 3 + 1]!, X[k * 3 + 2]!] as const;
	const [[sx, , sz], [ex, ey], wrist] = LEFT.map(p) as [
		ReturnType<typeof p>,
		ReturnType<typeof p>,
		ReturnType<typeof p>,
	];
	const hips = p(6)[2];
	return {
		lean: (Math.atan2(sx, sz - hips) * 180) / Math.PI,
		hips,
		feet: p(10)[1] - p(11)[1],
		out: ey - p(0)[1],
		ex,
		wrist,
	};
};
const WAS = { lean: 22, hips: 2.8, feet: 1.5, out: 0.45 };

describe("how he carries himself", () => {
	test("a man walking: up straight, on longer legs, his feet under him and his elbows in", () => {
		const is = him({ vx: 4 });
		assert.isBelow(is.lean, WAS.lean - 10);
		assert.isAbove(is.hips, WAS.hips + 0.1);
		assert.isBelow(is.feet, WAS.feet * 0.5);
		assert.isBelow(is.out, WAS.out - 0.2);
	});

	test("a man on the ball stays down in his stance, his feet where they are", () => {
		const is = him({ vx: 4, guards: true });
		assert.closeTo(is.feet, WAS.feet, 1e-6);
		assert.isBelow(is.hips, him({ vx: 4 }).hips);
	});

	test("a hand told where to be is there, however he is put right", () => {
		const [x, y, z] = BENT[4]!;
		// (A little up from where he had it: up straight, his arm gets there.)
		const off = Float64Array.of(0.2, 0, 0.4, 0, 0, 0);
		const { wrist } = him({ vx: 4, kept: 1, free: [0, 0], off });
		assert.closeTo(wrist[0], x! + 0.2, 0.01);
		assert.closeTo(wrist[1], y!, 0.01);
		assert.closeTo(wrist[2], z! + 0.4, 0.01);
		// (And one lower than that he goes for as far as his arm is long.)
		const low = him({ vx: 4, kept: 1, free: [0, 0] }).wrist;
		assert.isBelow(Math.hypot(low[0] - x!, low[1] - y!, low[2] - z!), 0.15);
	});

	test("next to the game's own man there is none of it", () => {
		const is = him({ vx: 4, all: 0, read: 0 });
		assert.closeTo(is.lean, Math.atan2(0.65, 1.6) * (180 / Math.PI), 1e-6);
		assert.closeTo(is.feet, WAS.feet, 1e-6);
		assert.closeTo(is.hips, WAS.hips, 1e-6);
	});

	test("one taught by men as they are goes as he was made, a hand told where to be there", () => {
		const [x, y, z] = BENT[4]!;
		const off = Float64Array.of(-0.2, 0, 0.3, 0, 0, 0);
		const is = him({ vx: 4, read: 0, kept: 1, free: [0, 0], off });
		assert.closeTo(is.lean, Math.atan2(0.65, 1.6) * (180 / Math.PI), 1e-6);
		assert.closeTo(is.feet, WAS.feet, 1e-6);
		assert.closeTo(is.hips, WAS.hips, 1e-6);
		assert.closeTo(is.wrist[0], x! - 0.2, 0.01);
		assert.closeTo(is.wrist[1], y!, 0.01);
		assert.closeTo(is.wrist[2], z! + 0.3, 0.01);
	});
});
