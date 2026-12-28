import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W, rimX } from "./geometry.ts";
import {
	GLASS_TRIES,
	type GlassMan,
	type GlassShot,
	glassGoes,
	glassPairs,
} from "./glassGoes.ts";

type Pt = { x: number; y: number };
const H = { x: rimX(0), y: COURT_H / 2 };
const out = H.x > COURT_W / 2 ? -1 : 1;
// (A three from the left wing, the rest spread round it: so far out from the end
// line, and so far over from the rim.)
const spots: Pt[] = [
	[21, 14],
	[25, -8],
	[2, 21],
	[2, -21],
	[8, -6],
].map(([x, y]) => ({ x: H.x + out * x!, y: H.y + y! }));
const five = (going: Pt = { x: 0, y: 0 }): GlassMan[] => [
	...spots.map((p, pid) => ({
		pid,
		ours: true,
		p,
		v: pid === 1 ? going : { x: 0, y: 0 },
	})),
	...spots.map((p, i) => ({
		pid: 10 + i,
		ours: false,
		p: { x: p.x + (H.x - p.x) * 0.25, y: p.y + (H.y - p.y) * 0.25 },
		v: { x: 0, y: 0 },
	})),
];
const shot = (had?: GlassShot["had"], made = false): GlassShot => ({
	rim: H,
	at: spots[0]!,
	from: 0,
	R: 0,
	A: 1200,
	made,
	had,
});
const draws = Array.from({ length: GLASS_TRIES }, (_, i) => [
	(i + 0.5) / GLASS_TRIES,
	[((i * 0.37) % 1) + 1e-3, ((i * 0.61) % 1) + 1e-3, ((i * 0.83) % 1) + 1e-3],
]) as [number, [number, number, number]][];
const ways = (men: GlassMan[], pid: number, s: GlassShot, reb?: number) => {
	const me = men.find((m) => m.pid === pid)!;
	const his = men.find((m) => m.pid === glassPairs(men).get(pid))!;
	return draws.map(([u, own]) =>
		glassGoes(
			s,
			men,
			me,
			me.ours ? 0 : 1,
			0,
			{ at: his, goes: () => his.p },
			u,
			own,
			reb,
		),
	);
};
const mean = (xs: number[]) => xs.reduce((a, x) => a + x, 0) / xs.length;
const far = (q: Pt) => Math.hypot(q.x - H.x, q.y - H.y);

describe("3D game: after a shot, as NBA men went", () => {
	test("on from exactly as he goes, and a man on the run keeps most of it", () => {
		// (Up top and on his way back, or in: NBA men at 7 ft/s and more had .95 of
		// it 0.2 s on, .75-.8 half a second on.)
		for (const v of [
			{ x: out * 9, y: 0 },
			{ x: -out * 9, y: 2 },
			{ x: 0, y: -9 },
		]) {
			const men = five(v);
			const kept: number[] = [];
			for (const way of ways(men, 1, shot({ t: 2000, ours: false, pid: 13 }))) {
				assert.deepEqual(way(0), men[1]!.p);
				const q = way(10);
				assert.closeTo((q.x - men[1]!.p.x) / 0.01, v.x, 0.5);
				assert.closeTo((q.y - men[1]!.p.y) / 0.01, v.y, 0.5);
				const [a, b] = [way(180), way(220)];
				const s = Math.hypot(v.x, v.y);
				kept.push(
					(((b.x - a.x) / 0.04) * v.x + ((b.y - a.y) / 0.04) * v.y) / (s * s),
				);
			}
			assert.isAbove(mean(kept), 0.85);
		}
	});

	test("at a man's pace the whole way, on the floor, in one go", () => {
		for (const s of [
			shot({ t: 1900, ours: true, pid: 3 }),
			shot({ t: 2600, ours: false, pid: 13 }),
			shot(undefined, true),
		]) {
			for (const m of five({ x: -out * 14, y: 6 })) {
				if (m.pid === 0) {
					continue;
				}
				for (const way of ways(five({ x: -out * 14, y: 6 }), m.pid, s)) {
					for (let t = 0; t < 4500; t += 50) {
						const [a, b, c] = [way(t), way(t + 50), way(t + 100)];
						assert.isBelow(Math.hypot(b.x - a.x, b.y - a.y) / 0.05, 24);
						assert.isBelow(
							Math.hypot(c.x - 2 * b.x + a.x, c.y - 2 * b.y + a.y) / 0.0025,
							60,
						);
						assert.isTrue(b.x >= 1 && b.x <= COURT_W - 1);
						assert.isTrue(b.y >= 1 && b.y <= COURT_H - 1);
					}
				}
			}
		}
	});

	test("theirs collapse on the rim; the shooter's far men go back once it is theirs, and stay for one that is not", () => {
		const men = five();
		const s = shot({ t: 2000, ours: false, pid: 13 });
		// (On their men in the corners and by the rim, half a second after it gets
		// there: nearer in than they stood.)
		for (const pid of [12, 13, 14]) {
			const me = men.find((m) => m.pid === pid)!;
			assert.isBelow(
				mean(ways(men, pid, s).map((w) => far(w(1700)))),
				far(me.p) - (pid === 14 ? 0 : 2),
			);
		}
		// (NBA men up top, 2 s after it left the hand: 8.1 ft up the floor when it is
		// theirs, 6.2 when it is their own - 1.1 of that for who has it, the rest for
		// how they were going.)
		const up = (had: GlassShot["had"]) =>
			mean(
				[-12, -6, 0, 6].flatMap((y) =>
					[0, 4, 8].flatMap((v) => {
						const ten = five({ x: out * v, y: 0 }).map((m) =>
							m.pid === 1 ? { ...m, p: { x: H.x + out * 25, y: H.y + y } } : m,
						);
						return ways(ten, 1, shot(had)).map(
							(w) => (w(2000).x - H.x) * out - 25,
						);
					}),
				),
			);
		const gap =
			up({ t: 1800, ours: false, pid: 13 }) -
			up({ t: 1800, ours: true, pid: 3 });
		assert(gap > 0.5 && gap < 2.5, `${gap} ft farther back once it is theirs`);
	});

	test("the first of his draws the nearest in, and a better rebounder nearer in than a poor one", () => {
		const men = five();
		const s = shot({ t: 2200, ours: false, pid: 13 });
		const me = men[4]!;
		const his = men[9]!;
		const at = (u: number, reb?: number) =>
			mean(
				draws.map(([, own]) =>
					far(
						glassGoes(
							s,
							men,
							me,
							0,
							0,
							{ at: his, goes: () => his.p },
							u,
							own,
							reb,
						)(1500),
					),
				),
			);
		assert.isBelow(at(0.1), at(0.5));
		assert.isBelow(at(0.5), at(0.9));
		const over = (reb: number) =>
			mean(draws.map(([u]) => at(Math.min(0.99, u + 0.03), reb)));
		assert.isBelow(over(1), over(0));
	});

	test("on his way before it leaves the hand: a man stood up top a second before, off back by then", () => {
		// (NBA men stood out there then: .4 ft/s up the floor as it goes, 1.3 half a
		// second after.)
		const men = five();
		const all = ways(men, 1, {
			...shot({ t: 1900, ours: false, pid: 13 }),
			from: -1000,
		});
		const back = (t: number) =>
			mean(all.map((w) => ((w(t + 50).x - w(t - 50).x) / 0.1) * out));
		assert.isAbove(back(0), 0.2);
		assert.isAbove(back(500), 0.8);
		for (const w of all) {
			assert.deepEqual(w(-1000), men[1]!.p);
		}
	});

	test("left and right, one end and the other, all the same", () => {
		const men = five({ x: out * 6, y: 4 });
		const s = shot({ t: 2100, ours: false, pid: 13 });
		const flip = (p: Pt): Pt => ({ x: COURT_W - p.x, y: COURT_H - p.y });
		const back = men.map((m) => ({
			...m,
			p: flip(m.p),
			v: { x: -m.v.x, y: -m.v.y },
		}));
		const there: GlassShot = { ...s, rim: flip(s.rim), at: flip(s.at) };
		for (const pid of [1, 11, 14]) {
			const a = ways(men, pid, s);
			const [u, own] = draws[2]!;
			const his = back.find((m) => m.pid === glassPairs(back).get(pid))!;
			const b = glassGoes(
				there,
				back,
				back.find((m) => m.pid === pid)!,
				pid < 10 ? 0 : 1,
				0,
				{ at: his, goes: () => his.p },
				u,
				own,
				undefined,
			);
			for (const t of [300, 1200, 2400]) {
				const q = flip(b(t));
				assert.closeTo(q.x, a[2]!(t).x, 1e-6);
				assert.closeTo(q.y, a[2]!(t).y, 1e-6);
			}
		}
	});

	test("matched up nearest one another in all, not each to the nearest", () => {
		const man = (pid: number, ours: boolean, x: number): GlassMan => ({
			pid,
			ours,
			p: { x, y: 25 },
			v: { x: 0, y: 0 },
		});
		const pairs = glassPairs([
			man(1, true, 10),
			man(2, true, 13),
			man(3, false, 12),
			man(4, false, 20),
		]);
		assert.strictEqual(pairs.get(1), 3);
		assert.strictEqual(pairs.get(2), 4);
		assert.strictEqual(pairs.get(4), 2);
	});

	test("the one who gets the rebound goes in for it, and two of a side don't go to one spot", () => {
		const s = (pid: number) => shot({ t: 2100, ours: false, pid });
		const at = (men: GlassMan[], pid: number, by: number) =>
			mean(ways(men, pid, s(by)).map((way) => far(way(1500))));
		for (const pid of [11, 12, 13]) {
			assert.isBelow(at(five(), pid, pid), at(five(), pid, 14));
		}
		// (The same man with a mate right beside him, or nobody: farther from where
		// that one stands with him there.)
		const men = five();
		const beside = { x: men[1]!.p.x, y: men[1]!.p.y + 4 };
		const crowded = men.map((m) => (m.pid === 4 ? { ...m, p: beside } : m));
		const off = (ten: GlassMan[]) =>
			mean(
				ways(ten, 1, s(13)).map((way) => {
					const q = way(1500);
					return Math.hypot(q.x - beside.x, q.y - beside.y);
				}),
			);
		assert.isAbove(off(crowded), off(men));
	});
});
