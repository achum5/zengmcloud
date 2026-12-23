import { assert, describe, test } from "vitest";
import { AFTER_SHOT_TILL, afterShotWay, type CameOf } from "./afterShot.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";

const RIM = { x: COURT_W - 5.25, y: COURT_H / 2 };
const DOWN = 1000;
const STILL = { x: 0, y: 0 };
const DRAWS = Array.from({ length: 12 }, (_, i) => (i + 0.5) / 12);
// (Threes, from one side round to the other.)
const SPOTS: Pt[] = [-85, -60, -30, 0, 30, 60, 85].map((deg) => {
	const a = (deg * Math.PI) / 180;
	const y = RIM.y + 24 * Math.sin(a);
	return {
		x: RIM.x - 24 * Math.cos(a),
		y: Math.min(COURT_H - 1.5, Math.max(1.5, y)),
	};
});

const outBy = (o: CameOf, P: Pt, u: number, ms: number): number => {
	const q = afterShotWay(o, P, STILL, RIM, DOWN, u)(DOWN + ms);
	return (
		Math.hypot(q.x - RIM.x, q.y - RIM.y) - Math.hypot(P.x - RIM.x, P.y - RIM.y)
	);
};
const middle = (o: CameOf, ms: number, spots = SPOTS): number => {
	const all = spots.flatMap((P) => DRAWS.map((u) => outBy(o, P, u, ms)));
	return all.sort((a, b) => a - b)[Math.floor(all.length / 2)]!;
};

describe("after his shot", () => {
	test("he backs off as NBA shooters do", () => {
		for (const o of [0, 1, 2] as const) {
			const soon = middle(o, 900);
			assert(soon > 1.2 && soon < 4.2, `${o}: ${soon} ft at 0.9 s`);
			const later = middle(o, 1600);
			assert(later > soon + 0.5, `${o}: ${later} ft at 1.6 s`);
		}
		// (Off for the other end once it is in or theirs, not once it is his own
		// team's.)
		const top = SPOTS.slice(2, 5);
		const theirs = middle(2, 2500, top);
		const own = middle(1, 2500, top);
		assert(theirs > own + 2, `${theirs} ft, ${own} his own team's`);
	});

	test("on from as he came down, no jump and no snap", () => {
		for (const V of [STILL, { x: -4, y: 2 }, { x: 3, y: -5 }]) {
			for (const P of SPOTS) {
				for (const u of DRAWS) {
					const way = afterShotWay(2, P, V, RIM, DOWN, u);
					const a = way(DOWN);
					assert(Math.hypot(a.x - P.x, a.y - P.y) < 1e-6);
					const b = way(DOWN + 20);
					const off = Math.hypot(
						(b.x - a.x) / 0.02 - V.x,
						(b.y - a.y) / 0.02 - V.y,
					);
					assert(off < 3, `sets off ${off} ft/s otherwise than he came down`);
				}
			}
		}
	});

	test("he stays on the floor, a step over the sideline at most", () => {
		for (const o of [0, 1, 2] as const) {
			for (const P of SPOTS) {
				for (const u of DRAWS) {
					const way = afterShotWay(o, P, STILL, RIM, DOWN, u);
					for (let t = 0; t <= AFTER_SHOT_TILL; t += 100) {
						const q = way(DOWN + t);
						assert(q.x > 0 && q.x < COURT_W, `x ${q.x}`);
						assert(q.y > -1.6 && q.y < COURT_H + 1.6, `y ${q.y}`);
					}
				}
			}
		}
	});

	test("round a man stood behind him, if there is a way", () => {
		const P = SPOTS[3]!;
		const man = { x: P.x - 3, y: P.y };
		const nearest = (others: ((t: number) => Pt)[]) =>
			DRAWS.map((u) => {
				const way = afterShotWay(2, P, STILL, RIM, DOWN, u, others);
				let near = Infinity;
				for (let t = 150; t <= 900; t += 50) {
					const q = way(DOWN + t);
					near = Math.min(near, Math.hypot(q.x - man.x, q.y - man.y));
				}
				return near;
			}).filter((d) => d < 1.5).length;
		assert(nearest([() => man]) <= nearest([]));
	});

	test("the same way either end of the floor, and either side", () => {
		const P = SPOTS[1]!;
		const a = afterShotWay(0, P, { x: -2, y: 1 }, RIM, DOWN, 0.4)(DOWN + 1200);
		const flip = (p: Pt) => ({ x: COURT_W - p.x, y: COURT_H - p.y });
		const b = flip(
			afterShotWay(
				0,
				flip(P),
				{ x: 2, y: -1 },
				flip(RIM),
				DOWN,
				0.4,
			)(DOWN + 1200),
		);
		assert(Math.hypot(a.x - b.x, a.y - b.y) < 1e-6);
	});
});
