import { assert, describe, test } from "vitest";
import { outFrom, torsoShape } from "./bodyShape.ts";
import { holdOn } from "./embrace.ts";
import { bodyPoint, type PlayerState, poseOf } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { acrossFrom, standsFor } from "./mingle.ts";
import {
	type AnimName,
	type Body,
	bodyOf,
	EMBRACE,
	HUG_APART,
	HUG_SIDE,
	poseAt,
	skeleton,
} from "./poses.ts";

const SIZES: Record<number, [number, number]> = {
	1: [80, 215],
	2: [65, 140],
	3: [74, 215],
	4: [88, 260],
};
const bodies = new Map<number, Body>(
	Object.entries(SIZES).map(([pid, [h, w]]) => [Number(pid), bodyOf(h, w)]),
);
const bodyFor = (pid: number) => bodies.get(pid)!;
const at = (
	pid: number,
	x: number,
	y: number,
	yaw: number,
	anim: AnimName,
	phase: number,
): PlayerState => ({
	pid,
	team: 1,
	shown: true,
	x,
	y,
	z: 0,
	yaw,
	anim,
	phase,
	moving: false,
});
const bones = (st: PlayerState) => skeleton(bodyFor(st.pid), poseOf(st));
const pair = (a: number, b: number, phase: number) => {
	const man = b !== 2;
	return holdOn(
		[
			at(a, 0, 0, 0, man ? "embraceMan" : "embrace", phase),
			at(
				b,
				man ? EMBRACE.manApart : EMBRACE.apart,
				man ? -EMBRACE.manSide : 0,
				Math.PI,
				man ? "embraceManUp" : "embraceUp",
				phase,
			),
		],
		bodyFor,
	);
};
// How far off the other's body as drawn a man's hands are, over how thick
// he is (1 on him, under it in him).
const handsOn = (me: PlayerState, him: PlayerState) => {
	const k = bones(him);
	const flat = (l: typeof k.pelvis, r: typeof k.pelvis): [number, number] => {
		const L = bodyPoint(him, l);
		const R = bodyPoint(him, r);
		const n = Math.hypot(L.x - R.x, L.y - R.y);
		return [(L.x - R.x) / n, (L.y - R.y) / n];
	};
	const T = torsoShape(
		bodyPoint(him, k.pelvis),
		bodyPoint(him, k.chest),
		flat(k.legL.root, k.legR.root),
		flat(k.armL.root, k.armR.root),
		{ x: 99, y: 99, z: 99 },
		bodyFor(him.pid),
		0.1,
	);
	const m = bones(me);
	return [m.armR, m.armL].map((arm) => {
		const p = bodyPoint(me, arm.end);
		return outFrom(T, p.x, p.y, p.z);
	});
};

describe("two people with hold of each other", () => {
	for (const [a, b] of [
		[1, 2],
		[1, 3],
		[4, 2],
		[4, 1],
	] as const) {
		test(`${SIZES[a]![0]} in and ${SIZES[b]![0]} in: chests together, hands on each other's back`, () => {
			const [p, q] = pair(a, b, 0.25) as [PlayerState, PlayerState];
			const P = bodyPoint(p, bones(p).chest);
			const Q = bodyPoint(q, bones(q).chest);
			const touch = (bodyFor(a).depth + bodyFor(b).depth) / 2;
			const n = Math.hypot(q.x - p.x, q.y - p.y);
			const gap = ((Q.x - P.x) * (q.x - p.x) + (Q.y - P.y) * (q.y - p.y)) / n;
			assert.closeTo(gap, touch, 0.15);
			for (const off of [...handsOn(p, q), ...handsOn(q, p)]) {
				// (1 is .1 ft off his skin, so .8 is on it.)
				assert.isAbove(off, 0.8);
				assert.isBelow(off, 1.35);
			}
		});
	}
	test("let go of smoothly: nobody's hand jumps from one frame to the next", () => {
		for (const [a, b] of [
			[1, 2],
			[1, 3],
		] as const) {
			let was: ReturnType<typeof bones>[] | undefined;
			for (let ph = 0; ph <= 1; ph += 1 / 228) {
				const now = pair(a, b, Math.min(1, ph)).map(bones);
				for (const [i, k] of now.entries()) {
					for (const arm of ["armR", "armL"] as const) {
						const w = was?.[i]?.[arm].end;
						const e = k[arm].end;
						if (w) {
							assert.isBelow(
								Math.hypot(e.f - w.f, e.s - w.s, e.u - w.u),
								0.25,
								`${i} ${arm} at ${ph}`,
							);
						}
					}
				}
				was = now;
			}
		}
	});
	test("a handshake: hand in hand", () => {
		const [p, q] = holdOn(
			[
				at(1, 0, 0, 0, "shakeHeld", 0),
				at(3, 2.35, -0.35, Math.PI, "shakeHeld", 0),
			],
			bodyFor,
		) as [PlayerState, PlayerState];
		const A = bodyPoint(p, bones(p).armR.end);
		const B = bodyPoint(q, bones(q).armR.end);
		assert.isBelow(Math.hypot(A.x - B.x, A.y - B.y, A.z - B.z), 0.62);
	});
	test("a hand on the shoulder of the one beside her - him she is turned to, not the one on her other side - and nothing jumps on the way there and back", () => {
		let was: ReturnType<typeof bones> | undefined;
		for (let ph = 0; ph <= 1; ph += 1 / 240) {
			const all = [
				{ ...at(3, 0, 0, 0, "sitComfort", ph), look: 40 },
				at(1, 0.6, 2.6, -0.4, "tableSit", 0),
				at(2, 0.6, -2.6, 0.4, "tableSit", 0),
			];
			const [me, him] = holdOn(all, bodyFor) as [PlayerState, PlayerState];
			const k = bones(me);
			if (Math.abs(ph - 0.5) < 1e-3) {
				const S = bodyPoint(him, bones(him).armL.root);
				const near = [k.armR, k.armL].map((arm) => {
					const p = bodyPoint(me, arm.end);
					return Math.hypot(p.x - S.x, p.y - S.y, p.z - S.z);
				});
				assert.isBelow(Math.min(...near), 0.6);
			}
			for (const arm of ["armR", "armL"] as const) {
				const e = k[arm].end;
				const w = was?.[arm].end;
				if (w) {
					assert.isBelow(
						Math.hypot(e.f - w.f, e.s - w.s, e.u - w.u),
						0.2,
						`${arm} at ${ph}`,
					);
				}
			}
			was = k;
		}
	});
	test("on the phone: at his ear, whichever hand it is in", () => {
		for (const mirror of [false, true]) {
			const [me] = holdOn(
				[
					{
						...at(1, 0, 0, 0, "sitCall", 0.5),
						...(mirror ? { mirror: true as const } : {}),
					},
				],
				bodyFor,
			) as [PlayerState];
			const k = bones(me);
			const { tip } = mirror ? k.armL : k.armR;
			const R = bodyFor(1).headR;
			const side = (mirror ? 1 : -1) * R;
			assert.isBelow(
				Math.hypot(
					tip!.f - k.head.f,
					tip!.s - (k.head.s + side),
					tip!.u - k.head.u,
				),
				0.55,
			);
		}
	});
	test("an arm round behind the man beside him for a picture: his hand flat on his back, the arm on that side", () => {
		for (const [a, b] of [
			[1, 4],
			[3, 1],
			[2, 1],
		] as const) {
			for (const side of [1, -1]) {
				// (Both facing down the floor, one either side of the other.)
				const [me, him] = holdOn(
					[
						at(a, 0, 0, Math.PI / 2, "photoArm", 0.3),
						at(b, 2.2 * side, 0.3, Math.PI / 2, "easy", 0.3),
					],
					bodyFor,
				) as [PlayerState, PlayerState];
				const hold = me.hold!;
				const arm = hold.L ? "armL" : "armR";
				assert.notStrictEqual(!!hold.L, !!hold.R);
				const other = arm === "armL" ? "armR" : "armL";
				const root = bodyPoint(me, bones(me)[arm].root);
				assert.isAbove(
					root.x * side,
					bodyPoint(me, bones(me)[other].root).x * side,
				);
				const hand = bodyPoint(me, bones(me)[arm].tip!);
				const chest = bodyPoint(him, bones(him).chest);
				const what = `${a} behind ${b}, ${side}`;
				// (Behind him, by the middle of it.)
				assert.isBelow(hand.y, chest.y, what);
				assert.isAbove(hand.y, chest.y - 1, what);
				assert.isBelow(Math.abs(hand.x - chest.x), 0.75, what);
			}
		}
	});

	test("nobody else is touched", () => {
		const all = [
			at(1, 0, 0, 0, "embrace", 0.3),
			at(2, 9, 0, Math.PI, "embraceUp", 0.3),
			at(3, 1, 1, 0, "easy", 0.3),
		];
		assert.strictEqual(holdOn(all, bodyFor), all);
	});
});

// Somebody at work on somebody else: his hands on the part of him the scene
// says, whoever the two of them are.
describe("a man looked after", () => {
	const SEAT = 2.6;
	const spotOf = (him: PlayerState, part: "ankleL" | "shoulders") => {
		const k = bones(him);
		return part === "ankleL"
			? bodyPoint(him, k.legL.end)
			: bodyPoint(him, k.chest);
	};
	const tending = (
		trainer: number,
		player: number,
		part: "ankleL" | "shoulders",
		phase: number,
		w = 1,
	) => {
		const him = {
			...at(player, 0, 0, 0, part === "ankleL" ? "legsOut" : "sitListen", 0),
			z: part === "ankleL" ? SEAT : 0,
		};
		const on = spotOf(him, part);
		// (By his ankle on his left; behind his shoulders.)
		const me =
			part === "ankleL"
				? at(trainer, on.x, on.y - 1.7, Math.PI / 2, "tend", 0)
				: at(trainer, on.x - 1.35, on.y, 0, "tend", 0);
		return holdOn(
			[him, { ...me, tends: { pid: player, part, how: "work", w, phase } }],
			bodyFor,
		) as [PlayerState, PlayerState];
	};
	for (const [trainer, player] of [
		[1, 3],
		[3, 4],
		[2, 1],
	] as const) {
		test(`${SIZES[trainer]![0]} in on ${SIZES[player]![0]} in: both hands on his ankle, on his shoulders`, () => {
			for (const phase of [0, 0.25, 0.5, 0.75]) {
				for (const [part, most] of [
					["ankleL", 0.75],
					["shoulders", 1.1],
				] as const) {
					const [him, me] = tending(trainer, player, part, phase);
					const spot = spotOf(him, part);
					for (const arm of [bones(me).armR, bones(me).armL]) {
						const hand = bodyPoint(me, arm.end);
						assert.isBelow(
							Math.hypot(hand.x - spot.x, hand.y - spot.y, hand.z - spot.z),
							most,
							`${part} at ${phase}`,
						);
					}
				}
			}
		});
	}
	test("the man himself is not moved by it", () => {
		const [him] = tending(1, 3, "ankleL", 0.3);
		assert.isUndefined(him.hold);
	});
	test("his hands come to it smoothly", () => {
		let was: ReturnType<typeof bones>["chest"][] | undefined;
		for (let w = 0; w <= 1.0001; w += 0.05) {
			const [, me] = tending(1, 3, "ankleL", 0.3, Math.min(1, w));
			const k = bones(me);
			const now = [k.armR.end, k.armL.end];
			for (const [i, e] of now.entries()) {
				const o = was?.[i];
				if (o && w > 0.06) {
					assert.isBelow(
						Math.hypot(e.f - o.f, e.s - o.s, e.u - o.u),
						0.45,
						`${i} at ${w}`,
					);
				}
			}
			was = now;
		}
	});
});

describe("two men dapping each other up", () => {
	// (As far apart as the director has them: see DAP_APART.)
	const dapped = (
		a: number,
		b: number,
		anim: "dap" | "dapPat" | "dapHug",
		phase: number,
	) => {
		const arm = skeleton(bodyOf(), poseAt("dap", 0.5)).armR.end;
		const hug = anim === "dapHug";
		return holdOn(
			[
				at(a, 0, 0, 0, anim, phase),
				at(
					b,
					hug ? HUG_APART : 2 * arm.f,
					hug ? HUG_SIDE : -2 * arm.s,
					Math.PI,
					anim,
					phase,
				),
			],
			bodyFor,
		) as [PlayerState, PlayerState];
	};
	const MEN = [
		[1, 3],
		[4, 3],
		[3, 4],
	] as const;
	test("a dap: hand in hand between them, in nobody's face", () => {
		for (const [a, b] of MEN) {
			for (const anim of ["dap", "dapPat"] as const) {
				const two = dapped(a, b, anim, 0.5);
				const [P, Q] = two.map((st) => {
					const { end, tip } = bones(st).armR;
					const [p, q] = [end, tip ?? end].map((v) => bodyPoint(st, v));
					return {
						x: (p!.x + q!.x) / 2,
						y: (p!.y + q!.y) / 2,
						z: (p!.z + q!.z) / 2,
					};
				}) as [Pt3, Pt3];
				assert.isBelow(Math.hypot(P.x - Q.x, P.y - Q.y, P.z - Q.z), 0.3);
				for (const st of two) {
					const h = bodyPoint(st, bones(st).head);
					const { headR } = bodyFor(st.pid);
					assert.isBelow(P.z, h.z - 1.5 * headR);
				}
			}
		}
	});
	test("pulled into a hug: his arm round the other's back, not through him", () => {
		for (const [a, b] of MEN) {
			for (const phase of [0.35, 0.5, 0.7]) {
				const [p, q] = dapped(a, b, "dapHug", phase);
				for (const [me, him] of [
					[p, q],
					[q, p],
				] as const) {
					const off = handsOn(me, him)[1]!;
					assert.isAbove(off, 0.8, `${phase}`);
					assert.isBelow(off, 1.9, `${phase}`);
				}
			}
		}
	});
	test("dapped up and let go of smoothly", () => {
		for (const [a, b] of MEN) {
			for (const [anim, ms] of [
				["dap", 800],
				["dapPat", 800],
				["dapHug", 1700],
			] as const) {
				let was: ReturnType<typeof bones>[] | undefined;
				for (let t = 0; t <= ms; t += 1000 / 60) {
					const now = dapped(a, b, anim, t / ms).map(bones);
					for (const [i, k] of now.entries()) {
						for (const arm of ["armR", "armL"] as const) {
							for (const at of ["mid", "end"] as const) {
								const w = was?.[i]?.[arm][at];
								const e = k[arm][at];
								if (w) {
									assert.isBelow(
										Math.hypot(e.f - w.f, e.s - w.s, e.u - w.u),
										0.42,
										`${anim} ${a} ${b} ${i} ${arm} ${at} at ${t}`,
									);
								}
							}
						}
					}
					was = now;
				}
			}
		}
	});
});

describe("two men slapping hands", () => {
	const MEN = [
		[73, 73],
		[79, 79],
		[86, 73],
		[74, 84],
		[86, 86],
	] as const;
	const palm = (st: PlayerState, b: Body) => {
		const { end, tip } = skeleton(b, poseOf(st)).armR;
		const [p, q] = [end, tip ?? end].map((v) => bodyPoint(st, v));
		return {
			x: (p!.x + q!.x) / 2,
			y: (p!.y + q!.y) / 2,
			z: (p!.z + q!.z) / 2,
		};
	};
	test("palm to palm, whatever the two men's sizes", () => {
		for (const [ha, hb] of MEN) {
			const a = bodyOf(ha);
			const b = bodyOf(hb);
			for (const anim of ["lowFive", "highFive"] as const) {
				const Q = acrossFrom(
					{ x: 0, y: 0 },
					{ x: 1, y: 0 },
					standsFor(anim, a, b),
				);
				const two = holdOn(
					[at(1, 0, 0, 0, anim, 0.5), at(2, Q.x, Q.y, Math.PI, anim, 0.5)],
					(pid) => (pid === 1 ? a : b),
				);
				const A = palm(two[0]!, a);
				const B = palm(two[1]!, b);
				assert.isBelow(
					Math.hypot(A.x - B.x, A.y - B.y, A.z - B.z),
					0.2,
					`${anim} ${ha} ${hb}`,
				);
				// (Not chest to chest for it.)
				assert.isAbove(Q.x, 1.9, `${anim} ${ha} ${hb}`);
			}
		}
	});
});
