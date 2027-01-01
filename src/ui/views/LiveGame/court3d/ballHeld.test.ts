import { assert, describe, test } from "vitest";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import type { CourtTimeline } from "./director.ts";
import { BALL_R } from "./geometry.ts";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	gripped,
	holdOf,
	onRim,
	type PlayerState,
	poseOf,
	shownAt,
	whereIs,
	withBody,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { type Body, bodyOf, skeleton } from "./poses.ts";
import { compile, gidOf } from "./testGame.ts";

const body = bodyOf();
const gap = (a: Pt3, b: Pt3) => Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z);

// How far the ball is from the nearest palm there is, as they are drawn.
const fromHands = (b: Pt3, st0: PlayerState, bd: Body): number => {
	const st = withBody(st0, bd);
	const q = poseOf(st);
	const sk =
		st.holding || st.grip !== undefined
			? gripped(holdOf(st, bd, q).sk, st, bd, q)
			: onRim(skeleton(bd, q), st, bd);
	return Math.min(
		...[sk.armR, sk.armL].map(({ end, tip = end }) =>
			gap(
				b,
				bodyPoint(st, {
					f: (end.f + tip.f) / 2,
					s: (end.s + tip.s) / 2,
					u: (end.u + tip.u) / 2,
				}),
			),
		),
	);
};

// THE BALL IS ALWAYS SOMEWHERE REAL: in somebody's hands, or going as a ball
// goes. However the play has it - at the line, handed in, over a break, held
// out for a jump ball, the game over - it never hangs in the air with nobody
// having it, nor sets off by itself from where it lies.
describe("the ball with play stopped", () => {
	for (const seed of ["a", "b"]) {
		test(`in somebody's hands, or on the floor, wherever it stops (${seed})`, () => {
			const { tl } = compile(seed);
			const refs = crewFor(gidOf(seed), undefined, undefined).filter(
				(m) => m.role === "ref",
			);
			const at = (t: number) => {
				const crew = crewAt(tl, t, refs);
				const b = evalBall(tl, t, () => body);
				const off = crew.ballOff ?? { x: 0, y: 0, z: 0 };
				const ball = { x: b.x + off.x, y: b.y + off.y, z: b.z + off.z };
				let hands = Infinity;
				for (const pid of tl.tracks.keys()) {
					const p = whereIs(tl, pid, t);
					if (
						Math.hypot(p.x - ball.x, p.y - ball.y) < 6 &&
						shownAt(tl, pid, t)
					) {
						hands = Math.min(
							hands,
							fromHands(ball, evalPlayer(tl, pid, t), body),
						);
					}
				}
				crew.states.forEach((st, i) => {
					const m = refs[i]!;
					hands = Math.min(hands, fromHands(ball, st, bodyOf(m.hgt, m.weight)));
				});
				return { ball, hands };
			};
			const hangs: string[] = [];
			const goes: string[] = [];
			let stops = 0;
			let officials = 0;
			tl.ball.forEach((s: CourtTimeline["ball"][number], i) => {
				const next = tl.ball[i + 1];
				if (s.kind === "hold" || (s.kind === "fly" && "pid" in s.to)) {
					return;
				}
				// (Where it stops, till its next move.)
				const from = Math.max(0, "t1" in s ? s.t1 : s.t0) + 1;
				const to = (next?.t0 ?? tl.end) - 1;
				if (to - from < 30) {
					return;
				}
				stops += 1;
				officials += s.kind === "fly" ? 1 : 0;
				for (let t = from; t <= to; t += 60) {
					const { ball, hands } = at(t);
					if (ball.z > BALL_R + 0.12 && hands > 0.75) {
						hangs.push(`${Math.round(t)} ${hands.toFixed(1)} ft`);
						break;
					}
				}
				if (next?.kind === "fly" && at(to).hands > 0.75) {
					goes.push(`${Math.round(to)}`);
				}
			});
			assert.isAbove(stops, 40);
			assert.isAbove(officials, 25);
			assert.deepEqual(hangs, []);
			assert.deepEqual(goes, []);
		}, 300_000);
	}
});
