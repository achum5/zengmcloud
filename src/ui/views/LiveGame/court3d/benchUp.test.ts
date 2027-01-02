import { assert, test } from "vitest";
import { chairsFor } from "./benchChairs.ts";
import { chairsOf } from "./benchRing.ts";
import {
	evalPlayer,
	type PlayerState,
	poseOf,
	shownAt,
	withBody,
} from "./evaluate.ts";
import { BENCH_SEATS, seatSpot, type Pt, type Side } from "./geometry.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { benchMoodAt, benchStates } from "./scene.ts";
import { compileStepped } from "./testGame.ts";

// UP OUT OF HIS CHAIR, A MAN IS CLEAR OF IT (Alex 2026-12-23: at the end of a
// game the bench stood inside of its chairs, their legs through the seats) -
// up for a play, for a close finish, for the horn, off to the table, back
// from the floor, round a huddle - and gets there and back with no jump.

// A chair's seat (see tools/court3d-arena/props.py chair): so far either side
// of its middle, its front edge so far ahead of where a man's hips are in it,
// how high the underneath and the top of it are (feet).
const SEAT = { half: 0.74, front: 0.82, from: 1.16, to: 1.45 };

const body = bodyOf(79, 215);
// How far into the seat of a chair a man's legs are, below the knee (feet).
const legsIn = (st: PlayerState, seat: Pt): number => {
	if (Math.abs(st.x - seat.x) > 2.5 || st.y - seat.y > 3) {
		return 0;
	}
	const sk = skeleton(body, poseOf(withBody(st, body)));
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	let most = 0;
	for (const { mid, end } of [sk.legR, sk.legL]) {
		for (let u = 0; u <= 1; u += 0.05) {
			const at = (k: "f" | "s" | "u") => mid[k] + (end[k] - mid[k]) * u;
			const z = st.z + at("u");
			const x = st.x + at("f") * c + at("s") * s;
			const y = st.y + at("f") * s - at("s") * c;
			if (z > SEAT.from && z < SEAT.to && y > seat.y - 0.7) {
				most = Math.max(
					most,
					Math.min(seat.y + SEAT.front - y, SEAT.half - Math.abs(x - seat.x)),
				);
			}
		}
	}
	return most;
};

test("up out of his chair, a man's legs are clear of it, and he never jumps", () => {
	const { tl, players } = compileStepped("bench up", 90);
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const none = new Set<number>();
	const spans: [number, number][] = [];
	const near = (list: number[], a: number, b: number, n: number) => {
		for (const t of list.slice(0, n)) {
			spans.push([t - a, t + b]);
		}
	};
	const ts = <T>(l: T[] | undefined, of: (x: T) => number) => (l ?? []).map(of);
	near(
		ts(
			tl.fx.filter((f) => f.kind === "roar"),
			(f) => f.t,
		),
		500,
		4000,
		8,
	);
	near(
		ts(tl.sitDowns, (s) => s.t),
		2500,
		4500,
		8,
	);
	near(
		ts(tl.checkIns, (c) => c.t0),
		1000,
		1500,
		8,
	);
	near(
		ts(tl.huddles, (h) => h.called),
		500,
		6000,
		3,
	);
	near(
		ts(tl.huddles, (h) => h.t1),
		1500,
		12_500,
		3,
	);
	const over = tl.beats.at(-1)!.actionStart;
	spans.push([over - 12_000, tl.end]);
	let stood = 0;
	const moods = new Set<string>();
	for (const [a, b] of spans) {
		let prev = new Map<number, PlayerState>();
		for (let t = Math.max(0, a); t < b; t += 1000 / 30) {
			const onFloor = new Set(
				roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
			);
			const f = { tl, roster, now: t, moment: { t } };
			const chairs = chairsFor(tl, roster, none);
			const men = [
				...benchStates(f, onFloor).map((x) => x.st),
				...[...onFloor].map((pid) => evalPlayer(tl, pid, t)),
			];
			for (const team of [0, 1] as const) {
				moods.add(benchMoodAt(tl, t, team).now);
			}
			const out = (tl.huddles ?? [])
				.filter((h) => t >= h.called && t < h.t1 + 12_000)
				.flatMap((h) => chairsOf(f, h, chairs, t).map((c) => c.from));
			const now = new Map<number, PlayerState>();
			for (const st of men) {
				now.set(st.pid, st);
				const say = `${st.pid} ${st.anim}<${st.from?.anim} ${st.from?.w.toFixed(2)} @${Math.round(t)} (${st.x.toFixed(2)}, ${st.y.toFixed(2)})`;
				const was = prev.get(st.pid);
				if (was && (was.y < -4 || st.y < -4)) {
					assert.isBelow(
						Math.hypot(was.x - st.x, was.y - st.y),
						0.75,
						`${say} from ${was.anim} (${was.x.toFixed(2)}, ${was.y.toFixed(2)})`,
					);
				}
				if (st.y > -4) {
					continue;
				}
				const seats = Array.from({ length: BENCH_SEATS }, (_, k) =>
					seatSpot(st.team as Side, k),
				).filter(
					(s) => !out.some((o) => o && Math.hypot(o.x - s.x, o.y - s.y) < 0.5),
				);
				for (const seat of seats) {
					assert.isBelow(legsIn(st, seat), 0.12, say);
				}
				stood++;
			}
			prev = now;
		}
	}
	assert.isAbove(stood, 1000);
	assert.includeMembers([...moods], ["sat", "stood"]);
}, 300_000);
