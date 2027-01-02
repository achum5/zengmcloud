import { assert, describe, test } from "vitest";
import { howHeFalls } from "./balance.ts";
import { losesHisFeet } from "./beaten.ts";
import type { BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import { evalPlayer, floorSpotOf, poseOf, withBody } from "./evaluate.ts";
import { bodyOf, skeleton } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { compile } from "./testGame.ts";

// A man brings it across at `pace` and cuts back the other way at CUT_AT,
// gone by the time he lets it go from out on the left; the man on him goes
// with him the first way, and is that much later turning round.
const CUT_AT = 2000;
const SHOT = 3300;
const HANDLER = 1;
const GUARD = 2;
type Pt = { x: number; y: number };
const base = compile("a", 4).tl;

const runs = (way: (t: number) => Pt): Move[] => {
	const moves: Move[] = [];
	const pace = (t: number) => {
		const a = way(t - 5);
		const b = way(t + 5);
		return Math.hypot(b.x - a.x, b.y - a.y) * 100;
	};
	for (let t = 0; t < 12000; t += 100) {
		moves.push({
			t0: t,
			t1: t + 100,
			from: way(t),
			to: way(t + 100),
			anim: "run",
			v0: pace(t),
			v1: pace(t + 100),
			steady: true,
		});
	}
	return moves;
};
const man = (pid: number, team: 0 | 1, moves: Move[]): Track => ({
	pid,
	team,
	start: moves[0]!.from,
	moves,
	acts: [],
	arms: [],
	faces: [[0, 1]],
	looks: [],
	shown: [[0, true]],
});
// (There and back: at `pace` till `turn`, over `over` ms round to as fast
// back, slowing to a stand.)
const across = (x: number, pace: number, turn: number, over: number) => {
	const y: number[] = [18];
	for (let t = 0; t < 12200; t += 5) {
		const u = Math.min(1, Math.max(0, (t - turn) / over));
		const v = t > turn + 1500 ? 0 : pace * (1 - 2 * u);
		y.push(y.at(-1)! + (v * 5) / 1000);
	}
	return (t: number): Pt => ({
		x,
		y: y[Math.max(0, Math.round(t / 5))]! - (pace * turn) / 1000 + 14,
	});
};
const play = (
	pace: number,
	{ made = true, late = 500 }: { made?: boolean; late?: number } = {},
): CourtTimeline => {
	const h = man(HANDLER, 0, runs(across(60, pace, CUT_AT, 200)));
	const g = man(GUARD, 1, runs(across(63.5, pace, CUT_AT + late, 700)));
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: HANDLER, style: "dribble", hand: "R" },
		{ kind: "hold", t0: SHOT - 300, pid: HANDLER, style: "hold" },
		{
			kind: "fly",
			t0: SHOT,
			t1: SHOT + 900,
			from: { pid: HANDLER },
			to: { x: 88.75, y: 25, z: 10 },
		},
		{ kind: "rest", t0: SHOT + 900, at: { x: 88.75, y: 25, z: 0.4 } },
	];
	return {
		...base,
		tracks: new Map([
			[HANDLER, h],
			[GUARD, g],
		]),
		ball,
		fx: made ? [{ kind: "swish", t: SHOT + 900 }] : [],
		cuts: [],
		clips: undefined,
		end: 12000,
	};
};
const rated =
	(guard: number, handle = 0.5) =>
	(pid: number, _keys: RatingKey[]) =>
		pid === GUARD ? guard : handle;
const down = (tl: CourtTimeline) =>
	tl.tracks.get(GUARD)!.acts.find((a) => a.anim === "offFeet");
const wayOf = (tl: CourtTimeline, pid: number, t0 = 0) =>
	Array.from({ length: Math.floor((11500 - t0) / 50) }, (_, k) => {
		const p = floorSpotOf(tl.tracks.get(pid)!, t0 + k * 50)!;
		return [p.x, p.y];
	});

describe("3D: beaten off the dribble, he loses his feet", () => {
	test("cut back on at a run, he does; at a jog, he keeps them", () => {
		const hard = play(13);
		losesHisFeet(hard, rated(0.5));
		assert.isDefined(down(hard));
		const easy = play(5);
		losesHisFeet(easy, rated(0.5));
		assert.isUndefined(down(easy));
	});

	test("a slow man on a great handler, sooner than a quick one on a poor one", () => {
		const first = (level: ReturnType<typeof rated>) => {
			for (let pace = 5; pace < 16; pace += 0.25) {
				const tl = play(pace);
				losesHisFeet(tl, level);
				if (down(tl)) {
					return pace;
				}
			}
			return Infinity;
		};
		assert.isBelow(first(rated(0, 1)) + 1, first(rated(1, 0)));
	});

	test("only on a play that paid off", () => {
		const tl = play(13, { made: false });
		losesHisFeet(tl, rated(0.5));
		assert.isUndefined(down(tl));
	});

	test("not with something of the game's for him to do", () => {
		const tl = play(13);
		tl.tracks
			.get(GUARD)!
			.acts.push({ t0: SHOT - 200, t1: SHOT + 400, anim: "hack" });
		losesHisFeet(tl, rated(0.5));
		assert.isUndefined(down(tl));
	});

	test("nothing else is touched, and he is back in the play after", () => {
		const was = play(13);
		const tl = play(13);
		losesHisFeet(tl, rated(0.5));
		assert.deepEqual(tl.ball, was.ball);
		assert.deepEqual(tl.fx, was.fx);
		assert.deepEqual(wayOf(tl, HANDLER), wayOf(was, HANDLER));
		const g = tl.tracks.get(GUARD)!;
		const gone = wayOf(tl, GUARD).map(([x, y], i) => {
			const [x0, y0] = wayOf(was, GUARD)[i]!;
			return Math.hypot(x! - x0!, y! - y0!);
		});
		assert.isAbove(Math.max(...gone), 1);
		assert.isBelow(gone.at(-1)!, 0.05);
		// (Every run on from the one before, none faster than a man runs.)
		for (const [i, m] of g.moves.entries()) {
			const p = g.moves[i - 1];
			if (p) {
				assert.isAtMost(p.t1, m.t0 + 1e-6);
				assert.isBelow(Math.hypot(m.from.x - p.to.x, m.from.y - p.to.y), 0.02);
			}
			const v =
				(Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) * 1000) /
				(m.t1 - m.t0);
			assert.isBelow(v, 24, `${m.t0}`);
		}
	});

	test("the same each time", () => {
		const [a, b] = [play(13), play(13)];
		losesHisFeet(a, rated(0.5));
		losesHisFeet(b, rated(0.5));
		assert.deepEqual(a.tracks.get(GUARD), b.tracks.get(GUARD));
	});
});

describe("3D: a man down on the floor", () => {
	const body = bodyOf();
	const fallen = () => {
		const tl = play(13);
		const tr = tl.tracks.get(GUARD)!;
		// (Knocked straight back.)
		const { yaw } = evalPlayer(tl, GUARD, 2100);
		const lost = howHeFalls(tl, tr, 2100, {
			toward: { x: -Math.cos(yaw), y: -Math.sin(yaw) },
			bad: "down",
		})!;
		tr.acts = [lost.act];
		tr.moves = lost.way.slice(1).map((q, i) => ({
			t0: lost.way[i]!.t,
			t1: q.t,
			from: lost.way[i]!,
			to: q,
			anim: "walk" as const,
		}));
		const at = (t: number) => {
			const st = withBody(evalPlayer(tl, GUARD, t), body);
			const sk = skeleton(body, poseOf(st));
			const c = Math.cos(st.yaw);
			const s = Math.sin(st.yaw);
			return [
				sk.armR.end,
				sk.armL.end,
				sk.legR.end,
				sk.legL.end,
				sk.pelvis,
			].map((p) => ({
				x: st.x + p.f * c + p.s * s,
				y: st.y + p.f * s - p.s * c,
				u: p.u,
			}));
		};
		return { act: lost.act, at };
	};

	test("he goes down onto his seat, and nothing of him through the floor", () => {
		const { act, at } = fallen();
		let least = Infinity;
		for (let t = act.t0; t < act.t1; t += 20) {
			for (const p of at(t)) {
				assert.isAbove(p.u, 0, `${t - act.t0}`);
			}
			least = Math.min(least, at(t)[4]!.u);
		}
		assert.isBelow(least, 0.6);
		assert.isAbove(at(act.t1 - 20)[4]!.u, 2.2);
	});

	test("the hand he is propped on stays where it is", () => {
		const { act, at } = fallen();
		const hand = act.mirror ? 1 : 0;
		const from = at(act.t0 + 850)[hand]!;
		for (let t = act.t0 + 850; t < act.t0 + 1150; t += 25) {
			const p = at(t)[hand]!;
			assert.isBelow(p.u, 0.5);
			assert.isBelow(Math.hypot(p.x - from.x, p.y - from.y), 0.25);
		}
	});

	test("knocked back and still on his feet, his hips are never put where the filmed man's were", () => {
		const tl = play(14);
		const tr = tl.tracks.get(GUARD)!;
		const { yaw } = evalPlayer(tl, GUARD, 2100);
		const { act } = howHeFalls(tl, tr, 2100, {
			toward: { x: -Math.cos(yaw), y: -Math.sin(yaw) },
			bad: "reel",
		})!;
		assert.strictEqual(act.anim, "reel");
		tr.acts = [act];
		for (let t = act.t0 + 20; t < act.t1; t += 20) {
			const st = evalPlayer(tl, GUARD, t);
			assert.strictEqual(st.anim, "reel");
			assert.isUndefined(st.hipsAt, `${t - act.t0}`);
		}
	});
});
