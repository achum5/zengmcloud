import { assert, test } from "vitest";
import { handWorld, shownAt, type PlayerState } from "./evaluate.ts";
import { benchMoodAt, benchStates } from "./scene.ts";
import { compileStepped } from "./testGame.ts";
import { bodyOf, type AnimName } from "./poses.ts";
import { BENCH_SAT, BENCH_WATCHING } from "./benchLife.ts";

// The bench as real benches are (Alex 2026-12-01, from his 1080p games):
// each man sat his own way watching, holding it a good while; some of them
// up out of their chairs for his team's big plays and the rest clapping,
// hardly a man moving for the other team's; and none of it popped from one
// thing to the next between two frames.

const benchAt = (
	tl: ReturnType<typeof compileStepped>["tl"],
	roster: { pid: number; team: 0 | 1 }[],
	t: number,
) => {
	const onFloor = new Set(
		roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
	);
	return new Map(
		benchStates({ tl, roster, now: t, moment: { t } }, onFloor).map((x) => [
			x.st.pid,
			x.st,
		]),
	);
};
const UPS: ReadonlySet<AnimName> = new Set([
	"benchUpArms",
	"benchUpPoint",
	"benchUpFist",
	"benchUpClap",
	"benchUpHead",
	"benchUpTowel",
	"benchUpThree",
	"benchUpSwat",
	"benchUpProtest",
	"benchUpFive",
]);
const REACTS: ReadonlySet<AnimName> = new Set([
	...UPS,
	"benchClap",
	"benchFist",
	"benchJolt",
	"benchThree",
	"benchPoint",
	"benchSwat",
]);

test("each man on the bench sits his own way, and keeps to it a while", () => {
	const { tl, players } = compileStepped("bench life", 160);
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const ways = new Map<AnimName, number>();
	const last = new Map<number, AnimName>();
	let changes = 0;
	let watched = 0;
	for (let t = 2000; t < tl.end; t += 1000) {
		const sat = (team: 0 | 1) =>
			benchMoodAt(tl, t, team, 2, false).now === "sat";
		for (const st of benchAt(tl, roster, t).values()) {
			if (!sat(st.team as 0 | 1) || !BENCH_WATCHING.has(st.anim)) {
				last.delete(st.pid);
				continue;
			}
			watched++;
			ways.set(st.anim, (ways.get(st.anim) ?? 0) + 1);
			const was = last.get(st.pid);
			if (was !== undefined && was !== st.anim) {
				changes++;
			}
			last.set(st.pid, st.anim);
		}
	}
	// (Most of them bent forward on their knees, but every way there.)
	assert.isAtLeast(ways.size, 7, [...ways.keys()].join());
	const most = Math.max(...ways.values());
	assert.isBelow(most / watched, 0.5);
	// (A man shifts every half a minute or so - or turns to talk.)
	const perMinute = changes / (watched / 60);
	assert.isAbove(perMinute, 0.5);
	assert.isBelow(perMinute, 5);
}, 120_000);

test("his team's big play gets some of the bench up and the rest clapping; theirs, hardly a man", () => {
	let plays = 0;
	let mine = 0;
	let up = 0;
	let theirs = 0;
	let men = 0;
	let others = 0;
	for (const seed of ["bench life", "bench big"]) {
		const { tl, players } = compileStepped(seed, 160);
		const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
		for (const f of tl.fx) {
			if (f.kind !== "roar" || f.team === undefined) {
				continue;
			}
			// (One play on its own, both benches sat for it.)
			if (
				tl.fx.some(
					(g) =>
						g !== f &&
						(g.kind === "roar" || g.kind === "block") &&
						Math.abs(g.t - f.t) < 5000,
				) ||
				([0, 1] as const).some(
					(team) =>
						benchMoodAt(tl, f.t - 500, team, 2, false).now !== "sat" ||
						benchMoodAt(tl, f.t + 4000, team, 2, false).now !== "sat",
				)
			) {
				continue;
			}
			plays++;
			const at = benchAt(tl, roster, f.t + 1100);
			for (const st of at.values()) {
				if (st.team === f.team) {
					men++;
					mine += REACTS.has(st.anim) ? 1 : 0;
					up += UPS.has(st.anim) ? 1 : 0;
				} else {
					others++;
					theirs +=
						BENCH_SAT.has(st.anim) && !BENCH_WATCHING.has(st.anim) ? 1 : 0;
				}
			}
			// All sat again a few seconds on.
			for (const st of benchAt(tl, roster, f.t + 4500).values()) {
				assert.isFalse(UPS.has(st.anim), `${seed} ${f.t}: ${st.pid}`);
			}
		}
	}
	// (How many, by the moment each comes in - see benchMoment.test.ts.)
	assert.isAtLeast(plays, 6);
	assert.isAbove(mine / men, 0.35);
	assert.isAbove(up / men, 0.05);
	assert.isBelow(up / men, 0.6);
	assert.isBelow(theirs / others, 0.3);
}, 240_000);

// Hands and head from frame to frame: shifting in his seat, up out of it,
// clapping, turned to talk - never a jump.
test("the bench never pops from one thing to the next", () => {
	const { tl, players } = compileStepped("bench life", 160);
	const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
	const body = bodyOf();
	const FRAME = 1000 / 30;
	const hands = (st: PlayerState) => [
		handWorld(st, body, "near"),
		handWorld(st, body, "far"),
	];
	// Round the big plays, through the dead balls, and a stretch of the game.
	const spans: [number, number][] = [];
	for (const f of tl.fx.filter((x) => x.kind === "roar").slice(0, 6)) {
		spans.push([f.t - 800, f.t + 4500]);
	}
	for (const [a, b] of (tl.calm ?? []).slice(4, 10)) {
		spans.push([a - 500, Math.min(b + 500, a + 9000)]);
	}
	spans.push([tl.end * 0.4, tl.end * 0.4 + 40_000]);
	let frames = 0;
	const seen = new Set<AnimName>();
	for (const [a, b] of spans) {
		let prev: Map<number, PlayerState> | undefined;
		for (let t = a; t < b; t += FRAME) {
			const now = benchAt(tl, roster, t);
			for (const [pid, st] of now) {
				seen.add(st.anim);
				const was = prev?.get(pid);
				// (Not on his way anywhere: in his place both frames.)
				if (
					!was ||
					Math.hypot(was.x - st.x, was.y - st.y) > 0.01 ||
					!(BENCH_SAT.has(st.anim) || UPS.has(st.anim) || st.anim === "cheer")
				) {
					continue;
				}
				const ha = hands(was);
				const hb = hands(st);
				for (const k of [0, 1]) {
					const d = Math.hypot(
						ha[k]!.x - hb[k]!.x,
						ha[k]!.y - hb[k]!.y,
						ha[k]!.z - hb[k]!.z,
					);
					assert.isBelow(
						d,
						0.127 * body.H,
						`${pid}'s hand @${Math.round(t)} ${was.anim}>${st.anim}`,
					);
				}
				// (Round to the man next to him from as far round the other way
				// as the ball can have him, over most of a second - as the
				// ball itself has him following it, a little quicker.)
				assert.isBelow(
					Math.abs((st.look ?? 0) - (was.look ?? 0)),
					20,
					`${pid}'s head @${Math.round(t)}`,
				);
				frames++;
			}
			prev = now;
		}
	}
	assert.isAbove(frames, 1000);
	// (And all of it seen on the way.)
	for (const a of [
		"benchClap",
		"benchTalk",
		"benchNod",
		"benchDrink",
	] as const) {
		assert.isTrue(seen.has(a), a);
	}
}, 240_000);
