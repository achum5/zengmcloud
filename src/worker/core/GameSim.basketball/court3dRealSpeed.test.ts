import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	compileCourt,
	compileStaged,
	type CourtTimeline,
} from "../../../ui/views/LiveGame/court3d/director.ts";
import {
	buildClocks,
	gameClockAt,
} from "../../../ui/views/LiveGame/court3d/clock.ts";
import { evalPlayer } from "../../../ui/views/LiveGame/court3d/evaluate.ts";
import { fastAt } from "../../../ui/views/LiveGame/court3d/pictureSpeed.ts";
import { COURT_H, rimX } from "../../../ui/views/LiveGame/court3d/geometry.ts";
import { netsForTests } from "../../../ui/views/LiveGame/court3d/learned/forTests.ts";
import { setNets } from "../../../ui/views/LiveGame/court3d/learned/load.ts";
import {
	partsOf,
	type Staged,
} from "../../../ui/views/LiveGame/court3d/parts.ts";
import { simRealGame } from "./realGameForTests.ts";

// A game the real sim played, as the 3D court plays it: at real speed (not
// the lead-in to a play, run through fast), where the evaluator has each man
// every tenth of a second.
const STEP = 100;
const RUNS = new Set(["run", "jog", "sprint", "walk"]);
// A dart: this much quicker or slower (feet a second) from one tenth of a
// second to the next - and no more of them than this in a game. (37,
// when a closeout put in off a man he was shuffling along with could go
// five feet in a third of a second from next to standing.)
const DART = 10;
const DARTS_MOST = 33;
// (A whole game of looks at a man, every tenth of a second.)
const LOOKS = 258_000;

let tl: CourtTimeline;
let lines: any[];
beforeAll(async () => {
	const { events, players } = await simRealGame(25);
	lines = events;
	tl = compileCourt({ events, players, gid: 1 });
}, 120_000);
// (Another, for what there is little of in one.)
let more: Promise<{ tl: CourtTimeline; lines: any[] }> | undefined;
const another = () =>
	(more ??= simRealGame(23).then(({ events, players }) => ({
		tl: compileCourt({ events, players, gid: 1 }),
		lines: events,
	})));

describe("3D court, a real game", () => {
	test("at real speed nobody jumps from one spot to another, or runs backward at a run", () => {
		const jumps: string[] = [];
		const backward: string[] = [];
		let frames = 0;
		const tracks = [...tl.tracks.values()].filter((t) => t.pid >= 0);
		const end = tl.beats.at(-1)!.end;
		const prev = new Map<number, { x: number; y: number } | undefined>();
		const since = new Map<number, number>();
		for (let t = 0; t < end; t += STEP) {
			if (fastAt(tl, t) > 1.2) {
				prev.clear();
				since.clear();
				continue;
			}
			const cut = tl.cuts.some((c) => c > t - STEP - 1 && c <= t + 1);
			for (const tr of tracks) {
				const q = evalPlayer(tl, tr.pid, t);
				const p = prev.get(tr.pid);
				prev.set(tr.pid, q.shown ? q : undefined);
				if (!q.shown || !p || cut) {
					since.delete(tr.pid);
					continue;
				}
				frames += 1;
				const vx = ((q.x - p.x) * 1000) / STEP;
				const vy = ((q.y - p.y) * 1000) / STEP;
				const v = Math.hypot(vx, vy);
				// (The quickest anybody runs flat out here is a little over 30.)
				if (v > 32) {
					jumps.push(`${tr.pid} ${(v / 10).toFixed(1)} ft at ${t}`);
				}
				const back =
					v > 4 &&
					RUNS.has(q.anim) &&
					(vx * Math.cos(q.yaw) + vy * Math.sin(q.yaw)) / v < -0.5;
				if (!back) {
					since.delete(tr.pid);
					continue;
				}
				const s = since.get(tr.pid) ?? t;
				since.set(tr.pid, s);
				if (t - s === 400) {
					backward.push(`${tr.pid} (${q.anim}) at ${t}`);
				}
			}
		}
		assert.isAbove(frames, 100_000);
		assert.deepEqual(jumps, []);
		assert.deepEqual(backward, []);
	}, 900_000);

	// And darts - from next to standing to a run, or back, in a tenth of a
	// second - are few. Out of a few games, a part here and there all through
	// each, played by the learned plays as every device has them: one game's are
	// a handful, and which plays it had.
	describe("as every device plays it", () => {
		const played: { seed: number; tl: Staged; lines: any[] }[] = [];
		beforeAll(async () => {
			setNets(await netsForTests());
			for (const seed of [22, 23, 24]) {
				const { events, players } = await simRealGame(seed);
				const parts = partsOf(events);
				for (let k = 2; k < parts.length; k += 9) {
					const tl = compileStaged({
						events,
						players,
						gid: 1,
						step: true,
						possession: true,
						learned: true,
						part: parts[k],
						last: k === parts.length - 1,
					});
					played.push({ seed, tl, lines: events });
				}
			}
		}, 300_000);
		afterAll(() => {
			setNets(undefined);
		});

		// THE CLOCK RUNS TRUE through live play: hardly ever slowed down for a
		// play the picture takes longer over than the sim, or hurried after one
		// it is through with sooner (30 times a game once; see clock.ts).
		test("the game clock neither creeps nor hurries", () => {
			const off: string[] = [];
			let seconds = 0;
			for (const { seed, tl, lines } of played) {
				const clocks = buildClocks(tl, lines);
				// (When it last ran true, or stood.)
				let from = tl.from ?? 0;
				let was = gameClockAt(clocks, from);
				for (let t = from + STEP; t < tl.end; t += STEP) {
					const now = gameClockAt(clocks, t);
					const rate =
						was === undefined || now === undefined
							? 0
							: ((was - now) * 1000) / STEP;
					was = now;
					const live = rate > 0.02 && rate < 6 && fastAt(tl, t) <= 1;
					seconds += live ? (rate * STEP) / 1000 : 0;
					if (!live || (rate > 0.75 && rate < 1.3)) {
						from = t;
					} else if (Math.round(t - from) === 800) {
						off.push(`${seed}: ${now?.toFixed(1)} at ${Math.round(from)}`);
					}
				}
			}
			assert.isAbove(seconds, 450);
			assert.isAtMost((off.length * 2880) / seconds, 20, off.join("; "));
		}, 60_000);

		test("hardly anybody darts", () => {
			const darts: string[] = [];
			let looks = 0;
			for (const { seed, tl } of played) {
				const men = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
				const prev = new Map<number, { x: number; y: number }>();
				const pace = new Map<number, number>();
				for (let t = Math.ceil(tl.from ?? 0); t < tl.end; t += STEP) {
					// (Over two steps: either side of a cut, neither.)
					const cut = tl.cuts.some((c) => c > t - 2 * STEP - 1 && c <= t + 1);
					if (cut || fastAt(tl, t) > 1.2) {
						prev.clear();
						pace.clear();
						continue;
					}
					for (const { pid } of men) {
						const q = evalPlayer(tl, pid, t);
						const p = prev.get(pid);
						if (!q.shown || !p) {
							pace.delete(pid);
						} else {
							looks += 1;
							const v = (Math.hypot(q.x - p.x, q.y - p.y) * 1000) / STEP;
							const was = pace.get(pid);
							pace.set(pid, v);
							if (was !== undefined && Math.abs(v - was) > DART) {
								darts.push(
									`${seed}: ${pid} ${was.toFixed(0)} to ${v.toFixed(0)} at ${t}`,
								);
							}
						}
						if (q.shown) {
							prev.set(pid, q);
						} else {
							prev.delete(pid);
						}
					}
				}
			}
			assert.isAbove(looks, LOOKS / 4);
			assert.isAtMost(
				(darts.length * LOOKS) / looks,
				DARTS_MOST,
				darts.join("; "),
			);
		}, 900_000);
	});

	// Backed his man down on the block, a set's drop step or up-and-under to
	// the rim: round him or under him - not turned round to face him and
	// walked in at him, dribbling, into a dunk through him.
	test("off a back-down, a finish at the rim comes off a move on his man", () => {
		const bad: string[] = [];
		let posted = 0;
		for (const tr of tl.tracks.values()) {
			for (const a of tr.acts) {
				if (!AT_RIM.has(a.anim)) {
					continue;
				}
				const down = tr.moves.findLast(
					(m) => m.anim === "post" && m.t1 <= a.t0 && m.t1 > a.t0 - 2500,
				);
				if (!down) {
					continue;
				}
				posted += 1;
				const walkedIn = tr.moves.some(
					(m) =>
						m.t0 >= down.t1 &&
						m.t1 <= a.t0 &&
						(m.anim === "dribble" || m.anim === "dribbleWalk"),
				);
				const moved = tr.acts.some(
					(b) =>
						(b.anim === "jab" || b.anim === "shotFake") &&
						// (Out of his last step back at him, as a rule.)
						b.t0 >= down.t1 - 300 &&
						b.t0 < a.t0,
				);
				// (Or off his work with his back to him: a shoulder shown, a drop
				// step, a spin - see postGame.ts.)
				const worked = tr.backs?.some((b) => b.t1 > a.t0 - 1000 && b.t0 < a.t0);
				if (!worked && (walkedIn || !moved)) {
					bad.push(`${tr.pid} at ${Math.round(a.t0)} (${a.anim})`);
				}
			}
		}
		assert.isAbove(posted, 0);
		assert.deepEqual(bad, []);
	}, 900_000);

	// His own side's miss put straight back up: about a second in his hands
	// (NBA 1.1 at the median), or tipped, hardly in them at all - and up with
	// it from in close.
	test("an own board put straight back up goes up at once, from in close", async () => {
		const waits: number[] = [];
		const tips: number[] = [];
		const from: number[] = [];
		// (Two games of them: there may be one tip in a game.)
		const both = [{ tl, lines }, await another()];
		for (const [{ tl, lines }, k, b] of both.flatMap((game) =>
			[...game.tl.beats.entries()].map(([k, b]) => [game, k, b] as const),
		)) {
			const e = lines[b.i];
			if (e?.type !== "fgaPutBack") {
				continue;
			}
			const last = (tl.beats[k + 1]?.actionStart ?? b.end) + 100;
			const n = tl.ball.findLastIndex(
				(s) =>
					s.kind === "fly" &&
					"pid" in s.from &&
					s.from.pid === e.pid &&
					s.t0 >= b.actionStart - 1500 &&
					s.t0 <= last,
			);
			// (Back to where it came into his hands.)
			let j = n - 1;
			while (j > 0 && tl.ball[j]!.kind === "hold") {
				j -= 1;
			}
			const off = tl.ball[n];
			const had = tl.ball[j + 1];
			if (!off || !had) {
				continue;
			}
			(e.tip ? tips : waits).push(off.t0 - had.t0);
			const at = evalPlayer(tl, e.pid, off.t0);
			from.push(
				Math.min(
					...([0, 1] as const).map((side) =>
						Math.hypot(at.x - rimX(side), at.y - COURT_H / 2),
					),
				),
			);
		}
		const middle = (x: number[]) =>
			x.toSorted((a, b) => a - b)[Math.floor(x.length / 2)]!;
		const read = JSON.stringify({ waits, tips, from });
		assert.isAbove(waits.length + tips.length, 4, read);
		assert.isBelow(middle(waits), 1400, read);
		assert.isTrue(
			tips.some((ms) => ms < 150),
			read,
		);
		assert.isBelow(middle(from), 4.5, read);
	}, 900_000);

	// Stood waiting on a pass he shoots straight off, his feet are already
	// turned to the rim: not square to the passer and swung right round on
	// it once it is in his hands.
	test("a spot-up shooter waits on the pass turned to the rim", async () => {
		const turns: number[] = [];
		// (Two games of them: a man or two caught turned round is a lot of one.)
		for (const game of [tl, (await another()).tl]) {
			for (let k = 1; k < game.ball.length; k++) {
				const s = game.ball[k]!;
				if (
					s.kind !== "fly" ||
					!("pid" in s.from) ||
					"pid" in s.to ||
					s.from.pid < 0
				) {
					continue;
				}
				const pid = s.from.pid;
				let j = k - 1;
				while (j > 0) {
					const h = game.ball[j]!;
					if (h.kind !== "hold" || h.pid !== pid) {
						break;
					}
					j -= 1;
				}
				const pass = game.ball[j]!;
				if (
					j === k - 1 ||
					pass.kind !== "fly" ||
					!("pid" in pass.to) ||
					pass.to.pid !== pid
				) {
					continue;
				}
				const caught = game.ball[j + 1]!.t0;
				const team = game.tracks.get(pid)!.team;
				const R = evalPlayer(game, pid, s.t0);
				if (
					s.t0 - caught > 1200 ||
					Math.hypot(R.x - rimX(team), R.y - COURT_H / 2) < 15 ||
					evalPlayer(game, pid, caught - 300).anim !== "ready"
				) {
					continue;
				}
				const a = R.yaw - evalPlayer(game, pid, caught).yaw;
				turns.push(
					(Math.abs(a - 2 * Math.PI * Math.round(a / (2 * Math.PI))) * 180) /
						Math.PI,
				);
			}
		}
		assert.isAtLeast(turns.length, 5);
		const mean = turns.reduce((x, y) => x + y, 0) / turns.length;
		assert.isBelow(mean, 35, turns.map((x) => x.toFixed(0)).join(" "));
	}, 900_000);
});

const AT_RIM = new Set([
	"dunk",
	"dunk1",
	"dunkPump",
	"dunkPump1",
	"tomahawk",
	"windmill",
	"layup",
	"powerLayup",
	"reverseLayup",
	"fingerRoll",
	"layupClutch",
	"scoop",
]);
