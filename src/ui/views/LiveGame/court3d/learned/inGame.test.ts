// The learned engine in a staged game: the shots it plays end as the game
// has them - the same man letting it go from his spot on the tick - and
// every man in them goes no faster than a man can.
import { afterAll, beforeAll, expect, test } from "vitest";
import { compileCourt } from "../director.ts";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	floorSpotOf,
	holdOf,
	poseOf,
} from "../evaluate.ts";
import { shotWindows, withFloor } from "../floor/inGame.ts";
import { fakeGame, gidOf } from "../testGame.ts";
import { bodyOf, overheadHeights } from "../poses.ts";
import { asListed, catchedBy } from "./inGame.ts";
import { LOB_WIND } from "./lobs.ts";
import { type Engine, setNets } from "./load.ts";
import { netsForTests } from "./forTests.ts";

let N: Engine;
beforeAll(async () => {
	N = await netsForTests();
	setNets(N);
});
afterAll(() => {
	setNets(undefined);
});

test("the learned engine plays a game's shots to the game's word", () => {
	const seed = "learned";
	const { events, players } = fakeGame(seed, 40);
	const input = {
		events,
		players,
		gid: gidOf(seed),
		step: true,
		possession: true,
	};
	const t0 = performance.now();
	const plain = compileCourt(input);
	const t1 = performance.now();
	const tl = compileCourt({ ...input, learned: true });
	const t2 = performance.now();
	// (Played again on the director's to count: the same windows.)
	const wins = shotWindows(plain, events, 24_000);
	const again = withFloor(plain, events, players, gidOf(seed), N);
	console.log(
		`staged ${((t1 - t0) / 1000).toFixed(1)} s, learned ${((t2 - t1) / 1000).toFixed(1)} s; played ${again.played.length} of ${wins.length} shots, ${(
			again.played.reduce((s, [a, b]) => s + b - a, 0) / 1000
		).toFixed(0)} s of play`,
	);
	expect(again.played.length).toBeGreaterThan(wins.length * 0.8);
	const off: number[] = [];
	// (Off the dribble, he picks the ball up as his shot begins: not still
	// dribbling it under him as he goes up into it. The last bounce comes up to
	// him over the first of his steps into it: GATHERS ms.)
	const GATHERS = 200;
	const dribbled: string[] = [];
	for (const w of wins) {
		const shot = again.played.find(([, r]) => r === w.release);
		if (!shot) {
			continue;
		}
		const tr = tl.tracks.get(w.shooter)!;
		const at = floorSpotOf(tr, w.release)!;
		off.push(Math.hypot(at.x - w.at.x, at.y - w.at.y));
		if (!w.lose) {
			const act = tr.acts.find(
				(a) => a.t0 >= w.release - 1200 && a.t0 < w.release && a.t1 > w.release,
			);
			const from = act?.t0 ?? w.release - 1;
			const on = tl.ball.filter((s) => s.t0 <= from + GATHERS).at(-1);
			for (const s of [
				on,
				...tl.ball.filter((s) => s.t0 > from + GATHERS && s.t0 < w.release),
			]) {
				if (s?.kind === "hold" && s.pid === w.shooter && s.style !== "hold") {
					dribbled.push(`${Math.round(w.release)} ${w.shooter}`);
				}
			}
		}
		for (const pid of tl.tracks.keys()) {
			const t = tl.tracks.get(pid)!;
			if (pid < 0) {
				continue;
			}
			for (let s = shot[0]; s < shot[1] - 100; s += 100) {
				const a = floorSpotOf(t, s);
				const b = floorSpotOf(t, s + 100);
				if (a && b) {
					expect(Math.hypot(b.x - a.x, b.y - a.y)).toBeLessThan(3.4);
				}
			}
		}
	}
	// (The engine takes a play whose shooter ends within SPOT_OFF, 2 ft, of
	// his spot at its tenth, and the floor stands him out from under the
	// basket, up to a foot more. One shot of this game's 17, at the rim, is
	// near that line whatever the engine does - 2.18 ft, 2.50, 1.33, then
	// 2.74 of it (12-22: 1.86 the engine's) - by the dice: over 2,550 plays
	// replayed the engine's own miss stayed 0.34 -> 0.35 ft, over 1 ft in 5.4
	// -> 5.6 in 100. The rest go up from their spots. And with the screens that
	// come as the ball is brought up (upScreen.ts) another by those dice, 1.32:
	// over 3,320 plays, with them and without, 0.31 ft and 4.9 in 100 - so of 17
	// two are past 1 ft one game in five, three one in twenty.)
	off.sort((a, b) => b - a);
	expect(off[0]).toBeLessThan(3);
	expect(off[1]).toBeLessThan(2);
	expect(off[2]).toBeLessThan(1);
	expect(dribbled).toEqual([]);
	// Nobody throws it who has not got it: a pass or a shot from the man it
	// was last in the hands of, never from somebody else's.
	const notHis: string[] = [];
	let had: number | undefined;
	for (const s of tl.ball) {
		if (
			s.kind === "fly" &&
			!s.dead &&
			"pid" in s.from &&
			had !== undefined &&
			s.from.pid !== had
		) {
			notHis.push(`${Math.round(s.t0)}: ${s.from.pid}, ${had} had it`);
		}
		had = s.kind === "hold" ? s.pid : undefined;
	}
	expect(notHis).toEqual([]);
}, 600_000);

// Every pass caught before it goes on - in his hands a beat, never thrown
// on the tick it gets to him (which left the ball going from the passer
// back to the passer, the man between never seen to have it) - and the
// shooter with it as his shot begins, not caught up at his set point as
// the shot goes up (Alex's clip, 2026-12-02: "throwing the ball up to
// himself then shooting").
test("each catch held before it goes on, each shot begun with the ball", () => {
	const toSelf: string[] = [];
	const quick: string[] = [];
	const late: string[] = [];
	let shots = 0;
	for (const seed of ["a1", "c3", "own"]) {
		const { events, players } = fakeGame(seed, 120);
		const input = {
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
		};
		const plain = compileCourt(input);
		const wins = shotWindows(plain, events, 24_000);
		const tl = compileCourt({ ...input, learned: true });
		const ball = tl.ball;
		for (let i = 0; i < ball.length; i++) {
			const s = ball[i]!;
			if (s.kind !== "fly" || s.dead || !("pid" in s.from)) {
				continue;
			}
			if ("pid" in s.to && s.to.pid === s.from.pid) {
				toSelf.push(`${seed} ${Math.round(s.t0)}: ${s.from.pid}`);
			}
			// (Caught from a mate, thrown on to the next - not a shot he blocks
			// on to a mate of his own, swatted on as it comes.)
			const before = ball.slice(0, i).findLast((q) => q.kind !== "hold");
			const team = (pid: number) => tl.tracks.get(pid)?.team;
			if (
				before?.kind === "fly" &&
				!before.dead &&
				"pid" in before.from &&
				team(before.from.pid) === team(s.from.pid) &&
				"pid" in before.to &&
				before.to.pid === s.from.pid &&
				"pid" in s.to &&
				team(s.to.pid) === team(s.from.pid) &&
				s.t0 - before.t1 < 150
			) {
				quick.push(
					`${seed} ${Math.round(s.t0)}: ${s.from.pid} ${Math.round(s.t0 - before.t1)} ms`,
				);
			}
		}
		for (const w of wins) {
			if (w.lose) {
				continue;
			}
			const shot = tl.tracks
				.get(w.shooter)
				?.acts.find(
					(a) =>
						a.t0 < w.release && a.t1 > w.release && w.release - a.t0 <= 1200,
				);
			const pass = ball.findLast(
				(s) =>
					s.kind === "fly" &&
					"pid" in s.to &&
					s.to.pid === w.shooter &&
					s.t1 < w.release,
			);
			if (!shot || pass?.kind !== "fly") {
				continue;
			}
			// (Not a lob he goes up to meet - see lobs.ts: thrown up over the
			// passer's head.)
			const lob =
				"pid" in pass.from &&
				!!tl.tracks
					.get(pass.from.pid)
					?.acts.some(
						(a) =>
							a.anim === "passOverhead" && a.t0 < pass.t0 && a.t1 > pass.t0,
					);
			shots++;
			// (A finish may be caught on his last strides into it, before he
			// leaves the floor - see catchedBy.)
			if (!lob && pass.t1 > catchedBy(shot) + 1) {
				late.push(
					`${seed} ${Math.round(w.release)}: ${w.shooter} ${shot.anim}, caught ${Math.round(pass.t1 - shot.t0)} ms into it`,
				);
			}
		}
	}
	expect(shots).toBeGreaterThan(100);
	expect(toSelf).toEqual([]);
	// (Touched on to the next man once in a game: NBA men do it far more.)
	expect(quick.length, quick.join(", ")).toBeLessThanOrEqual(3);
	expect(late).toEqual([]);
}, 600_000);

// A shooter's own move into his pull-up - his step-back, a side-step, the
// hesitation - played again on the floor's way into his spot (see
// floor/inGame.ts's ownMove; Alex, 2026-12-04: the step-backs and
// hesitations to be seen in the game): there in the game, a hop of a step
// and more back to the spot he goes up from, and nobody of theirs run
// through on his way into it.
test("his own step-back or hesitation into a pull-up is seen in the game", () => {
	let seen = 0;
	let hops = 0;
	const short: string[] = [];
	const through: string[] = [];
	// (About one a game: enough games that one possession played another
	// way does not leave none.)
	for (const seed of ["a1", "c3", "own", "own2", "d4", "b2", "e5"]) {
		const { events, players } = fakeGame(seed, 120);
		const input = {
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
		};
		const plain = compileCourt(input);
		const wins = shotWindows(plain, events, 24_000);
		const tl = compileCourt({ ...input, learned: true });
		for (const w of wins) {
			if (w.lose || (w.kind !== "mid" && w.kind !== "three")) {
				continue;
			}
			const tr = tl.tracks.get(w.shooter)!;
			const own = tr.acts.find(
				(a) => a.own && a.t0 >= w.release - 2000 && a.t1 <= w.release,
			);
			if (!own) {
				continue;
			}
			seen++;
			if (own.anim === "stepBack") {
				hops++;
				const a = floorSpotOf(tr, own.t0)!;
				const b = floorSpotOf(tr, own.t1)!;
				if (Math.hypot(b.x - a.x, b.y - a.y) < 1.5) {
					short.push(`${seed} ${Math.round(w.release)}: ${w.shooter}`);
				}
			}
			for (let t = own.t0 - 1600; t <= w.release; t += 50) {
				const me = floorSpotOf(tr, t);
				for (const o of tl.tracks.values()) {
					const q = o.pid >= 0 && o.team !== tr.team && floorSpotOf(o, t);
					if (me && q && Math.hypot(q.x - me.x, q.y - me.y) < 0.8) {
						through.push(
							`${seed} ${Math.round(w.release)}: ${w.shooter} through ${o.pid} at ${Math.round(t - w.release)}`,
						);
					}
				}
			}
		}
	}
	console.log(`own moves seen ${seen}, ${hops} of them hops`);
	expect(seen).toBeGreaterThan(0);
	expect(hops).toBeGreaterThan(0);
	expect(short).toEqual([]);
	expect([...new Set(through.map((s) => s.split(" at ")[0]))]).toEqual([]);
}, 600_000);

// A pass up over the top goes from up over his head: the ball in his hands
// long enough to take it up there first - not let go the moment he has it,
// from his chest, into the face of the man in front of him (the odd-moments
// scan, 12-12: every pass left going through a defender was one of these).
// (Played this long before each throw, ms.)
const WATCHED = 3000;
// (An inch or two short of all the way up is up there too - 5 of 583 over six
// games, half an inch most of them, in any version - so that much is let go
// by, and nothing lower: feet.)
const NEAR_UP = 0.17;
// (Since he throws it himself, one in ten goes from just over his forehead. None
// from in front of his face: feet over the middle of his head.)
const FACE = 0.2;
const LOW_SHARE = 0.15;
test("each pass over the top let go from up over his head", () => {
	let over = 0;
	const quick: string[] = [];
	const low: string[] = [];
	const face: string[] = [];
	for (const seed of ["a1", "c3"]) {
		const { events, players } = fakeGame(seed, 120);
		const tl = compileCourt({
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			learned: true,
		});
		const bodies = new Map<number, ReturnType<typeof bodyOf>>();
		const bodyFor = (pid: number) => {
			let b = bodies.get(pid);
			if (!b) {
				b = bodyOf(tl.gaits?.get(pid)?.inches);
				bodies.set(pid, b);
			}
			return b;
		};
		const ball = tl.ball;
		for (let i = 1; i < ball.length; i++) {
			const s = ball[i]!;
			if (s.kind !== "fly" || s.dead || !("pid" in s.from)) {
				continue;
			}
			const pid = s.from.pid;
			const act = tl.tracks
				.get(pid)
				?.acts.find(
					(a) =>
						a.anim === "passOverhead" && a.t0 < s.t0 && a.t1 > s.t0 && !a.own,
				);
			const had = ball[i - 1]!;
			if (!act || had.kind !== "hold" || had.pid !== pid) {
				continue;
			}
			over++;
			if (s.t0 - had.t0 < LOB_WIND - 1) {
				quick.push(
					`${seed} ${Math.round(s.t0)}: ${pid} ${Math.round(s.t0 - had.t0)} ms`,
				);
			}
			// (Up there over his head, however low he is in his stride just then:
			// not down at his chest.
			// Read as it is watched, the frames before it played: a
			// moment looked at cold has his steps begun FOOT_CUT before it -
			// see evaluate.ts - not where the run he is in has them.)
			for (let t = s.t0 - WATCHED; t < s.t0; t += 1000 / 60) {
				evalPlayer(tl, pid, t);
				evalBall(tl, t, bodyFor);
			}
			const z = evalBall(tl, s.t0, bodyFor).z;
			const body = bodyFor(pid);
			const st = evalPlayer(tl, pid, s.t0);
			const head = bodyPoint(st, holdOf(st, body, poseOf(st)).sk.head).z;
			const h = overheadHeights(body);
			if (z - head < FACE) {
				face.push(`${seed} ${Math.round(s.t0)}: ${pid}`);
			}
			if (z - head < h.let - h.crown - NEAR_UP) {
				low.push(
					`${seed} ${Math.round(s.t0)}: ${pid} ${z.toFixed(2)} ft, his head ${head.toFixed(2)}`,
				);
			}
		}
	}
	console.log(`over the top ${over}`);
	expect(over).toBeGreaterThan(10);
	expect(quick).toEqual([]);
	expect(face).toEqual([]);
	expect(low.length / over, low.join(", ")).toBeLessThan(LOW_SHARE);
}, 600_000);

test("a five's positions are read as the NBA's for men as tall", () => {
	// (No big man by the game's positions: the tallest is one.)
	expect(
		asListed([
			{ pos: "PG", hgt: 30 },
			{ pos: "SG", hgt: 40 },
			{ pos: "GF", hgt: 45 },
			{ pos: "F", hgt: 50 },
			{ pos: "FC", hgt: 60 },
		]),
	).toEqual([0, 0, 0.5, 1, 2]);
	// (Heights not known: the game's own.)
	expect(
		asListed([
			{ pos: "PF", hgt: undefined },
			{ pos: "C", hgt: undefined },
		]),
	).toEqual([1.25, 2]);
});
