import { assert, describe, test } from "vitest";
import { ballDrawn } from "./ballTrue.ts";
import { crewAt } from "./crew.ts";
import { crewFor, type CrewMember } from "./crewWho.ts";
import { bodyPoint, cameraCuts, poseOf, withBody } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import {
	BENCH_SEATS,
	benchX,
	COURT_H,
	COURT_W,
	type Pt3,
	TOSS,
	seatSpot,
	TABLE_X1,
} from "./geometry.ts";
import { courtsideFor } from "./arena.ts";
import { arenaSpecFor } from "./arenaSpec.ts";
import { BENCH_SAT } from "./benchLife.ts";
import { compileCourt, type CourtPlayer, type RawEvent } from "./director.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { buildClocks, gameClockAt } from "./clock.ts";
import { reviewAt } from "./reviews.ts";
import { compile, playedGame, gidOf, playedCourt } from "./testGame.ts";

const AWAY = {
	region: "Golden State",
	name: "Warriors",
	colors: ["#1d428a", "#ffc72c", "#ffffff"] as [string, string, string],
};
const HOME = {
	region: "Chicago",
	name: "Bulls",
	colors: ["#ce1141", "#000000", "#ffffff"] as [string, string, string],
};

const SIGNALS = new Set([
	"signalUp",
	"signalStop",
	"signalSide",
	"threeUp",
	"travel",
	"waveOff",
]);
const isRef = (pid: number) => pid >= -3 && pid <= -1;

// The end of regulation, the sim's way, and overtime started with a tip -
// the man who has the ball in the huddle subbed out.
// (`more`: trips up the floor before it, for the break to come at another time.)
const overtimeGame = (gid: number, more = 0) => {
	const players: CourtPlayer[] = [];
	const POS = ["PG", "SG", "SF", "PF", "C", "F"];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 6; j++) {
			const pid = raw * 10 + j + 1;
			players.push({ pid, team: raw === 0 ? 1 : 0, pos: POS[j] });
			if (j < 5) {
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 12 + more * 10 },
		...Array.from({ length: more }, (_, k) => {
			const clock = 12 + (more - k) * 10;
			const t = k % 2;
			return [
				{ type: "fgaMidRange", t, pid: t * 10 + 2, clock: clock - 5 },
				{ type: "missMidRange", t, pid: t * 10 + 2, clock: clock - 5.4 },
				{ type: "drb", t: 1 - t, pid: (1 - t) * 10 + 4, clock: clock - 6 },
			] as RawEvent[];
		}).flat(),
		{ type: "fgaMidRange", t: 1, pid: 12, clock: 6, desperation: false },
		{ type: "missMidRange", t: 1, pid: 12, clock: 5.6 },
		{ type: "drb", t: 0, pid: 4, clock: 5 },
		{ type: "fgaTp", t: 0, pid: 2, clock: 1.4, desperation: false },
		{ type: "missTp", t: 0, pid: 2, clock: 0.6 },
		{ type: "drb", t: 1, pid: 14, clock: 0.1 },
		{ type: "endOfPeriod", t: 1, reason: "noShot", clock: 0 },
		{ type: "overtime", period: 5, clock: 300 },
		{ type: "sub", t: 1, pids: [16], pidsOff: [14], clock: 300 },
		{ type: "jumpBall", t: 1, pid: 15, pid2: 5, clock: 300 },
		{ type: "fgaMidRange", t: 1, pid: 13, clock: 290, desperation: false },
		{ type: "fgMidRange", t: 1, pid: 13, clock: 289.6 },
		{ type: "stat", t: 1, pid: 13, s: "pts", amt: 2 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	return { events, players, gid };
};
// (In one piece, as highlights are staged: a man brings the ball out to the
// official. In parts, as games are, he has it already - see below.)
const overtime = () => {
	const input = overtimeGame(5);
	return { events: input.events, tl: compileCourt(input) };
};

// A game and everyone working it.
const working = (seed: string) => {
	const { events, tl } = compile(seed);
	return { events, tl, crew: crewFor(gidOf(seed), AWAY, HOME) };
};

describe("3D crew", () => {
	test("the same people work a game every time it is shown", () => {
		const a = crewFor(77, AWAY, HOME);
		assert.deepEqual(crewFor(77, AWAY, HOME), a);
		const count = (crew: CrewMember[], role: CrewMember["role"]) =>
			crew.filter((m) => m.role === role).length;
		assert.strictEqual(count(a, "ref"), 3);
		assert.strictEqual(count(a, "coach"), 2);
		// No caps, Santa hats or headbands on officials and coaches.
		for (const seed of [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]) {
			for (const m of crewFor(seed, AWAY, HOME)) {
				assert.strictEqual(m.face.accessories.id, "none", m.role);
				assert.notStrictEqual(m.face.glasses.id, "facemask", m.role);
			}
		}
		assert.isAbove(count(a, "photo"), 3);
		// A team's coach is its own, whoever and wherever it plays.
		const b = crewFor(912, HOME, AWAY);
		const coach = (crew: CrewMember[], team: 0 | 1) =>
			crew.find((m) => m.role === "coach" && m.team === team)!;
		assert.deepEqual(coach(b, 1).face, coach(a, 0).face);
		assert.deepEqual(coach(b, 0).face, coach(a, 1).face);
		// Those who work the building are there every night (their heads made
		// once: see headStore.ts).
		const c = crewFor(912, AWAY, HOME);
		const faces = (crew: CrewMember[]) =>
			crew.filter((m) => m.role === "photo").map((m) => JSON.stringify(m.face));
		const known = new Set(faces(a));
		assert.isTrue(faces(c).every((f) => known.has(f)));
		const { tl, crew } = working("crew");
		for (const t of [500, 40_000, 120_000]) {
			assert.deepEqual(crewAt(tl, t, crew), crewAt(tl, t, crew));
		}
	}, 60_000);

	// In the breaks, the moppers go out and wipe the floor - never out there
	// with the clock running.
	test("the moppers wipe the floor in the breaks, and only then", () => {
		let wiped = 0;
		for (const seed of ["a", "b", "c", "d"]) {
			const { tl, crew, events } = working(seed);
			const clocks = buildClocks(tl, events);
			const mops = crew.filter((m) => m.role === "mop");
			assert.strictEqual(mops.length, 2);
			const breaks = tl.beats.filter(
				(b) =>
					b.type === "timeout" ||
					b.type === "period" ||
					b.type === "endOfPeriod",
			);
			for (let t = 0; t <= tl.end; t += 250) {
				for (const s of crewAt(tl, t, crew).states) {
					const m = mops.find((x) => x.pid === s.pid);
					if (!m) {
						continue;
					}
					if (Math.hypot(s.x - m.spot!.x, s.y - m.spot!.y) < 0.5) {
						continue;
					}
					assert.isTrue(
						breaks.some((b) => t >= b.preStart && t <= b.end),
						`${seed} ${t}`,
					);
					assert.strictEqual(
						gameClockAt(clocks, t),
						gameClockAt(clocks, t - 250),
						`${seed} ${t}`,
					);
					if (s.anim === "wipe") {
						wiped += 1;
					}
				}
			}
		}
		assert.isAbove(wiped, 0);
	}, 120_000);

	// At a timeout, now and then, the dance team: out at center court in the
	// home colors while the teams huddle - never out there with the clock
	// running, nor in the middle of the floor before the teams are off it.
	test("the dance team dances at center court in a timeout, and only then", () => {
		let danced = 0;
		for (const seed of ["a", "b", "c", "d"]) {
			const { tl, crew, events } = working(seed);
			const clocks = buildClocks(tl, events);
			const dancers = crew.filter((m) => m.role === "dance");
			assert.strictEqual(dancers.length, 7);
			const timeouts = tl.beats.filter((b) => b.type === "timeout");
			for (let t = 0; t <= tl.end; t += 250) {
				for (const s of crewAt(tl, t, crew).states) {
					if (!dancers.some((m) => m.pid === s.pid)) {
						continue;
					}
					assert.strictEqual(
						gameClockAt(clocks, t),
						gameClockAt(clocks, t - 250),
						`${seed} ${t}`,
					);
					assert.isTrue(
						timeouts.some(
							(b) => t >= b.actionStart + 2000 && t <= b.end + 4000,
						),
						`${seed} ${t}`,
					);
					if (s.anim === "dance") {
						danced += 1;
						assert.isBelow(Math.abs(s.x - COURT_W / 2), 9);
					}
				}
			}
		}
		assert.isAbove(danced, 0);
	}, 120_000);

	// Officials run with the play, so in the picture they never pop from
	// one place to another - except where the picture cuts.
	test("the officials keep to the floor and run - never jump, but at a cut", () => {
		for (const seed of ["a", "b"]) {
			const { tl, crew } = working(seed);
			const cuts = cameraCuts(tl);
			let prev: Map<number, { x: number; y: number }> | undefined;
			let prevT = 0;
			for (let t = 0; t <= tl.end; t += 50) {
				const refs = crewAt(tl, t, crew).states.filter((s) => isRef(s.pid));
				assert.strictEqual(refs.length, 3);
				// (Up at the table while something is looked at again, his weight
				// going from foot to foot.)
				const back = reviewAt(tl, t - 3000) || reviewAt(tl, t) ? -3.6 : -1.15;
				for (const r of refs) {
					assert.isTrue(
						r.x >= -3.5 &&
							r.x <= COURT_W + 3.5 &&
							r.y >= back &&
							r.y <= COURT_H + 2.5,
						`${seed} ${t} ${r.pid} at ${r.x}, ${r.y}`,
					);
				}
				if (prev && !cuts.some((c) => c > prevT && c <= t)) {
					for (const r of refs) {
						const p = prev.get(r.pid)!;
						// Thirty feet a second is a sprint.
						assert.isBelow(
							Math.hypot(r.x - p.x, r.y - p.y),
							1.5,
							`${seed} ${t} ${r.pid}`,
						);
					}
				}
				prev = new Map(refs.map((r) => [r.pid, { x: r.x, y: r.y }]));
				prevT = t;
			}
		}
	}, 180_000);

	// A jump ahead (the next key play, joining late) is worked out from ten
	// seconds short of where it lands, not every step in between - and lands
	// the officials where playing it all through would have. Gone back and
	// played on into it, they never pop.
	test("a jump ahead finds the officials where playing through would have", () => {
		const { tl, crew } = working("crew");
		const { tl: through } = working("crew");
		const refsAt = (on: typeof tl, t: number) =>
			crewAt(on, t, crew).states.filter((s) => isRef(s.pid));
		const marks = [0.3, 0.55, 0.8].map((f) => Math.round(tl.end * f));
		for (let t = 0; t <= marks.at(-1)!; t += 250) {
			refsAt(through, t);
		}
		for (const t of marks) {
			const want = refsAt(through, t);
			refsAt(tl, t).forEach((r, i) => {
				const p = want[i]!;
				assert.isBelow(Math.hypot(r.x - p.x, r.y - p.y), 0.5, `${t} ${r.pid}`);
			});
		}
		const cuts = cameraCuts(tl);
		let prev = refsAt(tl, marks[1]! - 30_000);
		for (let t = marks[1]! - 29_950; t <= marks[1]! + 5000; t += 50) {
			const refs = refsAt(tl, t);
			if (!cuts.some((c) => c > t - 50 && c <= t)) {
				refs.forEach((r, i) => {
					const p = prev[i]!;
					assert.isBelow(
						Math.hypot(r.x - p.x, r.y - p.y),
						1.5,
						`${t} ${r.pid}`,
					);
				});
			}
			prev = refs;
		}
	}, 60_000);

	test("every whistle is signaled, and a made three gets both arms up", () => {
		for (const seed of ["a", "b", "c"]) {
			const { tl, crew } = working(seed);
			let calls = 0;
			let threes = 0;
			tl.fx.forEach((f, i) => {
				// Another whistle right behind it takes over.
				const next = tl.fx
					.slice(i + 1)
					.find((g) => g.kind === "whistle" || g.kind === "roar");
				if (next && next.t < f.t + 700) {
					return;
				}
				// (A shot after the horn, once he has run in to wave it off.)
				const by = f.call === "noBasket" ? 1300 : 350;
				const refs = crewAt(tl, f.t + by, crew).states.filter((s) =>
					isRef(s.pid),
				);
				if (f.kind === "whistle" && f.call) {
					assert.isTrue(
						refs.some((r) => SIGNALS.has(r.anim)),
						`${seed}: ${f.call} at ${f.t}`,
					);
					calls += 1;
				} else if (f.kind === "roar" && f.what === "three") {
					assert.isTrue(
						refs.some((r) => r.anim === "threeUp"),
						`${seed}: three at ${f.t}`,
					);
					threes += 1;
				}
			});
			assert.isAbove(calls, 10);
			assert.isAbove(threes, 0);
		}
	}, 60_000);

	// A period run out with no shot: more often than not one goes up all the
	// same, a beat after the horn - the clock at nothing as it leaves his
	// hands - and two officials run in waving it off, turning as they go,
	// never spun round.
	test("a shot let go after the horn is waved off", () => {
		let ends = 0;
		let late = 0;
		for (const seed of ["a", "b", "c", "d"]) {
			const { events, players } = playedGame(seed, 150);
			// (Every period run out with five seconds left after its last line.)
			events.forEach((e, end) => {
				if (e.type === "endOfPeriod") {
					const k = events.findLastIndex(
						(x, j) =>
							j < end && typeof x.clock === "number" && x.type !== "stat",
					);
					events[k]!.clock = 5;
				}
			});
			const tl = playedCourt({ events, players, gid: gidOf(seed) });
			const crew = crewFor(gidOf(seed), AWAY, HOME);
			const clocks = buildClocks(tl, events);
			const cuts = cameraCuts(tl);
			const refs = (t: number) =>
				crewAt(tl, t, crew).states.filter((s) => isRef(s.pid));
			for (const b of tl.beats) {
				if (b.type !== "endOfPeriod" || events[b.i]!.reason !== "noShot") {
					continue;
				}
				ends += 1;
				const horn = b.actionStart;
				const wave = tl.fx.find(
					(f) =>
						f.kind === "whistle" &&
						f.call === "noBasket" &&
						f.t > horn &&
						f.t < horn + 1500,
				);
				if (!wave) {
					continue;
				}
				late += 1;
				const shot = tl.ball.find(
					(q) =>
						q.kind === "fly" &&
						"pid" in q.from &&
						!("pid" in q.to) &&
						q.t0 > horn - 1000,
				)!;
				assert.isAtLeast(shot.t0 - horn, 100, `${seed} ${horn}`);
				assert.isAtMost(shot.t0 - horn, 700, `${seed} ${horn}`);
				assert.isAbove(gameClockAt(clocks, horn - 400)!, 0);
				assert.strictEqual(gameClockAt(clocks, horn + 20), 0);
				assert.strictEqual(
					refs(wave.t + 1300).filter((r) => r.anim === "waveOff").length,
					2,
					`${seed} ${horn}`,
				);
				let was = refs(horn);
				for (let t = horn + 16; t < wave.t + 4000; t += 16) {
					const now = refs(t);
					if (!cuts.some((c) => c > t - 16 && c <= t)) {
						now.forEach((r, j) => {
							let d = r.yaw - was[j]!.yaw;
							d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
							assert.isBelow(
								Math.abs(d),
								(25 * Math.PI) / 180,
								`${seed} ${Math.round(t - horn)} ${r.pid}`,
							);
						});
					}
					was = now;
				}
			}
		}
		assert.isAtLeast(late, 3);
		assert.isAtLeast(late, ends * 0.3);
	}, 480_000);

	test("a man waiting at the table is waved on by the official nearest, turned to the table", () => {
		const { tl, crew } = working("a");
		let waits = 0;
		let waved = 0;
		let last = -Infinity;
		for (const c of [...(tl.checkIns ?? [])].sort((x, y) => x.t1 - y.t1)) {
			// (Once for all of them going on at once; at real speed.)
			if (c.t1 - last < 400 || fastAt(tl, c.t1) > 1.01) {
				last = c.t1;
				continue;
			}
			last = c.t1;
			waits += 1;
			const refs = crewAt(tl, c.t1 + 150, crew).states.filter((s) =>
				isRef(s.pid),
			);
			const r = refs.find((s) => s.anim === "beckon");
			if (r) {
				waved += 1;
				let d = r.yaw + Math.PI / 2;
				d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
				assert.isBelow(Math.abs(d), Math.PI / 4, `${Math.round(c.t1)}`);
			}
		}
		assert.isAtLeast(waits, 5);
		assert.isAtLeast(waved, waits * 0.7);
	}, 240_000);

	test("a foul away from a shot is reported to the table by the official who called it", () => {
		let fouls = 0;
		let reported = 0;
		let over = 0;
		for (const seed of ["a", "b", "c"]) {
			const { tl, crew, events } = working(seed);
			const refs = (t: number) =>
				crewAt(tl, t, crew).states.filter((s) => isRef(s.pid));
			for (const b of tl.beats) {
				if (
					events[b.i]?.type !== "pfNonShooting" ||
					fastAt(tl, b.actionStart) > 1.01
				) {
					continue;
				}
				const f = tl.fx.find(
					(x) =>
						x.kind === "whistle" &&
						x.call === "foul" &&
						Math.abs(x.t - b.actionStart) < 50,
				);
				const caller = f && refs(f.t + 350).find((r) => r.anim === "signalUp");
				if (!f || !caller) {
					continue;
				}
				fouls += 1;
				for (let t = f.t + 2000; t < f.t + 9000; t += 100) {
					// (Turned to it once he is into it.)
					const r = refs(t + 700).find((x) => x.pid === caller.pid);
					if (
						refs(t).find((x) => x.pid === caller.pid)?.anim === "report" &&
						r
					) {
						reported += 1;
						// (From where he is, if play is on again too soon to go over.)
						over += r.y < 8 ? 1 : 0;
						let d = r.yaw + Math.PI / 2;
						d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
						assert.isBelow(
							Math.abs(d),
							Math.PI / 4,
							`${seed} ${Math.round(t)}`,
						);
						break;
					}
				}
			}
		}
		assert.isAtLeast(fouls, 4);
		assert.isAtLeast(reported, fouls * 0.7);
		assert.isAtLeast(over, reported * 0.3);
	}, 240_000);

	test("at the line, the official under the basket bounces the shooter the ball", () => {
		const { tl, crew } = working("a");
		let checked = 0;
		for (const g of tl.ball) {
			// A bounce pass from his hands (not a loose ball coming down off
			// the rim).
			if (
				g.kind !== "fly" ||
				"pid" in g.from ||
				"pid" in g.to ||
				g.from.z < 3 ||
				g.from.z > 6 ||
				g.to.z > 1
			) {
				continue;
			}
			// (At the line: not a ball knocked loose in a scramble.)
			const t0 = g.t0;
			const beat = tl.beats.findLast((b) => b.preStart <= t0);
			if (beat?.type !== "ft" && beat?.type !== "missFt") {
				continue;
			}
			const from = g.from;
			const refs = crewAt(tl, g.t0 - 60, crew).states.filter((s) =>
				isRef(s.pid),
			);
			const near = Math.min(
				...refs.map((r) => Math.hypot(r.x - from.x, r.y - from.y)),
			);
			// (His feet his reach back from it: it is in his hands, held out
			// in front of him.)
			assert.isBelow(near, 2, `at ${g.t0}`);
			// Under the basket: nearer the end line than the line.
			assert.isTrue(from.x < 9 || from.x > COURT_W - 9, `at ${g.t0}`);
			checked += 1;
		}
		assert.isAbove(checked, 4);
	}, 60_000);

	test("the opening tip is thrown up by an official at center court", () => {
		const { tl, crew } = working("a");
		const toss = tl.fx.find((f) => f.kind === "toss")!;
		const refs = crewAt(tl, toss.t - 200, crew).states.filter((s) =>
			isRef(s.pid),
		);
		const tosser = refs.find((r) => r.anim === "toss");
		assert.isDefined(tosser);
		assert.isBelow(
			Math.hypot(tosser!.x - COURT_W / 2, tosser!.y - COURT_H / 2),
			2.5,
		);
	}, 60_000);

	test("an overtime tip: the ball is brought out to the official, who throws it up and backs out", () => {
		const { events, tl } = overtime();
		const crew = crewFor(5, AWAY, HOME);
		const beat = tl.beats.findLast((b) => events[b.i]?.type === "jumpBall")!;
		const toss = tl.fx.find((f) => f.kind === "toss" && f.t > beat.preStart)!;
		const center = (p: { x: number; y: number }) =>
			Math.hypot(p.x - COURT_W / 2, p.y - COURT_H / 2);
		// Handed to him by a man who brought it out - not there at the
		// circle, up in the air on its own, from the start.
		const given = tl.ball.find(
			(s) =>
				s.kind === "fly" &&
				s.t0 >= beat.preStart &&
				s.t1 <= toss.t &&
				"pid" in s.from &&
				!("pid" in s.to) &&
				center(s.to) < 0.6,
		);
		assert.isDefined(given);
		assert.isFalse(
			tl.ball.some(
				(s) => s.kind === "rest" && s.t0 >= beat.preStart && s.t0 < toss.t,
			),
		);
		const refs = (t: number) =>
			crewAt(tl, t, crew).states.filter((s) => isRef(s.pid));
		// Holding it out once it is in his hands, not before.
		assert.isFalse(refs(given!.t0 - 50).some((r) => r.anim === "toss"));
		const tosser = refs(toss.t - 100).find((r) => r.anim === "toss");
		assert.isDefined(tosser);
		assert.isBelow(center(tosser!), 2.5);
		// Then out of there on his own side, the near one, as he faces the
		// table - not through the two of them.
		for (let t = toss.t; t < toss.t + 1500; t += 100) {
			const r = refs(t).find((s) => s.pid === tosser!.pid)!;
			assert.isAbove(r.y, COURT_H / 2 + 1, `${t}`);
		}
	}, 60_000);

	test("the official with the ball over the break walks out with it for the tip, and is stood there to throw it up", () => {
		for (const more of [0, 1, 2, 3, 4, 5]) {
			const gid = 5;
			const input = overtimeGame(gid, more);
			const tl = playedCourt(input);
			const beat = tl.beats.findLast(
				(b) => input.events[b.i]?.type === "jumpBall",
			)!;
			const toss = tl.fx.find((f) => f.kind === "toss" && f.t > beat.preStart)!;
			// (Nobody of theirs brings it out: an official has it already.)
			assert.isTrue(
				tl.ball.some(
					(s) => s.kind === "rest" && Math.abs(s.t0 - beat.preStart) < 1,
				),
			);
			const refs = crewFor(gid, AWAY, HOME).filter((m) => m.role === "ref");
			let was: Pt3 | undefined;
			for (let t = beat.preStart - 500; t < toss.t; t += 50) {
				const off = crewAt(tl, t, refs).ballOff;
				assert.isDefined(off, `${more} @${t - toss.t}`);
				const b = ballDrawn(tl, t, () => bodyOf(79, 215));
				const at = { x: b.x + off!.x, y: b.y + off!.y, z: b.z + off!.z };
				if (was) {
					assert.isBelow(
						Math.hypot(at.x - was.x, at.y - was.y, at.z - was.z),
						1.5,
						`${more} @${t - toss.t}`,
					);
				}
				was = at;
			}
			for (let t = toss.t - 2000; t <= toss.t; t += 100) {
				assert.isTrue(
					crewAt(tl, t, refs).states.some(
						(r) => Math.hypot(r.x - TOSS.x, r.y - TOSS.y) < 0.6,
					),
					`${more} @${t - toss.t}`,
				);
			}
		}
	}, 120_000);

	test("the sideline reporter sits in her own seat through the game, clear of the bench, watching it", () => {
		const { tl } = compile("crew-reporter", 60);
		const crew = crewFor(gidOf("crew-reporter"), AWAY, HOME);
		const m = crew.find((x) => x.role === "staff" && x.dress.outfit?.mic)!;
		// (Nobody else's: no fan put in it.)
		const c = courtsideFor(HOME, AWAY, arenaSpecFor(HOME));
		assert.isEmpty(
			c.fans.filter(
				(f) => Math.hypot(f.at.x - m.spot!.x, f.at.y - m.spot!.y) < 1,
			),
		);
		for (const t of [0, 1] as const) {
			for (let i = 0; i < BENCH_SEATS; i++) {
				const s = seatSpot(t, i);
				assert.isAbove(Math.abs(s.x - m.spot!.x), 1.9);
			}
		}
		const out = tl.interview ? tl.interview.t0 - 20_000 : tl.end;
		const looks = new Set<number>();
		for (let t = 0; t < out; t += 1500) {
			const st = crewAt(tl, t, [m]).states[0]!;
			assert.deepEqual({ x: st.x, y: st.y }, m.spot);
			assert.isTrue(BENCH_SAT.has(st.anim), st.anim);
			looks.add(Math.round(st.look!));
		}
		assert.isAbove(looks.size, 10);
	}, 240_000);

	test("the reporter goes out for the interview and back without a jump", () => {
		const { tl } = compile("interview-a", 150);
		const iv = tl.interview!;
		const crew = crewFor(gidOf("interview-a"), AWAY, HOME);
		const m = crew.find((x) => x.role === "staff" && x.dress.outfit?.mic)!;
		let was = crewAt(tl, iv.t0 - 25_000, [m]).states[0]!;
		for (let t = iv.t0 - 25_000; t < iv.t1 + 25_000; t += 50) {
			const st = crewAt(tl, t, [m]).states[0]!;
			assert.isBelow(Math.hypot(st.x - was.x, st.y - was.y), 0.4, `@${t}`);
			// (Never through the scorer's table.)
			assert.isFalse(st.x < TABLE_X1 + 0.5 && st.y < -2.4, `@${t}`);
			was = st;
		}
		assert.deepEqual({ x: was.x, y: was.y }, m.spot);
	}, 240_000);

	test("coaches keep to their boxes, photographers to the baselines", () => {
		const { tl, crew } = working("b");
		// (The game over, the two of them go to each other in front of the
		// table: see coachAfter.)
		const over = tl.beats.find((b) => b.type === "gameOver");
		let met = Infinity;
		for (let t = 0; t <= tl.end; t += 400) {
			const states = crewAt(tl, t, crew).states;
			for (const s of states) {
				if ((s.pid === -11 || s.pid === -12) && over && t > over.actionStart) {
					const o = states.find((q) => q.pid === (s.pid === -11 ? -12 : -11))!;
					met = Math.min(met, Math.hypot(s.x - o.x, s.y - o.y));
					continue;
				}
				if (s.pid === -11 || s.pid === -12) {
					const team = s.pid === -11 ? 0 : 1;
					// (Out on the floor only to his five in the huddle at a
					// break, round the end of their chairs and back.)
					const h = tl.huddles?.find(
						(x) => x.team === team && t >= x.called && t < x.t1 + 9000,
					);
					if (h) {
						assert.isBelow(Math.abs(s.x - benchX(team)), 10.5, `${t}`);
						assert.isBelow(s.y, 7, `${t}`);
						continue;
					}
					assert.isBelow(Math.abs(s.x - benchX(team)), 7, `${t}`);
					assert.isTrue(s.y > -4 && s.y < 0.5, `${t}`);
				} else if (s.pid <= -21 && s.pid > -41) {
					assert.isTrue(s.x < -2 || s.x > COURT_W + 2, `${t}`);
					// Clear of the basket's stanchion and the lane under it.
					assert.isTrue(s.y < 17 || s.y > 33, `${t}`);
				}
			}
		}
		assert.isBelow(met, 2);
	}, 60_000);

	// A timeout in the last seconds, and the horn before the coaches were
	// back in their boxes from the huddle: where the walk back took him was
	// where the game over had him, which was from where the walk back had
	// him... - over and over, till the page ran out of stack every frame
	// (Alex's console, 2026-12-02). Off to the other coach from wherever
	// he is, without a jump.
	test("a game over while the coaches walk back from a late timeout", () => {
		const { tl, crew } = working("b");
		const over = tl.beats.find((b) => b.type === "gameOver")!;
		const called = over.actionStart - 4000;
		const late = {
			...tl,
			huddles: [
				...(tl.huddles ?? []),
				...([0, 1] as const).map((team) => ({
					team,
					called,
					t0: called + 600,
					t1: over.actionStart + 1000,
					seats: [],
				})),
			],
		};
		// (See COACH_OFF.)
		const off = over.actionStart + 1500;
		const coaches = (t: number) =>
			crewAt(late, t, crew).states.filter(
				(s) => s.pid === -11 || s.pid === -12,
			);
		const before = coaches(off - 20);
		const after = coaches(off + 20);
		assert.strictEqual(after.length, 2);
		for (const s of after) {
			const b = before.find((q) => q.pid === s.pid)!;
			assert.isBelow(Math.hypot(s.x - b.x, s.y - b.y), 0.5, `${s.pid}`);
		}
		for (let t = off; t <= Math.min(tl.end, off + 15_000); t += 250) {
			assert.strictEqual(coaches(t).length, 2, `${t}`);
		}
	}, 60_000);

	// An official comes round to the play - the ball, the way he runs, a
	// signal - over a moment, not spun round in a frame; and so does a coach
	// pacing his sideline. (Before: 403 frames a game an official turned
	// more than 20 degrees from the last - every time he went quicker or
	// slower than a jog, about - and 190 a coach, setting off and stopping.)
	// (Nor spun round after a camera cut, as their pace took in where they
	// were before it; nor about-turned one way one frame and the other the
	// next, after a signal.)
	// (Over three games: one alone can have most of a few games' worth, or
	// none.)
	test("the officials and coaches turn, never spun round in a frame", () => {
		const games = ["a", "b", "c"];
		let frames = 0;
		let spun = 0;
		let others = 0;
		for (const seed of games) {
			const { tl, crew } = working(seed);
			const cuts = cameraCuts(tl);
			const was = new Map<number, number>();
			for (let t = 0; t < Math.min(tl.end, 900_000); t += 16) {
				if (fastAt(tl, t) > 1 || cuts.some((c) => c > t - 16 && c <= t)) {
					was.clear();
					continue;
				}
				for (const r of crewAt(tl, t, crew).states) {
					const yaw = was.get(r.pid);
					if (yaw !== undefined) {
						frames += isRef(r.pid) ? 1 : 0;
						let d = r.yaw - yaw;
						d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
						if (Math.abs(d) > (20 * Math.PI) / 180) {
							if (isRef(r.pid)) {
								spun += 1;
							} else {
								others += 1;
							}
						}
					}
					was.set(r.pid, r.yaw);
				}
			}
		}
		assert.isAbove(frames, 50_000 * games.length);
		assert.isBelow(spun, 15 * games.length);
		assert.isAtMost(others, 5 * games.length);
	}, 480_000);

	// Stood, walking or running, an official went from one to the next in a
	// frame - his legs snapped from one stride to the other - and the same
	// into a signal and out of it again.
	// And a photographer's camera snapped up to his eye as the play crossed
	// a line, and down again; a coach was clapping or arms out at a call
	// from one frame to the next, and back.
	test("an official eases from standing to walking to running, and into his signals and out; a photographer's camera comes up as the play comes; a coach claps and folds his arms again", () => {
		const { tl, crew } = working("a");
		const body = bodyOf();
		const cuts = cameraCuts(tl);
		const was = new Map<number, Pt3[]>();
		let frames = 0;
		let popped = 0;
		let snapped = 0;
		let coached = 0;
		for (let t = 0; t < Math.min(tl.end, 900_000); t += 16) {
			if (
				fastAt(tl, t) > 1 ||
				fastAt(tl, t - 16) > 1 ||
				cuts.some((c) => c > t - 16 && c <= t)
			) {
				was.clear();
				continue;
			}
			for (const r of crewAt(tl, t, crew).states) {
				const role = crew.find((m) => m.pid === r.pid)?.role;
				const photo = role === "photo";
				if (!isRef(r.pid) && !photo && role !== "coach") {
					continue;
				}
				const me = withBody(r, body);
				const sk = skeleton(body, poseOf(me));
				const ends = [sk.legR.end, sk.legL.end, sk.armR.end, sk.armL.end].map(
					(v) => bodyPoint(me, v),
				);
				const before = was.get(r.pid);
				if (before) {
					frames += isRef(r.pid) ? 1 : 0;
					// (Nine times his height a second, for a hand or a foot, is a
					// blur.)
					if (
						ends.some(
							(e, k) =>
								Math.hypot(
									e.x - before[k]!.x,
									e.y - before[k]!.y,
									e.z - before[k]!.z,
								) >
								9.2 * body.H * 0.016,
						)
					) {
						if (photo) {
							snapped += 1;
						} else if (role === "coach") {
							coached += 1;
						} else {
							popped += 1;
						}
					}
				}
				was.set(r.pid, ends);
			}
		}
		assert.isAbove(frames, 50_000);
		assert.isBelow(popped / frames, 0.0006, `${popped} in ${frames}`);
		assert.strictEqual(snapped, 0);
		assert.isAtMost(coached, 2);
	}, 240_000);
});
