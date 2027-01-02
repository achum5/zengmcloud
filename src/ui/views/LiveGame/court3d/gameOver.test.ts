import { assert, describe, test } from "vitest";
import { COLLEGE_GID_MIN } from "../../../../common/college.ts";
import {
	compileCourt,
	type CourtPlayer,
	type RawEvent,
	type Stakes,
} from "./director.ts";
import { holdOn } from "./embrace.ts";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	type PlayerState,
	poseOf,
} from "./evaluate.ts";
import {
	atLastOfficial,
	attackDir,
	benchX,
	COURT_H,
	COURT_W,
	HUDDLE_Y,
} from "./geometry.ts";
import { BLOWS } from "./gameEnd.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { makeCamera, project } from "./camera.ts";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { closeUpAim, momentAt } from "./scene.ts";
import { compileStepped, gidOf } from "./testGame.ts";

const RATED = Object.fromEntries(
	[
		"ovr",
		"hgt",
		"stre",
		"spd",
		"jmp",
		"endu",
		"ins",
		"dnk",
		"ft",
		"fg",
		"tp",
		"oiq",
		"diq",
		"drb",
		"pss",
		"reb",
	].map((key) => [key, 50]),
) as CourtPlayer["ratings"];

// The last seconds of a game, the sim's way, won (or not) on the last shot.
const ending = (
	lastShot: RawEvent[],
	stakes?: Stakes,
	horn: RawEvent = { type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
	// (Played by the possession sim, every man with ratings, as a real game.)
	possession = false,
	gid = 3,
) => {
	const players: CourtPlayer[] = [];
	const POS = ["PG", "SG", "SF", "PF", "C"];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 5; j++) {
			const pid = raw * 10 + j + 1;
			players.push({
				pid,
				team: raw === 0 ? 1 : 0,
				pos: POS[j],
				...(possession ? { ratings: RATED } : {}),
			});
			events.push(
				{ type: "stat", t: raw, pid, s: "pts", amt: 0 },
				{ type: "stat", t: raw, pid, s: "gs", amt: 1 },
			);
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 9 },
		{ type: "fgaMidRange", t: 1, pid: 12, clock: 6, desperation: false },
		{ type: "fgMidRange", t: 1, pid: 12, clock: 5.6 },
		{ type: "stat", t: 1, pid: 12, s: "pts", amt: 2 },
		...lastShot,
		horn,
		{ type: "gameOver" },
	);
	return compileCourt({ events, players, gid, stakes, possession });
};

describe("3D end of game", () => {
	test("a game-winner is mobbed, and then they see to each other", () => {
		const tl = ending([
			{ type: "fgaTp", t: 0, pid: 2, clock: 1.4, desperation: false },
			{ type: "tp", t: 0, pid: 2, clock: 0.6 },
			{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
		]);
		const over = tl.beats.at(-1)!;
		// His teammates all over him - from wherever on the floor the horn
		// found them.
		for (const mate of [1, 3, 4, 5]) {
			let near = Infinity;
			for (let t = over.actionStart; t <= over.actionStart + 4000; t += 100) {
				const H = evalPlayer(tl, 2, t);
				const M = evalPlayer(tl, mate, t);
				near = Math.min(near, Math.hypot(M.x - H.x, M.y - H.y));
			}
			assert.isBelow(near, 4, `${mate}`);
		}
		// Beaten at the buzzer, the other side takes it hard: some of them bent
		// over, or their hands on their heads.
		const stunned = [11, 12, 13, 14, 15].filter((q) =>
			tl.tracks
				.get(q)!
				.acts.some((a) => BLOWS.includes(a.anim) && a.t0 >= over.actionStart),
		);
		assert.isAtLeast(stunned.length, 2);
		// Everybody sees at least two others, his own and theirs - no line:
		// each a different man, the two of them face to face, gripping right
		// hands, or slapping them; and pulled into a hug, their heads past each
		// other's.
		const body = bodyOf();
		const DAPS = new Set(["dap", "dapPat", "dapHug", "lowFive", "highFive"]);
		const hugs = { n: 0 };
		for (const pid of [1, 2, 3, 4, 5]) {
			const daps = tl.tracks
				.get(pid)!
				.acts.filter((a) => DAPS.has(a.anim) && a.t0 > over.actionStart);
			const withWhom = new Set<number>();
			for (const a of daps) {
				const them = [1, 2, 3, 4, 5, 11, 12, 13, 14, 15].find(
					(q) =>
						q !== pid &&
						tl.tracks
							.get(q)!
							.acts.some((b) => b.anim === a.anim && Math.abs(b.t0 - a.t0) < 1),
				);
				assert.isDefined(them, `${pid} ${a.anim} ${a.t0}`);
				withWhom.add(them!);
				const t = (a.t0 + a.t1) / 2;
				// (As drawn: each with hold of the other.)
				const [S, O] = holdOn(
					[evalPlayer(tl, pid, t), evalPlayer(tl, them!, t)],
					() => body,
				) as [PlayerState, PlayerState];
				const sk = skeleton(body, poseOf(S));
				const ok = skeleton(body, poseOf(O));
				// (Their palms: halfway from the wrist to the fingertips.)
				const palm = (st: PlayerState, { end, tip }: typeof sk.armR) => {
					const [w, f] = [end, tip ?? end].map((v) => bodyPoint(st, v));
					return {
						x: (w!.x + f!.x) / 2,
						y: (w!.y + f!.y) / 2,
						z: (w!.z + f!.z) / 2,
					};
				};
				const h = palm(S, sk.armR);
				const g = palm(O, ok.armR);
				// (One of them eased a step off a man going by, a little more.)
				assert.isBelow(
					Math.hypot(h.x - g.x, h.y - g.y, h.z - g.z),
					0.062 * body.H,
				);
				if (a.anim === "dapHug") {
					hugs.n++;
					const H = bodyPoint(S, sk.head);
					const G = bodyPoint(O, ok.head);
					assert.isAbove(Math.hypot(H.x - G.x, H.y - G.y), 1.1);
				}
			}
			assert.isAtLeast(withWhom.size, 2, `${pid}`);
			assert.strictEqual(withWhom.size, daps.length, `${pid}`);
		}
		assert.isAbove(hugs.n, 0);
		// And then off the floor, each side to its own end of the benches
		// (walking off as the picture holds on the building).
		const last = tl.beats.at(-1)!.end + 20_000;
		for (const pid of [1, 2, 3, 4, 5, 11, 12, 13, 14, 15]) {
			const P = evalPlayer(tl, pid, last);
			assert.isBelow(P.y, 0, `${pid}`);
		}
	});

	// The ball at the horn is picked up and tossed to an official, who is
	// there with his hands on it - never one place one moment and another the
	// next (it was put out of the interview's picture by the sideline).
	test("somebody gets the ball in to the officials", () => {
		const body = bodyOf();
		const winner: RawEvent[] = [
			{ type: "fgaTp", t: 0, pid: 2, clock: 1.4, desperation: false },
			{ type: "tp", t: 0, pid: 2, clock: 0.6 },
			{ type: "stat", t: 0, pid: 2, s: "pts", amt: 30 },
		];
		for (const [name, tl] of [
			["ordinary", ending([], undefined, undefined, true)],
			["winner", ending(winner, undefined, undefined, true)],
			["college", ending(winner, undefined, undefined, false, COLLEGE_GID_MIN)],
			[
				"held",
				ending([], undefined, {
					type: "endOfPeriod",
					t: 0,
					reason: "runOutClock",
					clock: 0,
				}),
			],
		] as const) {
			const over = tl.beats.at(-1)!;
			let was = evalBall(tl, over.actionStart, () => body);
			for (let t = over.actionStart + 20; t <= over.end; t += 20) {
				const b = evalBall(tl, t, () => body);
				assert.isBelow(
					Math.hypot(b.x - was.x, b.y - was.y, b.z - was.z),
					2,
					`${name} ${t - over.actionStart}`,
				);
				was = b;
			}
			assert.isTrue(atLastOfficial(was), `${name} ${JSON.stringify(was)}`);
			const toss = tl.ball.at(-1)!;
			assert.strictEqual(toss.kind, "fly");
			// (In before the two of them are talking.)
			const caught = toss.kind === "fly" ? toss.t1 : Infinity;
			for (const c of tl.closeUps ?? []) {
				assert.isBelow(caught, c.t0, name);
			}
			const crew = crewFor(3, undefined, undefined);
			for (const t of [caught, over.end]) {
				const near = Math.min(
					...crewAt(
						tl,
						t,
						crew.filter((m) => m.role === "ref"),
					).states.map((s) => Math.hypot(s.x - was.x, s.y - was.y)),
				);
				assert.isBelow(near, 2, `${name} official ${t - caught}`);
			}
		}
	}, 60_000);

	// The game over, there is no ball to keep in front of them: walking to a
	// hand to shake, or off to the bench, a man goes the way he faces - not
	// side on or backward across the floor. (Before: forward 22% of it.)
	test("walking off, everybody faces the way he goes", () => {
		const tl = ending([], undefined, undefined, true);
		assert.isDefined(tl.gaits);
		const over = tl.beats.at(-1)!.actionStart;
		let walked = 0;
		let forward = 0;
		for (const pid of [1, 2, 3, 4, 5, 11, 12, 13, 14, 15]) {
			for (let t = over + 1000; t <= over + 40_000; t += 100) {
				const A = evalPlayer(tl, pid, t - 100);
				const S = evalPlayer(tl, pid, t);
				const B = evalPlayer(tl, pid, t + 100);
				const dx = B.x - A.x;
				const dy = B.y - A.y;
				if (Math.hypot(dx, dy) < 0.4) {
					continue;
				}
				walked += 1;
				const along =
					(dx * Math.cos(S.yaw) + dy * Math.sin(S.yaw)) / Math.hypot(dx, dy);
				forward += along > 0.6 ? 1 : 0;
			}
		}
		assert.isAbove(walked, 300);
		assert.isAbove(forward / walked, 0.85);
	}, 60_000);

	// Ahead with the ball at the end: brought up and the last of the clock
	// dribbled out - and at the horn it is over where they are, nobody off to
	// the bench and back.
	test("the clock is dribbled out, and the horn finds them on the floor", () => {
		const tl = ending([], undefined, {
			type: "endOfPeriod",
			t: 0,
			reason: "runOutClock",
			clock: 0,
		});
		const n = tl.beats.length;
		const horn = tl.beats[n - 2]!;
		assert.strictEqual(horn.type, "endOfPeriod");
		const s = tl.ball.findLast((b) => b.t0 <= horn.actionStart - 1000);
		assert.isTrue(
			s?.kind === "hold" && s.style !== "hold" && s.pid <= 5,
			JSON.stringify(s),
		);
		const huddles = [benchX(0), benchX(1)].map((x) => ({ x, y: HUDDLE_Y }));
		for (
			let t = horn.preStart;
			t <= tl.beats[n - 1]!.actionStart + 2000;
			t += 100
		) {
			for (const pid of [1, 2, 3, 4, 5, 11, 12, 13, 14, 15]) {
				const P = evalPlayer(tl, pid, t);
				for (const h of huddles) {
					assert.isAbove(Math.hypot(P.x - h.x, P.y - h.y), 3, `${pid} ${t}`);
				}
			}
		}
	});

	// A quarter run out with no shot: the seconds left are played - the
	// ball got up the floor and worked for a shot that never comes - before
	// the horn and the walk to the benches.
	test("a quarter's last seconds are played out before the horn", () => {
		const players: CourtPlayer[] = [];
		const events: RawEvent[] = [{ type: "init", boxScore: {} }];
		for (const raw of [0, 1] as const) {
			for (let j = 0; j < 5; j++) {
				const pid = raw * 10 + j + 1;
				players.push({ pid, team: raw === 0 ? 1 : 0, pos: "G" });
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
		events.push(
			{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 14 },
			{ type: "fgaMidRange", t: 1, pid: 12, clock: 9, desperation: false },
			{ type: "missMidRange", t: 1, pid: 12, clock: 8.6 },
			{ type: "drb", t: 0, pid: 4, clock: 8 },
			{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
			{ type: "period", period: 2, clock: 720 },
			{ type: "endOfPeriod", t: 1, reason: "noShot", clock: 0 },
			{ type: "gameOver" },
		);
		const tl = compileCourt({ events, players, gid: 4 });
		const horn = tl.beats.find((b) => b.type === "endOfPeriod")!;
		assert.isAbove(horn.actionStart - horn.preStart, 3000);
		const t = horn.actionStart - 400;
		const s = tl.ball.findLast((b) => b.t0 <= t);
		const pid = s?.kind === "hold" ? s.pid : undefined;
		assert.isTrue(pid !== undefined && pid <= 5, JSON.stringify(s));
		const P = evalPlayer(tl, pid!, t);
		assert.isAbove((P.x - COURT_W / 2) * attackDir(1), 0);
	});

	// A quarter that ends on a shot at the horn has no line of its own for
	// the break (the sim goes straight to the next period): it is had all
	// the same, everybody off to his huddle.
	test("a quarter ended by a shot at the horn still breaks at the benches", () => {
		const players: CourtPlayer[] = [];
		const events: RawEvent[] = [{ type: "init", boxScore: {} }];
		for (const raw of [0, 1] as const) {
			for (let j = 0; j < 5; j++) {
				const pid = raw * 10 + j + 1;
				players.push({ pid, team: raw === 0 ? 1 : 0, pos: "G" });
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
		events.push(
			{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 14 },
			{ type: "fgaTp", t: 1, pid: 12, clock: 0.4, desperation: true },
			{ type: "missTp", t: 1, pid: 12, clock: 0 },
			{ type: "period", period: 2, clock: 720 },
			{ type: "fgaMidRange", t: 0, pid: 2, clock: 705, desperation: false },
			{ type: "fgMidRange", t: 0, pid: 2, clock: 704.6 },
			{ type: "endOfPeriod", t: 1, reason: "noShot", clock: 0 },
			{ type: "gameOver" },
		);
		const tl = compileCourt({ events, players, gid: 6 });
		const brk = tl.beats.find((b) => b.type === "period")!;
		for (const pid of [1, 2, 3, 4, 5, 11, 12, 13, 14, 15]) {
			const team = players.find((p) => p.pid === pid)!.team;
			let near = Infinity;
			for (let t = brk.preStart; t <= brk.end; t += 100) {
				const P = evalPlayer(tl, pid, t);
				near = Math.min(near, Math.hypot(P.x - benchX(team), P.y - HUDDLE_Y));
			}
			assert.isBelow(near, 5, `${pid}`);
		}
	});

	// The playoffs: a series won is mobbed and its bench storms the floor; the
	// championship, won at home, brings the confetti down.
	test("a series won is celebrated, a title at home with confetti", () => {
		const buzzer: RawEvent[] = [
			{ type: "fgaTp", t: 0, pid: 2, clock: 1.4, desperation: false },
			{ type: "tp", t: 0, pid: 2, clock: 0.6 },
			{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
		];
		const kinds = (stakes?: Stakes) =>
			ending(buzzer, stakes)
				.fx.filter((f) => f.kind === "clinch" || f.kind === "confetti")
				.map((f) => `${f.kind}${f.big ? "!" : ""}:${f.team}`);
		// (Home, side 1, wins it.)
		assert.deepEqual(kinds(), []);
		assert.deepEqual(kinds({ won: [2, 2], toWin: 4, finals: false }), []);
		assert.deepEqual(kinds({ won: [2, 3], toWin: 4, finals: false }), [
			"clinch:1",
		]);
		assert.deepEqual(kinds({ won: [3, 3], toWin: 4, finals: true }), [
			"clinch!:1",
			"confetti:1",
		]);
		// The road team winning it all: no confetti in somebody else's building.
		const away = ending(
			[
				{ type: "fgaTp", t: 1, pid: 12, clock: 1.4, desperation: false },
				{ type: "tp", t: 1, pid: 12, clock: 0.6 },
				{ type: "stat", t: 1, pid: 12, s: "pts", amt: 3 },
			],
			{ won: [3, 3], toWin: 4, finals: true },
		);
		assert.deepEqual(
			away.fx
				.filter((f) => f.kind === "clinch" || f.kind === "confetti")
				.map((f) => `${f.kind}:${f.team}`),
			["clinch:0"],
		);
		// And the title is celebrated longer.
		const plain = ending(buzzer).beats.at(-1)!;
		const title = ending(buzzer, {
			won: [3, 3],
			toWin: 4,
			finals: true,
		}).beats.at(-1)!;
		assert.isAbove(
			title.end - title.actionStart,
			plain.end - plain.actionStart,
		);
	});

	test("the winners' top scorer gives his interview at the near sideline, the picture in close", () => {
		const { tl, players } = compileStepped("interview-a", 150);
		const iv = tl.interview!;
		assert.ok(iv);
		const team = (region: string) => ({
			region,
			name: region,
			colors: ["#1d3461", "#f28c28", "#ffffff"] as [string, string, string],
		});
		const crew = crewFor(gidOf("interview-a"), team("Road"), team("Home"));
		const reporter = crew.find(
			(m) => m.role === "staff" && m.dress.outfit?.mic,
		)!;
		const body = bodyOf();
		let n = 0;
		for (let t = iv.t0 + 200; t < iv.t1 - 200; t += 400) {
			n += 1;
			const st = evalPlayer(tl, iv.pid, t);
			assert.isBelow(Math.hypot(st.x - iv.at.x, st.y - iv.at.y), 0.6, `@${t}`);
			assert.strictEqual(st.anim, "interview", `@${t}`);
			const her = crewAt(tl, t, crew).states.find(
				(x) => x.pid === reporter.pid,
			);
			assert.ok(her, `@${t}`);
			assert.strictEqual(her!.anim, "micOut");
			assert.isBelow(Math.hypot(her!.x - st.x, her!.y - st.y), 3.2);
			// The two of them in the middle of the picture.
			const m = momentAt(tl, t, players, () => body);
			const aim = closeUpAim(tl, m, false);
			assert.ok(aim, `@${t}`);
			// From the floor in front of the courtside seats along the near
			// sideline (their front row 6 feet off it - see arena.ts), not
			// back in among the people in them.
			assert.isBelow(aim!.rig.at!.y, COURT_H + 4, `@${t}`);
			const cam = makeCamera(aim!.shot, 640, 360, aim!.rig);
			// No ball lying on the floor in the picture.
			if (m.ball.holder === undefined) {
				const b = project(cam, m.ball);
				assert.ok(b.x < 0 || b.x > 640 || b.y < 0 || b.y > 360, `@${t}`);
			}
			for (const p of [st, her!]) {
				const head = project(cam, { x: p.x, y: p.y, z: 5.6 });
				assert.isAbove(head.x, 120, `@${t}`);
				assert.isBelow(head.x, 520, `@${t}`);
				assert.isAbove(head.y, 20, `@${t}`);
			}
		}
		assert.isAbove(n, 10);
		// Then the last look round the building.
		assert.isAtLeast(tl.shots.at(-1)!.t0, iv.t1);
	}, 240_000);
});
