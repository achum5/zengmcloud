import { assert, describe, test } from "vitest";
import { COLLEGE_GID_MIN } from "../../../../common/college.ts";
import { chairRange } from "./benchChairs.ts";
import { compileCourt, type CourtPlayer, type RawEvent } from "./director.ts";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { BENCH_SEATS } from "./geometry.ts";
import { ASSISTANTS, fileY, lineEnds, STAFF_IN_LINE } from "./handshake.ts";
import { aimFor, benchStates, momentAt } from "./scene.ts";
import { bodyOf } from "./poses.ts";
import { courtFit, makeCamera, project } from "./camera.ts";
import { COURT_W } from "./geometry.ts";

// The last seconds of a game with 13 men a side, the sim's way.
const ending = (gid: number) => {
	const players: CourtPlayer[] = [];
	const POS = ["PG", "SG", "SF", "PF", "C"];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 13; j++) {
			const pid = raw * 100 + j + 1;
			players.push({ pid, team: raw === 0 ? 1 : 0, pos: POS[j % 5] });
			events.push({ type: "stat", t: raw, pid, s: "pts", amt: j < 5 ? 12 : 0 });
			if (j < 5) {
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 105, clock: 9 },
		{ type: "fgaMidRange", t: 1, pid: 102, clock: 6, desperation: false },
		{ type: "fgMidRange", t: 1, pid: 102, clock: 5.6 },
		{ type: "stat", t: 1, pid: 102, s: "pts", amt: 2 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	// (As devices stage it: laid out plain, nobody's way into the line was cut short.)
	const tl = compileCourt({
		events,
		players,
		gid,
		step: true,
		possession: true,
	});
	return { tl, players };
};

describe("handshake line after a college game", () => {
	test("everybody, then the coaches, walks past every man of theirs", () => {
		const gid = COLLEGE_GID_MIN + 7;
		const { tl, players } = ending(gid);
		const line = tl.line!;
		assert.isDefined(line);
		assert.strictEqual(tl.staffChairs, ASSISTANTS);
		assert.deepEqual(line.n, [13 + STAFF_IN_LINE, 13 + STAFF_IN_LINE]);
		const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
		const crew = crewFor(gid, undefined, undefined, undefined, 2027, true);
		const staff = crew.filter(
			(m) => m.role === "coach" || m.role === "assistant",
		);
		assert.strictEqual(staff.length, 2 * STAFF_IN_LINE);
		// Where everybody is, every 100 ms through it.
		const end = lineEnds(line) + 8000;
		const near = new Map<string, number>();
		const crowded = { n: 0, of: 0 };
		for (let t = line.t0; t <= end; t += 100) {
			const m = momentAt(tl, t, roster, () => bodyOf());
			const onFloor = new Set(m.players.map((p) => p.pid));
			const bench = benchStates(
				{ tl, roster, now: t, moment: { t } },
				onFloor,
			).map((b) => b.st);
			const all = [...m.players, ...bench, ...crewAt(tl, t, staff).states];
			for (const a of all) {
				if (a.team !== 0) {
					continue;
				}
				for (const b of all) {
					if (b.team !== 1) {
						continue;
					}
					const k = `${a.pid}|${b.pid}`;
					near.set(
						k,
						Math.min(near.get(k) ?? Infinity, Math.hypot(a.x - b.x, a.y - b.y)),
					);
				}
			}
			// In his line, nobody of his own on top of him.
			for (const a of all) {
				if (Math.abs(a.y - fileY(a.team)) > 0.05 || !a.moving) {
					continue;
				}
				crowded.of += 1;
				if (
					all.some(
						(b) =>
							b !== a &&
							b.team === a.team &&
							Math.abs(b.y - a.y) < 0.05 &&
							Math.abs(b.x - a.x) < 2,
					)
				) {
					crowded.n += 1;
				}
			}
		}
		// Every man of one team came by every man of the other, coaches too.
		const ids = (team: 0 | 1) => [
			...roster.filter((p) => p.team === team).map((p) => p.pid),
			...staff.filter((m) => m.team === team).map((m) => m.pid),
		];
		for (const a of ids(0)) {
			for (const b of ids(1)) {
				assert.isBelow(near.get(`${a}|${b}`) ?? Infinity, 2.6, `${a} ${b}`);
			}
		}
		assert.isBelow(crowded.n / crowded.of, 0.02);
		// And then off the floor, all but the man interviewed.
		const after = momentAt(tl, end, roster, () => bodyOf());
		const left = benchStates(
			{ tl, roster, now: end, moment: { t: end } },
			new Set(after.players.map((p) => p.pid)),
		);
		assert.deepEqual(
			after.players.map((p) => p.pid),
			tl.interview ? [tl.interview.pid] : [],
		);
		assert.deepEqual(left, []);
		assert.deepEqual(crewAt(tl, end, staff).states, []);
	});

	test("walked into, along and off on his own feet: nobody skips a step", () => {
		// (Each was put in the line from where the play had meant to leave him,
		// up to 50 ft from where he was, and held walking on the spot at the
		// edge of the floor on his way out.)
		const { tl, players } = ending(COLLEGE_GID_MIN + 7);
		const line = tl.line!;
		const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
		const was = new Map<number, { x: number; y: number }>();
		const last = new Map<number, number>();
		const STEP = 50;
		for (let t = line.t0 - 1000; t < lineEnds(line) + 4000; t += STEP) {
			const { players: on } = momentAt(tl, t, roster, () => bodyOf());
			for (const p of on) {
				const q = was.get(p.pid);
				if (q) {
					const pace = Math.hypot(p.x - q.x, p.y - q.y) / (STEP / 1000);
					assert.isBelow(pace, 20, `${p.pid} ${t - line.t0}`);
				}
				was.set(p.pid, { x: p.x, y: p.y });
				last.set(p.pid, p.x);
			}
		}
		for (const { pid } of roster) {
			if (pid !== tl.interview?.pid) {
				const x = last.get(pid)!;
				assert.isTrue(x < -9 || x > COURT_W + 9, `${pid} ${x}`);
			}
		}
	});

	test("the camera has the line in the middle of the picture", () => {
		// (Alex 12-08: it stayed on the ball and the man stood aside for his
		// interview, the line cut off at the edge of the picture.)
		const gid = COLLEGE_GID_MIN + 7;
		const { tl, players } = ending(gid);
		const line = tl.line!;
		const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
		const crew = crewFor(gid, undefined, undefined, undefined, 2027, true);
		const staff = crew.filter(
			(m) => m.role === "coach" || m.role === "assistant",
		);
		const W = 1600;
		const H = 900;
		const fit = courtFit(W / H);
		let seen = 0;
		for (let t = line.t0; t < lineEnds(line); t += 250) {
			const m = momentAt(tl, t, roster, () => bodyOf());
			const aim = aimFor(m, false, tl, fit);
			assert.approximately(aim.x, COURT_W / 2, 0.5, `${t - line.t0}`);
			// Once the two lines meet, every man in his: in the picture.
			if (t < line.meet) {
				continue;
			}
			const cam = makeCamera(aim, W, H);
			const onFloor = new Set(m.players.map((p) => p.pid));
			const bench = benchStates(
				{ tl, roster, now: t, moment: { t } },
				onFloor,
			).map((b) => b.st);
			for (const a of [
				...m.players,
				...bench,
				...crewAt(tl, t, staff).states,
			]) {
				if (
					(a.team !== 0 && a.team !== 1) ||
					Math.abs(a.y - fileY(a.team)) > 0.05
				) {
					continue;
				}
				const q = project(cam, { x: a.x, y: a.y, z: 3 });
				assert.isTrue(q.x > 0 && q.x < W, `${a.pid} ${t - line.t0}`);
				seen += 1;
			}
		}
		assert.isAbove(seen, 1000);
		// All of them off, on whoever is left on the floor: the man going over
		// for his interview.
		const after = lineEnds(line) + 500;
		const m = momentAt(tl, after, roster, () => bodyOf());
		const star = m.players.find((p) => p.pid === tl.interview?.pid);
		assert.isDefined(star);
		assert.approximately(aimFor(m, false, tl, fit).x, star!.x, 1);
	});

	test("the assistants' chairs are nobody else's", () => {
		const gid = COLLEGE_GID_MIN + 9;
		const { tl } = ending(gid);
		for (const c of tl.chairs ?? []) {
			if (c.chair === undefined) {
				continue;
			}
			const team = c.pid < 100 ? 1 : 0;
			const [lo, hi] = chairRange(team, ASSISTANTS);
			assert.isTrue(c.chair >= lo && c.chair < hi, `${c.pid} ${c.chair}`);
		}
		assert.strictEqual(chairRange(0, ASSISTANTS)[1], BENCH_SEATS - ASSISTANTS);
	});

	test("a pro game has none: the dap-ups as before", () => {
		const { tl } = ending(7);
		assert.isUndefined(tl.line);
		assert.isUndefined(tl.staffChairs);
	});
});
