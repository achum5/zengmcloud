import { assert, beforeAll, describe, test } from "vitest";
import type { CourtPlayer, RawEvent } from "./director.ts";
import { evalPlayer, whereIs } from "./evaluate.ts";
import { setNets } from "./learned/load.ts";
import { netsForTests } from "./learned/forTests.ts";
import { givenUpAt } from "./letUp.ts";
import { benchStates } from "./scene.ts";
import { playedCourt } from "./testGame.ts";

// The last trip of a game, only run out, with the side that has it so far
// ahead: five and eight on the bench a side.
const ending = (ahead: number, gid = 3) => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 13; j++) {
			const pid = raw * 100 + j + 1;
			players.push({
				pid,
				team: raw === 0 ? 1 : 0,
				pos: ["PG", "SG", "SF", "PF", "C"][j % 5],
			});
			if (j < 5) {
				events.push(
					{ type: "stat", t: raw, pid, s: "gs", amt: 1 },
					{
						type: "stat",
						t: raw,
						pid,
						s: "pts",
						amt: 20 + (raw === 0 && j === 0 ? ahead : 0),
					},
				);
			}
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 105, clock: 720 },
		{
			type: "fgaMidRange",
			t: 1,
			pid: 102,
			clock: 23,
			desperation: false,
		},
		{ type: "missMidRange", t: 1, pid: 102, clock: 22 },
		{ type: "drb", t: 0, pid: 5, clock: 21 },
		{ type: "endOfPeriod", t: 0, clock: 0, reason: "runOutClock" },
		{ type: "gameOver" },
	);
	return {
		tl: playedCourt({
			events,
			players,
			gid,
			step: true,
			possession: true,
			floor: false,
			learned: true,
		}),
		players,
	};
};
const FRAME = 1000 / 60;
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;

describe("3D: a game decided", () => {
	// (The learned engine's weights in, as the game has them.)
	beforeAll(async () => {
		setNets(await netsForTests());
	});

	test("given up the sooner the further ahead, and never a close one", () => {
		for (let seed = 0; seed < 200; seed++) {
			for (const lead of [-3, 0, 1, 3]) {
				assert.strictEqual(givenUpAt(lead, seed), 0);
			}
			assert.isBelow(givenUpAt(5, seed), givenUpAt(20, seed));
			assert.isBelow(givenUpAt(30, seed), 35);
		}
	});

	test("up two, it is played out", () => {
		assert.isUndefined(ending(2).tl.letUp);
	});

	test("up twenty, nobody is on the man with it, nobody runs, and both benches are up", () => {
		const paces: number[] = [];
		const off: number[] = [];
		// (Twelve games: one by itself has him 4 ft off to 20.)
		for (let gid = 1; gid <= 12; gid++) {
			const { tl, players } = ending(20, gid);
			const L = tl.letUp!;
			assert.isDefined(L);
			assert.isAbove(L.t1 - L.t0, 8000);
			const ten = L.to.map(([pid]) => pid);
			assert.strictEqual(ten.length, 10);
			// (Each on from where he was as it is given up, not where another of
			// them was: nobody any farther in a frame than a man can run.)
			for (const pid of ten) {
				let was = whereIs(tl, pid, L.t0 - 500);
				for (let t = L.t0 - 500 + FRAME; t < L.t0 + 1000; t += FRAME) {
					const at = whereIs(tl, pid, t);
					const v = (Math.hypot(at.x - was.x, at.y - was.y) * 1000) / FRAME;
					assert.isBelow(v, 32, `${gid}: ${pid} at ${t - L.t0}`);
					was = at;
				}
			}
			// (Once the trip there is let go of.)
			for (let t = L.t0 + 5000; t < L.t1 - 200; t += 500) {
				const H = evalPlayer(tl, L.holder, t);
				const near: number[] = [];
				for (const pid of ten) {
					const P = evalPlayer(tl, pid, t);
					const Q = evalPlayer(tl, pid, t + 200);
					paces.push(Math.hypot(Q.x - P.x, Q.y - P.y) * 5);
					assert.notMatch(P.anim, /^(guard|deny|ready|contest)/);
					if (tl.tracks.get(pid)!.team !== L.team) {
						near.push(Math.hypot(P.x - H.x, P.y - H.y));
					}
				}
				off.push(Math.min(...near));
			}
			const chairs = benchStates(
				{ tl, roster: players, now: L.t1, moment: { t: L.t1 } } as any,
				new Set(ten),
			);
			assert.isAtLeast(chairs.length, 14);
			assert.isEmpty(
				chairs
					.filter((m) => /sit|seat|bench/i.test(m.st.anim))
					.map((m) => m.st.anim),
			);
		}
		// (The NBA's: 2.9 ft/s, and 11 to 15 feet off him.)
		assert.isBelow(median(paces), 4);
		assert.isAbove(median(paces), 1.5);
		assert.isAbove(median(off), 8);
	}, 240_000);
});
