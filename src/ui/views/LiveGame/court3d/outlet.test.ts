import { assert, describe, test } from "vitest";
import { POS_RANK } from "./director.ts";
import { evalBall, evalPlayer } from "./evaluate.ts";
import { COURT_W } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import { compileStepped } from "./testGame.ts";
import { raceOdds, upOdds } from "./upWith.ts";

const body = bodyOf();

describe("3D outlets", () => {
	test(
		"a defensive rebound by a man who isn't a ball handler is given up to one, but for the trips NBA men would bring up themselves",
		{ timeout: 900_000 },
		() => {
			// Who brings a trip up that ends in a shot is drawn from the odds NBA
			// men had of it (see upWith.ts) - the man who won the ball often
			// enough, the more so when the shot is his: he takes it up himself as
			// often as those odds say. So is any other trip (raceOdds: of NBA
			// boards with no shot after them, one in three brought up by whoever
			// had it) - a man who isn't a ball handler, less often than that.
			let shots = 0;
			let odds = 0;
			let own = 0;
			let boards = 0;
			let carried = 0;
			let race = 0;
			// (Twelve games: one game's few boards swing the share by seed - 3 of
			// 76 over three games, 12 of 172 over the next six, six of them in
			// one game - and six games hold only some 45 of them.)
			for (const seed of Array.from({ length: 12 }, (_, i) => `b${i + 1}`)) {
				const { tl, events, players } = compileStepped(seed, 160);
				const byPid = new Map(players.map((p) => [p.pid, p]));
				const teamOf = (pid: number) => byPid.get(pid)?.team;
				for (const [k, beat] of tl.beats.entries()) {
					const e = events[beat.i]!;
					const won = e.pid as number;
					if (e.type !== "drb" || byPid.get(won)?.skills?.includes("B")) {
						continue;
					}
					// The odds of him, if the trip ends in a shot: its line, and
					// the one after it saying whether it went in.
					const next = tl.beats[k + 1];
					const shot = next && events[next.i];
					let odd: number | undefined;
					const five = [...tl.tracks.values()]
						.filter((tr) => {
							if (teamOf(tr.pid) !== teamOf(won)) {
								return false;
							}
							const st = evalPlayer(tl, tr.pid, beat.actionStart);
							return st.shown && st.y > 0;
						})
						.map((tr) => {
							const p = byPid.get(tr.pid)!;
							return {
								pid: p.pid,
								rank: POS_RANK[p.pos ?? ""] ?? 4,
								pss: p.ratings?.pss,
								skills: p.skills,
							};
						});
					const at = five.findIndex((p) => p.pid === won);
					assert.strictEqual(five.length, 5);
					assert.isAtLeast(at, 0);
					if (shot && String(shot.type).startsWith("fga")) {
						const result = events[next.i + 1];
						odd = upOdds(five, {
							shooter: shot.pid as number,
							made: /^(fg|tp)/.test(String(result?.type)),
							passer: result?.pidAst as number | undefined,
							gap: (e.clock as number) - (shot.clock as number),
							won,
						})[at]!;
						shots += 1;
						odds += odd;
					}
					// Who has it as it goes over half court - live, not taken to
					// the huddle at a timeout or the end of the period.
					const stop = tl.beats
						.slice(k + 1)
						.find((b) => b.type === "timeout" || b.type === "endOfPeriod");
					let prevX: number | undefined;
					for (
						let t = beat.actionStart;
						t <
						Math.min(beat.actionStart + 15000, stop?.actionStart ?? Infinity);
						t += 100
					) {
						const b = evalBall(tl, t, () => body);
						if (b.holder === undefined) {
							prevX = undefined;
							continue;
						}
						const x = evalPlayer(tl, b.holder, t).x;
						if (
							prevX !== undefined &&
							(prevX - COURT_W / 2) * (x - COURT_W / 2) < 0
						) {
							// (No shot: of the trips that get over half court - fouled
							// or lost before it, there is no telling.)
							if (odd === undefined) {
								boards += 1;
								race += raceOdds(five, { won, stole: false })[at]!;
								carried += b.holder === won ? 1 : 0;
							} else if (b.holder === won) {
								own += 1;
							}
							break;
						}
						prevX = x;
					}
				}
			}
			assert.isAtLeast(boards, 70);
			assert.isBelow(carried / boards, 0.34);
			assert.closeTo(
				carried / boards,
				race / boards,
				0.12,
				`${carried} of ${boards}, by the odds ${race.toFixed(1)}`,
			);
			assert.isAtLeast(shots, 140);
			assert.closeTo(
				own / shots,
				odds / shots,
				0.1,
				`${own} of ${shots}, by the odds ${odds.toFixed(1)}`,
			);
		},
	);
});
