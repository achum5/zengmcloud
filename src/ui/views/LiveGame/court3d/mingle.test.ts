import { assert, describe, test } from "vitest";
import type { CourtPlayer, CourtTimeline, RawEvent } from "./director.ts";
import { evalPlayer, shownAt } from "./evaluate.ts";
import { bodyOf } from "./poses.ts";
import { benchStates, momentAt } from "./scene.ts";
import { playedCourt } from "./testGame.ts";

const HURT = 113;
// A game with thirteen men a side - one of them out hurt - over: a win like
// any other, or won at the horn.
const ending = (buzzer: boolean) => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (let j = 0; j < 13; j++) {
			const pid = raw * 100 + j + 1;
			players.push({
				pid,
				team: raw === 0 ? 1 : 0,
				pos: ["PG", "SG", "SF", "PF", "C"][j % 5],
				...(pid === HURT ? { out: true } : {}),
			});
			if (j < 5) {
				events.push(
					{ type: "stat", t: raw, pid, s: "gs", amt: 1 },
					{
						type: "stat",
						t: raw,
						pid,
						s: "pts",
						amt: raw === 0 && !buzzer ? 24 : 20,
					},
				);
			}
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 105, clock: 12 },
		...(buzzer
			? ([
					{ type: "fgaTp", t: 0, pid: 2, clock: 1.4, desperation: false },
					{ type: "tp", t: 0, pid: 2, clock: 0.6 },
					{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
				] satisfies RawEvent[])
			: []),
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	const tl = playedCourt({ events, players, gid: 3 });
	return { tl, players, horn: tl.beats.at(-1)!.actionStart };
};
const benchOf = (tl: CourtTimeline, horn: number, players: CourtPlayer[]) =>
	players.filter((p) => !shownAt(tl, p.pid, horn));
const DAPS = new Set(["dap", "dapPat", "dapHug", "lowFive", "highFive"]);

describe("both teams together after a game", () => {
	test("every man of both comes out, sees to his own and to theirs, and goes off", () => {
		for (const buzzer of [false, true]) {
			const { tl, players, horn } = ending(buzzer);
			assert.strictEqual(benchOf(tl, horn, players).length, 16);
			const met: number[] = [];
			const own = new Set<number>();
			const theirs = new Set<number>();
			for (const p of players) {
				const daps = tl.tracks
					.get(p.pid)!
					.acts.filter((a) => DAPS.has(a.anim) && a.t0 > horn);
				met.push(daps.length);
				for (const a of daps) {
					const them = players.find(
						(q) =>
							q !== p &&
							tl.tracks
								.get(q.pid)!
								.acts.some(
									(b) => b.anim === a.anim && Math.abs(b.t0 - a.t0) < 1,
								) &&
							Math.hypot(
								evalPlayer(tl, q.pid, a.t0 + 400).x -
									evalPlayer(tl, p.pid, a.t0 + 400).x,
								evalPlayer(tl, q.pid, a.t0 + 400).y -
									evalPlayer(tl, p.pid, a.t0 + 400).y,
							) < 4,
					);
					assert.isDefined(them, `${p.pid} ${a.anim}`);
					(them!.team === p.team ? own : theirs).add(p.pid);
				}
			}
			// (One or two of the beaten side straight off, not a word to
			// anybody.)
			assert.isAtMost(met.filter((n) => n === 0).length, 4);
			// Most of them see to one of the other team; and to their own.
			assert.isAbove(theirs.size, players.length * 0.6);
			assert.isAbove(own.size, players.length * 0.4);
			// Nobody left on the floor, or back in a chair.
			const after = horn + 80_000;
			const m = momentAt(tl, after, players, () => bodyOf());
			assert.isEmpty(m.players);
			assert.isEmpty(
				benchStates(
					{ tl, roster: players, now: after, moment: { t: after } },
					new Set(),
				),
			);
		}
	}, 60_000);

	test("a win like any other, the benches stroll out; one won at the horn, the winners' is all over the man who won it", () => {
		const easy = ending(false);
		for (const p of benchOf(easy.tl, easy.horn, easy.players)) {
			const tr = easy.tl.tracks.get(p.pid)!;
			assert.isTrue(
				tr.moves.every((m) => m.t0 < easy.horn || m.anim === "walk"),
				`${p.pid}`,
			);
			assert.isFalse(tr.acts.some((a) => a.anim === "celebrate"));
		}
		const big = ending(true);
		const at = big.horn + 7000;
		const hero = evalPlayer(big.tl, 2, at);
		for (const p of benchOf(big.tl, big.horn, big.players)) {
			const st = evalPlayer(big.tl, p.pid, at);
			const near =
				shownAt(big.tl, p.pid, at) &&
				Math.hypot(st.x - hero.x, st.y - hero.y) < 10;
			assert.strictEqual(near, p.team === 1, `${p.pid}`);
		}
	}, 60_000);

	test("up out of his chair and out onto the floor, no man is anywhere else in a frame", () => {
		const { tl, players, horn } = ending(false);
		const last = new Map<number, { x: number; y: number }>();
		for (let t = horn; t < horn + 12_000; t += 50) {
			const m = momentAt(tl, t, players, () => bodyOf());
			const on = new Set(m.players.map((p) => p.pid));
			const all = [
				...m.players,
				...benchStates({ tl, roster: players, now: t, moment: { t } }, on).map(
					(b) => b.st,
				),
			];
			assert.strictEqual(all.length, players.length, `${t - horn}`);
			for (const st of all) {
				const was = last.get(st.pid);
				if (was) {
					assert.isBelow(
						Math.hypot(st.x - was.x, st.y - was.y),
						1.3,
						`${st.pid} ${t - horn}`,
					);
				}
				last.set(st.pid, { x: st.x, y: st.y });
			}
		}
	}, 60_000);
});
