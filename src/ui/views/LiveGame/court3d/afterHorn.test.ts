import { assert, describe, test } from "vitest";
import { cutsAfter } from "./afterHorn.ts";
import { makeCamera, project } from "./camera.ts";
import type { CourtPlayer, RawEvent, Stakes } from "./director.ts";
import { bodyPoint, poseOf } from "./evaluate.ts";
import { COURT_H, COURT_W } from "./geometry.ts";
import { mobSpot } from "./mob.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { closeUpAim, momentAt } from "./scene.ts";
import { playedCourt } from "./testGame.ts";

// A game won by `pts` in its last seconds: on the horn's own shot, or not.
const won = (buzzer: boolean, stakes?: Stakes) => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		// (Eight of them on the bench.)
		for (let j = 0; j < 13; j++) {
			const pid = raw * 100 + j + 1;
			const pos = ["PG", "SG", "SF", "PF", "C"][j % 5];
			players.push({ pid, team: raw === 0 ? 1 : 0, pos });
			events.push({ type: "stat", t: raw, pid, s: "pts", amt: 0 });
			if (j < 5) {
				events.push({ type: "stat", t: raw, pid, s: "gs", amt: 1 });
			}
		}
	}
	const at = buzzer ? 0.6 : 5;
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 105, clock: 12 },
		{ type: "fgaTp", t: 0, pid: 2, clock: at + 0.8, desperation: false },
		{ type: "tp", t: 0, pid: 2, clock: at },
		{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	const tl = playedCourt({ events, players, gid: 3, stakes });
	const horn = tl.beats.at(-1)!.actionStart;
	return { tl, horn, players, cuts: cutsAfter(tl, horn, 1) };
};
const TITLE: Stakes = { won: [2, 3], toWin: 4, finals: true };

describe("after the horn", () => {
	test("the picture goes in on the winners, the beaten side and the hugs, one look after another", () => {
		for (const [buzzer, stakes] of [
			[true, undefined],
			[true, TITLE],
			[false, TITLE],
			[false, undefined],
		] as const) {
			const { tl, horn, cuts } = won(buzzer, stakes);
			const at = `${buzzer} ${!!stakes}`;
			assert.isAtLeast(cuts.length, 2, at);
			assert.include(
				cuts.map((c) => c.what),
				"hug",
				at,
			);
			if (buzzer) {
				// (Two of the champions in each other's arms, a title.)
				assert.isTrue(
					cuts[0]!.pids.every((pid) => pid < 100),
					at,
				);
				assert.strictEqual(cuts[1]!.what, "beaten", at);
				assert.isAbove(cuts[1]!.pids[0]!, 100, at);
				// (And back to the winners, the bench in on it by then.)
				assert.strictEqual(cuts[2]!.what, "joy", at);
				assert.isAtLeast(cuts[2]!.pids.length, 9, at);
			}
			let last = horn;
			for (const c of cuts) {
				// (The high camera first; each held long enough to see; the next
				// straight on from it, or the high camera a while between.)
				assert.isAtLeast(c.t0, horn + 1000, at);
				assert.isAtLeast(c.t1 - c.t0, 1500, at);
				assert.isTrue(c.t0 === last || c.t0 - last >= 1000, at);
				last = c.t1;
				// From in the building, this side of the front row.
				assert.isBelow(c.cam.y, COURT_H + 4, at);
				assert.isTrue(c.cam.x > 0 && c.cam.x < COURT_W, at);
				assert.isAbove(c.cam.y, c.aim.y, at);
			}
			assert.isBelow(last, tl.shots.at(-1)!.t0, at);
		}
	}, 60_000);

	test("those it is on in the middle of the picture, on a phone and on a computer", () => {
		const { tl, players, cuts } = won(true);
		for (const c of cuts) {
			for (const t of [c.t0 + 200, (c.t0 + c.t1) / 2, c.t1 - 200]) {
				const m = momentAt(tl, t, players, () => bodyOf());
				for (const [w, h, narrow] of [
					[390, 293, true],
					[1280, 720, false],
				] as const) {
					const aim = closeUpAim(tl, m, narrow)!;
					assert.strictEqual(aim.from, c.t0);
					const cam = makeCamera(aim.shot, w, h, aim.rig);
					for (const pid of c.pids) {
						// (A mob's own come in from wherever they were: all there by
						// the last it is seen; two for a hug come together, and go.)
						const mid = (c.t0 + c.t1) / 2;
						if (
							c.what === "joy" &&
							c !== cuts.findLast((x) => x.what === "joy")
						) {
							continue;
						}
						if (c.what === "joy" ? t < mid : c.what === "hug" && t !== mid) {
							continue;
						}
						// (His head, bent over his knees or stood, where it is drawn.)
						const him = m.players.find((q) => q.pid === pid)!;
						const { head } = skeleton(bodyOf(), poseOf(him));
						const p = project(cam, bodyPoint(him, head));
						assert.isTrue(
							p.x > w * 0.1 && p.x < w * 0.9 && p.y > 0 && p.y < h * 0.7,
							`${c.what} ${pid} ${p.x} ${p.y}`,
						);
					}
				}
			}
		}
	}, 60_000);

	test("nobody all over a man stands between him and the near side", () => {
		const heart = { x: 47, y: 25 };
		const spots = ([0, 1, 2, 3] as const).flatMap((row) =>
			Array.from({ length: [4, 5, 6, 8][row]! }, (_, k) =>
				mobSpot(heart, row, k),
			),
		);
		for (const [i, p] of spots.entries()) {
			assert.isBelow(p.y, heart.y + 0.6);
			for (const q of spots.slice(i + 1)) {
				assert.isAbove(Math.hypot(p.x - q.x, p.y - q.y), 1.9);
			}
		}
	});
});
