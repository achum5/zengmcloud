import { assert, describe, test } from "vitest";
import {
	compileCourt,
	type CourtPlayer,
	type CourtTimeline,
	type RawEvent,
} from "./director.ts";
import { whereIs } from "./evaluate.ts";
import { COURT_H, type Pt } from "./geometry.ts";
import { tipView } from "./tipOff.ts";

const game = (gid: number): CourtTimeline => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (const [j, pos] of ["PG", "SG", "SF", "PF", "C"].entries()) {
			const pid = raw * 10 + j + 1;
			players.push({ pid, team: raw === 0 ? 1 : 0, pos });
			events.push(
				{ type: "stat", t: raw, pid, s: "pts", amt: 0 },
				{ type: "stat", t: raw, pid, s: "gs", amt: 1 },
			);
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 12 },
		{ type: "fgaTp", t: 0, pid: 2, clock: 11.7, desperation: false },
		{ type: "tp", t: 0, pid: 2, clock: 11.6 },
		{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	return compileCourt({ events, players, gid });
};
const JUMPERS = [5, 15];
// (Out along the way the lens looks, and across it.)
const seenFrom = (view: { at: Pt; look: Pt }, p: Pt) => {
	const dx = view.look.x - view.at.x;
	const dy = view.look.y - view.at.y;
	const len = Math.hypot(dx, dy);
	const rx = p.x - view.at.x;
	const ry = p.y - view.at.y;
	return {
		len,
		out: (rx * dx + ry * dy) / len,
		over: (rx * dy - ry * dx) / len,
	};
};

describe("the opening tip", () => {
	test("in on the two who jump for it, side on, nobody in front of them or up at the lens", () => {
		for (const gid of [3, 8, 21]) {
			const tl = game(gid);
			const end = tl.shots[1]!.t1 - 1;
			const view = tipView(tl, end)!;
			const them = JUMPERS.map((pid) => seenFrom(view, whereIs(tl, pid, end)));
			// Beside each other, both well in the picture.
			assert.isAbove(Math.abs(them[0]!.over - them[1]!.over), 1.5);
			for (const him of them) {
				assert.isBelow(Math.abs(him.over), view.width * 0.35);
			}
			for (const tr of tl.tracks.values()) {
				if (JUMPERS.includes(tr.pid)) {
					continue;
				}
				const p = whereIs(tl, tr.pid, end);
				const { out, over } = seenFrom(view, p);
				assert.isAbove(Math.hypot(p.x - view.at.x, p.y - view.at.y), 2);
				for (const him of them) {
					if (out > 0.5 && out < him.out - 1) {
						assert.isAbove(
							Math.abs(over / out - him.over / him.out),
							1 / out,
							`${gid}: ${tr.pid} in front`,
						);
					}
				}
			}
		}
	});

	test("one move on the floor, up to the game's camera before the toss", () => {
		const tl = game(3);
		const { t0 } = tl.shots[0]!;
		const { t1 } = tl.shots[1]!;
		let was = tipView(tl, t0)!;
		for (let t = t0 + 50; t < t1; t += 50) {
			const view = tipView(tl, t)!;
			// (No faster than a man runs, no higher than his head, off the
			// front row.)
			assert.isBelow(
				Math.hypot(view.at.x - was.at.x, view.at.y - was.at.y),
				1.1,
			);
			assert.isBelow(view.at.z, 7);
			assert.isAtMost(view.at.y, COURT_H + 2.01);
			assert.isAtMost(view.width, was.width);
			was = view;
		}
		assert.isUndefined(tipView(tl, t1));
		assert.isUndefined(tipView(tl, tl.beats[0]!.actionStart + 100));
		// The same on every device, whatever it was asked first.
		assert.deepEqual(tipView(game(3), t1 - 400), tipView(tl, t1 - 400));
	});
});
