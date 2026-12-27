import { assert, test } from "vitest";
import { compileCourt } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import { rimX } from "./geometry.ts";
import { isJumperAnim, shotTurn } from "./jumpers.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const wrap = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));
const DEG = 180 / Math.PI;

// A jumper straight off the catch: he is turned to the rim by the time he
// starts down into it, however far round from the pass that is - not spun
// round through his dip on feet set the old way (NBA catch-and-shoot
// jumpers: 0.6 s from the ball in on him to the release, whatever the turn).
// (Before: of those turned 60 degrees or more from the pass, a third still
// 30 degrees or more off the rim as the dip began.)
test("off the catch, a jump shooter is square to the rim before he goes down into it", () => {
	let turned = 0;
	let off = 0;
	// (Four games of it: a game has two to nine of them.)
	for (const seed of ["square", "square2", "square3", "square4"]) {
		const { events, players } = fakeGame(seed, 90);
		const tl = compileCourt({
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
		});
		const ball = tl.ball;
		for (let k = 0; k + 2 < ball.length; k++) {
			const pass = ball[k]!;
			if (
				pass.kind !== "fly" ||
				!("pid" in pass.from) ||
				!("pid" in pass.to) ||
				pass.from.pid === pass.to.pid
			) {
				continue;
			}
			const pid = pass.to.pid;
			let j = k + 1;
			while (j < ball.length) {
				const h = ball[j]!;
				if (h.kind !== "hold" || h.pid !== pid || h.style !== "hold") {
					break;
				}
				j++;
			}
			const shot = ball[j];
			if (
				j === k + 1 ||
				shot?.kind !== "fly" ||
				!("pid" in shot.from) ||
				shot.from.pid !== pid ||
				"pid" in shot.to ||
				shot.t0 - pass.t1 > 1200
			) {
				continue;
			}
			const tr = tl.tracks.get(pid)!;
			const act = tr.acts.find(
				(a) =>
					a.t0 <= shot.t0 &&
					a.t1 > shot.t0 &&
					a.jump !== undefined &&
					(a.anim === "shoot" || a.anim === "fade"),
			);
			if (!act) {
				continue;
			}
			const me = evalPlayer(tl, pid, act.t0);
			const rim = { x: rimX(tr.team), y: 25 };
			const toRim = Math.atan2(rim.y - me.y, rim.x - me.x);
			if (Math.hypot(rim.x - me.x, rim.y - me.y) < 10) {
				continue;
			}
			const passer = evalPlayer(tl, pass.from.pid, pass.t0);
			const caughtAt = evalPlayer(tl, pid, pass.t1);
			const toPass = Math.atan2(passer.y - caughtAt.y, passer.x - caughtAt.x);
			if (Math.abs(wrap(toPass - toRim)) * DEG < 60) {
				continue;
			}
			turned++;
			// (Square for him: as far round as he stands to it for his own shot.)
			const his =
				act.form && isJumperAnim(act.form)
					? shotTurn(act.form, 0) * (act.mirror ? -1 : 1)
					: 0;
			if (Math.abs(wrap(me.yaw - toRim) * DEG + his) >= 30) {
				off++;
			}
		}
	}
	assert.isAtLeast(turned, 12);
	assert.isAtMost(off / turned, 0.1);
}, 240_000);
