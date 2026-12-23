import { afterAll, assert, beforeAll, test } from "vitest";
import { PRO_MARKS } from "../../../../common/courtMarks.ts";
import { compileCourt } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import { COURT_H, COURT_W, endX, FT_LINE_DEPTH } from "./geometry.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// EVERYBODY SET ON THE LANE BEFORE THE SHOOTER HAS IT (see laneSet.ts).
//
// Staged the way the game is (every man stepped, the possession sim's
// bodies, each shot's play by the engine learned from NBA tracking), more
// than half the trips to the line had a man still walking the last feet
// to his lane space while the shooter was bouncing it - most of all after
// an and-one (Alex 2026-12-09). And the men not on the lane stood in at
// the elbows beside the shooter, not out past the arc, on a trip of one
// (Alex 2026-12-17): run in to the glass before the official had it.

const importNode = (name: string) => import(/* @vite-ignore */ name);
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	setNets(
		parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		),
	);
});
afterAll(() => {
	setNets(undefined);
});

test(
	"nobody walks to his spot while the shooter has the ball - nor runs there faster than a man runs - and the men off the lane stand out past the arc",
	{ timeout: 240_000 },
	() => {
		const seed = "ftfeet";
		const { events, players } = fakeGame(seed, 160);
		const tl = compileCourt({
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			learned: true,
		});
		let trips = 0;
		let bounced = 0;
		let andOnes = 0;
		for (let k = 0; k < tl.beats.length; k++) {
			const b = tl.beats[k]!;
			const e = events[b.i]!;
			if (e.type !== "ft" && e.type !== "missFt") {
				continue;
			}
			const shooter = e.pid as number;
			// His routine: bounced with the one hand, no move in it, stood up
			// straight over it - never worked like a dribble in play (Alex
			// 2026-12-22: crossovers and size-ups at the line).
			const set = tl.tracks
				.get(shooter)!
				.acts.find((a) => a.anim === "setShot" && a.t0 >= b.preStart)!.t0;
			const caught = tl.ball.findLast(
				(g) =>
					g.kind === "fly" &&
					g.t1 <= set &&
					"pid" in g.to &&
					g.to.pid === shooter,
			)!.t0;
			const hands = new Set<string>();
			for (const g of tl.ball) {
				if (g.t0 <= caught || g.t0 >= set) {
					continue;
				}
				assert.isTrue(g.kind === "hold" && g.pid === shooter);
				if (g.kind !== "hold" || g.style === "hold") {
					continue;
				}
				bounced += 1;
				assert.strictEqual(g.style, "dribble", `${shooter} at ${g.t0}`);
				assert.isTrue(g.dead);
				hands.add(g.hand ?? "R");
				const S = evalPlayer(tl, shooter, g.t0 + 300);
				assert.strictEqual(S.anim, "dribbleIdle");
				assert.strictEqual(S.calm, 1);
				assert.isUndefined(S.ready);
				assert.isUndefined(S.tight);
			}
			assert.strictEqual(hands.size, 1);
			const prev = tl.beats[k - 1] ? events[tl.beats[k - 1]!.i] : undefined;
			if (
				prev &&
				(prev.type === "ft" || prev.type === "missFt") &&
				prev.pid === shooter
			) {
				continue;
			}
			// The official's bounce pass in to him, and his shot.
			const handed = tl.ball.find(
				(g) =>
					g.kind === "fly" &&
					g.t0 >= b.preStart &&
					"pid" in g.to &&
					g.to.pid === shooter &&
					!("pid" in g.from),
			);
			const release = tl.ball
				.filter(
					(g) =>
						g.kind === "fly" &&
						"pid" in g.from &&
						g.from.pid === shooter &&
						g.t0 <= b.actionStart,
				)
				.at(-1)?.t0;
			if (!handed || release === undefined) {
				continue;
			}
			trips += 1;
			if (prev && /AndOne$/.test(prev.type)) {
				andOnes += 1;
			}
			// (When he goes up with it.)
			const goesUp =
				tl.tracks
					.get(shooter)
					?.acts.find(
						(a) => a.anim === "setShot" && a.t0 <= release && a.t1 >= release,
					)?.t0 ?? release - 100;
			// (The end he shoots at, and how far out from its baseline.)
			const S0 = evalPlayer(tl, shooter, release);
			const end = S0.x < COURT_W / 2 ? 0 : 1;
			const rim = { x: endX(end), y: COURT_H / 2 };
			const depth = (x: number) => (end === 0 ? x : COURT_W - x);
			for (const [pid] of tl.tracks) {
				const H = evalPlayer(tl, pid, handed.t0);
				if (!H.shown) {
					continue;
				}
				// Not on the lane, not the shooter: out past the arc and the
				// free throw line extended till it is away (NBA rule 9: until
				// the release).
				const onLane =
					depth(H.x) < FT_LINE_DEPTH - 3 &&
					Math.abs(H.y - COURT_H / 2) < PRO_MARKS.laneHalf + 3;
				if (pid !== shooter && !onLane) {
					for (let t = handed.t0; t <= release - 100; t += 100) {
						const S = evalPlayer(tl, pid, t);
						const out =
							Math.hypot(S.x - rim.x, S.y - rim.y) > PRO_MARKS.arc - 0.25 ||
							Math.abs(S.y - COURT_H / 2) > PRO_MARKS.corner;
						assert.isTrue(
							out && depth(S.x) > FT_LINE_DEPTH,
							`${pid} in at (${S.x.toFixed(1)}, ${S.y.toFixed(1)}) at ${Math.round(t)}, the shot away at ${Math.round(release)}`,
						);
					}
				}
				// Still from the bounce pass till he goes up with it. (Then they
				// may read it - the men up top on the last one, see
				// crashTheGlass - and none goes in past the arc before it is
				// away, below.)
				let moved = 0;
				let last = evalPlayer(tl, pid, handed.t0);
				for (let t = handed.t0; t <= goesUp; t += 50) {
					const S = evalPlayer(tl, pid, t);
					moved += Math.hypot(S.x - last.x, S.y - last.y);
					last = S;
				}
				// (Shifting his feet, no more: a quarter of a foot a second, his
				// routine as long as it is - or the once, half a foot, in a short
				// one.)
				assert.isBelow(
					moved,
					Math.max(0.5, (0.25 * (goesUp - handed.t0)) / 1000),
					`${pid} walking on the lane at ${Math.round(handed.t0)}`,
				);
				// On the way there, a frame at a time.
				let was = evalPlayer(tl, pid, b.preStart);
				for (let t = b.preStart; t <= handed.t0; t += 1000 / 60) {
					const S = evalPlayer(tl, pid, t);
					if (S.shown && was.shown) {
						assert.isBelow(
							Math.hypot(S.x - was.x, S.y - was.y) * 60,
							26,
							`${pid} at ${Math.round(t)}`,
						);
					}
					was = S;
				}
			}
		}
		assert.isAtLeast(trips, 20);
		assert.isAtLeast(bounced, trips);
		assert.isAtLeast(andOnes, 3);
	},
);
