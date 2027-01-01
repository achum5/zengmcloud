import { assert, test } from "vitest";
import { compileCourt } from "./director.ts";
import { evalPlayer, poseOf, sideOnAt, withBody } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { COURT_H, rimX } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// SIDE ON TO HIS MAN (see sideOnAt in evaluate.ts). Up on a man in front of
// him, stood with it, a man with the ball turns side on to him - his hips
// and his shoulders round away from him, the ball on the far side - his head
// back round from his shoulders, where it was looking. And he comes round
// into it and out of it over a moment, never in a frame.
// (Before: a man within 4.5 ft in front of him, stood, his hips and his
// shoulders round from him by nothing to speak of - chest to chest - his head
// square on his shoulders.)
const D = 180 / Math.PI;
const wrap = (a: number) => a - 360 * Math.round(a / 360);
const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[xs.length >> 1]!;

test("up on a man in front of him, stood with it, he turns side on to him", () => {
	const seed = "side";
	// (Sixty trips: each on the clock's time, they have fewer moments stood
	// with it than they did - see director.ts onTime.)
	const { events, players } = fakeGame(seed, 60);
	// (Each with ratings, so each is the new possession sim's - see
	// CourtTimeline.gaits.)
	const rated = players.map((p, i) => {
		const big = ["PG", "SG", "SF", "PF", "C"].indexOf(p.pos ?? "SF") / 4;
		return {
			...p,
			ratings: {
				hgt: 20 + 65 * big,
				spd: 80 - 40 * big + (i % 3) * 5,
				jmp: 70 - 30 * big,
				stre: 40 + 35 * big,
				diq: 45 + (i % 4) * 8,
				oiq: 45 + (i % 5) * 6,
				drb: 40 + (i % 4) * 12,
				pss: 40 + (i % 3) * 12,
			},
		};
	});
	const tl = compileCourt({
		events,
		players: rated,
		gid: gidOf(seed),
		step: true,
		possession: true,
	});
	const body = bodyOf();
	const STEP = 50;
	// (Over long enough that his weight going over and back with the ball, his
	// feet where they are, isn't him going anywhere - see moves/thrown.ts.)
	const PACE = 400;
	// Round away from his man (degrees: the ball on the far side positive),
	// his hips and his shoulders; his head round from his shoulders (back
	// toward the man negative).
	const hips: number[] = [];
	const shoulders: number[] = [];
	const neck: number[] = [];
	for (let t = 0; t < tl.end; t += STEP) {
		const seg = tl.ball.findLast((b) => b.t0 <= t);
		if (
			seg?.kind !== "hold" ||
			(seg.style !== "dribble" && seg.style !== "cross") ||
			fastAt(tl, t - 300) > 1.001 ||
			fastAt(tl, t + 300) > 1.001
		) {
			continue;
		}
		const st = evalPlayer(tl, seg.pid, t);
		if (!st.shown || st.dribble === undefined || st.z > 0.05) {
			continue;
		}
		const a = evalPlayer(tl, seg.pid, t - PACE);
		const b = evalPlayer(tl, seg.pid, t + PACE);
		const pace = Math.hypot(b.x - a.x, b.y - a.y) / ((2 * PACE) / 1000);
		let man: { d: number; at: number } | undefined;
		for (const tr of tl.tracks.values()) {
			if (tr.pid < 0 || tr.team === st.team) {
				continue;
			}
			const o = evalPlayer(tl, tr.pid, t);
			const d = Math.hypot(o.x - st.x, o.y - st.y);
			if (o.shown && (!man || d < man.d)) {
				man = { d, at: Math.atan2(o.y - st.y, o.x - st.x) * D };
			}
		}
		// (In front of him: between him and the rim.)
		const rim = Math.atan2(COURT_H / 2 - st.y, rimX(st.team) - st.x) * D;
		if (
			!man ||
			pace >= 3 ||
			man.d >= 4.5 ||
			Math.abs(wrap(man.at - rim)) >= 60
		) {
			continue;
		}
		const p = poseOf(withBody(st, body));
		const yaw = st.yaw * D;
		// (Each the way his yaw turns: legs and twist are round to his left.)
		const hipsAt = yaw - p.legs;
		const shAt = yaw - p.twist;
		const ball = (st.dribbleHand ?? "R") === "R" ? 1 : -1;
		hips.push(ball * wrap(hipsAt - man.at));
		shoulders.push(ball * wrap(shAt - man.at));
		neck.push(ball * wrap(yaw + (st.look ?? 0) - shAt));
	}
	assert.isAbove(
		hips.length,
		150,
		`moments up on a man, stood with it: ${hips.length}`,
	);
	// Side on: his hips and his shoulders 20 to 60 degrees round from him.
	const h = median(hips);
	const s = median(shoulders);
	assert.isAbove(h, 20, `hips ${h.toFixed(1)}`);
	assert.isBelow(h, 60, `hips ${h.toFixed(1)}`);
	assert.isAbove(s, 20, `shoulders ${s.toFixed(1)}`);
	assert.isBelow(s, 65, `shoulders ${s.toFixed(1)}`);
	// His head back round from his shoulders, where it was looking.
	assert.isBelow(median(neck), -15, "head");
	// Round into it, out of it and over with a crossover over a moment: the
	// turn it puts on him never more than 20 degrees in 50 ms.
	let most = 0;
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		let was = sideOnAt(tl, tr, 0);
		for (let t = STEP; t < tl.end; t += STEP) {
			const now = sideOnAt(tl, tr, t);
			most = Math.max(most, Math.abs(now - was) * D);
			was = now;
		}
	}
	assert.isAbove(most, 1, "it turns him at all");
	assert.isBelow(most, 20, `${most.toFixed(1)} degrees in 50 ms`);
}, 600_000);
