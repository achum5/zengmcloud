import { assert, describe, test } from "vitest";
import { floorSpotOf } from "../evaluate.ts";
import { compileStepped } from "../testGame.ts";
import { ballIn, cuesOf, firstCueAt, squeaksIn, stepsIn } from "./cues.ts";
import { crowdOf, HOME, levelAt } from "./crowd.ts";
import { CROWD_SPAN } from "./engine.ts";
import { crowdLevelAt } from "./score.ts";
import { musicAt, riffsOf } from "./music.ts";

describe("game sound: what is heard, and when", () => {
	const { tl } = compileStepped("sound", 140);
	const ball = ballIn(tl, 0, Infinity);
	const cues = [...cuesOf(tl), ...ball].sort((a, b) => a.t - b.t);

	test("in order, all inside the game", () => {
		for (let k = 1; k < cues.length; k++) {
			assert.isAtLeast(cues[k]!.t, cues[k - 1]!.t);
		}
		for (const c of cues) {
			assert.isAtLeast(c.t, 0);
			assert.isAtMost(c.t, tl.end + 1);
			assert.isAtLeast(c.hard, 0);
			assert.isAtMost(c.hard, 1);
		}
	});

	test("a dribble's bounces come at its beat, not on top of each other", () => {
		const dribbles = cues.filter((c) => c.kind === "dribble");
		assert.isAbove(dribbles.length, 100);
		let close = 0;
		for (let k = 1; k < dribbles.length; k++) {
			if (dribbles[k]!.t - dribbles[k - 1]!.t < 150) {
				close++;
			}
		}
		assert.isBelow(close / dribbles.length, 0.02);
		assert.isTrue(dribbles.every((c) => c.fine));
	});

	test("every basket a swish or a slam, every period over a horn", () => {
		const makes = tl.fx.filter((f) => f.kind === "swish").length;
		const nets = cues.filter((c) => c.kind === "swish" || c.kind === "dunk");
		assert.isAtLeast(nets.length, Math.round(makes * 0.9));
		const horns = cues.filter((c) => c.kind === "horn" && !c.short);
		assert.isAtLeast(horns.length, 1);
		assert.isAtMost(horns.length, 8);
		// (One horn a period: never two on top of each other.)
		for (let k = 1; k < horns.length; k++) {
			assert.isAbove(horns[k]!.t - horns[k - 1]!.t, 5000);
		}
		// (No horn where the official's whistle is.)
		for (const h of horns) {
			assert.isFalse(
				cues.some((c) => c.kind === "whistle" && Math.abs(c.t - h.t) < 1),
			);
		}
	});

	test("the scorer's horn: for timeouts and subs, never on top of another", () => {
		const all = cues.filter((c) => c.kind === "horn");
		const scorer = all.filter((c) => c.short);
		if ((tl.huddles?.length ?? 0) + (tl.checkIns?.length ?? 0) > 0) {
			assert.isAbove(scorer.length, 0);
		}
		for (const h of scorer) {
			assert.isFalse(
				all.some((o) => o !== h && Math.abs(o.t - h.t) < 3000),
				`horn at ${h.t}`,
			);
		}
	});

	test("off the iron or the glass, as hard as it hit, from where it is", () => {
		const clanks = tl.fx.filter((f) => f.kind === "clank");
		const glass = clanks.filter((f) => f.glass).length;
		const heard = cues.filter((c) => c.kind === "rim" || c.kind === "glass");
		assert.strictEqual(heard.length, clanks.length);
		assert.strictEqual(heard.filter((c) => c.kind === "glass").length, glass);
		// (Hard ones and soft ones, not all one.)
		const hards = new Set(heard.map((c) => Math.round(c.hard * 10)));
		assert.isAbove(hards.size, 2);
		assert.isTrue(
			heard.every((c) => c.x !== undefined && c.y !== undefined && c.z! > 9),
		);
	});

	test("a pass caught is heard where it is caught", () => {
		const passes = tl.ball.filter(
			(s) => s.kind === "fly" && "pid" in s.from && "pid" in s.to,
		).length;
		const caught = cues.filter((c) => c.kind === "catch");
		assert.isAbove(caught.length, passes * 0.5);
		assert.isTrue(caught.every((c) => c.fine && c.x !== undefined));
	});

	test("the ball's own, asked for a frame at a time: the very ones asked for all at once", () => {
		assert.isAbove(ball.length, 200);
		const parts: typeof ball = [];
		for (let t = 0; t < tl.end + 137; t += 137) {
			parts.push(...ballIn(tl, t, t + 137).map((c) => ({ ...c })));
		}
		assert.deepEqual(parts, ball);
	});

	test("sneakers squeak about as often as on a real floor, however it is asked", () => {
		const all = squeaksIn(tl, 0, tl.end);
		const perMin = all.length / (tl.end / 60000);
		// (One a second and more on a broadcast's own floor microphones.)
		assert.isAbove(perMin, 50);
		assert.isBelow(perMin, 130);
		assert.isTrue(all.every((c) => c.fine && c.hard > 0 && c.hard <= 1));
		// (Whose, and as long as his sole slides: a quick cut a chirp, a hard
		// stop a long squeal.)
		assert.isTrue(
			all.every((c) => c.pid !== undefined && tl.tracks.has(c.pid)),
		);
		const lasts = all.map((c) => c.lasts!).sort((a, b) => a - b);
		assert.isAtLeast(lasts[0]!, 0.07);
		assert.isAtMost(lasts.at(-1)!, 0.35);
		const mid = lasts[Math.floor(lasts.length / 2)]!;
		assert.isAbove(mid, 0.08);
		assert.isBelow(mid, 0.25);
		assert.isAbove(lasts.at(-1)! - lasts[0]!, 0.1);
		// (A frame at a time, as the device asks, the same as all at once.)
		const parts: number[] = [];
		for (let t = 0; t < tl.end; t += 137) {
			parts.push(...squeaksIn(tl, t, t + 137).map((c) => c.t));
		}
		assert.deepEqual(
			parts,
			all.map((c) => c.t),
		);
	});

	test("feet put down on the run: some of them told apart, however it is asked", () => {
		const all = stepsIn(tl, 0, tl.end).map((c) => ({ ...c }));
		const perMin = all.length / (tl.end / 60000);
		assert.isAbove(perMin, 40);
		assert.isBelow(perMin, 400);
		assert.isTrue(all.every((c) => c.fine && c.hard > 0 && c.hard <= 1));
		const parts: typeof all = [];
		for (let t = 0; t < tl.end; t += 137) {
			parts.push(...stepsIn(tl, t, t + 137).map((c) => ({ ...c })));
		}
		assert.deepEqual(
			parts.map((c) => c.t),
			all.map((c) => c.t),
		);
	}, 30_000);

	test("bodies: into each other, and onto the floor as often as they go down", () => {
		const into = cues.filter((c) => c.kind === "body");
		assert.isAbove(into.length, 10);
		for (let k = 1; k < into.length; k++) {
			assert.isAtLeast(into[k]!.t - into[k - 1]!.t, 100);
		}
		const acts = [...tl.tracks.values()].flatMap((tr) => tr.acts);
		const falls = cues.filter((c) => c.kind === "fall");
		const down = acts.filter(
			(a) => a.fell || a.anim === "takeCharge" || a.anim === "chargeDown",
		);
		assert.isAtMost(falls.length, down.length);
		for (const f of falls) {
			assert.isTrue(down.some((a) => f.t > a.t0 && f.t <= a.t1));
		}
		// (The iron let go of only where somebody had hold of it.)
		const held = acts.filter((a) => a.rim?.grip);
		for (const c of cues.filter((x) => x.kind === "spring")) {
			assert.isTrue(held.some((a) => c.t > a.t0 && c.t <= a.t1));
		}
	});

	test("down out of a jump: as hard as he was high, where he lands", () => {
		const lands = cues.filter((c) => c.kind === "land");
		assert.isAbove(lands.length, 10);
		assert.isTrue(lands.every((c) => c.fine && c.x !== undefined));
		assert.isAbove(new Set(lands.map((c) => Math.round(c.hard * 10))).size, 2);
	});

	test("a free throw that goes is no miss: a hand for the home side's", () => {
		const c = crowdOf(tl);
		const free = c.flights.filter((f) => f.free);
		const goes = tl.beats.filter((b) => b.type === "ft").length;
		assert.isAbove(goes, 0);
		assert.isAtLeast(free.filter((f) => f.made).length, goes * 0.9);
		for (const f of free) {
			const heard = c.reactions.filter((r) => r.home && r.t === f.t1);
			if (f.made && f.team === HOME) {
				assert.isTrue(
					heard.some((r) => r.kind === "applause" || r.kind === "cheer"),
				);
			}
			if (f.made) {
				assert.isFalse(heard.some((r) => r.kind === "groan"));
			}
		}
	});

	test("voices: as busy as a real floor, never on top of each other", () => {
		const voices = cues.filter(
			(c) => c.kind === "shout" || c.kind === "call" || c.kind === "yell",
		);
		const minutes = tl.end / 60000;
		assert.isAbove(voices.length / minutes, 5);
		assert.isBelow(voices.length / minutes, 40);
		for (let k = 1; k < voices.length; k++) {
			assert.isAtLeast(voices[k]!.t - voices[k - 1]!.t, 160);
		}
		// (Where he is, said by somebody.)
		assert.isTrue(
			voices.every((c) => c.pid !== undefined && c.x !== undefined),
		);
	});

	test("the bench up: at a slam or a block, for a man on the floor, as a huddle breaks, when it is won", () => {
		const benches = cues.filter((c) => c.kind === "bench");
		const big = tl.fx.filter((f) => f.kind === "roar" || f.kind === "block");
		const falls = cues.filter((c) => c.kind === "fall");
		const { won } = crowdOf(tl);
		const after = (t: number, a: number, b: number) => (c: { t: number }) =>
			c.t - t > a && c.t - t < b;
		for (const f of big) {
			if (f.team !== undefined && !(won && f.t >= won.t)) {
				assert.isTrue(benches.some(after(f.t, 100, 400)), `up at ${f.t}`);
			}
		}
		for (const b of benches) {
			assert.isTrue(
				big.some((f) => after(f.t, 100, 400)(b)) ||
					falls.some((f) => after(f.t, 200, 600)(b)) ||
					(tl.huddles ?? []).some((h) => after(h.t1, -1200, 0)(b)) ||
					(won !== undefined && b.t > won.t),
				`the bench at ${b.t}`,
			);
		}
		for (const h of tl.huddles ?? []) {
			assert.isTrue(benches.some(after(h.t1, -1200, 0)));
		}
	});

	test("hands slapped at the line and at a sub: heard once, as they meet", () => {
		const slaps = cues.filter((c) => c.kind === "slap");
		let met = 0;
		for (const tr of tl.tracks.values()) {
			for (const [t, own] of [
				...tr.acts
					.filter((a) => a.anim === "lowFive")
					.map((a) => [(a.t0 + a.t1) / 2, tr] as const),
				...tr.arms
					.filter((g) => g.kind === "slap")
					.map((g) => [(g.t0 + g.t1) / 2, tr] as const),
			]) {
				if (t < 0 || t >= tl.end || !floorSpotOf(own, t)) {
					continue;
				}
				met++;
				assert.isTrue(
					slaps.some((c) => Math.abs(c.t - t) < 90),
					`a slap at ${t}`,
				);
			}
		}
		assert.isAbove(met, 0);
	});

	test("nothing in play once it is won: no beat, no chant", () => {
		const { won } = crowdOf(tl);
		if (won) {
			for (let t = won.t; t < tl.end; t += 100) {
				const { musicBreak, ...rest } = musicAt(tl, t);
				assert.isAtMost(musicBreak, 1);
				assert.isTrue(Object.values(rest).every((v) => v === 0));
			}
		}
	});

	test("finding a moment's place in the list", () => {
		const t = cues[Math.floor(cues.length / 2)]!.t;
		const k = firstCueAt(cues, t);
		assert.strictEqual(cues[k]!.t, t);
		assert.isTrue(k === 0 || cues[k - 1]!.t < t);
	});

	test("the crowd: up for the home side's baskets, never out of bounds", () => {
		const c = crowdOf(tl);
		assert.isAbove(c.reactions.length, 20);
		const night = { playoffs: false, full: 1 };
		for (let t = 0; t < tl.end; t += 997) {
			const v = levelAt(tl, t, night);
			assert.isAtLeast(v, 0);
			assert.isAtMost(v, 1);
		}
		// (For a basket: a cheer for a road man's miss from the line comes out of
		// all that noise at him.)
		const cheer = c.reactions.find(
			(r) =>
				r.home &&
				r.kind === "cheer" &&
				tl.fx.some((f) => f.kind === "cheer" && Math.abs(f.t - r.t) < 1),
		);
		assert.isDefined(cheer);
		// (From before the shot went up: they see it coming.)
		const before = levelAt(tl, cheer!.t - 3000, night);
		const after = levelAt(tl, cheer!.t + 800, night);
		assert.isAbove(after, before);
	});

	test("every basket heard: the building up for the home side's, the road fans for theirs", () => {
		const c = crowdOf(tl);
		const night = { playoffs: false, full: 1 };
		// (The last of them, as it is won: the horn's - see crowd.ts wonOf.)
		const till = Math.min(tl.end - 5000, c.won?.t ?? Infinity);
		const makes = tl.fx.filter(
			(f) => f.kind === "cheer" && f.team !== undefined && f.t < till,
		);
		assert.isAbove(makes.length, 10);
		let lifted = 0;
		let home = 0;
		for (const f of makes) {
			const theirs = c.reactions.filter(
				(r) =>
					Math.abs(r.t - f.t) < 200 &&
					(f.team === HOME
						? r.kind === "cheer" || r.kind === "roar"
						: r.kind === "fans" && !r.home),
			);
			// (Each its fans' cheer - or the building's roar - as big as it is.)
			assert.isAbove(theirs.length, 0);
			assert.isTrue(theirs.every((r) => r.size >= 0.6 && r.size <= 1.4));
			if (f.team === HOME) {
				home++;
				// The whole building up on it (from before the shot went up), and
				// still up three seconds on.
				const was = levelAt(tl, f.t - 3000, night);
				if (
					(levelAt(tl, f.t + 250, night) - was) * CROWD_SPAN > 3.5 &&
					(levelAt(tl, f.t + 3000, night) - was) * CROWD_SPAN > 2.5
				) {
					lifted++;
				}
			}
		}
		assert.isAtLeast(lifted, Math.ceil(home * 0.8));
	});

	test("the building sees a shot coming, whether it goes in or not", () => {
		const c = crowdOf(tl);
		const night = { playoffs: false, full: 1 };
		const shots = c.flights.filter(
			(f) =>
				!f.free &&
				f.team === HOME &&
				(c.won === undefined || f.t1 < c.won.t) &&
				// (Nothing else going on just before it.)
				!c.reactions.some((r) => r.home && r.t > f.t0 - 9000 && r.t < f.there),
		);
		assert.isAbove(shots.length, 5);
		for (const f of shots) {
			assert.isAbove(f.there, f.t0);
			assert.isAtLeast(f.t1, f.there);
			const up =
				levelAt(tl, f.there - 20, night) - levelAt(tl, f.t0 - 800, night);
			assert.isAbove(up * CROWD_SPAN, 0.8);
		}
	});

	test("the crowd as the stands show it, and the organ's riffs", () => {
		const night = { playoffs: true, full: 1 };
		for (let t = 0; t < tl.end; t += 499) {
			const v = crowdLevelAt(tl, t, night);
			assert.isAtLeast(v, 0);
			assert.isAtMost(v, 1);
		}
		const riffs = riffsOf(tl);
		for (let k = 1; k < riffs.length; k++) {
			assert.isAbove(riffs[k]!, riffs[k - 1]!);
		}
	});
});
