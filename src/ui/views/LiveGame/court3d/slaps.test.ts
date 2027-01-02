import { assert, describe, test } from "vitest";
import { compileCourt } from "./director.ts";
import {
	bodyPoint,
	evalPlayer,
	handWorld,
	poseOf,
	shownAt,
} from "./evaluate.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { benchStates } from "./scene.ts";
import { handsAt, handsMeet, type Hands } from "./slaps.ts";
import { fakeGame, stepped } from "./testGame.ts";

// HANDS THAT MEET (see slaps.ts): the man coming off slaps hands along his
// bench, the five with those out to meet them at a timeout - palm on palm,
// whatever else the two of them are doing.

describe("hands that meet", () => {
	const gameOf = (seed: string) => {
		const { events, players } = fakeGame(seed, 90, undefined, 14);
		return {
			tl: compileCourt({ events, players, gid: 5, step: stepped }),
			roster: players.map((p) => ({ pid: p.pid, team: p.team })),
		};
	};
	let { tl, roster } = gameOf("bench ring");
	const body = bodyOf();
	const frame = (t: number) => ({ tl, roster, now: t, moment: { t } });
	const all = (t: number) => {
		const on = roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid);
		return [
			...on.map((pid) => evalPlayer(tl, pid, t)),
			...benchStates(frame(t), new Set(on)).map((b) => b.st),
		];
	};
	const met = (hands: Hands[], t: number) => {
		const st = handsMeet(all(t), hands, t, () => body);
		const at = (pid: number) => {
			const s = st.find((x) => x.pid === pid)!;
			return [handWorld(s, body, "near"), handWorld(s, body, "far")];
		};
		return at;
	};

	test("a man coming off has hands slapped along his bench", () => {
		let men = 0;
		let slaps = 0;
		let far = 0;
		const first = { tl, roster };
		for (const seed of ["", "b1", "b2", "b3", "b4", "b5"]) {
			({ tl, roster } = seed ? gameOf(seed) : first);
			for (const sd of tl.sitDowns ?? []) {
				const seen = new Map<number, Hands & { kind: "slap" }>();
				for (let t = sd.t - 8000; t < sd.t; t += 100) {
					for (const h of handsAt(frame(t))) {
						if (h.kind === "slap" && h.a === sd.pid) {
							seen.set(h.t, h);
						}
					}
				}
				men++;
				slaps += seen.size;
				for (const h of seen.values()) {
					const at = met([h], h.t + 20);
					let close = Infinity;
					for (const p of at(h.a)) {
						for (const q of at(h.b)) {
							close = Math.min(
								close,
								Math.hypot(p.x - q.x, p.y - q.y, p.z - q.z),
							);
						}
					}
					far += close > 0.35 ? 1 : 0;
				}
			}
			if (!seed) {
				// (By chance a few more or fewer in any one game: 0.35 to 1 a man over
				// whole games, more on a long bench like this one.)
				assert.isAtLeast(slaps / men, 1);
			}
		}
		({ tl, roster } = first);
		// (9% over 31 games, 326 slaps. One game has 18 at the most, and came out
		// anywhere from none short to 5: so six of them, 75 or so.)
		assert.isBelow(far / slaps, 0.2);
	});

	test("a hand on his shoulder is on his shoulder", () => {
		const seen = new Map<string, Hands & { kind: "shoulder" }>();
		for (const h of tl.huddles ?? []) {
			for (let t = h.called; t < h.t1; t += 400) {
				for (const x of handsAt(frame(t))) {
					if (x.kind === "shoulder") {
						seen.set(`${x.a} ${x.t0}`, x);
					}
				}
			}
		}
		assert.isAtLeast(seen.size, 10);
		for (const h of seen.values()) {
			const t = (h.t0 + h.t1) / 2;
			const at = met([h], t);
			const b = all(t).find((x) => x.pid === h.b)!;
			const sk = skeleton(body, poseOf(b));
			const close = Math.min(
				...at(h.a).flatMap((p) =>
					[sk.armR.root, sk.armL.root].map((r) => {
						const q = bodyPoint(b, r);
						return Math.hypot(p.x - q.x, p.y - q.y, p.z - q.z);
					}),
				),
			);
			assert.isBelow(close, 1, `${h.a} on ${h.b} at ${t}, ${b.anim}`);
		}
	});
});
