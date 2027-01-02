import { assert, describe, test } from "vitest";
import {
	clipOfPlay,
	countPlayerHighlights,
	filterPlayerHighlights,
	isLine,
} from "../../../util/filterPlayerHighlights.ts";
import { snapForCursor } from "./director.ts";
import { clipDipAt } from "./timelineBits.ts";
import { clipStopAt } from "./playback.ts";
import { buildFouls, foulsAt } from "./scoreBug.ts";
import { evalBall, evalPlayer, shownAt } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { buildClocks, gameClockAt } from "./clock.ts";
import { benchStates } from "./scene.ts";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import { COURT_W } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import { playedGame, gidOf, playedCourt } from "./testGame.ts";

const body = bodyOf();

describe("3D highlight reels", () => {
	test("each clip is cut to, under way, with a dip to black", () => {
		for (const seed of ["hl1", "hl2"]) {
			const { events, players } = playedGame(seed, 120);
			const pid = [1, 2, 3, 4, 5]
				.map((p) => ({ p, n: countPlayerHighlights(events, p) }))
				.sort((a, b) => b.n - a.n)[0]!.p;
			const reel = filterPlayerHighlights(events, pid);
			const starts = reel.filter((e) => e.clipStart === true).length;
			assert.isAbove(starts, 5);
			const tl = playedCourt({ events: reel, players, gid: gidOf(seed) });
			assert.strictEqual(tl.clips?.length, starts);
			for (const c of tl.clips!) {
				assert.strictEqual(clipDipAt(tl, c), 1);
				// Just after the cut: the ball up top in somebody's hands, in the
				// half court, everybody in the picture's half of the floor.
				const t = c + 50;
				const b = evalBall(tl, t, () => body);
				assert.isDefined(b.holder, `${seed} @${c}`);
				const at = evalPlayer(tl, b.holder!, t);
				const side = Math.sign(at.x - COURT_W / 2);
				for (const p of players) {
					const st = evalPlayer(tl, p.pid, t);
					if (st.shown && st.y > 0 && st.y < 50) {
						assert.isAbove(
							(st.x - COURT_W / 2) * side,
							-4,
							`${seed} @${c}: ${p.pid}`,
						);
					}
				}
			}
			// No long fast-forwards between clips: each clip's first line comes
			// soon after the cut.
			for (const c of tl.clips!) {
				const beat = tl.beats.find((x) => x.actionStart > c)!;
				assert.isBelow(beat.actionStart - c, 20_000, `${seed} @${c}`);
			}
		}
	}, 120_000);

	// A reel cuts the game between his plays out - so a man can come into a
	// clip already on the move, with nothing of his before it. The 3D court
	// plays every player's reel (it used to throw on some, and the page fell
	// back to the 2D court for them).
	test("every player's reel plays on the 3D court", () => {
		let reels = 0;
		for (const seed of ["e", "h"]) {
			const { events, players } = playedGame(seed, 150);
			for (const p of players) {
				if (countPlayerHighlights(events, p.pid) === 0) {
					continue;
				}
				const reel = filterPlayerHighlights(events, p.pid);
				const tl = playedCourt({ events: reel, players, gid: 1 });
				assert.isAbove(tl.end, 0, `${seed}: ${p.pid}`);
				reels += 1;
			}
		}
		assert.isAbove(reels, 20);
	}, 120_000);
	// One play opened on its box score: just it, cut to - its possession's
	// lead-up and the play - staged on its own in a moment.
	// (Any play opened under its row on the play-by-play, too.)
	test("a highlight on its own plays from a cut to the play, quickly", () => {
		const { events, players } = playedGame("hl1", 120);
		const NOT_PLAYS = new Set([
			"sub",
			"timeout",
			"injury",
			"period",
			"gameOver",
		]);
		let clips = 0;
		let shots = 0;
		for (let i = 0; i < events.length; i++) {
			const e = events[i]!;
			if (!isLine(e) || NOT_PLAYS.has(e.type)) {
				continue;
			}
			// (A shot's row: from the line before - the shot - to this one.)
			const shot =
				e.type === "tp" || e.type === "fgAtRim" || e.type === "blkAtRim";
			let first = i;
			if (shot) {
				first = i - 1;
				while (first > 0 && !isLine(events[first])) {
					first -= 1;
				}
				shots += 1;
			}
			const clip = clipOfPlay(events, first, i + 1);
			const at0 = performance.now();
			const tl = playedCourt({ events: clip.events, players, gid: 1 });
			const ms = performance.now() - at0;
			assert.isBelow(ms, 1500);
			assert.isAtMost(tl.clips?.length ?? 0, 1);
			// From where it starts to the play: the cut on the way, and no long
			// way to go.
			const from = snapForCursor(tl, clip.start);
			const to = clipStopAt(tl, clip.end);
			const play = tl.beats.find((b) => b.i === clip.end - 1);
			assert.isDefined(play, `${i}`);
			if (tl.clips?.length) {
				assert.isAtMost(from, tl.clips[0]!);
				assert.isAtLeast(play!.actionStart, tl.clips[0]!);
			}
			// (As it plays: the dead stretches in it run through fast.)
			let wall = 0;
			for (let t = from; t < to; t += 50) {
				wall += 50 / fastAt(tl, t);
			}
			assert.isBelow(wall, 17_000, `${i} ${e.type}`);
			assert.isAbove(to, play!.actionStart);
			clips += 1;
		}
		assert.isAbove(shots, 10);
		assert.isAbove(clips, 100);
	}, 120_000);
	// Cut to from the start of the period (the last line kept before it), it
	// starts as the play does: the clock at the play's time, not run down to
	// it from the start of the quarter - and both benches sat in their
	// places, not still walking back from the break.
	test("a play shown on its own starts from the cut: its clock, the benches sat", () => {
		const { events, players } = playedGame("hl1", 120);
		const roster = players.map((p) => ({ pid: p.pid, team: p.team }));
		const coaches = crewFor(gidOf("hl1"), undefined, undefined).filter(
			(m) => m.role === "coach",
		);
		let checked = 0;
		for (let i = 0; i < events.length; i++) {
			const e = events[i]!;
			if (e.type !== "tp" && e.type !== "fgAtRim") {
				continue;
			}
			const clip = clipOfPlay(events, i, i + 1);
			const tl = playedCourt({ events: clip.events, players, gid: 1 });
			const cut = tl.clips?.[0];
			const first = clip.events.find((x) => x.clipStart === true);
			if (cut === undefined || typeof first?.clock !== "number") {
				continue;
			}
			const clocks = buildClocks(tl, clip.events);
			for (const dt of [50, 1000, 3000]) {
				const shown = gameClockAt(clocks, cut + dt);
				assert.isDefined(shown, `${i}`);
				assert.isAtMost(shown!, first.clock + 30, `${i} at cut + ${dt}`);
			}
			for (let t = cut + 50; t < cut + 4000; t += 250) {
				const onFloor = new Set(
					roster.filter((p) => shownAt(tl, p.pid, t)).map((p) => p.pid),
				);
				for (const x of benchStates(
					{ tl, roster, now: t, moment: { t } },
					onFloor,
				)) {
					assert.notStrictEqual(x.st.anim, "walk", `${i}: ${x.st.pid} at ${t}`);
				}
				// (Nor either coach out on the floor, on his way back from it:
				// in his box, off it.)
				for (const st of crewAt(tl, t, coaches).states) {
					assert.isBelow(st.y, 0, `${i}: coach at ${t}`);
				}
			}
			checked += 1;
		}
		assert.isAbove(checked, 10);
	}, 120_000);
	// And its score bug has the period's team fouls before it, not none.
	test("a play shown on its own has the period's fouls so far", () => {
		const { events, players } = playedGame("hl2", 120);
		let checked = 0;
		for (let i = 0; i < events.length; i++) {
			const e = events[i]!;
			if (e.type !== "tp" && e.type !== "fgAtRim") {
				continue;
			}
			// (As the whole game had them by then.)
			const had: [number, number] = [0, 0];
			for (let j = 0; j < i; j++) {
				const x = events[j]!;
				if (x.type === "period" || x.type === "overtime") {
					had[0] = 0;
					had[1] = 0;
				} else if (/^pf/.test(x.type) && (x.t === 0 || x.t === 1)) {
					had[x.t as 0 | 1] += 1;
				}
			}
			const clip = clipOfPlay(events, i, i + 1);
			const tl = playedCourt({ events: clip.events, players, gid: 1 });
			const play = tl.beats.find((b) => b.i === clip.end - 1)!;
			assert.deepEqual(
				foulsAt(buildFouls(tl, clip.events), play.actionStart).fouls,
				had,
				`${i}`,
			);
			checked += had[0] + had[1] > 0 ? 1 : 0;
		}
		assert.isAbove(checked, 5);
	}, 120_000);
});
