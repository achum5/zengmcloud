import { assert, describe, test } from "vitest";
import { compile } from "./testGame.ts";

// A MAN ON A RUN HAS IT IN HIM: his third field goal in a row, and every one
// after while it lasts, it is on his face - and he lets it out with his arms
// more than a man with one basket does, though not every time (on film, four
// scorers in five just turn and get back - see outburst.ts).

// What a man does letting it out, all of him (play stopped) or an arm (on
// his way back).
const ALL_OF_HIM = new Set([
	"fistPump",
	"roar",
	"roarUp",
	"flex",
	"armsWide",
	"skyPoint",
	"tooSmall",
	"raiseRoof",
	"chestPound",
	"chestBump",
	"jerseyTug",
	"celebrate",
	"celebrateBoth",
	"threeUp",
	"goggles",
	"shush",
	"iceVeins",
	"shimmy",
	"nightNight",
	"thanks",
	"point",
]);
const ARM = new Set(["fist", "flex", "pound", "three", "as"]);

const isMake = (type: string) =>
	type === "fgPutBack" ||
	/^(fg(AtRim|LowPost|MidRange)|tp)(AndOne)?$/.test(type);
const isMiss = (type: string) =>
	type === "missPutBack" || /^miss(AtRim|LowPost|MidRange|Tp)$/.test(type);

describe("hot hand", () => {
	test("a man's third make in a row, and on: it shows on him", () => {
		let runs = 0;
		let runArms = 0;
		let makes = 0;
		let arms = 0;
		const quiet: string[] = [];
		for (const seed of ["hot-a", "hot-b", "hot-c", "hot-d"]) {
			const { events, tl } = compile(seed, 160);
			const inARow = new Map<number, number>();
			let shooter: number | undefined;
			for (let i = 0; i < events.length; i++) {
				const e = events[i] as any;
				const type = e?.type;
				if (typeof type !== "string") {
					continue;
				}
				if (/^fga/.test(type)) {
					shooter = e.pid;
					continue;
				}
				if (/^blk/.test(type)) {
					if (shooter !== undefined) {
						inARow.set(shooter, 0);
					}
					continue;
				}
				if (isMiss(type)) {
					inARow.set(e.pid, 0);
					continue;
				}
				if (!isMake(type)) {
					continue;
				}
				const run = (inARow.get(e.pid) ?? 0) + 1;
				inARow.set(e.pid, run);
				const beat = tl.beats.find((b) => b.i === i);
				const tr = tl.tracks.get(e.pid);
				if (!beat || !tr) {
					continue;
				}
				// (From the basket to a few seconds after it.)
				const from = beat.actionStart;
				const to = beat.end + 3000;
				const did =
					tr.acts.some(
						(a) => ALL_OF_HIM.has(a.anim) && a.t0 >= from && a.t0 <= to,
					) ||
					tr.arms.some((g) => ARM.has(g.kind) && g.t0 >= from && g.t0 <= to);
				if (run < 3) {
					makes += 1;
					arms += did ? 1 : 0;
					continue;
				}
				runs += 1;
				runArms += did ? 1 : 0;
				if (!tr.felt?.some((f) => f.joy > 0.2 && f.t0 >= from && f.t0 <= to)) {
					quiet.push(`${seed}: ${e.pid} make ${run} in a row (${type})`);
				}
			}
		}
		assert.isAbove(runs, 3, "games with men on a run");
		// (Long enough between them, it has worn off by the third.)
		assert.isAtMost(quiet.length, runs * 0.25, quiet.join("; "));
		// (How much likelier his arms are with it: outburst.test.ts, over more of
		// them than a few games have.)
		assert.isBelow(runArms / runs, 0.7);
		assert.isBelow(arms / makes, 0.45);
	}, 480_000);
});
