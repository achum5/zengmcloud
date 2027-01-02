import { describe, expect, test } from "vitest";
import { pickShotSpots } from "../../../common/shotSpots.ts";
import { simRealGame } from "./realGameForTests.ts";

// What the game's twos are (see common/shotKinds.ts) against the NBA's,
// 2023-24, all 1,230 games by the league's play-by-play: attempts a game,
// both teams. (Hooks from 4 ft out: .9 more a game are let go at the rim, where
// ours are layups and dunks.)
const NBA = {
	hook: 4.5,
	floater: 14.8,
	fade: 9,
	stepBack: 3.2,
	stepBackThree: 5.8,
	dunk: 10.6,
};
const GAMES = 60;

describe("the shots a game has, by what they are", () => {
	test("as many hooks, floaters, fadeaways, step-backs and dunks as an NBA game, by the men who take them", async () => {
		const n: Record<string, number> = {};
		const by = { big: { shots: 0, hook: 0 }, small: { shots: 0, hook: 0 } };
		const threes = {
			own: { shots: 0, back: 0 },
			assisted: { shots: 0, back: 0 },
			missed: { shots: 0, back: 0 },
		};
		for (let seed = 0; seed < GAMES; seed++) {
			const { events, players } = await simRealGame(7000 + seed);
			const keys = Object.keys(players[0]!.ratings!);
			const of = Object.fromEntries(
				players.map((p) => [
					p.pid,
					keys.map((k) => (p.ratings as Record<string, number>)[k]!),
				]),
			);
			const list: any[] = events.filter(
				(e: any) => e.type !== "stat" && e.type !== "sub",
			);
			pickShotSpots(list, seed, { ratings: { keys, of }, era: 1 });
			for (const [i, e] of list.entries()) {
				const next = list[i + 1];
				if (!next || String(next.type).startsWith("pf")) {
					continue;
				}
				if (e.kind !== undefined && /^fga/.test(e.type)) {
					if (/^fgaTp/.test(e.type)) {
						expect(["stepBack", "jumper"]).toContain(e.kind);
						const own = !/^tp/.test(next.type)
							? "missed"
							: next.pidAst === undefined
								? "own"
								: "assisted";
						threes[own].shots += 1;
						if (e.kind === "stepBack") {
							n.stepBackThree = (n.stepBackThree ?? 0) + 1;
							threes[own].back += 1;
						}
						continue;
					}
					expect(["fgaLowPost", "fgaMidRange"]).toContain(e.type);
					n[e.kind] = (n[e.kind] ?? 0) + 1;
					const tall = of[e.pid]![keys.indexOf("hgt")]!;
					const size = tall >= 58 ? "big" : tall < 45 ? "small" : undefined;
					if (size) {
						by[size].shots += 1;
						by[size].hook += e.kind === "hook" ? 1 : 0;
					}
				}
				if (e.dunk) {
					expect(e.type).toMatch(/^(fg|miss|blk)(AtRim|PutBack)/);
					n.dunk = (n.dunk ?? 0) + 1;
				}
			}
		}
		for (const [kind, most] of Object.entries(NBA)) {
			const ours = (n[kind] ?? 0) / GAMES;
			expect(ours, kind).toBeGreaterThan(most * 0.8);
			// (These rosters step back for 7.4 threes a game, +- .15 over 400 games.)
			expect(ours, kind).toBeLessThan(
				most * (kind === "stepBackThree" ? 1.45 : 1.25),
			);
		}
		// (NBA: 12% of the tallest men's twos, 1% of the smallest's.)
		expect(by.big.hook / by.big.shots).toBeGreaterThan(0.08);
		expect(by.small.hook / by.small.shots).toBeLessThan(0.04);
		// (NBA: 33% of the threes a man made himself, 3.5% of those off a pass.)
		expect(threes.own.back / threes.own.shots).toBeGreaterThan(0.2);
		expect(threes.assisted.back / threes.assisted.shots).toBeLessThan(0.06);
	}, 60_000);
});
