import { assert, beforeAll, describe, test } from "vitest";
import { simRealGame } from "./realGameForTests.ts";
import { assistedOdds, blockedOdds, pastTheBlock } from "./shotOdds.ts";

// Which shots are blocked and which are off a pass, against the NBA's of
// 2023-24 (see shotOdds.ts).

const GAMES = 120;

describe("over whole games", () => {
	const blocks: Record<string, number> = {};
	const made = {
		three: { all: 0, assisted: 0 },
		big: { all: 0, assisted: 0 },
		small: { all: 0, assisted: 0 },
	};

	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			const { events, players } = await simRealGame(12000 + seed);
			const hgt = new Map(players.map((p) => [p.pid, p.ratings.hgt]));
			for (const e of events) {
				if (/^blk/.test(e.type)) {
					blocks[e.type] = (blocks[e.type] ?? 0) + 1;
				}
				const who = /^tp/.test(e.type)
					? "three"
					: !/^fg(AtRim|LowPost|MidRange)/.test(e.type)
						? undefined
						: hgt.get(e.pid) >= 58
							? "big"
							: hgt.get(e.pid) < 45
								? "small"
								: undefined;
				if (who) {
					made[who].all += 1;
					made[who].assisted += e.pidAst === undefined ? 0 : 1;
				}
			}
		}
	}, 60_000);

	test("most blocks at the rim, few on threes", () => {
		const all = Object.values(blocks).reduce((sum, n) => sum + n, 0);
		assert.approximately(all / GAMES, 11, 2.5);
		// (NBA .06 and .77; fewer of our shots are at the rim.)
		assert.isBelow(blocks.blkTp! / all, 0.12);
		assert.isAbove((blocks.blkAtRim! + (blocks.blkPutBack ?? 0)) / all, 0.45);
	});

	test("big men are found, small men make their own, threes are off a pass", () => {
		const share = ({ all, assisted }: { all: number; assisted: number }) =>
			assisted / all;
		// NBA .84, .65 (putbacks too) and .43
		assert.approximately(share(made.three), 0.84, 0.05);
		assert.approximately(share(made.big), 0.7, 0.1);
		assert.approximately(share(made.small), 0.43, 0.1);
	});
});

test("as many go in and as many are fouled however often it is blocked", () => {
	const shot = { probMake: 0.6, probMissAndFoul: 0.3 };
	const outcome = (blocked: number, s: typeof shot) => ({
		make: (1 - blocked) * s.probMake,
		foul: (1 - blocked) * (1 - s.probMake) * s.probMissAndFoul,
	});
	const usual = outcome(0.06, shot);
	for (const type of ["atRim", "lowPost", "midRange", "threePointer"]) {
		const blocked = blockedOdds(0.06, type);
		const now = outcome(blocked, pastTheBlock(shot, 0.06, blocked));
		assert.approximately(now.make, usual.make, 1e-9);
		assert.approximately(now.foul, usual.foul, 1e-9);
	}
	// Putbacks and tips have their own odds.
	assert.strictEqual(blockedOdds(0.06, "putBack"), 0.06);
});

test("stays a probability at any setting", () => {
	const p = { dribbling: 0.5, passing: 0.5, shootingAtRim: 0.5 };
	for (const prob of [0, 0.5, 1, 7]) {
		for (const type of ["atRim", "threePointer"] as const) {
			for (const x of [
				blockedOdds(prob, type),
				assistedOdds(prob, type, p, [p, p]),
			]) {
				assert.isAtLeast(x, 0);
				assert.isAtMost(x, 1);
			}
			const past = pastTheBlock(
				{ probMake: 1.1, probMissAndFoul: 0.3 },
				prob,
				blockedOdds(prob, type),
			);
			assert.isTrue(past.probMake >= 0 && past.probMake <= 1);
			assert.isTrue(Number.isFinite(past.probMissAndFoul));
		}
	}
	assert.strictEqual(blockedOdds(0, "atRim"), 0);
	assert.strictEqual(assistedOdds(0, "atRim", p, [p]), 0);
});
