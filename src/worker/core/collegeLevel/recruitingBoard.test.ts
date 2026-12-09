import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import type { Player } from "../../../common/types.ts";
import {
	schoolInfoCacheOf,
	schoolTid,
	shownFuzz,
} from "../../../common/college.ts";
import { getPlayer } from "../../views/player.ts";
import { getRecruits, startRecruitingClass } from "./recruiting.ts";
import { recruitingBoard } from "./recruitingBoard.ts";
import { genRosters, makeSchools } from "./setup.ts";

// A recruit's ovr, pot and NIL ask are the same on the Recruiting page (any
// school's) as on his player page: one source, as BBGM's Free Agents page
// and player page agree. In a shared league (several users' teams) BBGM
// shows true ratings, and so does the Recruiting page.

const SEASON = 2026;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(5);
	return () => {
		Math.random = realRandom;
	};
});

test(
	"the Recruiting page and a recruit's player page show the same numbers",
	{ timeout: 120_000 },
	async () => {
		resetG();
		g.setWithoutSavingToDB("season", SEASON);
		g.setWithoutSavingToDB("collegeLevel", true);
		// (No relatives: no database to find them in - relatives.ts.)
		g.setWithoutSavingToDB("sonRate", 0);
		g.setWithoutSavingToDB("brotherRate", 0);
		g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
		const { schools: all } = makeSchools();
		const schools = all.filter((_, i) => i % 4 === 0);
		g.setWithoutSavingToDB("schoolInfoCache", schoolInfoCacheOf(all));
		await resetCache({});
		for (const s of schools) {
			await idb.cache.schools.put(s);
		}
		for (const p of await genRosters(schools)) {
			await player.updateValues(p as Player);
			await idb.cache.players.add(p);
		}
		await startRecruitingClass();

		// You coach a small program; the page is a big one's.
		const bySize = [...schools].sort((a, b) => b.prestige - a.prestige);
		const yours = bySize.at(-1)!;
		const theirs = bySize[0]!;
		g.setWithoutSavingToDB("userSid", yours.sid);
		g.setWithoutSavingToDB("collegeUserSids", [yours.sid]);

		// Some scouting done on a few, so the fuzz isn't the same for all.
		const recruits = await getRecruits();
		for (const p of recruits.slice(0, 10)) {
			p.recruit!.coached = {
				...p.recruit!.coached,
				[yours.sid]: { effort: 0, scout: 6 },
			};
			await idb.cache.players.put(p);
		}

		const check = async (shared: boolean) => {
			g.setWithoutSavingToDB(
				"userTids",
				shared ? [schoolTid(yours.sid), 0, 1] : [0],
			);
			const board = await recruitingBoard(undefined, theirs.sid);
			assert.isAbove(board.recruits.length, 5);
			let fuzzed = 0;
			for (const r of board.recruits) {
				const pRaw = (await idb.cache.players.get(r.pid))!;
				const page = (await getPlayer(pRaw))!;
				const pageRow = page.ratings.at(-1)!;
				const pageAsk = (await recruitingBoard(r.pid)).recruits[0]!.ask;
				assert.strictEqual(r.ratings.ovr, pageRow.ovr, `ovr ${r.name}`);
				assert.strictEqual(r.ratings.pot, pageRow.pot, `pot ${r.name}`);
				assert.strictEqual(r.ask, pageAsk, `ask ${r.name}`);

				const row = pRaw.ratings.at(-1)!;
				const fuzz = shared ? 0 : shownFuzz(pRaw.recruit!, yours.sid);
				assert.strictEqual(
					r.ratings.ovr,
					Math.round(Math.min(100, Math.max(0, row.ovr + fuzz))),
				);
				if (r.ratings.ovr !== row.ovr) {
					fuzzed += 1;
				}
			}
			if (shared) {
				// BBGM: no fuzz with several users' teams.
				assert.strictEqual(fuzzed, 0);
			} else {
				assert.isAbove(fuzzed, 0);
			}
		};
		await check(false);
		await check(true);
	},
);
