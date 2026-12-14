import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { game, league, phase, season } from "../index.ts";
import { getUpcoming } from "../../views/schedule.ts";
import { forgetPlannedPlayThrough } from "./playThrough.ts";

// The smart CPU decides whether each of its hurt players plays through it, and
// the line every page quotes for a game reads those calls. The device that
// sims a night isn't always the one that quoted it - a league mate's phone,
// or this one after a reload - and it plans again before the games. The
// playoffs drew up a new round after the night's plan, so a new round's
// first games were quoted off a plan that hadn't seen them, and a phone that
// planned again at tip-off played them with other calls: the line moved
// (MIL -10 on the road quoted, -4.5 kept).

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createArenaLeague(9715);
	// Hurt often, so every round has CPU teams with calls to make.
	await league.setGameAttributes({
		smartCpu: true,
		nbaCalendar: true,
		injuryRate: 0.0015,
	});
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	for (let i = 0; i < 3; i++) {
		await game.play(1, conditions);
	}
	await phase.newPhase(PHASE.PLAYOFFS, conditions);
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
});

test(
	"a playoff line quoted before tip-off is the one kept, whichever phone sims the night",
	{ timeout: 900_000 },
	async () => {
		const rows: { gid: number; quoted?: number; saved?: number }[] = [];
		let hurtCpuNights = 0;
		for (let night = 0; night < 120; night++) {
			if (g.get("phase") !== PHASE.PLAYOFFS) {
				break;
			}
			const today = (await season.getSchedule(true))[0]?.day;
			if (today === undefined) {
				break;
			}
			const quoted = new Map(
				(await getUpcoming({ day: today })).map((x) => [x.gid, x.spread]),
			);
			const userTids = g.get("userTids");
			const hurt = await idb.cache.players.indexGetAll("playersByTid", [
				0,
				Infinity,
			]);
			if (
				hurt.some(
					(p) => p.injury.gamesRemaining > 0 && !userTids.includes(p.tid),
				)
			) {
				hurtCpuNights += 1;
			}

			// Simmed by a phone that hasn't planned this night.
			forgetPlannedPlayThrough();
			await game.play(1, conditions);

			const played = await idb.merged.games.getAll({
				season: g.get("season"),
			});
			for (const [gid, spread] of quoted) {
				const gm = played.find((x) => x.gid === gid);
				if (gm) {
					rows.push({ gid, quoted: spread, saved: gm.spread });
				}
			}
		}

		assert.isAbove(rows.length, 40);
		assert.isAbove(hurtCpuNights, 10);
		const off = rows.filter(
			(r) => r.quoted === undefined || r.quoted !== r.saved,
		);
		assert.deepEqual(off, [], "quoted vs saved");
	},
);
