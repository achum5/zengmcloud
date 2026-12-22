import { afterAll, assert, beforeAll, test } from "vitest";
import { clockGame, clockGameScore } from "../../../common/clockGame.ts";
import { COLLEGE_GID_MIN, schoolTid } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import { liveBook } from "../../../common/liveFacts.ts";
import type { LiveScore } from "../../../common/types.ts";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { setLiveSpoilerProvider } from "../../util/liveSpoilers.ts";
import { placeCollegePlayer } from "../collegeLevel/players.ts";
import { simCollegeGames } from "../collegeLevel/sim.ts";
import { player } from "../index.ts";
import { liveLines } from "./liveGames.ts";
import { liveBoard } from "./liveProps.ts";
import { setLiveScreen } from "./liveScreen.ts";

// A college game a league mate is playing live: the college book has it, with
// props, by the college rules.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const GID = COLLEGE_GID_MIN + 1;
let at: (part: number) => LiveScore;

beforeAll(async () => {
	resetG();
	const season = 2016;
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, season + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			await player.develop(p, 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: season };
			placeCollegePlayer(p, season);
			players.push(p);
		}
	}
	await resetCache({ players });
	// (With nothing on disk.)
	await importNode("fake-indexeddb/auto");
	idb.league = await connectLeague(9973);
	await putTestSchools([0, 1, 2, 3]);
	await simCollegeGames(
		[
			{
				gid: GID,
				day: 1,
				homeTid: schoolTid(0),
				awayTid: schoolTid(1),
				kind: "reg",
			},
		],
		GID,
	);
	const row = (await idb.cache.games.get(GID))!;
	const game = clockGame({
		...row,
		onClock: { tipAt: 0, msPerMinute: 60_000 },
	} as any)!;
	at = (part) => clockGameScore(game, part * game.endsAt);
	setLiveSpoilerProvider(() => ({
		watching: new Set(),
		room: new Set([GID]),
	}));
});

afterAll(() => {
	setLiveSpoilerProvider(undefined);
	setLiveScreen({ games: () => [], book: () => undefined });
});

test("a college game being played live has its lines and props", async () => {
	const row = (await idb.cache.games.get(GID))!;
	const book = liveBook(row)!;
	for (const part of [0.1, 0.5, 0.8]) {
		const score = at(part);
		setLiveScreen({ games: () => [{ gid: GID, score }], book: () => book });
		assert.deepEqual(await liveLines(false), []);
		const [line] = await liveLines(true);
		assert.isFalse(line!.suspended);
		assert.strictEqual(line!.home.tid, schoolTid(0));
		assert.isDefined(line!.schools![schoolTid(1)]);
		assert.isAbove(line!.total!.line, score.pts[0] + score.pts[1]);
		const board = (await liveBoard(GID))!;
		assert.isAtLeast(board.home.players.length, 5);
		assert.isAtLeast(board.away.teamProps.length, 3);
		assert.isDefined(board.going.schools![schoolTid(0)]);
	}
});
