import { afterAll, assert, beforeAll, test, vi } from "vitest";
import { PHASE } from "../../../common/constants.ts";
import { clockReaches, type LeagueClock } from "../../../common/leagueClock.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { setRoomClockOffset } from "../../../common/roomClock.ts";
import { createArenaLeague } from "../../../test/arena/runLeague.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { liveClockGames } from "../../util/clockGames.ts";
import { g } from "../../util/index.ts";
import { closeClockDay, getClockDay, simTips } from "../game/clockDay.ts";
import { league, phase, season } from "../index.ts";
import { setAfterActionHook } from "./afterActionHook.ts";
import { captureChangeset } from "./changeset.ts";
import { createCloseFinishes } from "./closeFinish.ts";
import { channelPost } from "./discord.ts";
import { leagueBoards } from "./leaguePosts.ts";
import {
	buildNotifications,
	type ChannelPost,
	type SyncNotification,
} from "./notifications.ts";

// A REAL LEAGUE'S PHONE MESSAGES, a few weeks of its season simmed a day at a
// time and then nights live by the league's clock: each kind comes, says what
// is so, fits a lock screen, and gives nothing away.

const conditions = {} as any;
const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const START = 1_800_000_000_000;
const DAY_MS = 20 * 60_000;
const USERS = [0, 1, 2];

const pushes: SyncNotification[] = [];
const told = new Set<string>();
const toldDiscord = new Set<string>();
const posts: ChannelPost[] = [];
const forPhones = ({ title, body, targetTids, onceId }: SyncNotification) => ({
	title,
	body,
	targetTids,
	onceId,
});
// Runs it as a page's action would, and says what the room would be told.
const act = async (label: string, run: () => Promise<any>) => {
	const drain = async (silent = false) => {
		const changeset = await captureChangeset();
		if (changeset.changes.length > 0 && !silent) {
			const opts = { isHost: true, authorName: "Alex" };
			const phones = await buildNotifications(label, changeset, {
				...opts,
				told,
			});
			pushes.push(...phones);
			const discord = await buildNotifications(label, changeset, {
				...opts,
				told: toldDiscord,
				discord: true,
			});
			// (A league with a Discord has the same phones ring.)
			assert.sameDeepMembers(
				discord
					.filter(({ targetTids }) => targetTids?.length !== 0)
					.map(forPhones),
				phones.map(forPhones),
			);
			posts.push(...discord.flatMap((push) => channelPost(push) ?? []));
		}
		return true;
	};
	changeTracker.enable();
	changeTracker.reset();
	setAfterActionHook(async (_type, _name, options) => drain(options?.silent));
	await changeTracker.runCaptured(run);
	await drain();
	await idb.cache.flush();
	changeTracker.disable();
};

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(7);
	(idb as any).league = undefined;
	vi.useFakeTimers({ toFake: ["Date"], now: START });
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	vi.useRealTimers();
	setRoomClockOffset(0);
	changeTracker.disable();
	changeTracker.reset();
});

test("weeks of a season", async () => {
	await createArenaLeague(9971);
	await league.setGameAttributes({ nbaCalendar: true });
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await league.setGameAttributes({ userTids: USERS });
	const near: number[] = [];
	const { play } = (await import("../game/index.ts")).default;
	for (let i = 0; i < 15; i++) {
		await act("playMenu.day", () => play(1, conditions));
		if (i === 10) {
			// Every team's best man comes within two games of a round number.
			for (const tid of USERS) {
				const [p] = (await idb.cache.players.indexGetAll("playersByTid", tid))
					.filter(({ injury }) => injury.gamesRemaining === 0)
					.toSorted((a, b) => b.valueFuzz - a.valueFuzz);
				const row = p!.stats.at(-1)!;
				const pts = p!.stats.reduce((sum, { pts }) => sum + (pts ?? 0), 0);
				row.pts! += 5000 - Math.round((1.6 * row.pts!) / row.gp!) - pts;
				// (In since the league began: all of his career is on file.)
				p!.draft.year = p!.stats[0]!.season - 1;
				near.push(p!.pid);
				await idb.cache.players.put(p!);
			}
		}
	}

	// Nights live by the clock.
	const close: SyncNotification[] = [];
	const finishes = createCloseFinishes({
		room: () => ({
			readHoldingTids: async () => new Set<number>(),
			publishNotification: async (notification) => {
				close.push(notification);
				return true;
			},
		}),
		log: () => {},
	});
	for (const tid of USERS) {
		const t = (await idb.cache.teams.get(tid))!;
		t.simAtTip = true;
		await idb.cache.teams.put(t);
	}
	let at = START;
	for (let night = 0; night < 11; night++) {
		const today = await season.getSchedule(true);
		const day = (await getClockDay())!;
		const clock: LeagueClock = {
			opensAt: at,
			closesAt: at + DAY_MS,
			fromEt: day.fromEt,
		};
		const from = pushes.length;
		const tips = [...new Set(today.map(({ tip }) => tip!))].sort(
			(a, b) => a - b,
		);
		const tick = async (to: number) => {
			for (; at < to; at += 1000) {
				vi.setSystemTime(at);
				finishes.tick();
				await Promise.resolve();
			}
		};
		for (const through of tips) {
			await tick(Math.ceil(clockReaches(clock, through)));
			vi.setSystemTime(at);
			await act("autoPlay.tip", () =>
				simTips({ key: day.key, through, clock }, conditions),
			);
		}
		await tick(clock.closesAt);
		vi.setSystemTime(at);
		await act("autoPlay.close", () => closeClockDay(day.key, conditions));
		// News of a game still live waits for the end of it.
		const live = new Map(liveClockGames(at).map((game) => [game.gid, game]));
		for (const push of pushes.slice(from)) {
			const gid = Number(push.path?.split("/").at(-1));
			if (push.path?.startsWith("game_log/") && live.has(gid)) {
				assert.strictEqual(push.notBefore, live.get(gid)!.endsAt);
			}
		}
	}

	const news = pushes.filter(({ onceId }) => onceId !== undefined);
	const of = (kind: string) =>
		news.filter(({ onceId }) => onceId!.startsWith(`${kind}-`));
	assert.isNotEmpty(of("injury"));
	for (const { onceId, path } of of("milestone")) {
		assert.match(onceId!, /-pts-5000$/);
		assert.include(near, Number(path!.split("/").at(-1)));
	}
	assert.isNotEmpty(of("milestone"));
	assert.isNotEmpty(of("trade"));
	assert.isNotEmpty(close);
	// One a week for each of them (a week and a half of games in October).
	for (const tid of USERS) {
		const weeks = of("week").filter(({ targetTids }) =>
			targetTids!.includes(tid),
		);
		assert.isAtLeast(weeks.length, 3);
		assert.strictEqual(
			new Set(weeks.map(({ onceId }) => onceId)).size,
			weeks.length,
		);
	}
	// Each waits for every game it's news of, its team's own first of all.
	for (const { targetTids, onceId, gids } of of("week")) {
		const [, , , tid] = onceId!.split("-");
		assert.include(targetTids!, Number(tid));
		const row = await Promise.all(gids!.map((gid) => idb.cache.games.get(gid)));
		const own = row.filter((game) =>
			game?.teams.some((t) => t.tid === Number(tid)),
		);
		assert.isAtLeast(own.length, 2);
	}
	// Every team's in the league's Discord, and "you" are nobody there.
	const teams = new Set(posts.flatMap((post) => post.teams ?? []));
	assert.strictEqual(teams.size, g.get("numActiveTeams"));
	for (const { title, body = "", players = [] } of posts) {
		assert.notMatch(`${title} ${body}`, /undefined|nan|\?{3}|\byour?\b/i);
		assert.notStrictEqual(title, "");
		for (const { name } of players) {
			assert.match(name, /\w \w/);
		}
	}
	const { standings } = await leagueBoards();
	assert.strictEqual(
		standings!.tables.flatMap(({ rows }) => rows.split("\n")).length,
		g.get("numActiveTeams"),
	);

	const last = of("week").at(-1)!;
	assert.match(last.title, /^Your week: \d-\d, (up to|down to|still) \d+\w\w$/);
	for (const { title, body } of [...news, ...close]) {
		assert.notMatch(`${title} ${body}`, /undefined|NaN|\?{3}/);
		assert.isAtMost(title.length, 45, title);
	}
	assert.strictEqual(
		new Set(close.map(({ onceId }) => onceId)).size,
		close.length,
	);
}, 600_000);
