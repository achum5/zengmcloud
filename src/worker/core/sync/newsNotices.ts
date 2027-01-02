// PHONE MESSAGES ABOUT YOUR TEAM, past the scores (notifications.ts): a man
// lost to an injury, one a game from a round number, how the week went, a
// trade, the pick you're on the clock for. The title is the news itself, short
// enough that a phone shows all of it (about 40 characters on a lock screen,
// and four lines under it), and the body what it means to whoever reads it.

import {
	addDays,
	dayNumber,
	formatGameDate,
} from "../../../common/calendarDates.ts";
import { confShort } from "../../../common/confShort.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { atLevel, isCollegeGid } from "../../../common/college.ts";
import { pickTimeOf, pickTimeText } from "../../../common/draftTimes.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import type { DraftPick, Game, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { liveClockGame } from "../../util/clockGames.ts";
import { g, helpers } from "../../util/index.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import {
	careerRow,
	perGame,
	WATCH_STATS,
	type RoundSteps,
	type WatchStat,
} from "../../util/milestoneWatch.ts";
import {
	currentPlaces,
	type StandingsPlace,
} from "../../util/standingsPlaces.ts";
import { isServed } from "./draftNight.ts";
import getOrder from "../draft/getOrder.ts";
import { alertsOf } from "./gmAlerts.ts";
import type {
	ChannelPost,
	DraftTurn,
	SyncNotification,
} from "./notifications.ts";
import { nudgeId, stageKeyNow } from "./nudgeId.ts";
import { getRoomAutoPlay } from "./roomAutoPlayClock.ts";

export type NoticeTeam = {
	tid: number;
	region: string;
	name: string;
	disabled?: boolean;
};

// Waiting for the last of the games it's news of to be over (lateNotices.ts).
export const waitingFor = (
	notification: SyncNotification,
	games: readonly { gid: number }[],
): SyncNotification => {
	const ends = games.flatMap(({ gid }) => liveClockGame(gid)?.endsAt ?? []);
	return {
		...notification,
		gids: games.map(({ gid }) => gid),
		...(ends.length === 0 ? {} : { notBefore: Math.max(...ends) }),
	};
};

// A team in a sentence: by where it's from ("Charlotte gets ..."), or by its
// name where two are from the same place ("the Lakers get ...").
export const teamPlace = (
	teams: readonly NoticeTeam[],
	tid: number,
): { text: string; plural: boolean } => {
	const t = teams.find((row) => row.tid === tid);
	if (!t) {
		return { text: "Another team", plural: false };
	}
	const shared = teams.some(
		(row) => row.tid !== tid && !row.disabled && row.region === t.region,
	);
	return shared
		? { text: `the ${t.name}`, plural: true }
		: { text: t.region, plural: false };
};

// And as somewhere to play: "in Dallas", "at the Lakers".
export const placeToPlay = (teams: readonly NoticeTeam[], tid: number) => {
	const { text, plural: many } = teamPlace(teams, tid);
	return `${many ? "at" : "in"} ${text}`;
};

const capitalize = (text: string) =>
	`${text[0]!.toUpperCase()}${text.slice(1)}`;

const joinList = (items: readonly string[]) =>
	items.length <= 1
		? (items[0] ?? "")
		: `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`;

const plural = (n: number, noun: string) => `${n} ${noun}${n === 1 ? "" : "s"}`;

// (A team nobody runs has news too, for the league's Discord.)
const phonesOf = (tid: number) =>
	g.get("userTids").includes(tid) ? [tid] : [];

const getTeams = async (): Promise<NoticeTeam[]> =>
	await idb.cache.teams.getAll();

// ------------------------------------------------------------- YOUR NEXT GAMES

type NextGame = { opp: number; home: boolean; day: number; date?: string };

// Every team's games still to play, in order.
const upcomingGames = async () => {
	const byTid = new Map<number, NextGame[]>();
	const rows = (await idb.cache.schedule.getAll())
		.filter(
			({ gid, homeTid, awayTid }) =>
				!isCollegeGid(gid) && homeTid >= 0 && awayTid >= 0,
		)
		.sort((a, b) => a.day - b.day || a.gid - b.gid);
	for (const { homeTid, awayTid, day, date } of rows) {
		for (const [tid, opp] of [
			[homeTid, awayTid],
			[awayTid, homeTid],
		] as const) {
			const list = byTid.get(tid) ?? [];
			list.push({ opp, home: tid === homeTid, day, date });
			byTid.set(tid, list);
		}
	}
	return { byTid, first: rows[0] };
};

// ------------------------------------------------------------------- INJURIES

// Fewer games than this and the roster page is soon enough.
const INJURY_MIN_GAMES = 5;
// A regular: a man at the end of the bench isn't worth a buzz.
const REGULAR_MINUTES = 15;

const howLong = (days: number) => {
	if (days < 14) {
		return plural(days, "day");
	}
	if (days < 63) {
		return plural(Math.round(days / 7), "week");
	}
	return plural(Math.round(days / 30.4), "month");
};

const isRegular = (p: Player | undefined, minutesTonight: number) => {
	const row = p?.stats.findLast(
		(stats) => stats.season === g.get("season") && (stats.gp ?? 0) > 0,
	);
	return row
		? (row.min ?? 0) / row.gp! >= REGULAR_MINUTES
		: minutesTonight >= REGULAR_MINUTES;
};

// The regulars a team lost for a while in these games.
export const injuryNotices = async (
	tid: number,
	teamGames: readonly Game[],
): Promise<SyncNotification[]> => {
	const teams = await getTeams();
	const notices: SyncNotification[] = [];
	for (const game of teamGames) {
		const box = game.teams.find((t) => t.tid === tid);
		for (const line of (box?.players ?? []) as any[]) {
			const injury = line?.injury;
			if (!injury?.newThisGame) {
				continue;
			}
			// (On the calendar, the days he's out and the games those take in.)
			const days: number | undefined = injury.daysRemaining;
			const games: number = injury.gamesOut?.n ?? injury.gamesRemaining;
			const seasonOver = injury.gamesOut?.more === true;
			if (injury.gamesRemaining < INJURY_MIN_GAMES) {
				continue;
			}
			const p = await idb.cache.players.get(line.pid);
			if (!isRegular(p, line.min ?? 0)) {
				continue;
			}
			const won = game.won.tid === tid;
			const opponent = teamPlace(teams, won ? game.lost.tid : game.won.tid);
			const he = helpers.pronoun(g.get("gender"), "He");
			const missed = seasonOver
				? game.playoffs
					? `${he} may not be back these playoffs.`
					: `${he}'ll miss the rest of the regular season.`
				: `${he}'ll miss ${plural(games, "game")}${
						days !== undefined && game.date !== undefined
							? ` and be back around ${formatGameDate(addDays(game.date, days + 1), "monthDay")}`
							: ""
					}.`;
			const out = `out ${
				days !== undefined
					? howLong(days)
					: plural(injury.gamesRemaining, "game")
			}`;
			const title = `${p?.lastName ?? line.name} ${out}`;
			const fullName = p ? `${p.firstName} ${p.lastName}` : line.name;
			// (Not everybody knows whose he is.)
			const channelTitle = `${fullName} (${teams.find((t) => t.tid === tid)?.name}) ${out}`;
			const body = `${injury.type} in the ${won ? "win over" : "loss to"} ${opponent.text}. ${missed}`;
			notices.push(
				waitingFor(
					{
						title,
						body,
						targetTids: phonesOf(tid),
						path: `player/${line.pid}`,
						onceId: `injury-${game.season}-${game.gid}-${line.pid}`,
						post: {
							title: channelTitle,
							body,
							several: "Injuries",
							line: `${channelTitle}: ${injury.type}`,
							team: tid,
							teams: [tid],
							players: [
								{
									pid: line.pid,
									name: fullName,
								},
							],
						},
					},
					[game],
				),
			);
		}
	}
	return notices;
};

// ------------------------------------------------------------------ MILESTONES

const MARKS: RoundSteps = {
	pts: { step: 5000, min: 5000 },
	trb: { step: 2500, min: 2500 },
	ast: { step: 2500, min: 2500 },
	stl: { step: 500, min: 500 },
	blk: { step: 500, min: 500 },
	tp: { step: 500, min: 500 },
};

const MARK_NAMES: Record<WatchStat, string> = {
	pts: "point",
	trb: "rebound",
	ast: "assist",
	stl: "steal",
	blk: "block",
	tp: "three",
};

// The men of a team who can get to a round number in its next game, playing
// as they have been. (Told once for each: the room keeps the id.)
export const milestoneNotices = async (
	tid: number,
	teamGames: readonly Game[],
): Promise<SyncNotification[]> => {
	const next = (await upcomingGames()).byTid.get(tid)?.[0];
	if (!next) {
		return [];
	}
	const season = g.get("season");
	const teams = await getTeams();
	const where = next.home
		? `at home against ${teamPlace(teams, next.opp).text}`
		: placeToPlay(teams, next.opp);
	const notices: SyncNotification[] = [];
	for (const p of await idb.cache.players.indexGetAll("playersByTid", tid)) {
		if (p.injury.gamesRemaining > 0 || p.stats.length === 0) {
			continue;
		}
		// (A pro's college seasons aren't his pro career.)
		const row = careerRow(atLevel(p, "pro"), season);
		if (!row.onFile) {
			continue;
		}
		for (const stat of WATCH_STATS) {
			const total = row.career[stat];
			const { step, min } = MARKS[stat];
			const mark = Math.max(min, (Math.floor(total / step) + 1) * step);
			const left = mark - total;
			if (left > perGame(row, stat, season)) {
				continue;
			}
			const title = `${p.lastName} is ${plural(left, MARK_NAMES[stat])} from ${helpers.numberWithCommas(mark)}`;
			const he = helpers.pronoun(g.get("gender"), "He");
			notices.push(
				waitingFor(
					{
						title,
						body: `${he} can get there in your next game, ${where}.`,
						targetTids: phonesOf(tid),
						path: `player/${p.pid}`,
						onceId: `milestone-${p.pid}-${stat}-${mark}`,
						post: {
							title,
							body: `${he} can get there in the next game, ${where}.`,
							feed: false,
							teams: [tid],
							players: [{ pid: p.pid, name: `${p.firstName} ${p.lastName}` }],
						},
					},
					teamGames,
				),
			);
		}
	}
	return notices;
};

// ------------------------------------------------------------------- YOUR WEEK

// The week a day is in: Monday to Sunday on the calendar, and seven at a time
// on classic numbered days.
const weekOf = ({ date, day }: { date?: string; day?: number }) =>
	date !== undefined
		? // (Day 0, 1970-01-01, was a Thursday.)
			Math.floor((dayNumber(date) + 3) / 7)
		: day !== undefined
			? Math.floor((day - 1) / 7)
			: undefined;

// How many games make a week worth looking back on.
const WEEK_MIN_GAMES = 2;

// Each team's week, once its last day is over. `latest`: the day just ended.
export const weekNotices = async (
	tids: readonly number[],
	latest: Game,
): Promise<SyncNotification[]> => {
	const weekNumber = weekOf(latest);
	const { byTid, first } = await upcomingGames();
	if (
		weekNumber === undefined ||
		g.get("phase") === PHASE.PLAYOFFS ||
		(first && weekOf(first) === weekNumber)
	) {
		return [];
	}
	const season = g.get("season");
	const weekGames = (await idb.cache.games.getAll()).filter(
		(game) =>
			game.season === season &&
			!game.playoffs &&
			!isCollegeGid(game.gid) &&
			!isOffDay(game.teams[0].tid, game.teams[1].tid) &&
			game.won.tid >= 0 &&
			weekOf(game) === weekNumber,
	);
	if (weekGames.length === 0) {
		return [];
	}
	const teams = await getTeams();
	const { now, before } = await currentPlaces({ without: weekGames });
	const notices: SyncNotification[] = [];
	for (const tid of tids) {
		const mine = weekGames.filter(
			(game) => game.won.tid === tid || game.lost.tid === tid,
		);
		const place = now.get(tid);
		const was = before?.get(tid);
		if (mine.length < WEEK_MIN_GAMES || !place || !was) {
			continue;
		}
		const won = mine.filter((game) => game.won.tid === tid).length;

		// (Nobody had played before the season's first week: no place to move
		// from.)
		const started = was.won + was.lost > 0;
		const spot = helpers.ordinal(place.rank);
		const moved =
			!started || was.rank === place.rank
				? started
					? `still ${spot}`
					: spot
				: `${place.rank < was.rank ? "up" : "down"} to ${spot}`;

		// Who scored the most a game, of those who played half of them.
		const points = new Map<number, { pts: number; gp: number }>();
		for (const game of mine) {
			for (const line of (game.teams.find((t) => t.tid === tid)?.players ??
				[]) as any[]) {
				if (line.min > 0) {
					const sum = points.get(line.pid) ?? { pts: 0, gp: 0 };
					sum.pts += line.pts ?? 0;
					sum.gp += 1;
					points.set(line.pid, sum);
				}
			}
		}
		const [best] = [...points]
			.filter(([, { gp }]) => gp * 2 >= mine.length)
			.map(([pid, { pts, gp }]) => ({ pid, ppg: pts / gp }))
			.sort((a, b) => b.ppg - a.ppg);
		const top = best && (await idb.cache.players.get(best.pid));
		const next = (byTid.get(tid) ?? [])
			.slice(0, 3)
			.map(
				({ opp, home }) => `${home ? "" : "at "}${teamPlace(teams, opp).text}`,
			);
		const body = [
			...(top && best
				? [`${top.lastName} averaged ${Math.round(best.ppg)}.`]
				: []),
			...(next.length > 0 ? [`Next: ${next.join(", ")}.`] : []),
		].join(" ");

		const week = `${won}-${mine.length - won}`;
		notices.push(
			waitingFor(
				{
					title: `Your week: ${week}, ${moved}`,
					body,
					targetTids: phonesOf(tid),
					path: "standings",
					onceId: `week-${season}-${weekNumber}-${tid}`,
					post: {
						title: `${week} this week, ${moved}`,
						body,
						color: tid,
						feed: false,
						teams: [tid],
					},
				},
				// (Its record, and its place among everybody's.)
				weekGames,
			),
		);
	}
	return notices;
};

// --------------------------------------------------------------------- TRADES

type TradeAsset = {
	pid?: number;
	name?: string;
	round?: number;
	season?: number | string;
};

export type TradeEvent = {
	eid?: number;
	tids: number[];
	// What each of them got.
	teams: { assets?: TradeAsset[] }[];
};

const pickRound = (round = 1) =>
	round === 1
		? "first"
		: round === 2
			? "second"
			: `${helpers.ordinal(round)}-rounder`;

const assetName = ({ pid, name, round, season }: TradeAsset) =>
	pid !== undefined
		? (name ?? "a player")
		: `a ${typeof season === "number" ? season : "future"} ${pickRound(round)}`;

// Where a pick comes among the players in a trade: a first is worth a
// starter, and a second less than any of them.
const PICK_WORTH = { first: 50, later: 0 };

// How a rival who traded stands to a team: "The Hornets are 3 games ahead of
// you in the East."
const rivalLine = (
	rival: NoticeTeam,
	places: Map<number, StandingsPlace>,
	you: number,
): string | undefined => {
	const theirs = places.get(rival.tid);
	const yours = places.get(you);
	if (!theirs || !yours || theirs.won + theirs.lost === 0) {
		return;
	}
	const conf = g
		.get("confs", g.get("season"))
		.find(({ cid }) => cid === theirs.cid);
	const where = conf ? confShort(conf.name) : "the league";
	if (theirs.cid !== yours.cid || g.get("pointsFormula") !== "") {
		return `The ${rival.name} are ${helpers.ordinal(theirs.rank)} in ${where}.`;
	}
	const games = yours.gb - theirs.gb;
	if (games === 0) {
		return `The ${rival.name} are level with you in ${where}.`;
	}
	const by = Math.abs(games);
	return `The ${rival.name} are ${
		by === 0.5 ? "half a game" : `${by} ${by === 1 ? "game" : "games"}`
	} ${games > 0 ? "ahead of" : "behind"} you in ${where}.`;
};

// A trade, as each league mate would want to hear it: what they got if it's
// theirs, and where it leaves them if it's a rival's. One between two teams
// nobody in the league runs is the same to all.
export const tradeNotices = async (
	event: TradeEvent,
	playerByPid: ReadonlyMap<number, any>,
	path: string,
): Promise<SyncNotification[]> => {
	const teams = await getTeams();
	const got = event.teams.map(({ assets = [] }) =>
		assets
			.map((asset) => {
				const p =
					asset.pid === undefined ? undefined : playerByPid.get(asset.pid);
				return {
					name: assetName(asset),
					worth:
						asset.pid === undefined
							? (asset.round ?? 1) === 1
								? PICK_WORTH.first
								: PICK_WORTH.later
							: (p?.valueFuzz ?? p?.value ?? 1),
				};
			})
			.sort((a, b) => b.worth - a.worth),
	);
	if (got.every((side) => side.length === 0)) {
		return [];
	}
	const everybody = {
		teams: event.tids,
		players: event.teams.flatMap(({ assets = [] }) =>
			assets.flatMap(({ pid, name }) =>
				pid === undefined || name === undefined ? [] : { pid, name },
			),
		),
	};
	// Told from the side of whoever got the best of it.
	const bestOf = (side: number) => got[side]![0]?.worth ?? -1;
	const lead = got.reduce(
		(best, _, side) => (bestOf(side) > bestOf(best) ? side : best),
		0,
	);
	const leadTid = event.tids[lead]!;
	const [best, ...rest] = got[lead]!.map(({ name }) => name);
	const others = event.tids.flatMap((tid, side) =>
		side === lead ? [] : [{ tid, back: got[side]!.map(({ name }) => name) }],
	);

	const tell = (you: number | undefined, rival?: string) => {
		const side = (tid: number) => {
			if (tid === you) {
				return { text: "You", gets: "get" };
			}
			const { text, plural: many } = teamPlace(teams, tid);
			return { text: capitalize(text), gets: many ? "get" : "gets" };
		};
		const leader = side(leadTid);
		return {
			title: `${leader.text.replace(/^The /, "")} ${leader.gets} ${best}`,
			body: [
				...(rest.length > 0
					? [`${leader.text} also ${leader.gets} ${joinList(rest)}.`]
					: []),
				...others.map(({ tid, back }) => {
					const { text, gets } = side(tid);
					return `${text} ${gets} ${back.length > 0 ? joinList(back) : "nothing back"}.`;
				}),
				...(rival ? [rival] : []),
			].join(" "),
			path,
		};
	};

	// (Sent once for the room, whatever its event's row is written again for.)
	const onceId = `trade-${event.eid}-${event.teams
		.flatMap(({ assets = [] }) =>
			assets.map(({ pid, season, round }) => pid ?? `${season}r${round}`),
		)
		.join("-")
		.slice(0, 200)}`;
	const once = (to: string) =>
		event.eid === undefined ? {} : { onceId: `${onceId}-${to}` };

	const userTids = g.get("userTids");
	const users = event.tids.filter((tid) => userTids.includes(tid));
	if (users.length === 0) {
		const { title, body } = tell(undefined);
		return [
			{
				title,
				body,
				path,
				targetTids: null,
				...once("all"),
				post: { title, body, color: leadTid, ...everybody },
			},
		];
	}

	const phase = g.get("phase");
	const inSeason =
		phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE;
	const places =
		inSeason && userTids.some((tid) => !users.includes(tid))
			? (await currentPlaces({ liveShown: await getLiveShown() })).now
			: undefined;
	// (The one who leads the story, if a league mate runs that team.)
	const rival = teams.find(
		(t) => t.tid === (users.includes(leadTid) ? leadTid : users[0]),
	);
	// (Discord hears it once, as anybody would.)
	const { title, body } = tell(undefined);
	const post = { title, body, color: leadTid, ...everybody };
	return userTids.map((tid, i) => ({
		...(users.includes(tid)
			? tell(tid)
			: tell(
					undefined,
					places && rival ? rivalLine(rival, places, tid) : undefined,
				)),
		targetTids: [tid],
		...once(String(tid)),
		post: i === 0 ? post : false,
	}));
};

// ------------------------------------------------------------------ THE DRAFT

const overallOf = ({ round, pick }: DraftPick) =>
	(round - 1) * g.get("numActiveTeams") + pick;

// Whether there is newer news of it by now, or none to tell: the pick is made,
// skipped or traded.
export const isTurnPast = async ({ tid, overall, away }: DraftTurn) => {
	const order = await getOrder();
	const now = order.findIndex(
		(dp) => dp.tid === tid && overallOf(dp) === overall,
	);
	return (
		now < 0 ||
		order[now]!.skipped === true ||
		(now < away &&
			(now === 0 || alertsOf(tid).picksAway.some((n) => n >= now && n < away)))
	);
};

// The team on the clock is told so, and who is left.
const onTheClockText = async (
	overall: number,
	tid: number,
): Promise<{ title: string; body: string; post: ChannelPost }> => {
	const fantasy = g.get("phase") === PHASE.FANTASY_DRAFT;
	let left: Player[] = [];
	try {
		left = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
		)
			.filter((p) => fantasy || p.draft.year === g.get("season"))
			// (As the draft page has them.)
			.sort((a, b) => b.valueFuzz - a.valueFuzz)
			.slice(0, 3);
	} catch {
		// Who's left is a nicety: it's their pick either way.
	}
	const { text, plural: many } = teamPlace(await getTeams(), tid);
	const best =
		left.length > 0
			? `Best left: ${left.map((p) => `${p.firstName} ${p.lastName}`).join(", ")}.`
			: undefined;
	// (The league's own server keeps the time.)
	const time =
		isServed() && getRoomAutoPlay()?.enabled
			? pickTimeOf(
					g.get("draftPickTime"),
					Math.ceil(overall / g.get("numActiveTeams")),
				)
			: null;
	return {
		title: `You're on the clock at ${overall}`,
		body:
			(time === null ? "" : `You have ${pickTimeText(time)}. `) +
			(best ?? `The ${helpers.ordinal(overall)} pick is yours.`),
		post: {
			title: `${capitalize(text)} ${many ? "are" : "is"} on the clock at ${overall}`,
			body: best,
			color: tid,
			asks: [tid],
		},
	};
};

const draftPage = () =>
	g.get("phase") === PHASE.FANTASY_DRAFT ? "fantasy_draft" : "draft";

// A device of the GM's own can't tell their other phones and leave it at that:
// it's another team's that does (draftReady.ts), so it doesn't take the turn to
// from those. Discord hears it from whoever is first.
export const onTheClockNews = async (
	overall: number,
	tid: number,
	{ fromServer, discord }: { fromServer?: boolean; discord?: boolean },
): Promise<SyncNotification[]> => {
	const { post, ...text } = await onTheClockText(overall, tid);
	const onceId = nudgeId("clock", stageKeyNow(), overall, tid);
	const news = {
		...text,
		targetTids: [tid],
		path: draftPage(),
		turn: { tid, overall, away: 0 },
	};
	return fromServer
		? [{ ...news, onceId, post }]
		: [
				{
					...news,
					post: false,
					...(tid === g.get("userTid") ? {} : { onceId }),
				},
				...(discord
					? [
							{
								title: post.title,
								body: post.body ?? "",
								targetTids: [],
								onceId: `${onceId}-discord`,
								turn: news.turn,
								post,
							},
						]
					: []),
			];
};

// Named up to this many picks ahead.
const NAMED_AHEAD = 3;

// The GMs whose pick has come as close as they want to be told of, `made` picks
// after the last time. (Several made at once can go past more than one of
// those: it's told once, as it is now.)
export const picksAwayNews = async (
	order: readonly DraftPick[],
	made: number,
): Promise<SyncNotification[]> => {
	const teams = await getTeams();
	const news: SyncNotification[] = [];
	for (const tid of g.get("userTids")) {
		// (One that was skipped is theirs to make already.)
		const away = order.findIndex((dp) => dp.tid === tid && !dp.skipped);
		if (away <= 0) {
			continue;
		}
		const { picksAway, discordId } = alertsOf(tid);
		const passed = picksAway.filter((n) => n >= away && n < away + made);
		if (passed.length === 0) {
			continue;
		}
		const overall = overallOf(order[away]!);
		const ahead = [...new Set(order.slice(0, away).map((dp) => dp.tid))].map(
			(tid) => `the ${teams.find((t) => t.tid === tid)?.name}`,
		);
		const far = `${plural(away, "pick")} away`;
		const body = `Pick ${overall}${ahead.length > NAMED_AHEAD ? "" : `, after ${joinList(ahead)}`}.`;
		const { text, plural: many } = teamPlace(teams, tid);
		news.push({
			title: `You're ${far}`,
			body,
			targetTids: [tid],
			path: draftPage(),
			onceId: `${nudgeId("away", stageKeyNow(), overall, tid)}-${Math.min(...passed)}`,
			turn: { tid, overall, away },
			post: {
				title: `${capitalize(text)} ${many ? "are" : "is"} ${far}`,
				body,
				color: tid,
				// (In their own post. A channel that everybody reads gets it only for
				// somebody to be mentioned.)
				...(discordId === undefined ? { teams: [tid] } : { asks: [tid] }),
				feed: false,
			},
		});
	}
	return news;
};
