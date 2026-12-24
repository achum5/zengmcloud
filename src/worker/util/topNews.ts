import { PHASE } from "../../common/constants.ts";
import type { LiveShown } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import type { NewsNight } from "./eventAges.ts";
import type { HubNews, NewsKind } from "./leagueNews.ts";
import type { LiveGate } from "./liveGameGate.ts";
import { fameScale } from "./newsFame.ts";
import { clubNameOf, personOf } from "./newsFacts.ts";
import {
	beforeSeason,
	DATE_ORDER,
	newsFeed,
	type NewsStory,
} from "./newsFeed.ts";

// THE LEAGUE'S HEADLINES: what of the News Feed (newsFeed.ts) is the news right
// now, for the Daily Schedule's box and the Dashboard. A story weighs what it
// did the day it broke and less each day since, so a star's trade stays up for
// days and a role player's is gone by the next; under a point nothing is a
// headline, and a quiet stretch has fewer of them, not lesser ones. No one
// kind, team or man takes up the list.

const FADE = 0.76;
// (Last night's games are old by the next night.)
const GAME_FADE = 0.5;
const HEADLINE = 19;
// How far back anything can still be one.
const NEWS_DAYS = 6;
// Between seasons there are no days: each part of the summer is worth these.
const DAYS_A_PART = 1.3;
const PARTS = PHASE.FREE_AGENCY + 1;

// Another of a kind, or of a team, is worth that much less.
const SAME_KIND = 0.88;
const SAME_TEAM = 0.75;
// (The night's injuries have a list of their own.)
const MOST_OF_A_KIND: Partial<Record<NewsKind, number>> = {
	game: 5,
	injury: 2,
	return: 2,
};

export const pickHeadlines = <T extends HubNews>(
	stories: T[],
	most: number,
): T[] => {
	const out: T[] = [];
	const left = [...stories];
	const kinds = new Map<NewsKind, number>();
	const teams = new Map<number, number>();
	const men = new Set<number>();
	while (out.length < most) {
		let best: { i: number; weight: number } | undefined;
		for (const [i, x] of left.entries()) {
			const n = kinds.get(x.kind) ?? 0;
			if (n >= (MOST_OF_A_KIND[x.kind] ?? 3) || (x.man && men.has(x.man.pid))) {
				continue;
			}
			const weight =
				x.weight *
				SAME_KIND ** n *
				SAME_TEAM ** (teams.get(x.tids[0] ?? -1) ?? 0);
			if (weight >= HEADLINE && weight > (best?.weight ?? 0)) {
				best = { i, weight };
			}
		}
		if (!best) {
			break;
		}
		const [x] = left.splice(best.i, 1);
		out.push(x!);
		kinds.set(x!.kind, (kinds.get(x!.kind) ?? 0) + 1);
		for (const tid of x!.tids.slice(0, 1)) {
			teams.set(tid, (teams.get(tid) ?? 0) + 1);
		}
		if (x!.man) {
			men.add(x!.man.pid);
		}
	}
	return out;
};

// What everybody waits for as a season opens, till it has happened.
const STAR = 30;
const aheadNews = async (liveShown?: LiveShown): Promise<NewsStory[]> => {
	const phase = g.get("phase");
	if (phase !== PHASE.PRESEASON && phase !== PHASE.REGULAR_SEASON) {
		return [];
	}
	const season = g.get("season");
	const waiting = new Set<number>();
	for (const raw of await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season], [season, "Z"]],
	)) {
		const ts = liveShown ? liveShown.teamSeason(raw) : raw;
		if (ts.won + ts.lost + ts.tied + ts.otl === 0) {
			waiting.add(ts.tid);
		}
	}
	if (waiting.size === 0) {
		return [];
	}
	const out: NewsStory[] = [];
	const rounds = g.get("numGamesPlayoffSeries", season - 1).length;
	const champion = (
		await idb.merged.teamSeasons.getAll({ season: season - 1 })
	).find((ts) => rounds > 0 && ts.playoffRoundsWon === rounds);
	if (champion && waiting.has(champion.tid)) {
		out.push({
			key: `defense${champion.tid}`,
			kind: "team",
			headline: `${await clubNameOf(champion.tid, season)} open title defense`,
			detail: `${champion.won}-${champion.lost} last season`,
			weight: 36,
			tids: [champion.tid],
			link: { type: "team", tid: champion.tid },
		});
	}
	if (__SPORT !== "basketball") {
		return out;
	}
	const scale = await fameScale(false);
	const { men } = await beforeSeason(season);
	for (const [pid, { lastTid, pick }] of men) {
		const p = await idb.cache.players.get(pid);
		if (!p || !waiting.has(p.tid) || p.injury.gamesRemaining > 0) {
			continue;
		}
		const moved = lastTid !== undefined && lastTid !== p.tid;
		const man = moved ? await personOf(pid, season, scale) : undefined;
		if (pick !== 1 && !(man && man.fame >= STAR)) {
			continue;
		}
		const name = `${p.firstName} ${p.lastName}`.trim();
		const club = await clubNameOf(p.tid, season);
		out.push({
			key: `ahead${pid}`,
			kind: "player",
			headline:
				pick === 1
					? `No. 1 pick ${name} set for ${club} debut`
					: `${name} set for ${club} debut`,
			weight: pick === 1 ? 40 : 6 + man!.fame,
			tids: [p.tid],
			man: { pid, name, tid: p.tid },
			link: { type: "player", pid },
		});
	}
	return out;
};

export const topNews = async ({
	college,
	games = false,
	gate,
	liveShown,
	most,
	now,
	season,
	upToDate,
	userTid,
}: {
	college: boolean;
	// Its games' stories too (where no page of games is around it).
	games?: boolean;
	gate?: LiveGate;
	liveShown?: LiveShown;
	most: number;
	// The night it's the news of: else, the newest there is.
	now?: NewsNight;
	season: number;
	// The league's own now, not a night gone by.
	upToDate: boolean;
	// Whose news is worth more.
	userTid?: number;
}): Promise<(NewsStory & { season: number })[]> => {
	const asOf = now && (now.date === undefined ? now.day : DATE_ORDER(now.date));
	const kinds = games
		? undefined
		: new Set<NewsKind>([
				"trade",
				"signing",
				"injury",
				"race",
				"standings",
				"streak",
				"player",
				"return",
				"playoffs",
				"award",
				"draft",
				"retired",
				"rumor",
				"league",
				"team",
			]);
	const part = g.get("phase") + PARTS * (g.get("season") - season);
	const { days } = await newsFeed({
		season,
		college,
		userTid,
		gate,
		liveShown,
		kinds,
		floor: HEADLINE,
		nights: NEWS_DAYS,
		...(asOf === undefined
			? {}
			: { before: asOf + 0.5, since: asOf - NEWS_DAYS }),
	});
	const last = days.find((day) => day.phase === undefined)?.order ?? 0;
	// (How long it has been since the season ended.)
	const over = DAYS_A_PART * Math.max(0, part - PHASE.PLAYOFFS);
	const stillStands = ({ until }: HubNews) =>
		until === undefined || (now !== undefined && until > now.day);
	const stories = days.flatMap(({ date, order, phase, stories }) => {
		const age =
			phase === undefined
				? (asOf ?? last + over) - order
				: DAYS_A_PART * Math.max(0, part - phase);
		return stories.filter(stillStands).map((story) => ({
			...story,
			...(story.date === undefined && date !== undefined ? { date } : {}),
			season,
			weight: story.weight * (story.kind === "game" ? GAME_FADE : FADE) ** age,
		}));
	});
	if (upToDate && !college && season === g.get("season")) {
		for (const story of await aheadNews(liveShown)) {
			stories.push({ ...story, season });
		}
	}
	return pickHeadlines(stories, most);
};
