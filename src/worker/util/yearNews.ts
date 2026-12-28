import type { NewsTopic } from "../../common/newsTold.ts";
import type { HubNews, NewsKind } from "./leagueNews.ts";

// THE YEAR'S NEWS. The day it breaks, a story weighs what it does in the News
// Feed (newsFeed.ts). Looked back on, some of that is gone: a trade is as big
// in April as it was in December, a week's injury or first place in November is
// not. Each kind of story keeps a share of its weight for good. The rest of it is
// only for being new, which counts for less the more of a season there is
// behind it. So the same list is one night's news one night in, and the year's
// by the end of it, with nothing set for when it turns from one into the other.

const BY_KIND: Record<NewsKind, number> = {
	award: 1,
	draft: 0.9,
	game: 0.45,
	injury: 0.5,
	league: 0.3,
	player: 0.75,
	playoffs: 1,
	race: 0.6,
	retired: 1,
	return: 0.3,
	rumor: 0.1,
	signing: 0.9,
	standings: 0.6,
	streak: 0.9,
	team: 0.9,
	trade: 1,
};
const BY_TOPIC: Partial<Record<NewsTopic, number>> = {
	debut: 0.4,
	first: 0.45,
	scoring: 0.45,
	start: 0.45,
	unbeaten: 0.55,
};
export const lastsOf = (story: HubNews) =>
	story.lasts ??
	(story.topic === undefined ? undefined : BY_TOPIC[story.topic]) ??
	BY_KIND[story.kind];

const FADE = 0.88;
// (`age`: in days. `settled`: how much of a season there is behind it.)
export const yearWeight = (story: HubNews, age: number, settled: number) => {
	const lasts = lastsOf(story);
	return (
		story.weight *
		(lasts + (1 - lasts) * (1 - settled) * FADE ** Math.max(0, age))
	);
};

// What a story is about, where only the newest one of it still is news: who
// the favorite in a race is.
const onlyNewest = (story: HubNews) =>
	story.kind === "race"
		? story.key.replace(/-\d+$/, "")
		: story.topic === "first" || story.topic === "scoring"
			? `${story.topic}`
			: undefined;

// (Newest first.)
export const stillNews = <T extends HubNews>(
	stories: T[],
	awardsGiven: boolean,
): T[] => {
	const had = new Set<string>();
	return stories.filter((story) => {
		if (story.kind === "race" && awardsGiven) {
			return false;
		}
		const about = onlyNewest(story);
		if (about === undefined) {
			return true;
		}
		const first = !had.has(about);
		had.add(about);
		return first;
	});
};

// THE BIGGEST OF THEM, no one kind, team or man taking up the list: each
// further one is worth that much less.
const FLOOR = 19;
const SAME_KIND = 0.9;
const SAME_TEAM = 0.85;
const SAME_MAN = 0.6;

export const biggest = <T extends HubNews>(stories: T[], most: number): T[] => {
	const out: T[] = [];
	const left = [...stories];
	const kinds = new Map<NewsKind, number>();
	const teams = new Map<number, number>();
	const men = new Map<number, number>();
	const more = <K>(map: Map<K, number>, key: K | undefined) => {
		if (key !== undefined) {
			map.set(key, (map.get(key) ?? 0) + 1);
		}
	};
	while (out.length < most) {
		let best: { i: number; weight: number } | undefined;
		for (const [i, x] of left.entries()) {
			const weight =
				x.weight *
				SAME_KIND ** (kinds.get(x.kind) ?? 0) *
				SAME_TEAM ** (teams.get(x.tids[0] ?? -1) ?? 0) *
				SAME_MAN ** (men.get(x.man?.pid ?? -1) ?? 0);
			if (weight >= FLOOR && weight > (best?.weight ?? 0)) {
				best = { i, weight };
			}
		}
		if (!best) {
			break;
		}
		const x = left.splice(best.i, 1)[0]!;
		out.push(x);
		more(kinds, x.kind);
		more(teams, x.tids[0]);
		more(men, x.man?.pid);
	}
	return out;
};
