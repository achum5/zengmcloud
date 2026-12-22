import { poss } from "./recapText.ts";

// THE LEAGUE'S NEWS, as headlines: what happened off the floor and in the
// tables (deals, signings, who's hurt, a race or a conference with a new
// leader, long streaks), each a line of its own with who it is about and a
// weight on the same scale as the night's game stories (recapDay's Story) and
// previews (gamePreviews.ts), so the Daily Schedule's front page can rank them
// all in one list. Nothing here decides anything or reads the league: it words
// the facts it is handed.

export type NewsMan = { pid: number; name: string; tid: number };

// (The Daily Schedule's list has the first six; the News Feed all of them,
// newsFeed.ts.)
export type NewsKind =
	| "trade"
	| "signing"
	| "injury"
	| "race"
	| "standings"
	| "streak"
	| "game"
	| "return"
	| "playoffs"
	| "award"
	| "draft"
	| "retired"
	| "rumor"
	| "league"
	| "team";

export type HubNews = {
	// Its own through a night's updates.
	key: string;
	kind: NewsKind;
	headline: string;
	// The rest of it, in a line under the headline when it runs as a story.
	detail?: string;
	weight: number;
	// Whose news it is, the first team's first.
	tids: number[];
	man?: NewsMan;
	// (The page it is about: its trade, its player, its race.)
	link:
		| { type: "trade"; eid: number }
		| { type: "player"; pid: number }
		| { type: "awardRaces" }
		| { type: "standings" }
		| { type: "team"; tid: number }
		| { type: "game"; gid: number; tid: number }
		| { type: "playoffs" }
		| { type: "draft" }
		| { type: "history" }
		| { type: "top25" }
		| { type: "hallOfFame" }
		| { type: "leagueFinances" };
	// The day it happened, on a calendar.
	date?: string;
};

export type NewsDeal = {
	eid: number;
	date?: string;
	// How many days ago.
	age: number;
	// What each side got, the first side's first.
	sides: [NewsDealSide, NewsDealSide];
};
export type NewsDealSide = {
	tid: number;
	team: string;
	players: { pid: number; name: string; value: number }[];
	picks: number;
};

export type NewsSigning = {
	eid: number;
	date?: string;
	age: number;
	tid: number;
	team: string;
	man: { pid: number; name: string; value: number };
	extension: boolean;
	// "$12M a year through 2028".
	contract?: string;
};

export type NewsInjury = {
	pid: number;
	name: string;
	tid: number;
	team: string;
	value: number;
	type: string;
	// "4 weeks", "12 games" (see timeOut).
	out: string;
	// In games, however the league counts it.
	games: number;
	// Hurt tonight, rather than out going in.
	tonight: boolean;
};

export type NewsRace = {
	name: string;
	leader: NewsMan;
	// Who led it before.
	from?: string;
};

export type NewsConf = {
	name: string;
	teams: {
		tid: number;
		team: string;
		won: number;
		lost: number;
		rank: number;
		rankBefore?: number;
		streak?: { won: boolean; count: number };
	}[];
};

// A player's value where he starts to be news, and what each point over it
// adds: a star's deal leads a slow night, a bench man's fills the list.
const NAME_VALUE = 45;
const NAME_WEIGHT = 1.6;
export const fame = (value: number) =>
	Math.max(0, value - NAME_VALUE) * NAME_WEIGHT;

// News a day old is worth less than tonight's.
const FADE = 0.75;
const faded = (weight: number, age: number) =>
	weight * FADE ** Math.max(0, age);

// How long he's out, as a headline says it: "3 days", "a week", "5 weeks",
// "3 months".
export const timeOut = (days: number) => {
	const [n, unit] =
		days >= 75
			? [Math.round(days / 30), "month"]
			: days >= 7
				? [Math.round(days / 7), "week"]
				: [days, "day"];
	return n === 1 ? `a ${unit}` : `${n} ${unit}s`;
};

// "the East" where a league has one, "the Atlantic 10" as it is.
export const confInProse = (name: string) =>
	name
		.replace(/ Conference$/, "")
		.replace(/^(North|South|East|West)ern$/, "$1");

const ENOUGH_GAMES = 8;
const NEWS_GAMES_OUT = 3;
// Of any one kind, the biggest few: a list of headlines, not a report.
const MOST_OF_A_KIND = 3;
const LONG_STREAK = 6;

export const dealNews = (deal: NewsDeal): HubNews | undefined => {
	// The best man in it, and the side that got him.
	const best = ([0, 1] as const)
		.flatMap((i) => deal.sides[i].players.map((p) => ({ i, p })))
		.sort((a, b) => b.p.value - a.p.value)[0];
	if (!best) {
		return undefined;
	}
	const to = deal.sides[best.i];
	const from = deal.sides[1 - best.i]!;
	const back = [...from.players].sort((a, b) => b.value - a.value);
	const n = to.players.length + from.players.length;
	const names = (players: { name: string }[]) =>
		players.length <= 2
			? players.map((p) => p.name).join(" and ")
			: `${players[0]!.name} and ${players.length - 1} others`;
	const forWhat =
		back.length > 0
			? n >= 5
				? ` in ${n}-player trade`
				: ` for ${names(back)}`
			: from.picks > 0
				? ` for ${from.picks === 1 ? "a draft pick" : `${from.picks} draft picks`}`
				: "";
	const got = (side: NewsDealSide) =>
		[
			...side.players.map((p) => p.name),
			...(side.picks > 0
				? [side.picks === 1 ? "a draft pick" : `${side.picks} draft picks`]
				: []),
		].join(", ") || "nothing";
	return {
		key: `trade${deal.eid}`,
		kind: "trade",
		headline: `${to.team} get ${best.p.name} from ${from.team}${forWhat}`,
		detail: `${to.team} get ${got(to)}. ${from.team} get ${got(from)}.`,
		weight: faded(14 + fame(best.p.value) + n, deal.age),
		tids: [to.tid, from.tid],
		man: { pid: best.p.pid, name: best.p.name, tid: to.tid },
		link: { type: "trade", eid: deal.eid },
		...(deal.date ? { date: deal.date } : {}),
	};
};

export const signingNews = (s: NewsSigning): HubNews => ({
	key: `signing${s.eid}`,
	kind: "signing",
	headline: s.extension
		? `${s.man.name} signs extension with ${s.team}`
		: `${s.team} sign ${s.man.name}`,
	...(s.contract ? { detail: s.contract } : {}),
	weight: faded(6 + fame(s.man.value), s.age),
	tids: [s.tid],
	man: { pid: s.man.pid, name: s.man.name, tid: s.tid },
	link: { type: "player", pid: s.man.pid },
	...(s.date ? { date: s.date } : {}),
});

export const injuryNews = (x: NewsInjury): HubNews | undefined =>
	// (A game or two off is a line in the injury report.)
	x.games < NEWS_GAMES_OUT
		? undefined
		: {
				key: `injury${x.pid}`,
				kind: "injury",
				headline: x.tonight
					? `${x.team} lose ${x.name} for ${x.out}`
					: `${x.team} without ${x.name} for ${x.out}`,
				detail: x.type,
				weight:
					(x.tonight ? 8 : 2) +
					fame(x.value) * (x.tonight ? 1 : 0.6) +
					Math.min(x.games, 40) * 0.25,
				tids: [x.tid],
				man: { pid: x.pid, name: x.name, tid: x.tid },
				link: { type: "player", pid: x.pid },
			};

export const raceNews = (r: NewsRace): HubNews => ({
	key: `race${r.name}`,
	kind: "race",
	headline: r.from
		? `${r.leader.name} passes ${r.from} for lead in ${r.name} race`
		: `${r.leader.name} takes over lead in ${r.name} race`,
	weight: 26,
	tids: [r.leader.tid],
	man: r.leader,
	link: { type: "awardRaces" },
});

const confNews = (conf: NewsConf): HubNews[] => {
	const out: HubNews[] = [];
	for (const t of conf.teams) {
		if (t.won + t.lost < ENOUGH_GAMES) {
			continue;
		}
		if (t.rank === 1 && t.rankBefore !== undefined && t.rankBefore > 1) {
			out.push({
				key: `first${t.tid}`,
				kind: "standings",
				headline: `${t.team} move into first in the ${confInProse(conf.name)}`,
				weight: 24,
				tids: [t.tid],
				link: { type: "standings" },
			});
		} else if (t.streak && t.streak.count >= LONG_STREAK) {
			const n = t.streak.count;
			out.push({
				key: `streak${t.tid}`,
				kind: "streak",
				headline: t.streak.won
					? `${poss(t.team)} win streak at ${n}`
					: `${poss(t.team)} losing streak at ${n}`,
				weight: (t.streak.won ? 8 : 5) + n,
				tids: [t.tid],
				link: { type: "team", tid: t.tid },
			});
		}
	}
	return out;
};

export const leagueNews = ({
	deals,
	signings,
	injuries,
	races,
	confs,
}: {
	deals: NewsDeal[];
	signings: NewsSigning[];
	injuries: NewsInjury[];
	races: NewsRace[];
	confs: NewsConf[];
}): HubNews[] => {
	const count = new Map<HubNews["kind"], number>();
	return [
		...deals.map(dealNews),
		...signings.map(signingNews),
		...injuries.map(injuryNews),
		...races.map(raceNews),
		...confs.flatMap(confNews),
	]
		.filter((x) => x !== undefined)
		.sort((a, b) => b.weight - a.weight)
		.filter((x) => {
			const n = (count.get(x.kind) ?? 0) + 1;
			count.set(x.kind, n);
			return n <= MOST_OF_A_KIND;
		});
};
