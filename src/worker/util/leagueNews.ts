import type { NewsTopic } from "../../common/newsTold.ts";
import { teamsInWords } from "../../common/tradeSides.ts";

// THE LEAGUE'S NEWS, as headlines: a deal, a signing, a man hurt, a race with
// a new favorite, each worded from the facts it is handed, with who it is about
// and a weight. Every kind of news (newsStories.ts and newsTrends.ts have the
// rest) weighs in on one scale, the same as the night's game stories'
// (recapDay's Story), so any page can rank them all in one list (newsFeed.ts,
// topNews.ts). Nothing here reads the league.

export type NewsMan = { pid: number; name: string; tid: number };

export type NewsKind =
	| "trade"
	| "signing"
	| "injury"
	| "race"
	| "standings"
	| "streak"
	| "game"
	| "player"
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
	// What about a team or a man it tells (TOLD), where a game's own headline
	// can have told it already.
	topic?: NewsTopic;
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
		// (page: a college tournament's other than the national one.)
		| { type: "playoffs"; page?: string }
		| { type: "draft" }
		| { type: "history" }
		| { type: "top25" }
		| { type: "hallOfFame" }
		| { type: "leagueFinances" };
	// The day of the games that made it old news: a streak at seven is, once
	// they've played again.
	until?: number;
	// The day it happened, on a calendar.
	date?: string;
	// How much of its weight it still has when the season is looked back on
	// (yearNews.ts), where its kind alone doesn't say.
	lasts?: number;
};

// (`value`: how good he is; `fame`: how big his news is, newsFame.ts.)
export type NewsPerson = {
	pid: number;
	name: string;
	value: number;
	fame: number;
	// "former MVP", of a man whose name alone no longer says it.
	once?: string;
};

export type NewsDeal = {
	eid: number;
	date?: string;
	// What each side got, the first side's first.
	sides: NewsDealSide[];
};
export type NewsDealSide = {
	tid: number;
	team: string;
	// (And from whom.)
	players: (NewsPerson & { fromTid: number })[];
	picks: number;
};

export type NewsSigning = {
	eid: number;
	date?: string;
	tid: number;
	team: string;
	man: NewsPerson;
	extension: boolean;
	// "$12M a year through 2028".
	contract?: string;
};

export type NewsInjury = NewsPerson & {
	tid: number;
	team: string;
	type: string;
	// "4 weeks", "12 games" (see timeOut).
	out: string;
	// In games, however the league counts it.
	games: number;
};

export type NewsRace = {
	name: string;
	leader: NewsMan;
	// Who was the favorite before.
	from?: string;
	// Whether he is now so far ahead that it's all but won.
	away?: boolean;
	// How sure it is: his chance of winning it, by how much of the season says
	// so (core/awards/awardRacePulses.ts).
	sure: number;
	// (The one race everybody follows.)
	main: boolean;
};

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

const NEWS_GAMES_OUT = 3;

export const dealNews = (deal: NewsDeal): HubNews | undefined => {
	// The best man in it, and the side that got him.
	const best = deal.sides
		.flatMap((to) => to.players.map((p) => ({ to, p })))
		.sort((a, b) => b.p.fame - a.p.fame || b.p.value - a.p.value)[0];
	if (!best) {
		return undefined;
	}
	const { to } = best;
	const from = deal.sides.find((side) => side.tid === best.p.fromTid)!;
	const others = deal.sides.filter((side) => side !== to && side !== from);
	const back = [...from.players].sort(
		(a, b) => b.fame - a.fame || b.value - a.value,
	);
	const n = deal.sides.reduce((sum, side) => sum + side.players.length, 0);
	const names = (players: { name: string }[]) =>
		players.length === 1
			? players[0]!.name
			: `${players[0]!.name} and ${players.length === 2 ? "another" : `${players.length - 1} others`}`;
	const forWhat =
		others.length > 0
			? ` in ${teamsInWords(deal.sides.length)} trade`
			: back.length > 0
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
		// (A list that ends in "Jr." has its period.)
		detail: [to, from, ...others]
			.map((side) => `${side.team} get ${got(side)}.`.replace(/\.\.$/, "."))
			.join(" "),
		weight: 16 + best.p.fame + n,
		tids: [to, from, ...others].map(({ tid }) => tid),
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
		: `${s.team} sign ${s.man.once ? `${s.man.once} ` : ""}${s.man.name}`,
	...(s.contract ? { detail: s.contract } : {}),
	weight: 10 + s.man.fame,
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
				headline: `${x.team} lose ${x.name} for ${x.out}`,
				detail: x.type,
				// (A few days off is news only of a star.)
				weight:
					(8 + x.fame + Math.min(x.games, 40) * 0.25) *
					Math.min(1, 0.1 + x.games / 11),
				tids: [x.tid],
				man: { pid: x.pid, name: x.name, tid: x.tid },
				link: { type: "player", pid: x.pid },
				// (A year remembers the months lost, not the weeks.)
				lasts: Math.min(1, x.games / 45),
			};

export const raceNews = (r: NewsRace): HubNews => ({
	key: `race${r.name}`,
	kind: "race",
	headline: r.away
		? `${r.leader.name} running away with ${r.name} race`
		: r.from
			? `${r.leader.name} passes ${r.from} as ${r.name} favorite`
			: `${r.leader.name} emerges as ${r.name} favorite`,
	weight: r.main ? 22 + 60 * r.sure : 14 + 46 * r.sure,
	tids: [r.leader.tid],
	man: r.leader,
	link: { type: "awardRaces" },
});
