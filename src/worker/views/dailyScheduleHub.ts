import { maxBy } from "../../common/utils.ts";
import type {
	RecapDayStandings,
	RecapGame,
	RecapPlayer,
} from "../util/getDayGamesForRecap.ts";
import type { GamesOut, LiveShown } from "../../common/types.ts";
import { gameHeadline, namedIn } from "../util/recapDay.ts";
import { careerHighOf } from "../util/recapPeople.ts";
import { rngFromSeed } from "../util/recapText.ts";
import { idb } from "../db/index.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { whoPlaysThrough } from "../core/game/whoSits.ts";
import { g } from "../util/index.ts";
import { awardRacesNow } from "../core/awards/awardRacePulses.ts";
import { formatEventText } from "../util/formatEventText.ts";
import { pickRecapPlays } from "../../common/recapLength.ts";
import type { RecapPlay, RecapPlayKind } from "../../common/recapReel.ts";
import { gamesOutText } from "../../common/gamesOut.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";
import helpers from "../util/helpers.ts";
import {
	leagueNews,
	timeOut,
	type HubNews,
	type NewsDeal,
	type NewsDealSide,
	type NewsInjury,
	type NewsRace,
	type NewsSigning,
} from "../util/leagueNews.ts";

// THE LEAGUE HUB ON THE DAILY SCHEDULE: a night's best stat lines, who got
// hurt and where the standings stood - all read off the same recap data the
// night's written recaps come from, so the page and the prose tell one story. Nothing new is decided here; it only picks what to show.

export type HubPerformer = {
	pid: number;
	name: string;
	tid: number;
	oppTid: number;
	gid: number;
	home: boolean;
	won: boolean;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	tp: number;
	// The final, his team's score first.
	score: [number, number];
	overtimes: number;
};

export type HubInjury = {
	pid: number;
	name: string;
	tid: number;
	type: string;
	gamesRemaining: number;
	// On the NBA calendar: its days and the games they take in.
	daysRemaining?: number;
	gamesOut?: GamesOut;
	// Hurt in one of the night's games (else out going in).
	tonight?: true;
};

export type DailyScheduleHub = {
	performers: HubPerformer[];
	injuries: HubInjury[];
	standings?: RecapDayStandings;
};

// Hollinger's game score, from what a recap line keeps (total rebounds, so
// offensive and defensive are weighed alike): the usual way a box score picks
// its best line.
const gameScore = (p: RecapPlayer) =>
	p.pts +
	0.4 * p.fg -
	0.7 * p.fga -
	0.4 * (p.fta - p.ft) +
	0.5 * p.reb +
	p.stl +
	0.7 * p.ast +
	0.7 * p.blk -
	0.4 * p.pf -
	p.tov;

const NUM_PERFORMERS = 5;

// A game's best line among some players (by game score), if any played.
const bestOf = (game: RecapGame, pids: Set<number>) => {
	let best: RecapPlayer | undefined;
	for (const t of game.teams) {
		for (const p of t.players) {
			if (
				pids.has(p.pid) &&
				p.min > 0 &&
				(!best || gameScore(p) > gameScore(best))
			) {
				best = p;
			}
		}
	}
	return best;
};
export const NUM_INJURIES = 8;

export const buildHub = ({
	games,
	standings,
	pids,
}: {
	games: RecapGame[];
	standings?: RecapDayStandings;
	// Watch List only (collegeLevel/watchScope.ts): just the flagged players'
	// lines and injuries.
	pids?: Set<number>;
}): DailyScheduleHub => {
	const performers: (HubPerformer & { gmsc: number })[] = [];
	const injuries: HubInjury[] = [];
	for (const game of games) {
		if (game.allStar) {
			continue;
		}
		for (const [i, t] of game.teams.entries()) {
			const opp = game.teams[i === 0 ? 1 : 0];
			for (const p of t.players) {
				if (pids && !pids.has(p.pid)) {
					continue;
				}
				if (p.min > 0) {
					performers.push({
						pid: p.pid,
						name: p.name,
						tid: t.tid,
						oppTid: opp.tid,
						gid: game.gid,
						home: i === 0,
						won: game.winnerTid === t.tid,
						pts: p.pts,
						trb: p.reb,
						ast: p.ast,
						stl: p.stl,
						blk: p.blk,
						tp: p.tp,
						score: [t.pts, opp.pts],
						overtimes: game.overtimes,
						gmsc: gameScore(p),
					});
				}
				if (p.injury?.newThisGame && p.injury.gamesRemaining > 0) {
					injuries.push({
						pid: p.pid,
						name: p.name,
						tid: t.tid,
						type: p.injury.type,
						gamesRemaining: p.injury.gamesRemaining,
						tonight: true,
						...(p.injury.daysRemaining !== undefined
							? { daysRemaining: p.injury.daysRemaining }
							: {}),
						...(p.injury.gamesOut ? { gamesOut: p.injury.gamesOut } : {}),
					});
				}
			}
		}
	}

	performers.sort((a, b) => b.gmsc - a.gmsc);
	injuries.sort((a, b) => b.gamesRemaining - a.gamesRemaining);

	return {
		performers: performers.slice(0, NUM_PERFORMERS).map(({ gmsc, ...p }) => p),
		injuries: injuries.slice(0, NUM_INJURIES),
		standings,
	};
};

// Who sits out these teams' games tonight, the best players first: hurt, and
// not playing through it - as it stands on screen (liveGameShown.ts).
export const outGoingIn = async (
	tids: number[],
	playoffs: boolean,
): Promise<HubInjury[]> => {
	const teams = new Set(tids);
	const playsThrough = await whoPlaysThrough(
		(await idb.cache.teams.getAll()).filter((t) => teams.has(t.tid)),
		playoffs,
	);
	const liveShown = await getLiveShown();
	const out: (HubInjury & { value: number })[] = [];
	for (const tid of teams) {
		const roster = await idb.cache.players.indexGetAll("playersByTid", tid);
		for (const p of roster) {
			const { injury } = liveShown ? liveShown.player(p) : p;
			if (injury.gamesRemaining > 0 && !playsThrough(tid, p.pid, injury)) {
				out.push({
					pid: p.pid,
					name: `${p.firstName} ${p.lastName}`,
					tid,
					type: injury.type,
					gamesRemaining: injury.gamesRemaining,
					...(injury.daysRemaining !== undefined
						? { daysRemaining: injury.daysRemaining }
						: {}),
					...(injury.gamesOut ? { gamesOut: injury.gamesOut } : {}),
					value: p.valueFuzz,
				});
			}
		}
	}
	return out
		.sort((a, b) => b.value - a.value)
		.slice(0, NUM_INJURIES)
		.map(({ value, ...injury }) => injury);
};

// ---------------------------------------------------------------- FRONT PAGE
// The night as a front page (tonight's too, as far as it has gone): its top stories, each with its game's score and
// its man, the season's races with how they moved, and what happened off
// the floor. The stories are the night recap's own (recapDay's
// Story, ranked by its weight), so the page and the prose agree.

export type HubLine = {
	pid: number;
	name: string;
	tid: number;
	pts: number;
	reb: number;
	ast: number;
	stl: number;
	blk: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	// A career high tonight: the stat and the old one.
	high?: { key: string; unit: string; n: number; prev: number };
};

export type HubStory = {
	gid: number;
	kind: string;
	headline: string;
	weight: number;
	home: { tid: number; pts: number };
	away: { tid: number; pts: number };
	winnerTid: number;
	overtimes: number;
	// The man it is about: the one its headline names first, else the
	// winners' best (the losers' when it was his night).
	man?: HubLine;
	comeback: number;
	dog?: number;
	streak?: number;
	skid?: number;
	ended?: number;
	lSkid?: number;
	firstIn?: string;
	// Last night's best has its recap with it: it may lead the page.
	note?: string;
};

// THE RACE: each team's place in its conference after each night of games
// up to tonight (tonight's the table's own).
export type HubRace = Record<
	string,
	{
		days: number[];
		// On a calendar, each night's date.
		dates?: string[];
		teams: { tid: number; ranks: number[] }[];
	}
>;

// A PLAY OF THE GAME (its page): one of a game's recap plays (see
// core/game/saveRecapReels.ts), shown on the 3D court from its own
// possession as the Nightly Recap shows it.
export type HubPlay = {
	gid: number;
	// Its line in the game's recap reel.
	i: number;
	kind: RecapPlayKind;
	// What the recap calls it: "dunk", "hook shot", "three".
	word: string;
	pid: number;
	name: string;
	tid: number;
	period: number;
	numPeriods: number;
	clock: number;
	winner?: "won" | "tied";
	andOne?: boolean;
	// Who set it up.
	ast?: string;
	home: { tid: number; pts: number };
	away: { tid: number; pts: number };
	// The score just after it, home first.
	score: [number, number];
};

export type HubLadderRow = {
	pid: number;
	name: string;
	tid: number;
	pts: number;
	trb: number;
	ast: number;
	// Places since a week before (positive: up), undefined when new.
	move?: number;
};

export type HubWireItem = {
	eid: number;
	date?: string;
	type: string;
	text: string;
	tids: number[];
	pids: number[];
};

// A PLAYOFF ROUND as it stood after a night: each series' teams (the better
// seed first) and wins.
export type HubSeries = {
	round: number;
	numRounds: number;
	toWin: number;
	series: {
		teams: [
			{ tid: number; seed: number; won: number },
			{ tid: number; seed: number; won: number },
		];
	}[];
};

export type HubFront = {
	// Every game's, best first.
	stories: HubStory[];
	// What's going on off the floor and in the tables (leagueNews.ts).
	news: HubNews[];
	// Before tonight's first final: the night before's stories and best lines.
	last?: { day: number; stories: HubStory[]; performers: HubPerformer[] };
	// In the playoffs: the round.
	series?: HubSeries;
	ladders: {
		key: string;
		name: string;
		rows: HubLadderRow[];
		// Each man's place a night at a time, as the nightly snapshots kept
		// it (0: off the list).
		history?: { days: number[]; ranks: Record<number, number[]> };
	}[];
	race?: HubRace;
	wire: HubWireItem[];
};

const lineOf = (p: RecapPlayer, tid: number): HubLine => {
	const high = careerHighOf(p);
	return {
		pid: p.pid,
		name: p.name,
		tid,
		pts: p.pts,
		reb: p.reb,
		ast: p.ast,
		stl: p.stl,
		blk: p.blk,
		fg: p.fg,
		fga: p.fga,
		tp: p.tp,
		tpa: p.tpa,
		ft: p.ft,
		fta: p.fta,
		...(high
			? { high: { key: high.key, unit: high.unit, n: high.n, prev: high.prev } }
			: {}),
	};
};

const tidOfPlayer = (game: Pick<RecapGame, "teams"> | PlayGame, pid: number) =>
	game.teams.find((t) => t.players.some((p) => p.pid === pid))?.tid ?? -1;

const PLAY_WORD: Record<RecapPlayKind, string> = {
	dunk: "dunk",
	rim: "layup",
	three: "three",
	block: "block",
	steal: "steal",
	basket: "jumper",
};

// A recap play as the page shows it: who, when, the score after it.
// (What it reads of a game: a recap's game, or a box score's.)
export type PlayGame = {
	gid: number;
	numPeriods?: number;
	teams: {
		tid: number;
		pts: number;
		players: { pid: number; name: string }[];
	}[];
};

export const hubPlayOf = (
	game: PlayGame,
	events: any[],
	p: RecapPlay,
): HubPlay => {
	const score: [number, number] = [0, 0];
	for (let k = 0; k <= p.i && k < events.length; k++) {
		const e = events[k];
		if (e?.type === "stat" && e.s === "pts" && (e.t === 0 || e.t === 1)) {
			score[e.t as 0 | 1] += e.amt ?? 0;
		}
	}
	const line = events[p.i] ?? {};
	const people = game.teams.flatMap((t) => t.players);
	const nameOf = (pid: number | undefined) =>
		people.find((x) => x.pid === pid)?.name;
	const ast = nameOf(line.pidAst);
	// (A basket that isn't at the rim or a three: off the low post, the
	// recap's hook shot - see recapFinish.shotName - else a jumper.)
	const word =
		p.kind === "basket" &&
		typeof line.type === "string" &&
		line.type.startsWith("fgLowPost")
			? "hook shot"
			: PLAY_WORD[p.kind];
	const [home, away] = game.teams as [
		PlayGame["teams"][number],
		PlayGame["teams"][number],
	];
	return {
		gid: game.gid,
		i: p.i,
		kind: p.kind,
		word,
		pid: p.pid,
		name: nameOf(p.pid) ?? "",
		tid: tidOfPlayer(game, p.pid),
		period: p.period,
		numPeriods: game.numPeriods ?? g.get("numPeriods"),
		clock: p.clock,
		...(p.winner ? { winner: p.winner } : {}),
		...(typeof line.type === "string" && line.type.endsWith("AndOne")
			? { andOne: true }
			: {}),
		...(ast ? { ast } : {}),
		home: { tid: home.tid, pts: home.pts },
		away: { tid: away.tid, pts: away.pts },
		score,
	};
};

// Each conference's places after every night of games through tonight,
// from the games' own records: win percentage, then wins, then where it
// stood the night before. Tonight's places are the table's.
const RACE_FROM_GAMES = 3;
const raceOf = async (
	season: number,
	day: number,
	standings: RecapDayStandings | undefined,
	hidden: ReadonlySet<number> | undefined,
): Promise<HubRace | undefined> => {
	if (!standings) {
		return undefined;
	}
	const numTeams = g.get("numTeams");
	const games = (await idb.cache.games.getAll())
		.filter(
			(x): x is typeof x & { day: number } =>
				x.season === season &&
				x.day !== undefined &&
				x.day <= day &&
				!hidden?.has(x.gid) &&
				x.teams.every((t: any) => t.tid >= 0 && t.tid < numTeams),
		)
		.sort((a, b) => a.day - b.day);
	const rec = new Map<number, { won: number; lost: number }>();
	const out: HubRace = {};
	const confs = standings.confs.filter((c) => !c.top25);
	for (const c of confs) {
		out[c.name] = {
			days: [],
			teams: c.teams
				.filter((t) => t.tid !== undefined)
				.map((t) => ({ tid: t.tid!, ranks: [] })),
		};
	}
	let k = 0;
	while (k < games.length) {
		const d = games[k]!.day;
		while (k < games.length && games[k]!.day === d) {
			for (const t of games[k]!.teams as any[]) {
				rec.set(t.tid, { won: t.won ?? 0, lost: t.lost ?? 0 });
			}
			k += 1;
		}
		for (const c of confs) {
			const race = out[c.name]!;
			// (From when every team has a few games in: before, a place is a
			// coin flip.)
			if (
				race.days.length === 0 &&
				race.teams.some((t) => {
					const r = rec.get(t.tid);
					return !r || r.won + r.lost < RACE_FROM_GAMES;
				})
			) {
				continue;
			}
			const prev = new Map(
				race.teams.map((t) => [t.tid, t.ranks.at(-1) ?? t.tid]),
			);
			const pct = (tid: number) => {
				const r = rec.get(tid);
				const n = r ? r.won + r.lost : 0;
				return n > 0 ? r!.won / n : 0.5;
			};
			const order = race.teams
				.map((t) => t.tid)
				.sort(
					(a, b) =>
						pct(b) - pct(a) ||
						(rec.get(b)?.won ?? 0) - (rec.get(a)?.won ?? 0) ||
						prev.get(a)! - prev.get(b)!,
				);
			race.days.push(d);
			const date = games[k - 1]!.date;
			if (date !== undefined) {
				(race.dates ??= []).push(date);
			}
			for (const t of race.teams) {
				t.ranks.push(order.indexOf(t.tid) + 1);
			}
		}
	}
	// Tonight's: the table's.
	for (const c of confs) {
		const race = out[c.name]!;
		if (race.dates && race.dates.length !== race.days.length) {
			delete race.dates;
		}
		for (const t of race.teams) {
			const row = c.teams.find((x) => x.tid === t.tid);
			if (row && t.ranks.length > 0) {
				t.ranks[t.ranks.length - 1] = row.rank;
			}
		}
	}
	return out;
};

const NUM_WIRE = 6;
const LADDER_ROWS = 5;

// The night's recap headlines, one a game, best first.
type CollegeGames = Map<
	number,
	{ note?: string; head?: string; ranks: (number | undefined)[] }
>;
const withBestNote = (
	stories: HubStory[],
	noteOf: (gid: number) => string | undefined,
): HubStory[] => {
	const best = maxBy(stories, (story) => story.weight);
	const note = best && noteOf(best.gid);
	return note
		? stories.map((story) => (story === best ? { ...story, note } : story))
		: stories;
};

const storiesOf = (
	games: RecapGame[],
	{
		collegeGames,
		watchPids,
	}: { collegeGames?: CollegeGames; watchPids?: Set<number> } = {},
): HubStory[] => {
	const stories: HubStory[] = [];
	for (const game of games) {
		// (Of a college night, the games with a recap: the rest are only scores.)
		const cg = collegeGames?.get(game.gid);
		if (game.allStar || (collegeGames && !cg?.note)) {
			continue;
		}
		// (Without its score: the story's score line, over it, shows that.)
		const { bareDisplay, story } = gameHeadline(
			game,
			rngFromSeed((game.gid + 1) * 2654435761),
		);
		let display = bareDisplay;
		if (cg) {
			const first = (cg.note ?? "")
				.split("\n")
				.find((line) => line.trim() !== "");
			if (cg.head) {
				display = cg.head;
			} else if (first) {
				display = first
					.replaceAll(/[#*_]/g, "")
					.replaceAll(/\[([^\]]+)]\([^)]*\)/g, "$1")
					.trim();
			}
			const [r0, r1] = cg.ranks;
			const wIndex = game.teams[0].tid === story.W.tid ? 0 : 1;
			const wRank = wIndex === 0 ? r0 : r1;
			const lRank = wIndex === 0 ? r1 : r0;
			let w = 0;
			for (const r of [r0, r1]) {
				if (r !== undefined) {
					w += (26 - r) * 0.6;
				}
			}
			if (lRank !== undefined && (wRank === undefined || wRank > lRank)) {
				w += 30 + (26 - lRank);
			}
			const margin = Math.abs(game.teams[0].pts - game.teams[1].pts);
			if (margin <= 5) {
				w += 5;
			}
			w += game.overtimes * 6;
			w += Math.max(0, (story.star?.pts ?? 0) - 28);
			story.weight = w;
		}
		// (Its man: the one the headline put first, as the page prints it.)
		const named = namedIn(display, game)[0];
		const flagged = watchPids ? bestOf(game, watchPids) : undefined;
		const man =
			flagged ??
			named ??
			(story.kind === "monsterLoss" && story.loserStar
				? story.loserStar
				: (story.star ?? story.loserStar));
		const [home, away] = game.teams;
		stories.push({
			gid: game.gid,
			kind: story.kind,
			headline: display,
			weight: story.weight,
			home: { tid: home.tid, pts: home.pts },
			away: { tid: away.tid, pts: away.pts },
			winnerTid: story.W.tid,
			overtimes: game.overtimes,
			...(man ? { man: lineOf(man, tidOfPlayer(game, man.pid)) } : {}),
			comeback: story.comeback,
			...(story.dog !== undefined ? { dog: story.dog } : {}),
			...(story.streak !== undefined ? { streak: story.streak } : {}),
			...(story.skid !== undefined ? { skid: story.skid } : {}),
			...(story.ended !== undefined ? { ended: story.ended } : {}),
			...(story.lSkid !== undefined ? { lSkid: story.lSkid } : {}),
			...(story.firstIn !== undefined ? { firstIn: story.firstIn } : {}),
		});
	}
	stories.sort((a, b) => b.weight - a.weight);
	return stories;
};

// THE NEWS of the days up to a night: its deals and signings, who's hurt,
// races and conferences with a new leader, long streaks (leagueNews.ts words
// and ranks them).
const NEWS_DAYS = 3;
const NUM_NEWS = 10;
const ageOf = (date: string | undefined, now: string | undefined) =>
	date && now
		? Math.round((Date.parse(now) - Date.parse(date)) / 86400000)
		: undefined;
const lastNameOf = (name: string) => name.slice(name.indexOf(" ") + 1);

const newsOf = async ({
	season,
	date,
	isToday,
	injuries,
	ladders,
	kept,
	standings,
}: {
	season: number;
	date?: string;
	isToday: boolean;
	injuries: HubInjury[];
	ladders: HubFront["ladders"];
	// The races as they stood after each night before this one.
	kept: { races: Record<string, number[]> }[];
	standings?: RecapDayStandings;
}): Promise<HubNews[]> => {
	const nameOf = async (tid: number) =>
		(await getTeamInfoBySeason(tid, season))?.name ?? "";
	const personOf = async (pid: number) => {
		const p = await idb.merged.players.get(pid);
		return p
			? { pid, name: `${p.firstName} ${p.lastName}`, value: p.valueFuzz }
			: undefined;
	};

	const deals: NewsDeal[] = [];
	const signings: NewsSigning[] = [];
	const numTeams = g.get("numTeams");
	const events = (await idb.merged.events.getAll({ season })).slice().reverse();
	for (const e of events) {
		if (e.type !== "trade" && e.type !== "freeAgent" && e.type !== "reSigned") {
			continue;
		}
		if ((e.tids ?? []).some((tid) => tid >= numTeams)) {
			continue;
		}
		// (With no calendar nothing says when: the latest few, tonight only.)
		const age =
			ageOf(e.date, date) ??
			(isToday && deals.length + signings.length < NUM_WIRE ? 1 : undefined);
		if (age === undefined || age < 0 || age > NEWS_DAYS) {
			continue;
		}
		if (e.type === "trade") {
			if (!e.teams) {
				continue;
			}
			const side = async (i: 0 | 1): Promise<NewsDealSide> => {
				const players: NewsDealSide["players"] = [];
				let picks = 0;
				for (const asset of e.teams![i].assets) {
					if ("pid" in asset) {
						const p = await personOf(asset.pid);
						players.push(p ?? { pid: asset.pid, name: asset.name, value: 0 });
					} else {
						picks += 1;
					}
				}
				const tid = e.tids[i];
				return { tid, team: await nameOf(tid), players, picks };
			};
			deals.push({
				eid: e.eid,
				age,
				...(e.date ? { date: e.date } : {}),
				sides: [await side(0), await side(1)],
			});
		} else {
			const man = await personOf(e.pids[0]);
			if (man && !e.college) {
				signings.push({
					eid: e.eid,
					age,
					...(e.date ? { date: e.date } : {}),
					tid: e.tids[0],
					team: await nameOf(e.tids[0]),
					man,
					extension: e.type === "reSigned",
					...(e.contract
						? {
								contract: `${helpers.formatCurrency(e.contract.amount / 1000, "M")} a year through ${e.contract.exp}`,
							}
						: {}),
				});
			}
		}
	}

	const hurt: NewsInjury[] = [];
	for (const x of injuries) {
		const p = await personOf(x.pid);
		if (p) {
			const games = x.gamesOut?.n ?? x.gamesRemaining;
			hurt.push({
				...p,
				tid: x.tid,
				team: await nameOf(x.tid),
				type: x.type,
				out:
					x.daysRemaining === undefined
						? gamesOutText({ n: games })
						: timeOut(x.daysRemaining),
				games,
				tonight: x.tonight === true,
			});
		}
	}

	const races: NewsRace[] = [];
	const before = kept.at(-1);
	for (const l of ladders) {
		const row = l.rows[0];
		const was = before?.races[l.key]?.[0];
		if (row && was !== undefined && was !== row.pid) {
			const from = await personOf(was);
			races.push({
				name: SHORT_RACE[l.key] ?? l.name,
				leader: { pid: row.pid, name: row.name, tid: row.tid },
				...(from ? { from: lastNameOf(from.name) } : {}),
			});
		}
	}

	return leagueNews({
		deals,
		signings,
		injuries: hurt,
		races,
		confs: (standings?.confs ?? []).map((c) => ({
			name: c.name.replace(/ Conference$/, ""),
			teams: c.teams
				.filter((t) => t.tid !== undefined)
				.map((t) => ({ ...t, tid: t.tid!, team: t.name })),
		})),
	}).slice(0, NUM_NEWS);
};
const SHORT_RACE: Record<string, string> = {
	mvp: "MVP",
	dpoy: "Defensive Player",
	roy: "Rookie",
};

// The round a playoff night was in, its series counted from the games played
// through that night (a game still live on this screen left out).
const seriesOf = async (
	season: number,
	through: number,
	tids: ReadonlySet<number>,
	hidden: ReadonlySet<number> | undefined,
): Promise<HubSeries | undefined> => {
	const bracket = await idb.merged.playoffSeries.get(season);
	const round = bracket?.series.findLastIndex((r) =>
		r.some((s) => tids.has(s.home.tid) || (s.away && tids.has(s.away.tid))),
	);
	if (!bracket || round === undefined || round < 0) {
		return undefined;
	}
	const wins = new Map<string, number>();
	for (const game of await idb.merged.games.getAll({ season })) {
		if (game.playoffs && (game.day ?? 0) <= through && !hidden?.has(game.gid)) {
			const key = `${game.won.tid}-${game.lost.tid}`;
			wins.set(key, (wins.get(key) ?? 0) + 1);
		}
	}
	const series: HubSeries["series"] = [];
	for (const { home, away } of bracket.series[round]!) {
		if (away && !home.pendingPlayIn && !away.pendingPlayIn) {
			const side = (t: typeof home, opp: typeof home) => ({
				tid: t.tid,
				seed: t.seed,
				won: wins.get(`${t.tid}-${opp.tid}`) ?? 0,
			});
			series.push({ teams: [side(home, away), side(away, home)] });
		}
	}
	return series.length === 0
		? undefined
		: {
				round,
				numRounds: bracket.series.length,
				toWin: helpers.numGamesToWinRound(round),
				series,
			};
};

export const buildFront = async ({
	games,
	season,
	day,
	date,
	college,
	collegeGames,
	standings,
	watchPids,
	through = day,
	hidden,
	liveShown,
	isToday,
	injuries,
	lastNight,
	playoffTids,
}: {
	games: RecapGame[];
	// The night the league is on.
	isToday: boolean;
	// Who's hurt, as the hub lists them (buildHub).
	injuries: HubInjury[];
	// The night before's games, while tonight has no final.
	lastNight?: {
		day: number;
		games: RecapGame[];
		notes?: Record<number, string>;
		collegeGames?: CollegeGames;
	};
	// A playoff night's teams.
	playoffTids?: ReadonlySet<number>;
	// The last night the season's races take in: the night before, tonight's
	// games all still to come.
	through?: number;
	// Games still being played live on this screen, and everything without
	// them (see liveGameGate.ts, liveGameShown.ts).
	hidden?: ReadonlySet<number>;
	liveShown?: LiveShown;
	// Watch List only: each story's man is the game's best flagged player.
	watchPids?: Set<number>;
	season: number;
	day: number;
	date?: string;
	college: boolean;
	// The night's standings (the hub's table), for the race.
	standings?: RecapDayStandings;
	// On a college night: each game's recap headline and its schools' Top 25
	// ranks going in, which rank its stories (the pros' recap Story has no
	// polls).
	// (And its headline without the score, from the same recap, when there
	// is one: the story's own.)
	collegeGames?: CollegeGames;
}): Promise<HubFront> => {
	const stories = storiesOf(games, { collegeGames, watchPids });

	// The races, with each man's move since a week before.
	const ladders: HubFront["ladders"] = [];
	let keptBefore: { races: Record<string, number[]> }[] = [];
	if (!college) {
		// (Through tonight: see core/awards/awardRacePulses.ts.)
		const kept = (g.get("awardRacePulses") ?? [])
			.filter((p) => p.season === season && p.day <= through)
			.sort((a, b) => a.day - b.day);
		keptBefore = kept.filter((p) => p.day < through) as typeof keptBefore;
		// (A week before, or the oldest kept before tonight.)
		const weekAgo =
			kept.filter((p) => p.day <= through - 7).at(-1) ??
			kept.find((p) => p.day < through);
		for (const l of await awardRacesNow(season, liveShown)) {
			const before = weekAgo?.races[l.key];
			const shown = l.rows
				.slice(0, LADDER_ROWS)
				.map((p: any) => p.pid as number);
			const history =
				kept.length >= 2
					? {
							days: kept.map((p) => p.day),
							ranks: Object.fromEntries(
								shown.map((pid: number) => [
									pid,
									kept.map((p) => (p.races[l.key]?.indexOf(pid) ?? -1) + 1),
								]),
							),
						}
					: undefined;
			ladders.push({
				key: l.key,
				name: l.name,
				...(history ? { history } : {}),
				rows: l.rows.slice(0, LADDER_ROWS).map((p: any, i: number) => {
					const was = before?.indexOf(p.pid) ?? -1;
					return {
						pid: p.pid,
						name: p.name,
						tid: p.tid,
						pts: p.currentStats?.pts ?? 0,
						trb: p.currentStats?.trb ?? 0,
						ast: p.currentStats?.ast ?? 0,
						...(before ? { move: was < 0 ? 99 : was - i } : {}),
					};
				}),
			});
		}
	}

	// Off the floor: the latest moves (the night's injuries have their own
	// list, the hub's injury report).
	const wire: HubWireItem[] = [];
	if (!college) {
		const events = await idb.merged.events.getAll({ season });
		// The week's, up to the night.
		const from = date
			? new Date(Date.parse(date) - 7 * 86400000).toISOString().slice(0, 10)
			: undefined;
		const kept = events
			.filter((e) =>
				["trade", "freeAgent", "reSigned", "release", "rumor"].includes(e.type),
			)
			// (The pros' own: no school in it.)
			.filter((e) => (e.tids ?? []).every((tid) => tid < g.get("numTeams")))
			.filter(
				(e) =>
					!date ||
					e.date === undefined ||
					(e.date <= date && from !== undefined && e.date > from),
			)
			.sort((a, b) => b.eid - a.eid)
			.slice(0, NUM_WIRE);
		for (const e of kept) {
			wire.push({
				eid: e.eid,
				...(e.date !== undefined ? { date: e.date } : {}),
				type: e.type,
				text: await formatEventText(e),
				tids: e.tids ?? [],
				pids: e.pids ?? [],
			});
		}
	}

	const race = college
		? undefined
		: await raceOf(season, through, standings, hidden);

	const last = lastNight
		? {
				day: lastNight.day,
				stories: withBestNote(
					storiesOf(lastNight.games, {
						collegeGames: lastNight.collegeGames,
						watchPids,
					}),
					(gid) =>
						lastNight.notes?.[gid] ?? lastNight.collegeGames?.get(gid)?.note,
				),
				performers: buildHub({ games: lastNight.games, pids: watchPids })
					.performers,
			}
		: undefined;
	const news = college
		? []
		: await newsOf({
				season,
				date,
				isToday,
				injuries,
				ladders,
				kept: keptBefore,
				standings,
			});
	const series =
		playoffTids && !college
			? await seriesOf(season, through, playoffTids, hidden)
			: undefined;

	return {
		stories,
		news,
		...(last ? { last } : {}),
		...(series ? { series } : {}),
		ladders,
		...(race ? { race } : {}),
		wire,
	};
};

// ---------------------------------------------------------------- GAME STORY
// A game's story on its box score as a page rather than an
// article: each side's best man, and the game's plays (each best man's own
// best among them).

export type GameStoryData = {
	leaders: { tid: number; line: HubLine }[];
	plays: HubPlay[];
};

// (Besides the best men's own.)
const NUM_GAME_PLAYS = 4;

export const gameStoryOf = async (
	gid: number,
): Promise<GameStoryData | undefined> => {
	const game = (await idb.merged.games.getAll({ gids: [gid] }))[0];
	if (!game || game.teams.length !== 2) {
		return undefined;
	}
	const asRecap = (p: any): RecapPlayer =>
		({ ...p, reb: (p.orb ?? 0) + (p.drb ?? 0) }) as RecapPlayer;
	const row = await idb.cache.recapReels.get(gid);
	const events = row?.reel.events ?? [];
	const plays = row?.reel.plays ?? [];
	const picked: typeof plays = [];
	const leaders: GameStoryData["leaders"] = [];
	for (const t of game.teams as any[]) {
		const best = (t.players as any[])
			.filter((p) => p.min > 0)
			.map(asRecap)
			.sort((a, b) => gameScore(b) - gameScore(a))[0];
		if (!best) {
			continue;
		}
		const pick = pickRecapPlays(
			plays.filter((p) => p.pid === best.pid),
			1,
			best.pid,
		)[0];
		if (pick) {
			picked.push(pick);
		}
		leaders.push({ tid: t.tid, line: lineOf(best, t.tid) });
	}
	const winner = leaders.find(
		(l) => l.tid === (game.won?.tid ?? game.teams[0].tid),
	);
	const top = [
		...picked,
		...pickRecapPlays(
			plays.filter((p) => !picked.includes(p)),
			NUM_GAME_PLAYS,
			winner?.line.pid,
		),
	]
		.sort((a, b) => a.i - b.i)
		.map((p) => hubPlayOf(game as any, events, p));
	return { leaders, plays: top };
};
