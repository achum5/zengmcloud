import type {
	RecapDayStandings,
	RecapGame,
	RecapPlayer,
} from "../util/getDayGamesForRecap.ts";
import type { GamesOut } from "../../common/types.ts";
import { gameHeadline } from "../util/recapDay.ts";
import { careerHighOf } from "../util/recapPeople.ts";
import { rngFromSeed } from "../util/recapText.ts";
import { decodeScoring } from "../util/gameTimeline.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { awardRacesNow } from "../core/awards/awardRacePulses.ts";
import { formatEventText } from "../util/formatEventText.ts";
import { pickRecapPlays } from "../../common/recapLength.ts";
import type { RecapPlay, RecapPlayKind } from "../../common/recapReel.ts";
import { chartShots } from "../../common/shotSpots.ts";
import { decompressSerialized } from "../core/sync/serialize.ts";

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
const NUM_INJURIES = 6;

export const buildHub = ({
	games,
	standings,
}: {
	games: RecapGame[];
	standings?: RecapDayStandings;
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

// ---------------------------------------------------------------- FRONT PAGE
// The night as a front page: its lead story as a picture, the
// next stories as tiles, the season's races with how they moved, and what
// happened off the floor. The stories are the night recap's own (recapDay's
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
	star?: HubLine;
	loserStar?: HubLine;
	comeback: number;
	dog?: number;
	streak?: number;
	skid?: number;
	ended?: number;
	lSkid?: number;
	firstIn?: string;
	// The score's margin through the game, home's side, every half minute,
	// and where the periods ended (the lead story's picture).
	flow?: { margins: number[]; step: number; periodEnds: number[] };
	// Its play of the game, in 3D (the Nightly Recap's own pick).
	play?: HubPlay;
	// The star's shots, where the sim put them (the lead story's chart).
	shots?: HubShot[];
};

// A shot on a half court: feet out from the baseline under its basket, and
// across (0 to 50).
export type HubShot = { d: number; a: number; made: boolean; three: boolean };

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

// A PLAY OF THE NIGHT: one of a game's recap plays (see
// core/game/saveRecapReels.ts), shown on the 3D court from its own
// possession as the Nightly Recap shows it.
export type HubPlay = {
	gid: number;
	// Its line in the game's recap reel.
	i: number;
	kind: RecapPlayKind;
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

// A team's next game after the night.
export type HubNext = {
	day: number;
	date?: string;
	oppTid: number;
	home: boolean;
};

// ONE OF THE USER'S TEAMS ON THE NIGHT (in a shared league, each person's):
// its game, its side's score first, its best man in it and its best play,
// and its next game.
export type HubYour = {
	tid: number;
	game?: {
		gid: number;
		pts: number;
		oppPts: number;
		oppTid: number;
		home: boolean;
		overtimes: number;
	};
	man?: HubLine;
	play?: HubPlay;
	next?: HubNext;
};

export type HubFront = {
	yours: HubYour[];
	stories: HubStory[];
	plays: HubPlay[];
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

const FLOW_STEP = 30;

const flowOf = async (gid: number) => {
	const game = await idb.cache.games.get(gid);
	if (!game || !game.scoring || !game.periodEnds) {
		return undefined;
	}
	const scores = decodeScoring(game.scoring);
	const end = game.periodEnds.at(-1) ?? 0;
	const margins: number[] = [];
	let margin = 0;
	let i = 0;
	for (let t = 0; t <= end; t += FLOW_STEP) {
		while (i < scores.length && scores[i]!.t <= t) {
			const s = scores[i]!;
			margin += s.side === 0 ? s.pts : -s.pts;
			i += 1;
		}
		margins.push(margin);
	}
	while (i < scores.length) {
		const s = scores[i]!;
		margin += s.side === 0 ? s.pts : -s.pts;
		i += 1;
	}
	margins.push(margin);
	return { margins, step: FLOW_STEP, periodEnds: game.periodEnds };
};

// A recap play as the page shows it: who, when, the score after it.
// (What it reads of a game: a recap's game, or a box score's.)
type PlayGame = {
	gid: number;
	numPeriods?: number;
	teams: {
		tid: number;
		pts: number;
		players: { pid: number; name: string }[];
	}[];
};

const hubPlayOf = (game: PlayGame, events: any[], p: RecapPlay): HubPlay => {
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
	const [home, away] = game.teams as [
		PlayGame["teams"][number],
		PlayGame["teams"][number],
	];
	return {
		gid: game.gid,
		i: p.i,
		kind: p.kind,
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

// The night's top plays: the shots that won or tied games first, then the
// biggest of each game's recap picks - two a game at most, one a man, each
// more of a kind (another dunk) counted for less.
const NUM_PLAYS = 5;
const PLAYS_A_GAME = 2;
const SAME_KIND_PLAY = 0.75;
const topPlaysOf = (
	pool: { game: RecapGame; events: any[]; p: RecapPlay }[],
): HubPlay[] => {
	const out: typeof pool = [];
	const perGame = new Map<number, number>();
	const perKind = new Map<string, number>();
	const men = new Set<number>();
	const worth = (x: (typeof pool)[number]) =>
		(x.p.winner ? 1000 : 0) +
		x.p.w * SAME_KIND_PLAY ** (perKind.get(x.p.kind) ?? 0);
	while (out.length < NUM_PLAYS) {
		let best: (typeof pool)[number] | undefined;
		for (const x of pool) {
			if (
				out.includes(x) ||
				men.has(x.p.pid) ||
				(perGame.get(x.game.gid) ?? 0) >= PLAYS_A_GAME
			) {
				continue;
			}
			if (!best || worth(x) > worth(best)) {
				best = x;
			}
		}
		if (!best) {
			break;
		}
		out.push(best);
		men.add(best.p.pid);
		perGame.set(best.game.gid, (perGame.get(best.game.gid) ?? 0) + 1);
		perKind.set(best.p.kind, (perKind.get(best.p.kind) ?? 0) + 1);
	}
	return out.map((x) => hubPlayOf(x.game, x.events, x.p));
};

// A man's shots in a game, from its recap's whole game (see
// common/recapGame.ts and shotSpots.ts's chartShots).
const shotsOf = async (
	gid: number,
	pid: number,
): Promise<HubShot[] | undefined> => {
	const row = await idb.cache.recapReels.get(gid);
	if (!row || row.game === undefined) {
		return undefined;
	}
	let events: unknown;
	try {
		events = JSON.parse(await decompressSerialized(row.game));
	} catch {
		return undefined;
	}
	const shots = chartShots(events);
	if (!shots) {
		return undefined;
	}
	return shots
		.filter((x) => x.pid === pid)
		.map((x) => ({
			// (The court's: visitors at the left rim, home at the right.)
			d: x.side === 0 ? x.x : 94 - x.x,
			a: x.side === 0 ? x.y : 50 - x.y,
			made: x.made,
			three: x.three,
		}));
};

// Each conference's places after every night of games through tonight,
// from the games' own records: win percentage, then wins, then where it
// stood the night before. Tonight's places are the table's.
const RACE_FROM_GAMES = 3;
const raceOf = async (
	season: number,
	day: number,
	standings: RecapDayStandings | undefined,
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

const NUM_STORIES = 6;
const NUM_WIRE = 6;
const LADDER_ROWS = 5;

export const buildFront = async ({
	games,
	season,
	day,
	date,
	college,
	collegeGames,
	standings,
	yourTids,
	nextOf,
}: {
	games: RecapGame[];
	season: number;
	day: number;
	date?: string;
	college: boolean;
	// The night's standings (the hub's table), for the race.
	standings?: RecapDayStandings;
	// The user's teams, the device's own first, and each one's next game.
	yourTids?: number[];
	nextOf?: Map<number, HubNext>;
	// On a college night: each game's recap headline and its schools' Top 25
	// ranks going in, which rank its stories (the pros' recap Story has no
	// polls).
	collegeGames?: Map<number, { note?: string; ranks: (number | undefined)[] }>;
}): Promise<HubFront> => {
	const stories: HubStory[] = [];
	for (const game of games) {
		if (game.allStar) {
			continue;
		}
		const { display: display0, story } = gameHeadline(
			game,
			rngFromSeed((game.gid + 1) * 2654435761),
		);
		let display = display0;
		const cg = collegeGames?.get(game.gid);
		if (cg) {
			const first = (cg.note ?? "")
				.split("\n")
				.find((line) => line.trim() !== "");
			if (first) {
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
			...(story.star
				? { star: lineOf(story.star, tidOfPlayer(game, story.star.pid)) }
				: {}),
			...(story.loserStar
				? {
						loserStar: lineOf(
							story.loserStar,
							tidOfPlayer(game, story.loserStar.pid),
						),
					}
				: {}),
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
	const top = stories.slice(0, NUM_STORIES);
	if (top[0]) {
		top[0].flow = await flowOf(top[0].gid);
		if (top[0].star) {
			top[0].shots = await shotsOf(top[0].gid, top[0].star.pid);
		}
	}

	// The plays: each story's play of the game, and the night's best of all
	// its games' recap picks (a Medium recap's).
	const pool: { game: RecapGame; events: any[]; p: RecapPlay }[] = [];
	for (const game of games) {
		const row = await idb.cache.recapReels.get(game.gid);
		if (!row || game.allStar) {
			continue;
		}
		const story = stories.find((x) => x.gid === game.gid);
		const mvp = story?.star?.pid;
		const { events, plays } = row.reel;
		const lead = pickRecapPlays(plays, 1, mvp)[0];
		if (story && lead) {
			story.play = hubPlayOf(game, events, lead);
		}
		for (const p of pickRecapPlays(plays, 6, mvp)) {
			pool.push({ game, events, p });
		}
	}
	const plays = topPlaysOf(pool);

	// The user's teams: each one's game, best man and best play (its own
	// side's of the game's recap picks), and next game.
	const yours: HubYour[] = [];
	for (const tid of yourTids ?? []) {
		const next = nextOf?.get(tid);
		const game = games.find(
			(x) => !x.allStar && x.teams.some((t) => t.tid === tid),
		);
		if (!game) {
			yours.push({ tid, ...(next ? { next } : {}) });
			continue;
		}
		const side = game.teams[0].tid === tid ? 0 : 1;
		const us = game.teams[side];
		const them = game.teams[side === 0 ? 1 : 0];
		const best = us.players
			.filter((p) => p.min > 0)
			.sort((a, b) => gameScore(b) - gameScore(a))[0];
		const row = await idb.cache.recapReels.get(game.gid);
		const pick = row
			? pickRecapPlays(
					row.reel.plays.filter((p) => p.t === side),
					1,
					best?.pid,
				)[0]
			: undefined;
		yours.push({
			tid,
			game: {
				gid: game.gid,
				pts: us.pts,
				oppPts: them.pts,
				oppTid: them.tid,
				home: side === 0,
				overtimes: game.overtimes,
			},
			...(best ? { man: lineOf(best, tid) } : {}),
			...(row && pick ? { play: hubPlayOf(game, row.reel.events, pick) } : {}),
			...(next ? { next } : {}),
		});
	}

	// The races, with each man's move since a week before.
	const ladders: HubFront["ladders"] = [];
	if (!college) {
		// (Through tonight: see core/awards/awardRacePulses.ts.)
		const kept = (g.get("awardRacePulses") ?? [])
			.filter((p) => p.season === season && p.day <= day)
			.sort((a, b) => a.day - b.day);
		// (A week before, or the oldest kept before tonight.)
		const weekAgo =
			kept.filter((p) => p.day <= day - 7).at(-1) ??
			kept.find((p) => p.day < day);
		for (const l of await awardRacesNow(season)) {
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
		// The night's own, and the days since the night before.
		const from = date
			? new Date(Date.parse(date) - 2 * 86400000).toISOString().slice(0, 10)
			: undefined;
		const kept = events
			.filter((e) =>
				["trade", "freeAgent", "reSigned", "release"].includes(e.type),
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

	const race = college ? undefined : await raceOf(season, day, standings);

	return {
		yours,
		stories: top,
		plays,
		ladders,
		...(race ? { race } : {}),
		wire,
	};
};

// ---------------------------------------------------------------- GAME STORY
// A game's story on its box score as a page rather than an
// article: each side's best man and his best play, and the game's plays.

export type GameStoryData = {
	leaders: { tid: number; line: HubLine; play?: HubPlay }[];
	plays: HubPlay[];
};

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
	const used = new Set<number>();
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
			used.add(pick.i);
		}
		leaders.push({
			tid: t.tid,
			line: lineOf(best, t.tid),
			...(pick ? { play: hubPlayOf(game as any, events, pick) } : {}),
		});
	}
	const winner = leaders.find(
		(l) => l.tid === (game.won?.tid ?? game.teams[0].tid),
	);
	const top = pickRecapPlays(
		plays.filter((p) => !used.has(p.i)),
		NUM_GAME_PLAYS,
		winner?.line.pid,
	)
		.sort((a, b) => a.i - b.i)
		.map((p) => hubPlayOf(game as any, events, p));
	return { leaders, plays: top };
};
