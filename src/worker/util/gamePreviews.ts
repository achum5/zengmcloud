import type { NationalTag } from "../../common/types.ts";
import { follows } from "./previewFlow.ts";
import { seriesStoryline } from "./previewSeries.ts";
import { tourneyStorylines } from "./previewTourney.ts";
import { collegeWeight, storylinesOf } from "./previewStorylines.ts";
import { newVoice, surnamesOf, type Voice } from "./previewVoice.ts";
import { playedLast, type Opening, type Storyline } from "./previewWords.ts";
import { inWomensLeague } from "./recapNames.ts";
import { cap, fixArticles } from "./recapText.ts";

// A NIGHT'S GAMES STILL TO COME, told like its stories: each game's most
// telling storyline going in as a headline (previewStorylines.ts has them
// all), what else there is to it, the man it is about, and a weight that
// ranks it against the rest of the night. No two of the night's say the same
// thing if they needn't. Nothing here decides anything: it reads what the
// page's cards and standings already show, as they stand on screen, and what
// the season's games say (previewContext.ts).
//
// The text under the headline is written, not listed: it opens with that
// storyline, told in full, and goes on only to what bears on it
// (previewFlow.ts), put the way it does ("But the Knicks are 9-1 at home").

export type PreviewMan = {
	pid: number;
	name: string;
	tid: number;
	pts: number;
	reb: number;
	ast: number;
	tp?: number;
	// How much of a scorer he is: this season's average, or last season's till
	// he's played a few.
	level?: number;
	// His place in the league, a game (1 the most).
	ptsRank?: number;
	rebRank?: number;
	astRank?: number;
	// Points a game over his last five.
	last5?: number;
	lastGame?: { pts: number; reb: number; ast: number };
	// Straight games with 30 or more, and straight double-doubles.
	thirties?: number;
	doubles?: number;
	// Against this opponent, this season.
	versus?: { games: number; avg: number };
	// Points a game in this playoff series.
	inSeries?: number;
	// Tonight's the first time against the team he left.
	former?: { via?: "trade" | "signing" };
	// Tonight's his first game here: what he averaged last, and for whom.
	debut?: { from?: string; pts: number; midSeason?: true };
	// Healthy again, after missing this many, and how his team did in them.
	back?: { games: number; won?: number; lost?: number };
	// A round career number he can get to tonight.
	mark?: { stat: "pts" | "reb" | "ast" | "tp"; at: number; need: number };
	// A rookie's place in his draft.
	rookiePick?: number;
	// Last season's.
	mvp?: true;
};

// A man who sits tonight.
export type PreviewOut = {
	pid: number;
	name: string;
	pts: number;
	type: string;
	// Hurt in the last game.
	fresh?: boolean;
};

type Record = { won: number; lost: number };

export type PreviewSide = {
	tid: number;
	// As headlines name it: a club's nickname, a school's name.
	name: string;
	region?: string;
	nickname?: string;
	// (With ties and overtime losses, where the league has them.)
	won: number;
	lost: number;
	others?: number;
	streak?: { won: boolean; count: number };
	// Its place in its conference, and how far it is off the top.
	conf?: string;
	rank?: number;
	gb?: number;
	// A school's place in the Top 25.
	poll?: number;
	// Its wins in the series, going in, and its seed.
	series?: number;
	seed?: number;
	// Its best player, unless he's out.
	man?: PreviewMan;
	// Its leading scorers who play, and its leading ones who don't.
	men?: PreviewMan[];
	out?: PreviewOut[];
	// The season so far (previewContext.ts).
	last10?: Record;
	atHome?: Record;
	onRoad?: Record;
	offense?: { per: number; rank: number };
	defense?: { per: number; rank: number };
	net?: { per: number; rank: number };
	// Its last game: `in` whose city, if it was away, how many days before
	// this one, the biggest lead that didn't hold, and its leading scorer.
	prev?: {
		pts: number;
		oppPts: number;
		opp?: string;
		in?: string;
		ot?: true;
		days?: number;
		date?: string;
		swing?: { by: number; at: "half" | "last" };
		top?: { pid: number; name: string; pts: number; reb: number; ast: number };
	};
	// The last game that went the other way: a streak is that old.
	since?: { opp?: string; days?: number; date?: string };
	// It played the night before (on a calendar: a day is a date).
	secondNight?: boolean;
	stretch?: { home: boolean; game: number; games: number } & Record;
	// Last season's record, how it ended, and whether it won it all.
	lastYear?: Record & { exit?: string; champion?: boolean };
	// Seasons since its last title - or, without one, its seasons on record.
	titleDrought?: { years: number; since: boolean };
	// What a win tonight settles whatever else happens, or a loss ends.
	clinch?: "top" | "playoffs" | "playIn";
	lastStand?: boolean;
};

// Two teams' meeting: points by TONIGHT's home and away.
export type PreviewMeeting = {
	home: number;
	away: number;
	// Whether the team at home won it.
	homeWon?: boolean;
	ot?: boolean;
	date?: string;
	// Its top scorer.
	star?: { pid: number; tid: number; name: string; pts: number };
};

export type PreviewGame = {
	gid: number;
	home: PreviewSide;
	away: PreviewSide;
	tip?: number;
	national?: NationalTag;
	// Schools: one team each, "goes" and not "go".
	college?: boolean;
	// A women's league: "she" and "her".
	women?: true;
	// On nobody's own floor.
	neutral?: boolean;
	// The line as the page shows it, either way.
	spread?: number;
	// A playoff game's: the wins its series takes, whether it's the last, its
	// round of how many, and a play-in game's stakes.
	toWin?: number;
	finals?: boolean;
	round?: number;
	numRounds?: number;
	// A college tournament's: what it's called, its round, the rounds after it
	// and the next one's name.
	tourney?: {
		kind: "ncaa" | "nit" | "confTourney" | "event";
		name: string;
		region?: string;
		round: string;
		left?: number;
		next?: string;
	};
	playIn?: { kind: "first" | "second" | "last"; seed?: number };
	// Their last meeting this season, home's points and away's by today's
	// sides.
	last?: { home: number; away: number };
	// All of them (a playoff game's: its series'), oldest first, and how many
	// are left after tonight.
	meetings?: PreviewMeeting[];
	meetingsLeft?: number;
	// A playoff game's: how the two did in the regular season.
	regularSeries?: { home: number; away: number };
	// Their series last postseason.
	lastPlayoffs?: { winnerTid: number; score: string; finals: boolean };
	// The league: its season's length, its teams, the most wins of any, who
	// alone has the best record, and the places that lead somewhere.
	numGames?: number;
	numTeams?: number;
	mostWins?: number;
	soleLeader?: number;
	cuts?: { place: number; name: string }[];
	// The user's own team's.
	own?: boolean;
	// A night past tonight's: the teams play before it, so nothing that turns
	// on tonight (a streak, a place, a series' score) is said of it.
	ahead?: boolean;
};

export type HubPreview = {
	gid: number;
	headline: string;
	// The preview under it: two or three sentences.
	text: string;
	weight: number;
	home: { tid: number; record: string; rank?: number };
	away: { tid: number; record: string; rank?: number };
	tip?: number;
	national?: NationalTag;
	man?: PreviewMan;
	// The other side's best, across from him.
	other?: PreviewMan;
	// Nothing to say of it but who plays whom.
	plain?: true;
	// The user's own team's.
	own?: boolean;
};

// A storyline the night has told already is worth this much less each time.
const TOLD = 0.68;
// Two of the same turn of phrase, or a headline this long, only if need be.
const LONG = 88;
// How long the text gets: a second sentence always goes in if it fits the
// one length, a third only in the other.
const TEXT_LENGTH = 235;
const SHORT_TEXT = 185;
// From here on it doesn't need a small thing just to go on.
const FILLED = 95;
// What's as true of them next week: told on some of their nights, not on all.
const STANDING = new Set([
	"bestNet",
	"bestRecord",
	"cellar",
	"champions",
	"falloff",
	"fortress",
	"lead-ast",
	"lead-pts",
	"lead-reb",
	"mvp",
	"passLastYear",
	"roadMen",
	"roadWoes",
	"topDefense",
	"topOffense",
	"topScorer",
	"trio",
	"turnaround",
	"worstNet",
]);
const turnOf = (game: PreviewGame, s: Storyline) =>
	STANDING.has(s.kind) && (game.gid + (s.side?.tid ?? 0)) % 3 !== 0 ? 0.5 : 1;

const recordOf = (t: PreviewSide) =>
	t.series !== undefined
		? `${t.series}`
		: `${t.won}-${t.lost}${t.others ? `-${t.others}` : ""}`;

// What a night's previews have said so far: storylines by kind, and which
// ways of saying them.
type Night = { kinds: Map<string, number>; said: Map<string, number> };
const newNight = (): Night => ({ kinds: new Map(), said: new Map() });

// A way of saying something, whoever it's said of: names and numbers out.
const shapeOf = (kind: string, way: string) =>
	`${kind}|${way
		.replaceAll(/\b[A-Z][\w'.-]*(?: [A-Z][\w'.-]*)*/g, "~")
		.replaceAll(/\d+(?:\.\d+)?/g, "#")}`;

// The game's own pick of them, or the next one that night has used the least.
const wayOf = <T>(
	ways: T[],
	textOf: (way: T) => string,
	kind: string,
	seed: number,
	night: Night,
): T => {
	const from = (Math.imul(seed + 1, 2654435761) >>> 8) % ways.length;
	const turns = [...ways.slice(from), ...ways.slice(0, from)];
	const used = (way: T) => night.said.get(shapeOf(kind, textOf(way))) ?? 0;
	const way = turns.reduce((best, x) => (used(x) < used(best) ? x : best));
	const shape = shapeOf(kind, textOf(way));
	night.said.set(shape, (night.said.get(shape) ?? 0) + 1);
	return way;
};

// What the regular season settles, once a tournament has begun.
const IN_SEASON = new Set([
	"closeRace",
	"cutLine",
	"even",
	"firstMeeting",
	"firstPlace",
	"passLastYear",
	"plain",
	"rematch",
	"rubber",
	"sweep",
	"trip",
]);

// Nobody visits and nobody hosts on a neutral floor.
const onNeutral = (game: PreviewGame, s: Storyline): Storyline => {
	const fits = (x: string) =>
		!/\b(?:visit|host)(?:s|ors?|ors')?\b|\bbuilding\b|\bat home\b/.test(x) &&
		!(x.includes(" at ") && x.endsWith(game.home.name));
	return {
		...s,
		heads: s.heads.filter(fits),
		...(s.says ? { says: s.says.filter(fits) } : {}),
		...(s.opens
			? {
					opens: s.opens.filter((x) => fits(typeof x === "string" ? x : x.s)),
				}
			: {}),
	};
};

const linesOf = (game: PreviewGame): Storyline[] => {
	const series = game.ahead ? undefined : seriesStoryline(game);
	// (What's at stake in a tournament's game is so from the night its two
	// teams are known.)
	const stakes = tourneyStorylines(game).map((s) =>
		game.ahead ? { ...s, keeps: true as const } : s,
	);
	// (Its own story in the place of the regular season's, if it has one.)
	const after =
		game.tourney?.kind !== "event" && stakes.some((s) => s.heads.length > 0);
	const lines = [
		...(series ? [series] : []),
		...stakes,
		...storylinesOf(game).filter((s) => !after || !IN_SEASON.has(s.kind)),
	].filter((s) => !game.ahead || s.keeps);
	return lines
		.map((s) => (game.neutral ? onNeutral(game, s) : s))
		.sort((a, b) => b.weight - a.weight);
};

// How much of a story it is: its best storyline, a bit for the next few (more
// than one thing to it is more of a game) and for the country watching.
const weightOf = (game: PreviewGame, lines: Storyline[]) => {
	const top = game.college
		? collegeWeight(game) + lines[0]!.weight * 0.3
		: lines[0]!.weight;
	return (
		top +
		lines.slice(1, 4).reduce((sum, s) => sum + s.weight * 0.15, 0) +
		(game.national ? 8 : 0)
	);
};

const tell = (
	game: PreviewGame,
	lines: Storyline[],
	weight: number,
	night: Night,
): HubPreview => {
	const { home, away } = game;
	// The best storyline with a headline to it, the night's others in mind.
	// (A series' own comes first, always.)
	const worth = (s: Storyline) =>
		s.kind === "series"
			? Infinity
			: s.weight * turnOf(game, s) * TOLD ** (night.kinds.get(s.kind) ?? 0);
	const top = lines
		.filter((s) => s.heads.length > 0)
		.reduce((best, s) => (worth(s) > worth(best) ? s : best));
	night.kinds.set(top.kind, (night.kinds.get(top.kind) ?? 0) + 1);

	const heads = top.heads.filter(
		(head, _, all) => head.length <= LONG || all.every((x) => x.length > LONG),
	);
	const headline = wayOf(heads, (x) => x, `${top.kind}^`, game.gid, night);
	const text = textOf(game, top, lines, night);

	const scorer =
		(home.man?.pts ?? -1) > (away.man?.pts ?? -1) ? home.man : away.man;
	const man = top.man ?? top.side?.man ?? scorer;
	const other =
		man === undefined ? undefined : man.tid === home.tid ? away.man : home.man;
	const side = (t: PreviewSide) => ({
		tid: t.tid,
		record: recordOf(t),
		...(t.poll !== undefined ? { rank: t.poll } : {}),
	});
	return {
		gid: game.gid,
		...inWords(game, { headline, text }),
		weight,
		home: side(home),
		away: side(away),
		...(game.tip !== undefined ? { tip: game.tip } : {}),
		...(game.national ? { national: game.national } : {}),
		...(man ? { man: shownMan(man) } : {}),
		...(other ? { other: shownMan(other) } : {}),
		...(top.plain ? { plain: true } : {}),
		...(game.own ? { own: true } : {}),
	};
};

// "She" and "her" of a women's league, "an 81-point" and not "a".
const inWords = (
	game: PreviewGame,
	{ headline, text }: { headline: string; text: string },
) => {
	const said = (x: string) => {
		const fixed = fixArticles(x);
		return game.women
			? inWomensLeague(
					fixed,
					[...surnamesOf(game).byPid.values()],
					[game.home, game.away].map((t) => ({
						name: t.name,
						region: t.region ?? "",
					})),
				)
			: fixed;
	};
	return { headline: said(headline), text: said(text) };
};

// Whom it's good news for, if anybody.
const favors = (game: PreviewGame, s: Storyline) =>
	s.good === undefined || !s.side
		? undefined
		: s.good
			? s.side.tid
			: s.side.tid === game.home.tid
				? game.away.tid
				: game.home.tid;

// (Where the two played each other last time out, that game is their last
// meeting too: one thing, told once.)
const topicsOf = (game: PreviewGame, s: Storyline) => {
	const topics = [s.topic, ...(s.uses ?? [])];
	return playedLast(game) &&
		topics.some((x) => x === "series" || x.startsWith("lastGame:"))
		? [...topics, "series", "lastGame:h", "lastGame:a"]
		: topics;
};

// The preview itself. It opens with the headline's storyline, and goes on
// only to what bears on it (previewFlow.ts): what goes the same way, or what
// stands against it, after a "But". It turns once at most, and whatever
// follows the turn goes the way it turned.
const textOf = (
	game: PreviewGame,
	top: Storyline,
	lines: Storyline[],
	night: Night,
): string => {
	const seed = game.gid;
	const openings = (top.opens ?? [])
		.map((x): Opening => (typeof x === "string" ? { s: x } : x))
		// (Nothing's "tonight" on a night ahead.)
		.filter((x) => !game.ahead || !x.s.includes("{tonight}"));
	const opening: Opening =
		openings.length > 0
			? wayOf(openings, (x) => x.s, top.kind, seed, night)
			: { s: `${top.says?.[0] ?? "{h} and {a} meet again"}.` };

	const told = new Set([
		...topicsOf(game, top),
		...topicsOf(game, { ...top, uses: opening.uses }),
	]);
	// Whom what's been said so far favors.
	let favored = favors(game, top);
	if (favored !== undefined && told.has("flip")) {
		favored = favored === game.home.tid ? game.away.tid : game.home.tid;
	}
	let turned = told.has("flip");
	// Whose side the last sentence took up.
	let on = top.side;
	let voice = newVoice(game);
	let text = voice.write(opening.s, top);

	const turns = (s: Storyline) => {
		const good = favors(game, s);
		return good !== undefined && favored !== undefined && good !== favored;
	};
	// What joins it to what's been said.
	const linkTo = (s: Storyline) => {
		if (!turns(s)) {
			return "";
		}
		// The other side's trouble, after this one's.
		return s.side !== top.side && top.good === false && s.good === false
			? "It helps that "
			: "But ";
	};
	const more = (joined: Voice, s: Storyline) => {
		const says = s.says!.filter((x) => !game.ahead || !x.includes("{tonight}"));
		if (says.length === 0) {
			return undefined;
		}
		const way = wayOf(says, (x) => x, `${s.kind}+`, seed, night);
		// (Whose man he is, the first time he's named.)
		const whose =
			s.man &&
			s.side &&
			!joined.knows(s.man.pid) &&
			way.startsWith("{m} ") &&
			!/{t[!'}]/.test(way)
				? "{t's} "
				: "";
		return joined.write(`${linkTo(s)}${whose}${way}.`, s);
	};

	// What bears on it most: the other side's story over more of the same
	// one's, more of what the last sentence took up after that, and not what
	// the night keeps saying.
	const kinds = new Set([top.kind]);
	const worth = (s: Storyline, num: number) =>
		(s.weight +
			(s.side && s.side !== top.side && num === 0 ? 4 : 0) +
			(s.side && s.side === on && num > 0 ? 4 : 0)) *
		turnOf(game, s) *
		0.8 ** (night.kinds.get(`${s.kind}+`) ?? 0);
	for (let num = 0; num < 2; num++) {
		const others = lines
			.filter(
				(s) =>
					s !== top &&
					s.says &&
					s.says.length > 0 &&
					!kinds.has(s.kind) &&
					follows(top, s) &&
					!topicsOf(game, s).some((topic) => told.has(topic)) &&
					!(turned && turns(s)) &&
					(s.weight >= 5 || (num === 0 && text.length <= FILLED)),
			)
			.sort((a, b) => worth(b, num) - worth(a, num));
		let added = false;
		for (const s of others) {
			const next = voice.copy();
			const says = more(next, s);
			if (
				!says ||
				text.length + 1 + says.length > (num === 0 ? TEXT_LENGTH : SHORT_TEXT)
			) {
				continue;
			}
			text = `${text} ${says}`;
			voice = next;
			turned ||= turns(s);
			favored = favors(game, s) ?? favored;
			on = s.side;
			kinds.add(s.kind);
			for (const topic of topicsOf(game, s)) {
				told.add(topic);
			}
			night.kinds.set(`${s.kind}+`, (night.kinds.get(`${s.kind}+`) ?? 0) + 1);
			added = true;
			break;
		}
		if (!added) {
			break;
		}
	}
	return cap(text);
};

// Only what the page shows of him.
const shownMan = ({ pid, name, tid, pts, reb, ast }: PreviewMan) => ({
	pid,
	name,
	tid,
	pts,
	reb,
	ast,
});

export const previewOf = (game: PreviewGame): HubPreview => {
	const lines = linesOf(game);
	return tell(game, lines, weightOf(game, lines), newNight());
};

// The night's games to come worth a story, the user's own first, then by
// weight.
export const previewsOf = (games: PreviewGame[], max: number): HubPreview[] => {
	const night = newNight();
	return games
		.map((game) => {
			const lines = linesOf(game);
			return { game, lines, weight: weightOf(game, lines) };
		})
		.sort(
			(a, b) =>
				Number(!!b.game.own) - Number(!!a.game.own) || b.weight - a.weight,
		)
		.slice(0, max)
		.map(({ game, lines, weight }) => tell(game, lines, weight, night));
};
