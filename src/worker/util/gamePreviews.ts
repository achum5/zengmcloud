import type { NationalTag } from "../../common/types.ts";
import {
	collegeWeight,
	seriesStoryline,
	storylinesOf,
	type Storyline,
} from "./previewStorylines.ts";

// A NIGHT'S GAMES STILL TO COME, told like its stories: each game's most
// telling storyline going in as a headline (previewStorylines.ts has them
// all), what else there is to it, the man it is about, and a weight that
// ranks it against the rest of the night. No two of the night's say the same
// thing if they needn't. Nothing here decides anything: it reads what the
// page's cards and standings already show, as they stand on screen, and what
// the season's games say (previewContext.ts).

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
	debut?: { from?: string; pts: number };
	// Healthy again, after missing this many.
	back?: { games: number };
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
	prev?: { pts: number; oppPts: number; opp?: string };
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
	// The line as the page shows it, either way.
	spread?: number;
	// A playoff game's: the wins its series takes, whether it's the last, its
	// round of how many, and a play-in game's stakes.
	toWin?: number;
	finals?: boolean;
	round?: number;
	numRounds?: number;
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
	// What else there is to it, best first: sentences without their periods.
	also?: string[];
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
const MAX_ALSO = 4;
const MAX_MEN = 2;

const recordOf = (t: PreviewSide) =>
	t.series !== undefined
		? `${t.series}`
		: `${t.won}-${t.lost}${t.others ? `-${t.others}` : ""}`;

// What a night's previews have said so far: storylines by kind, and which
// ways of saying them.
type Night = { kinds: Map<string, number>; heads: Set<string> };
const newNight = (): Night => ({ kinds: new Map(), heads: new Set() });

const linesOf = (game: PreviewGame): Storyline[] => {
	const series = game.ahead ? undefined : seriesStoryline(game);
	const lines = [...(series ? [series] : []), ...storylinesOf(game)].filter(
		(s) => !game.ahead || s.keeps,
	);
	return lines.sort((a, b) => b.weight - a.weight);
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
			: s.weight * TOLD ** (night.kinds.get(s.kind) ?? 0);
	const top = lines
		.filter((s) => s.heads.length > 0)
		.reduce((best, s) => (worth(s) > worth(best) ? s : best));
	night.kinds.set(top.kind, (night.kinds.get(top.kind) ?? 0) + 1);

	// Which way to say it: the game's own pick, or the next the night hasn't
	// used.
	const ways = top.heads
		.map((head, i) => ({ head, key: `${top.kind}${i}` }))
		.filter(({ head }, _, all) =>
			all.some((x) => x.head.length <= LONG) ? head.length <= LONG : true,
		);
	const from = game.gid % ways.length;
	const turns = [...ways.slice(from), ...ways.slice(0, from)];
	const way = turns.find(({ key }) => !night.heads.has(key)) ?? turns[0]!;
	night.heads.add(way.key);

	// What else: what backs the headline up, then the other storylines, one
	// of each topic.
	const topics = new Set([top.topic]);
	let numMen = top.topic.startsWith("man") ? 1 : 0;
	const also = top.more ? [top.more] : [];
	for (const s of lines) {
		if (also.length >= MAX_ALSO) {
			break;
		}
		const ofMan = s.topic.startsWith("man");
		if (
			s !== top &&
			s.says &&
			!topics.has(s.topic) &&
			!(ofMan && numMen >= MAX_MEN)
		) {
			numMen += ofMan ? 1 : 0;
			topics.add(s.topic);
			also.push(s.says);
		}
	}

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
		headline: way.head,
		...(also.length > 0 ? { also } : {}),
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
