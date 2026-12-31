import {
	eventProb,
	mulberry32,
	sampleMean,
	smoothedOverProb,
	toHalfPointLine,
} from "../../../common/sportsbookOdds.ts";
import type { SportsbookMarket } from "../../../common/types.ts";
import { LINES_CLOSE_S, type LiveGameOdds } from "../../../common/liveOdds.ts";
import type { ManSoFar } from "../../../common/liveFacts.ts";
import type { SportsbookTeamInfo } from "./getLines.ts";
import {
	COMBINED_PROPS,
	DECIDED_PRICE,
	PLAYER_PROP_STATS,
	TEAM_PROP_STATS,
	combinedSamples,
	playerField,
	priceOdds,
	type GamePropsBoard,
	type GamePropsRow,
} from "./getGameProps.ts";
import {
	liveGameShown,
	liveGamesNow,
	onLiveGameOver,
	quoteNow,
	stillTaken,
	tipOffOf,
	type LiveNow,
} from "./liveGames.ts";
import {
	simRestOfGame,
	type SimmedGame,
	type SimmedPlayer,
	type SimmedTeam,
	type SimPlayerStat,
	type SimTeamStat,
} from "./simGameOutcomes.ts";

// THE PROPS ON A GAME BEING PLAYED LIVE, for the one whose page is open: the
// rest of it played out by the game's own sim from where the screen has it
// (GameSim's `soFar`), a few hundred times, and read off as a game's to come
// are (getGameProps.ts). What a man has already is in his line, and there's no
// line on what he can't miss, or can't get any more.

// Runs of it: more towards the end, where there's little left to play.
const SIMS = 400;
const SIMS_AT_THE_END = 800;
// Not again before this long after the last time - or several times what that
// took, on a slow phone.
const REST_MS = 1_500;
const REST_TIMES = 3;

// A row's chances wobble a little from one batch of runs to the next, and a
// price that changed with each would never sit still: the line stays while the
// average is near it, and the chance is evened out over the batches - until he
// adds to his count, when it starts anew.
type Kept = {
	line: number;
	now: number;
	over: number;
	shown: number;
	opened: number;
};
const LINE_KEEPS = 0.8;
const NEW_SHARE = 0.5;
const PRICE_KEEPS = 0.015;

// What's up on each thing there is to bet on, and how likely it is to go over
// any line (or to happen, with none).
type Tags = Map<
	string,
	{
		posted?: { line?: number; over: number; under?: number };
		chance: (line: number) => number;
	}
>;
const manTag = (pid: number, what: string) => `man ${pid} ${what}`;
const teamTag = (tid: number, what: string) => `team ${tid} ${what}`;
const OVERTIME_TAG = "overtime";

const priceRow = (
	stat: string,
	samples: number[],
	now: number,
	kept: Map<string, Kept>,
	tags: Tags,
	key: string,
): GamePropsRow | undefined => {
	const mean = sampleMean(samples);
	const was = kept.get(key);
	const line =
		was?.now === now &&
		was.line > now &&
		Math.abs(mean - was.line) <= LINE_KEEPS
			? was.line
			: Math.max(now + 0.5, toHalfPointLine(mean));
	let over = smoothedOverProb(samples, line);
	let shown = over;
	if (was?.now === now && was.line === line) {
		over = was.over + NEW_SHARE * (over - was.over);
		shown = Math.abs(over - was.shown) < PRICE_KEEPS ? was.shown : over;
	}
	const opened = was?.opened ?? line;
	kept.set(key, { line, now, over, shown, opened });
	const row = {
		stat,
		line,
		over: priceOdds(shown),
		under: priceOdds(1 - shown),
		now,
		opened,
	};
	const up = Math.min(row.over, row.under) > DECIDED_PRICE;
	tags.set(key, {
		posted: up ? row : undefined,
		chance: (at) => (at === line ? over : smoothedOverProb(samples, at)),
	});
	return up ? row : undefined;
};

const priceEvent = (
	count: number,
	numSims: number,
	tags: Tags,
	key: string,
) => {
	const chance = eventProb(count, numSims);
	const price = priceOdds(chance);
	const up = price > DECIDED_PRICE;
	tags.set(key, {
		posted: up ? { over: price } : undefined,
		chance: () => chance,
	});
	return up ? price : undefined;
};

// Each team's points, and its men's, brought to what the main lines say it
// ends with (getGameProps.ts centredOn): what's still to come, that is.
const MOST_OFF = 1.25;
const centred = (
	simmed: SimmedTeam,
	men: Map<number, ManSoFar>,
	now: number,
	target: number,
): SimmedTeam => {
	const toCome = sampleMean(simmed.samples.pts) - now;
	const k =
		toCome > 0
			? Math.min(MOST_OFF, Math.max(1 / MOST_OFF, (target - now) / toCome))
			: 1;
	const move = (from: number) => (x: number) => from + (x - from) * k;
	return {
		...simmed,
		samples: { ...simmed.samples, pts: simmed.samples.pts.map(move(now)) },
		players: simmed.players.map((p) => ({
			...p,
			samples: {
				...p.samples,
				pts: p.samples.pts.map(move(men.get(p.pid)?.pts ?? 0)),
			},
		})),
	};
};

export type Props = {
	at: number;
	took: number;
	// How the game stood.
	points: number;
	played: number;
	sides: [LiveSideProps, LiveSideProps];
	overtime: number | undefined;
	tags: Tags;
	// The games it was read off (the latest's only: they're big).
	simmed?: SimmedGame;
};
type LiveSideProps = Pick<GamePropsBoard["home"], "players" | "teamProps">;
// The latest, and the ones up a moment before it.
const recent = new Map<number, Props[]>();
const RECENT_MS = 15_000;
const working = new Map<number, Promise<Props | undefined>>();
const keptRows = new Map<number, Map<string, Kept>>();
// Each team's men in the order they were first put up in, by name: who plays
// the most, as a game to come has them (playerField).
type Men = Map<number, string>;
const listed = new Map<number, [Men, Men]>();
onLiveGameOver((gid) => {
	recent.delete(gid);
	keptRows.delete(gid);
	listed.delete(gid);
});

const countOf = (man: ManSoFar, stats: readonly SimPlayerStat[]) =>
	stats.reduce((sum, stat) => sum + (stat === "min" ? 0 : man[stat]), 0);

const teamCount = (
	{ soFar, score }: LiveNow,
	i: 0 | 1,
	stat: SimTeamStat,
): number =>
	stat === "pts"
		? score.pts[i]
		: soFar!.teams[i].reduce((sum, man) => sum + man[stat], 0);

const isRow = <T>(row: T | undefined): row is T => row !== undefined;

const sideOf = (
	game: LiveNow,
	i: 0 | 1,
	simmed: SimmedGame,
	{ expectedTotal, margin }: LiveGameOdds,
	tags: Tags,
): LiveSideProps => {
	const { soFar, standing, gid } = game;
	const { tid, abbrev } = i === 0 ? game.home : game.away;
	const men = new Map(soFar!.teams[i].map((man) => [man.pid, man]));
	const pts = game.score.pts[i];
	const t =
		standing!.secs >= LINES_CLOSE_S
			? centred(
					simmed.teams[i],
					men,
					pts,
					(expectedTotal + (i === 0 ? margin : -margin)) / 2,
				)
			: simmed.teams[i];
	const kept = keptRows.getOrInsertComputed(gid, () => new Map());
	const { numSims } = simmed;

	const rowsOf = (p: SimmedPlayer, man: ManSoFar) => {
		const has = (stats: readonly SimPlayerStat[]) => countOf(man, stats);
		return [
			...PLAYER_PROP_STATS.map((stat) =>
				priceRow(
					stat,
					p.samples[stat],
					has([stat]),
					kept,
					tags,
					manTag(p.pid, stat),
				),
			),
			...Object.entries(COMBINED_PROPS).map(([stat, stats]) =>
				priceRow(
					stat,
					combinedSamples(p, stats),
					has(stats),
					kept,
					tags,
					manTag(p.pid, stat),
				),
			),
		].filter(isRow);
	};
	const field = playerField(t);
	const order = listed.getOrInsertComputed(gid, () => [new Map(), new Map()])[
		i
	];
	for (const { pid, name } of field) {
		order.set(pid, name);
	}
	const place = [...order.keys()];
	field.sort((a, b) => place.indexOf(a.pid) - place.indexOf(b.pid));
	return {
		players: field.flatMap((p) => {
			const man = men.get(p.pid);
			const props = man ? rowsOf(p, man) : [];
			return props.length > 0
				? [
						{
							pid: p.pid,
							name: p.name,
							tid,
							abbrev,
							props,
							doubleDouble: priceEvent(
								p.dd,
								numSims,
								tags,
								manTag(p.pid, "dd"),
							),
							tripleDouble: priceEvent(
								p.td,
								numSims,
								tags,
								manTag(p.pid, "td"),
							),
						},
					]
				: [];
		}),
		teamProps: TEAM_PROP_STATS.map((stat) =>
			priceRow(
				stat,
				t.samples[stat],
				teamCount(game, i, stat),
				kept,
				tags,
				teamTag(tid, stat),
			),
		)
			.filter(isRow)
			.map((row) => ({ tid, ...row })),
	};
};

const playOut = async (
	game: LiveNow,
	odds: LiveGameOdds,
): Promise<Props | undefined> => {
	const { gid, soFar, standing, score } = game;
	const tipOff = await tipOffOf(game);
	if (!tipOff || !soFar || !standing) {
		return undefined;
	}
	const startedAt = performance.now();
	const left = Math.min(1, standing.secs / standing.regS);
	const points = score.pts[0] + score.pts[1];
	const simmed = await simRestOfGame({
		gid,
		sides: tipOff.sides,
		neutralSite: !!game.row.neutralSite,
		college: game.college,
		soFar,
		numSims: Math.round(SIMS + (1 - left) * (SIMS_AT_THE_END - SIMS)),
		// (Any will do: a new one for each moment of the game.)
		seed: Math.floor(
			mulberry32(gid * 7919 + soFar.played * 31 + points)() * 2 ** 31,
		),
	});
	const tags: Tags = new Map();
	const props: Props = {
		at: Date.now(),
		took: performance.now() - startedAt,
		points,
		played: soFar.played,
		sides: [
			sideOf(game, 0, simmed, odds, tags),
			sideOf(game, 1, simmed, odds, tags),
		],
		overtime:
			soFar.period < game.book.numPeriods
				? priceEvent(simmed.overtimes, simmed.numSims, tags, OVERTIME_TAG)
				: undefined,
		tags,
		simmed,
	};
	recent.set(gid, [
		props,
		...(recent.get(gid) ?? [])
			.filter(({ at }) => props.at - at < RECENT_MS)
			.map(({ simmed: _simmed, ...was }) => was),
	]);
	return props;
};

// (Asked for twice at once: worked out once.)
const workOut = (
	game: LiveNow,
	odds: LiveGameOdds,
): Promise<Props | undefined> =>
	working.getOrInsertComputed(game.gid, () =>
		playOut(game, odds)
			.catch((error) => {
				console.error("Live props failed", error);
				return undefined;
			})
			.finally(() => {
				working.delete(game.gid);
			}),
	);

// How long ago in the game these were worked out: with no points since, a
// possession or less is no time at all.
const goodFor = (props: Props | undefined, game: LiveNow, seconds: number) =>
	!!props &&
	props.points === game.score.pts[0] + game.score.pts[1] &&
	Math.abs(game.soFar!.played - props.played) <= seconds;
const POSSESSION_S = 24;

// The props as the game stands: the rest of it is played out from where it is
// now, if it has gone on since the last time.
export const livePropsNow = async (
	game: LiveNow,
): Promise<Props | undefined> => {
	const { gid } = game;
	const { odds } = await quoteNow(game);
	if (!odds || !game.soFar) {
		return undefined;
	}
	const latest = recent.get(gid)?.[0];
	if (goodFor(latest, game, POSSESSION_S)) {
		return latest;
	}
	const underWay = await working.get(gid);
	return goodFor(underWay, game, POSSESSION_S) ? underWay : workOut(game, odds);
};

// Whether a prop's price still stands.
export const livePropStands = async (
	game: LiveNow,
	// (livePropsNow, once for all the bets being placed together.)
	now: Props | undefined,
	market: Extract<
		SportsbookMarket,
		{ type: "playerProp" | "playerMilestone" | "teamGameProp" | "gameProp" }
	>,
	americanOdds: number,
): Promise<"stands" | "moved" | "gone"> => {
	if (!now) {
		return "gone";
	}

	const [tag, side, line] =
		market.type === "playerProp"
			? [manTag(market.pid, market.stat), market.side, market.line]
			: market.type === "teamGameProp"
				? [teamTag(market.tid, market.stat), market.side, market.line]
				: market.type === "playerMilestone"
					? [manTag(market.pid, market.milestone), "over" as const]
					: [OVERTIME_TAG, "over" as const];
	const priceIn = ({ tags }: Props) => {
		const posted = tags.get(tag)?.posted;
		return posted?.line === line ? posted?.[side] : undefined;
	};
	const over = now.tags.get(tag)?.chance(line ?? 0);
	return stillTaken({
		americanOdds,
		price: priceIn(now),
		was: (recent.get(game.gid) ?? []).map(priceIn),
		chance: side === "over" || over === undefined ? over : 1 - over,
	})
		? "stands"
		: "moved";
};

export type LiveBoard = GamePropsBoard & {
	// Newer props are on their way.
	working: boolean;
	going: {
		date: string | undefined;
		tip: number | undefined;
		records: string[];
		men: (
			| {
					pid: number;
					name: string;
					// His season. (A live game's man has the game's line instead.)
					averages?: { pts: number; reb: number; ast: number };
			  }
			| undefined
		)[];
		schools: SportsbookTeamInfo | undefined;
	};
};

const NO_PROPS: LiveSideProps = { players: [], teamProps: [] };

// Everything there is to bet on in one live game, in getGameProps' shape, and
// what goes at the top of its page (views/sportsbookGame.ts).
// Undefined: it isn't one on this device's screen.
export const liveBoard = async (
	gid: number,
): Promise<LiveBoard | undefined> => {
	const game = (await liveGamesNow()).find((one) => one.gid === gid);
	if (!game) {
		return undefined;
	}
	const { odds, markets } = await quoteNow(game);
	// (The main lines don't wait for the props to be worked out again: from
	// where it stands now, if that's another place than the last time and the
	// last was long enough ago.)
	let props = recent.get(gid)?.[0];
	const due =
		!!odds &&
		!!game.soFar &&
		!(
			props &&
			(goodFor(props, game, 0) ||
				Date.now() - props.at < Math.max(REST_MS, REST_TIMES * props.took))
		);
	if (due) {
		const work = workOut(game, odds);
		props ??= await work;
	}
	const { home, away, ...shown } = liveGameShown(game);
	const propsOf = (i: 0 | 1) => (odds && props?.sides[i]) || NO_PROPS;
	return {
		gid,
		live: true,
		suspended: !odds,
		working: due,
		home: { ...home, ...propsOf(0) },
		away: { ...away, ...propsOf(1) },
		overtime: odds && props?.overtime,
		main: markets,
		going: {
			date: shown.date,
			tip: shown.tip,
			records: [home, away].map(({ won, lost }) => `${won}-${lost}`),
			men: [home, away].map((_, i) => {
				const [man] = listed.get(gid)?.[i] ?? [];
				return man && { pid: man[0], name: man[1] };
			}),
			schools: shown.schools,
		},
	};
};
