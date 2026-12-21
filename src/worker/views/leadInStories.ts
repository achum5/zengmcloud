import { isSchoolTid } from "../../common/college.ts";
import type {
	LeadInStoryData,
	StoryMeeting,
	StorySide,
	StoryTape,
	TapeStat,
} from "../../common/leadInCards.ts";
import type { Game } from "../../common/types.ts";
import { headToHead } from "../core/index.ts";
import {
	before,
	menSums,
	recentOf,
	streakBefore,
	tapeOf,
	type TeamTape,
} from "./liveGameInfo.ts";

// WHAT THE LEAD-IN'S STORY CARDS SAY (see common/leadInCards.ts), as it all
// stood at the tip: a live game is watched after it was played, so this
// game, its day's other games and anything after them are left out - and
// so is any injury it gave.

type Played = Pick<Game, "gid" | "day" | "playoffs" | "teams">;

const sameDayAs = (game: Played) => (p: Played) =>
	p.day !== undefined && game.day !== undefined && p.day === game.day;

// EVERY TEAM'S NUMBERS GOING IN, the regular season's (its day's games left
// out, as tapeOf leaves them), to place the two among the teams of their
// level (pros or schools): 1 the most (the fewest allowed). Ties share a
// place.
export const tapeRanksOf = (
	game: Played,
	played: readonly Played[],
): Map<number, Partial<Record<TapeStat, number>>> => {
	const sameDay = sameDayAs(game);
	const school = isSchoolTid(game.teams[0].tid);
	type Sum = {
		gp: number;
		pts: number;
		opp: number;
		trb: number;
		ast: number;
		fg: number;
		fga: number;
		tp: number;
		tpa: number;
	};
	const sums = new Map<number, Sum>();
	for (const p of played) {
		if (p.playoffs || p.gid === game.gid || !before(p, game) || sameDay(p)) {
			continue;
		}
		for (const i of [0, 1] as const) {
			const t = p.teams[i];
			if (isSchoolTid(t.tid) !== school) {
				continue;
			}
			const o = p.teams[i === 0 ? 1 : 0];
			let s = sums.get(t.tid);
			if (!s) {
				s = {
					gp: 0,
					pts: 0,
					opp: 0,
					trb: 0,
					ast: 0,
					fg: 0,
					fga: 0,
					tp: 0,
					tpa: 0,
				};
				sums.set(t.tid, s);
			}
			s.gp += 1;
			s.pts += t.pts;
			s.opp += o.pts;
			s.trb += (t.orb ?? 0) + (t.drb ?? 0);
			s.ast += t.ast ?? 0;
			s.fg += t.fg ?? 0;
			s.fga += t.fga ?? 0;
			s.tp += t.tp ?? 0;
			s.tpa += t.tpa ?? 0;
		}
	}
	const per = new Map<number, Partial<Record<TapeStat, number>>>();
	for (const [tid, s] of sums) {
		per.set(tid, {
			pts: s.pts / s.gp,
			opp: s.opp / s.gp,
			trb: s.trb / s.gp,
			ast: s.ast / s.gp,
			...(s.fga > 0 ? { fgPct: s.fg / s.fga } : {}),
			...(s.tpa > 0 ? { tpPct: s.tp / s.tpa } : {}),
		});
	}
	const out = new Map<number, Partial<Record<TapeStat, number>>>();
	for (const tid of per.keys()) {
		out.set(tid, {});
	}
	const stats: TapeStat[] = ["pts", "opp", "trb", "ast", "fgPct", "tpPct"];
	for (const stat of stats) {
		const low = stat === "opp";
		const rows = [...per.entries()].filter(([, v]) => v[stat] !== undefined);
		for (const [tid, v] of rows) {
			const mine = v[stat]!;
			// (Ahead of it: those with more - fewer allowed.)
			const ahead = rows.filter(([, w]) =>
				low ? w[stat]! < mine - 1e-9 : w[stat]! > mine + 1e-9,
			).length;
			out.get(tid)![stat] = ahead + 1;
		}
	}
	return out;
};

// EACH SIDE'S LEADERS GOING IN: of its men in the box score, the one with
// the most points, rebounds, assists a game - of those who'd played at
// least half as many games as the most of them (see leadersOf). The
// playoffs' once it has played there.
export const teamLeadersOf = (
	game: Played,
	played: readonly Played[],
): [StorySide["leaders"], StorySide["leaders"]] => {
	const season = menSums(game, played, false);
	const playoffs = game.playoffs ? menSums(game, played, true) : undefined;
	const one = (t: Played["teams"][number]): StorySide["leaders"] => {
		const pick = (sums: ReturnType<typeof menSums>) => {
			const men = (t.players ?? []).flatMap((p) => {
				const s = sums.get(p.pid);
				return s && s.gp > 0 ? [{ p, s }] : [];
			});
			if (men.length === 0) {
				return undefined;
			}
			const most = Math.max(...men.map((m) => m.s.gp));
			const fit = men.filter((m) => m.s.gp * 2 >= most);
			return (["pts", "trb", "ast"] as const).map((cat) => {
				let best = fit[0]!;
				for (const m of fit) {
					if (m.s[cat] / m.s.gp > best.s[cat] / best.s.gp) {
						best = m;
					}
				}
				return {
					cat,
					pid: best.p.pid,
					name: best.p.name ?? "",
					v: best.s[cat] / best.s.gp,
				};
			});
		};
		return (playoffs ? pick(playoffs) : undefined) ?? pick(season);
	};
	return [one(game.teams[1]), one(game.teams[0])];
};

// EACH SIDE'S MEN OUT AT THE TIP: hurt going in (not playing through it),
// not hurt in this game - the longest out first.
export const outOf = (t: Played["teams"][number]): StorySide["out"] =>
	(t.players ?? [])
		.filter(
			(p: any) =>
				p.injury &&
				p.injury.gamesRemaining > 0 &&
				!p.injury.newThisGame &&
				!p.injury.playingThrough &&
				!((p.min ?? 0) > 0),
		)
		.map((p: any) => ({
			pid: p.pid,
			name: p.name ?? "",
			type: p.injury.type ?? "Injury",
			games: p.injury.gamesRemaining,
		}))
		.sort((a, b) => b.games - a.games);

// A side's record at home (`home`) or on the road, the regular season's,
// going in (its day's games left out).
export const placeRecordOf = (
	tid: number,
	home: boolean,
	game: Played,
	played: readonly Played[],
): [number, number] => {
	const sameDay = sameDayAs(game);
	const out: [number, number] = [0, 0];
	for (const p of played) {
		if (
			p.playoffs ||
			p.gid === game.gid ||
			!before(p, game) ||
			sameDay(p) ||
			p.teams[home ? 0 : 1].tid !== tid
		) {
			continue;
		}
		const us = home ? 0 : 1;
		const diff = p.teams[us].pts - p.teams[us === 0 ? 1 : 0].pts;
		if (diff !== 0) {
			out[diff > 0 ? 0 : 1] += 1;
		}
	}
	return out;
};

// THIS SEASON'S MEETINGS BEFORE THIS ONE (the playoffs' in the playoffs),
// earliest first, road side's score first.
export const meetingsOf = (
	game: Played,
	played: readonly Played[],
): StoryMeeting[] => {
	const home = game.teams[0].tid;
	const away = game.teams[1].tid;
	return played
		.filter(
			(p) =>
				p.gid !== game.gid &&
				!!p.playoffs === !!game.playoffs &&
				before(p, game) &&
				((p.teams[0].tid === home && p.teams[1].tid === away) ||
					(p.teams[0].tid === away && p.teams[1].tid === home)),
		)
		.sort((a, b) => (before(a, b) ? -1 : before(b, a) ? 1 : 0))
		.map((p) => {
			const awayAt = p.teams[0].tid === away ? 0 : 1;
			return {
				at: awayAt === 0 ? ("away" as const) : ("home" as const),
				pts: [p.teams[awayAt].pts, p.teams[awayAt === 0 ? 1 : 0].pts] as [
					number,
					number,
				],
			};
		});
};

const storyTape = (
	t: TeamTape | undefined,
	ranks: Partial<Record<TapeStat, number>> | undefined,
	playoffs: boolean,
): StoryTape | undefined =>
	t
		? {
				gp: t.gp,
				pts: t.pts,
				opp: t.opp,
				trb: t.trb,
				ast: t.ast,
				...(t.fgPct !== undefined ? { fgPct: t.fgPct } : {}),
				...(t.tpPct !== undefined ? { tpPct: t.tpPct } : {}),
				...(playoffs ? { playoffs: true } : ranks ? { ranks } : {}),
			}
		: undefined;

// ALL OF IT BUT THE SEASONS GONE BY (see allTimeOf): from the season's
// games, the same on every device.
export const leadInStoriesOf = (
	game: Played,
	played: readonly Played[],
	abbrevOf: (tid: number) => string | undefined,
): LeadInStoryData => {
	const [homeT, awayT] = game.teams;
	const tapes = tapeOf(game, played);
	const ranks = tapeRanksOf(game, played);
	// (A playoff game's tape is the playoffs' once a team has played there.)
	const playoffTape = (tid: number) =>
		!!game.playoffs &&
		played.some(
			(p) =>
				p.playoffs &&
				p.gid !== game.gid &&
				before(p, game) &&
				(p.teams[0].tid === tid || p.teams[1].tid === tid) &&
				!sameDayAs(game)(p),
		);
	const leaders = teamLeadersOf(game, played);
	const side = (
		t: Played["teams"][number],
		tape: TeamTape | undefined,
		home: boolean,
		lead: StorySide["leaders"],
	): StorySide => {
		const out = outOf(t);
		const streak = streakBefore(t.tid, game, played);
		return {
			tid: t.tid,
			...(tape
				? {
						tape: storyTape(tape, ranks.get(t.tid), playoffTape(t.tid)),
					}
				: {}),
			place: placeRecordOf(t.tid, home, game, played),
			...(streak !== 0 ? { streak } : {}),
			recent: recentOf(t.tid, game, played, false).map((r) => ({
				opp: abbrevOf(r.opp) ?? "",
				home: r.home,
				pts: r.pts,
			})),
			...(lead ? { leaders: lead } : {}),
			...(out && out.length > 0 ? { out } : {}),
		};
	};
	return {
		sides: [
			side(awayT, tapes[1], false, leaders[0]),
			side(homeT, tapes[0], true, leaders[1]),
		],
		meetings: meetingsOf(game, played),
		...(game.playoffs ? { playoffs: true } : {}),
	};
};

// THE SEASONS GONE BY between them (the head-to-head table every season
// keeps): the road side's regular season wins, losses, ties, and its
// playoff series won and lost. This season's own come from its games (see
// meetingsOf), not the table - it has this game in it already.
export const allTimeOf = async (
	game: Played & { season: number },
): Promise<Pick<LeadInStoryData, "allTime" | "playoffSeries"> | undefined> => {
	const home = game.teams[0].tid;
	const away = game.teams[1].tid;
	const reg: [number, number, number] = [0, 0, 0];
	const series: [number, number] = [0, 0];
	await headToHead.iterate(
		{ tid: home, type: "regularSeason", season: "all", tids: [away] },
		(info) => {
			if (info.season < game.season) {
				reg[0] += info.won;
				reg[1] += info.lost + info.otl;
				reg[2] += info.tied;
			}
		},
	);
	await headToHead.iterate(
		{ tid: home, type: "playoffs", season: "all", tids: [away] },
		(info) => {
			if (info.season < game.season) {
				series[0] += info.seriesWon;
				series[1] += info.seriesLost;
			}
		},
	);
	const out: Pick<LeadInStoryData, "allTime" | "playoffSeries"> = {};
	if (reg[0] + reg[1] + reg[2] > 0) {
		out.allTime = reg;
	}
	if (series[0] + series[1] > 0) {
		out.playoffSeries = series;
	}
	return out;
};
