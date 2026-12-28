import { bySport } from "../../common/sportFunctions.ts";
import getWinner from "../../common/getWinner.ts";
import type { Game } from "../../common/types.ts";
import { glimpse } from "../db/foldedRows.ts";
import helpers from "./helpers.ts";
import { confInProse, type HubNews } from "./leagueNews.ts";
import { listOf, type Club } from "./newsStories.ts";
import { poss } from "./recapText.ts";

// WHAT A SEASON'S GAMES ADD UP TO, read off them a night at a time: streaks,
// the last unbeaten team, a start nobody saw coming, first place, a debut, a
// scorer on a run, a career mark, a series won. Each is told the night it
// comes true, as it stood that night. How much a thing that can still change
// weighs is how much of the season is behind it (`settledAt`): first place
// after five games says next to nothing, after fifty a great deal.

export type Trend = {
	story: HubNews;
	// The man it's about, and how much of its weight is how big he is.
	fame?: number;
};

// A man as he came into the season.
export type TrendMan = {
	// His regular seasons before it, all of them on file.
	past?: Record<Mark, number>;
	// The team he ended last season with.
	lastTid?: number;
	// A rookie's place in the first round.
	pick?: number;
};

export type TrendSeries = {
	// 0: the first.
	round: number;
	numRounds: number;
	toWin: number;
	seeds: ReadonlyMap<number, number>;
	byConf: boolean;
};

// How much a record, or an average, so far says about the one it will end up:
// at a seventh of the season half of it is still luck.
const HALF_LUCK = 0.15;
export const settledAt = (gp: number, numGames: number) =>
	gp <= 0 ? 0 : gp / (gp + HALF_LUCK * numGames);

const MARKS = {
	pts: { word: "points", min: 10000, step: 5000, weight: 30, more: 8 },
	reb: { word: "rebounds", min: 7500, step: 2500, weight: 32, more: 8 },
	ast: { word: "assists", min: 5000, step: 2500, weight: 32, more: 9 },
	tp: { word: "threes", min: 2000, step: 500, weight: 34, more: 6 },
} as const;
export type Mark = keyof typeof MARKS;
export const MARK_KEYS = Object.keys(MARKS) as Mark[];
export const markTotals = (row: Record<string, any>): Record<Mark, number> => ({
	pts: row.pts ?? 0,
	// (Old seasons have only the total.)
	reb: (row.trb ?? 0) + (row.orb ?? 0) + (row.drb ?? 0),
	ast: row.ast ?? 0,
	tp: row.tp ?? 0,
});

// Not the same news twice in a season's back and forth at the top, nor of a
// lead nobody had held a week.
const TOP_AGAIN_DAYS = 21;
const LEAD_HELD_DAYS = 7;

// A streak is big news at round numbers. In between it's still how things
// stand, till the next game: enough for a quiet day's headlines (topNews.ts),
// not for a story of its own in the News Feed.
const roundStreak = (won: boolean, n: number) =>
	won
		? n === 7 || n === 10 || (n > 10 && n % 5 === 0)
		: n === 8 || n === 12 || (n > 12 && n % 5 === 0);
const BETWEEN = 27;
const OVER_AFTER = 9;

const v = (club: Club, plural: string, singular = `${plural}s`) =>
	club.college ? singular : plural;

export const statLine = (p: any) => {
	const out = [`${p.pts} points`];
	const { reb } = markTotals(p);
	if (reb >= 5) {
		out.push(`${reb} rebounds`);
	}
	if ((p.ast ?? 0) >= 5) {
		out.push(`${p.ast} assists`);
	}
	return listOf(out);
};

type Story = Pick<HubNews, "topic" | "headline" | "weight"> &
	Partial<HubNews> & {
		// True only till the next game.
		stands?: boolean;
	};
type TeamRow = { won: number; lost: number; gp: number; streak: number };
type ManRow = {
	name: string;
	tid: number;
	tids: Set<number>;
	gp: number;
	totals: Record<Mark, number>;
	thirties: number;
	forties: number;
	triples: number;
};

export const seasonTrends = ({
	club,
	confs,
	lastLeader,
	lastSeason,
	men,
	numGames,
	seriesOf,
}: {
	club: (tid: number) => Club;
	// Every team's conference.
	confs: ReadonlyMap<number, { cid: number; name: string }>;
	// Last season's best scoring average.
	lastLeader?: number;
	lastSeason: ReadonlyMap<number, { won: number; lost: number }>;
	men: ReadonlyMap<number, TrendMan>;
	numGames: number;
	// The series a playoff game was in.
	seriesOf: (gid: number) => TrendSeries | undefined;
}) => {
	const teams = new Map<number, TeamRow>();
	const teamOf = (tid: number) =>
		teams.getOrInsertComputed(tid, () => ({
			won: 0,
			lost: 0,
			gp: 0,
			streak: 0,
		}));
	for (const tid of confs.keys()) {
		teamOf(tid);
	}
	const pct = (tid: number) => {
		const t = teamOf(tid);
		return t.won + t.lost === 0 ? 0.5 : t.won / (t.won + t.lost);
	};
	const record = (tid: number) => `${teamOf(tid).won}-${teamOf(tid).lost}`;
	const settled = (gp: number) => settledAt(gp, numGames);
	// (What stands for the league: its middle team's games.)
	const middleGp = () => {
		const all = [...teams.values()].map((t) => t.gp).sort((a, b) => a - b);
		return all[Math.floor(all.length / 2)] ?? 0;
	};

	const out = new Map<number, Trend[]>();
	// How a team or a man stood, till the next game.
	const standing = new Map<string, HubNews[]>();
	const playsAgain = (who: string, day: number) => {
		for (const story of standing.get(who) ?? []) {
			story.until = day;
		}
		standing.delete(who);
	};
	const tell = (
		day: number,
		who: string,
		{ stands, ...story }: HubNews & { stands?: boolean },
		fame?: number,
	) => {
		out
			.getOrInsertComputed(day, () => [])
			.push(fame === undefined ? { story } : { story, fame });
		if (stands) {
			standing.getOrInsertComputed(who, () => []).push(story);
		}
	};
	const teamNews = (day: number, tid: number, story: Story) =>
		tell(day, `team${tid}`, {
			key: `${story.topic}${tid}-${day}`,
			kind: "standings",
			tids: [tid],
			link: { type: "team", tid },
			...story,
		});

	// ---------------------------------------------------------------- TEAMS
	const firstWeek = Math.round(0.12 * numGames);
	const quarter = Math.round(0.25 * numGames);
	const marksReached = new Set<number>();

	const teamPlayed = (day: number, tid: number, won: boolean, opp: number) => {
		playsAgain(`team${tid}`, day);
		const t = teamOf(tid);
		const before = t.streak;
		t.gp += 1;
		t[won ? "won" : "lost"] += 1;
		t.streak = won ? Math.max(1, before + 1) : Math.min(-1, before - 1);
		const c = club(tid);
		const n = Math.abs(t.streak);
		const fromStart = n === t.gp;

		const round = roundStreak(won, n);
		if (round || n >= OVER_AFTER) {
			const weight = won ? 16 + 2 * n : 15 + 1.7 * n;
			teamNews(day, tid, {
				topic: "streak",
				kind: "streak",
				headline: fromStart
					? `${c.name} ${won ? v(c, "start", "starts") : v(c, "fall")} ${won ? "" : "to "}${record(tid)}`
					: `${c.name} ${won ? v(c, "win") : v(c, "lose")} ${helpers.ordinal(n)} straight`,
				...(fromStart
					? {}
					: { detail: `${won ? "Up" : "Down"} to ${record(tid)}` }),
				weight: round ? weight : Math.min(BETWEEN, 0.75 * weight),
				stands: true,
			});
		} else if (n === 1 && Math.abs(before) >= OVER_AFTER) {
			const was = Math.abs(before);
			const start = was === t.gp - 1;
			teamNews(day, tid, {
				topic: "streak",
				kind: "streak",
				headline: won
					? start
						? `${c.name} ${v(c, "get")} first win after 0-${was} start`
						: `${c.name} ${v(c, "end")} ${was}-game losing streak`
					: start
						? `${c.name} ${v(c, "lose")} for first time after ${was}-0 start`
						: `${poss(c.name)} win streak ends at ${was}`,
				detail: `${won ? "Beat" : "Lost to"} ${club(opp).name}`,
				weight: 20 + 1.3 * was,
			});
		}

		const last = lastSeason.get(tid);
		if (last && last.won + last.lost > 0) {
			const was = `${last.won}-${last.lost}`;
			const swing = pct(tid) - last.won / (last.won + last.lost);
			if (
				(t.gp === firstWeek && Math.abs(swing) >= 0.33) ||
				(t.gp === quarter && Math.abs(swing) >= 0.28)
			) {
				teamNews(day, tid, {
					topic: "start",
					headline: `${c.name} ${swing > 0 ? "off" : v(c, "stumble")} to ${record(tid)} start after ${was} season`,
					weight: 26 + 40 * Math.abs(swing),
					stands: true,
				});
			}
			if (
				won &&
				t.won === last.won + 1 &&
				t.gp <= 0.75 * numGames &&
				last.won + last.lost >= 0.9 * numGames
			) {
				teamNews(day, tid, {
					topic: "wins",
					headline: `${c.name} already past last season's ${last.won} wins`,
					detail: `${record(tid)}, after going ${was}`,
					weight: 24 + 32 * (1 - t.gp / numGames),
				});
			}
		}
		if (won && numGames >= 70 && numGames <= 90) {
			const first = !marksReached.has(t.won);
			if ((t.won === 50 && first) || t.won === 60 || t.won === 70) {
				marksReached.add(t.won);
				teamNews(day, tid, {
					topic: "wins",
					headline: first
						? `${c.name} first to ${t.won} wins`
						: `${c.name} ${v(c, "reach", "reaches")} ${t.won} wins`,
					detail: record(tid),
					weight: t.won === 50 ? 38 : t.won === 60 ? 44 : 64,
				});
			}
		}
	};

	const top = new Map<number, number>();
	const lastTop = new Map<number, number>();
	const LAST_ONE = Math.max(3, Math.round(0.06 * numGames));
	const lastOnes = { won: false, lost: false };
	const conferences = new Map<number, { name: string; tids: number[] }>();
	for (const [tid, { cid, name }] of confs) {
		conferences
			.getOrInsertComputed(cid, () => ({ name, tids: [] }))
			.tids.push(tid);
	}

	const standingsAfter = (day: number) => {
		for (const [cid, { name, tids }] of conferences) {
			const was = top.get(cid);
			const best = Math.max(...tids.map(pct));
			const now =
				was !== undefined && pct(was) === best
					? was
					: tids.find((tid) => pct(tid) === best)!;
			if (
				was !== undefined &&
				now !== was &&
				day - (lastTop.get(now) ?? -Infinity) > TOP_AGAIN_DAYS
			) {
				const c = club(now);
				teamNews(day, now, {
					topic: "first",
					key: `first${now}-${day}`,
					headline: `${c.name} ${v(c, "move")} into first in the ${confInProse(name)}`,
					detail: record(now),
					weight: 10 + 32 * settled(teamOf(now).gp),
					link: { type: "standings" },
					stands: true,
				});
			}
			top.set(cid, now);
			lastTop.set(now, day);
		}

		// The last team without a loss, and without a win.
		for (const side of ["won", "lost"] as const) {
			const other = side === "won" ? "lost" : "won";
			const left = [...teams].filter(([, t]) => t[other] === 0);
			if (lastOnes[side] || left.length !== 1) {
				continue;
			}
			const [tid, t] = left[0]!;
			if (t.gp < LAST_ONE) {
				continue;
			}
			lastOnes[side] = true;
			teamNews(day, tid, {
				topic: "unbeaten",
				headline:
					side === "won"
						? `${club(tid).name} last unbeaten team at ${record(tid)}`
						: `${club(tid).name} only team without a win at ${record(tid)}`,
				weight: side === "won" ? 34 + 1.5 * t.gp : 22 + 1.5 * t.gp,
				stands: true,
			});
		}
	};

	// ------------------------------------------------------------------ MEN
	const rows = new Map<number, ManRow>();
	const manNews = (
		day: number,
		pid: number,
		row: ManRow,
		story: Story,
		fame = 0,
	) =>
		tell(
			day,
			`man${pid}`,
			{
				key: `${story.topic}${pid}-${day}`,
				kind: "player",
				tids: [row.tid],
				man: { pid, name: row.name, tid: row.tid },
				link: { type: "player", pid },
				...story,
			},
			fame,
		);

	const manPlayed = (
		day: number,
		game: Game,
		p: any,
		tid: number,
		result: string,
	) => {
		playsAgain(`man${p.pid}`, day);
		const row = rows.getOrInsertComputed(p.pid, () => ({
			name: p.name,
			tid,
			tids: new Set<number>(),
			gp: 0,
			totals: { pts: 0, reb: 0, ast: 0, tp: 0 },
			thirties: 0,
			forties: 0,
			triples: 0,
		}));
		const man = men.get(p.pid);
		const from = row.gp > 0 ? row.tid : man?.lastTid;
		const isNew = !row.tids.has(tid);
		row.tid = tid;
		row.tids.add(tid);
		const line = markTotals(p);
		const did = `${statLine(p)} in ${result}`;
		const link = { type: "game" as const, gid: game.gid, tid };

		// His first game for a team, or for any.
		if (row.gp === 0 && man?.pick !== undefined) {
			manNews(day, p.pid, row, {
				topic: "debut",
				headline: `No. ${man.pick} pick ${row.name} ${line.pts >= 10 ? `scores ${line.pts} in debut` : "makes debut"}`,
				detail: did,
				// The first pick's is news whatever he did in it.
				weight: (man.pick === 1 ? 32 : 18 - 2 * man.pick) + 0.6 * line.pts,
				link,
			});
		} else if (isNew && from !== undefined && from !== tid) {
			manNews(
				day,
				p.pid,
				row,
				{
					topic: "debut",
					headline: `${row.name} ${line.pts >= 10 ? `scores ${line.pts} in` : "makes"} ${club(tid).name} debut`,
					detail: did,
					weight: 8,
					link,
				},
				1.15,
			);
		}

		row.gp += 1;
		row.thirties = line.pts >= 30 ? row.thirties + 1 : 0;
		row.forties = line.pts >= 40 ? row.forties + 1 : 0;
		const doubles = [line.pts, line.reb, line.ast, p.stl ?? 0, p.blk ?? 0];
		row.triples =
			doubles.filter((x) => x >= 10).length >= 3 ? row.triples + 1 : 0;
		const { thirties, forties, triples } = row;
		const run =
			forties >= 3
				? { what: "scores 40", n: forties, weight: 30 + 5 * forties }
				: triples >= 3
					? {
							what: "has triple-double",
							n: triples,
							weight: 24 + 5 * triples,
						}
					: thirties >= 5
						? {
								what: "scores 30",
								n: thirties,
								weight:
									thirties === 5 ||
									thirties === 7 ||
									(thirties >= 10 && thirties % 5 === 0)
										? 24 + 2.5 * thirties
										: BETWEEN,
							}
						: undefined;
		if (run) {
			manNews(day, p.pid, row, {
				topic: "run",
				headline: `${row.name} ${run.what} in ${helpers.ordinal(run.n)} straight game`,
				detail: did,
				weight: run.weight,
				stands: true,
			});
		}

		for (const key of MARK_KEYS) {
			const past = man?.past?.[key];
			const { word, min, step, weight, more } = MARKS[key];
			row.totals[key] += line[key];
			if (past === undefined) {
				continue;
			}
			const now = past + row.totals[key];
			const mark = Math.floor(now / step) * step;
			if (mark >= min && now - line[key] < mark) {
				manNews(
					day,
					p.pid,
					row,
					{
						topic: "mark",
						headline: `${row.name} reaches ${helpers.numberWithCommas(mark)} career ${word}`,
						detail: did,
						weight: weight + more * ((mark - min) / step),
					},
					0.2,
				);
			}
		}
	};

	// Who leads the league in scoring, once it says something: far enough into
	// the season, or so far over anybody's last season that it does already.
	const HOT_START = Math.max(4, Math.round(0.06 * numGames));
	let hotStartTold = false;
	let scorer: { pid: number; since: number } | undefined;
	const ledScoring = new Map<number, number>();
	const scorersAfter = (day: number) => {
		const gp = middleGp();
		if (gp < HOT_START) {
			return;
		}
		const list = [...rows]
			.filter(([, row]) => row.gp >= 0.7 * gp)
			.map(([pid, row]) => ({ pid, row, avg: row.totals.pts / row.gp }))
			.sort((a, b) => b.avg - a.avg);
		const best = list[0];
		if (!best) {
			return;
		}
		const { pid, row, avg } = best;
		if (!hotStartTold) {
			hotStartTold = true;
			if (avg >= 1.03 * (lastLeader ?? 31)) {
				manNews(day, pid, row, {
					topic: "scoring",
					headline: `${row.name} averaging ${avg.toFixed(1)} points through ${row.gp} games`,
					...(lastLeader === undefined
						? {}
						: {
								detail: `Last season's best was ${lastLeader.toFixed(1)}`,
							}),
					weight: 38,
					stands: true,
				});
			}
		}
		if (scorer?.pid !== pid) {
			const was = list.find((x) => x.pid === scorer?.pid);
			const heldFor = scorer ? day - scorer.since : 0;
			if (
				was &&
				heldFor >= LEAD_HELD_DAYS &&
				day - (ledScoring.get(pid) ?? -Infinity) > TOP_AGAIN_DAYS
			) {
				manNews(day, pid, row, {
					topic: "scoring",
					headline: `${row.name} passes ${was.row.name} for league scoring lead`,
					detail: `${avg.toFixed(1)} points a game to ${was.avg.toFixed(1)}`,
					weight: 14 + 28 * settled(gp),
					stands: true,
				});
			}
			scorer = { pid, since: day };
		}
		ledScoring.set(pid, day);
	};

	// ------------------------------------------------------------- PLAYOFFS
	const seriesWins = new Map<string, number>();
	const seriesPlayed = (day: number, game: Game, W: number, L: number) => {
		const series = seriesOf(game.gid);
		if (!series) {
			return;
		}
		const { round, numRounds, toWin, seeds, byConf } = series;
		const won = (seriesWins.get(`${W}-${L}`) ?? 0) + 1;
		const lost = seriesWins.get(`${L}-${W}`) ?? 0;
		seriesWins.set(`${W}-${L}`, won);
		const [w, l] = [club(W), club(L)];
		const link = { type: "playoffs" as const };
		playsAgain(`team${W}`, day);
		playsAgain(`team${L}`, day);
		const left = numRounds - 1 - round;
		const next =
			left === 0
				? "title"
				: left === 1
					? "Finals"
					: left === 2
						? byConf
							? "conference finals"
							: "semifinals"
						: `${["second", "third", "fourth"][round] ?? helpers.ordinal(round + 2)} round`;
		if (won === toWin) {
			const games = toWin === 1 || lost === 0 ? "" : ` in ${won + lost}`;
			const [sw, sl] = [seeds.get(W), seeds.get(L)];
			const upset =
				left > 0 && sw !== undefined && sl !== undefined && sw - sl >= 4;
			const beat = `${upset ? `No. ${sw} ` : ""}${w.name} ${
				lost === 0 && toWin > 1
					? v(w, "sweep")
					: upset
						? v(w, "upset")
						: v(w, "beat")
			} ${upset ? `No. ${sl} ` : ""}${l.name}${games}`;
			teamNews(day, W, {
				topic: "series",
				key: `series${W}-${L}-${round}`,
				kind: "playoffs",
				headline: `${beat}, ${left === 0 ? v(w, "win") : v(w, "reach", "reaches")} ${next}`,
				weight:
					(left === 0 ? 94 : left === 1 ? 60 : left === 2 ? 48 : 40) +
					(upset ? 10 : 0),
				tids: [W, L],
				link,
			});
		} else if (toWin >= 3 && won === toWin - 1) {
			const decider = lost === toWin - 1;
			teamNews(day, W, {
				topic: "series",
				key: `brink${W}-${L}-${round}`,
				kind: "playoffs",
				headline: decider
					? `${w.name} ${v(w, "force")} Game ${2 * toWin - 1} against ${l.name}`
					: `${w.name} one win from ${left === 0 ? "title" : next}, up ${won}-${lost} on ${l.name}`,
				weight: (decider ? 44 : 22) + (left === 0 ? 16 : left === 1 ? 6 : 0),
				tids: [W, L],
				link,
				lasts: 0.15,
				stands: true,
			});
		}
	};

	// ------------------------------------------------------ THE SEASON THROUGH
	let day: number | undefined;
	let regular = true;
	const endOfDay = () => {
		if (day !== undefined && regular) {
			standingsAfter(day);
			if (basketball) {
				scorersAfter(day);
			}
		}
	};
	const basketball = bySport({ default: false, basketball: true });
	return {
		out,
		record,
		teamOf,
		// (In the order they were played.)
		played: (game: Game) => {
			const d = game.day ?? 0;
			if (d !== day) {
				endOfDay();
				day = d;
			}
			regular = !game.playoffs;
			const winner = getWinner(game.teams);
			if (winner !== 0 && winner !== 1) {
				if (regular) {
					for (const { tid } of game.teams) {
						const t = teamOf(tid);
						t.gp += 1;
						t.streak = 0;
					}
				}
			} else if (regular) {
				for (const i of [0, 1] as const) {
					teamPlayed(
						d,
						game.teams[i].tid,
						i === winner,
						game.teams[1 - i]!.tid,
					);
				}
			} else {
				seriesPlayed(
					d,
					game,
					game.teams[winner].tid,
					game.teams[1 - winner]!.tid,
				);
			}
			if (regular && basketball) {
				for (const i of [0, 1] as const) {
					const { tid } = game.teams[i];
					const players = glimpse(game.teams[i], "players");
					const result = `${winner === i ? "a win over" : "a loss to"} ${club(game.teams[1 - i]!.tid).name}`;
					for (const p of players) {
						if (p.min > 0) {
							manPlayed(d, game, p, tid, result);
						}
					}
				}
			}
		},
		done: endOfDay,
	};
};
