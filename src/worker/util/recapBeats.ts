// THE SEASON AROUND THE GAME.
//
// getAutoRecap reads the box score. These beats read what the box score sits
// inside: the standings the result moved, the season series it extended or
// squared, the second night of a back-to-back, the season high, the streak a
// scorer carried in, the round number a veteran went past, the man playing his
// first game back, what the bench gave, and who is up next. All of it comes
// from the context getDayGamesForRecap derives (recapContext.ts), so every
// sentence is anchored to a fact the games already hold.
//
// House rules, same as the rest of the engine: every beat has at least three
// phrasings behind a pool id so a night rotates through them; no sentence
// opens on a numeral; past tense for what happened, present only for where
// things stand; a beat that has nothing true to say returns undefined, so a
// quiet game stays short. And every number is one the accuracy reader
// (recapAccuracy.ts) can hold against the game - a previous best is quoted
// bare rather than as "31 points", because that reader takes "N points" next
// to a name as tonight's line.

import type {
	RecapGame,
	RecapPlayer,
	RecapTeam,
} from "./getDayGamesForRecap.ts";
import {
	aWord,
	cap,
	doubleCategories,
	gbText,
	injuryPhrase,
	lowerInjury,
	naturalList,
	nick,
	numWord,
	ordinal,
	pick,
	placeOf,
	pickByDay,
	plural,
	poss,
	rngFromSeed,
	scoredVerb,
	spelledNum,
	statPhrase,
	theNick,
} from "./recapText.ts";
import { careerHighOf } from "./recapPeople.ts";
import { countSpan, highScopes } from "./recapContext.ts";

export type BeatContext = {
	game: RecapGame;
	winner: RecapTeam;
	loser: RecapTeam;
	margin: number;
	// Everyone the piece has named so far. A beat that introduces a man adds
	// him, so the next one does not introduce him again.
	said: Set<string>;
	// The prose so far, for a beat that must not repeat a fact it finds there.
	written: string;
};

type Rng = () => number;

type StandingInfo = NonNullable<RecapTeam["standing"]>;

const standingOf = (t: RecapTeam): StandingInfo | undefined => t.standing;

// Ranks mean nothing until the sample does.
const MIN_GAMES_FOR_STANDINGS = 15;

// A standing that did NOT change is true after every win, so the leader's
// "stayed top of the West" was under nearly every one of its games - thirteen
// times in sixty days. It is told now and then, seeded on the team and its
// games played so a game always reads the same.
const nowAndThen = (tid: number, played: number): boolean =>
	rngFromSeed(tid * 7919 + played * 104729)() < 0.25;

// ---------------------------------------------------------------- THE TABLE

export const standingsBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (ctx.game.playoffs) {
		return undefined;
	}
	const options: string[] = [];
	const w = standingOf(ctx.winner);
	const l = standingOf(ctx.loser);
	const played = (s: StandingInfo) => s.won + s.lost;

	// A move is news inside the playoff picture - the top half of the
	// conference - and noise below it: "climbed to thirteenth" is nobody's
	// headline.
	const picture = (x: StandingInfo) => Math.ceil(x.teams / 2);

	if (w && played(w) >= MIN_GAMES_FOR_STANDINGS) {
		const W = cap(theNick(ctx.winner));
		const wn = theNick(ctx.winner);
		if (
			w.rankBefore !== undefined &&
			w.rank < w.rankBefore &&
			w.rank <= picture(w)
		) {
			options.push(
				pick(
					rng,
					[
						`The win moved ${wn} up to ${ordinal(w.rank)} in the ${w.conf}.`,
						`${W} climbed to ${ordinal(w.rank)} in the ${w.conf} with the win.`,
						// "The win", not "That": these sit at the foot of the piece,
						// after any sentence at all, and "Lonnie Green gave the Lakers
						// 22 points off the bench. That finished a 2-0 season sweep"
						// credited the sweep to his bench points.
						`The win lifted ${wn} into ${ordinal(w.rank)} place in the ${w.conf}.`,
					],
					"standingsUp",
				),
			);
		} else if (
			w.rank === 1 &&
			w.lead !== undefined &&
			w.lead >= 1 &&
			nowAndThen(ctx.winner.tid, played(w))
		) {
			options.push(
				pick(
					rng,
					[
						`${W} stayed top of the ${w.conf}, ${gbText(w.lead)} clear of the field.`,
						`The lead at the top of the ${w.conf} is ${gbText(w.lead)}, and it belongs to ${wn}.`,
						`${W} remain first in the ${w.conf}, ${gbText(w.lead)} ahead of anyone else.`,
					],
					"standingsTop",
				),
			);
		} else if (
			w.rank >= 2 &&
			w.rank <= 4 &&
			// "0 games behind" is a tie on games, not a chase.
			w.gb > 0 &&
			w.gb <= 3 &&
			w.leader &&
			nowAndThen(ctx.winner.tid, played(w))
		) {
			options.push(
				pick(
					rng,
					[
						`${W} sit ${gbText(w.gb)} behind the ${w.leader} in the ${w.conf}.`,
						`That keeps ${wn} within ${gbText(w.gb)} of the ${w.leader} at the top of the ${w.conf}.`,
						`${W} are ${ordinal(w.rank)} in the ${w.conf}, ${gbText(w.gb)} back of the ${w.leader}.`,
					],
					"standingsChase",
				),
			);
		}
	}

	if (
		l &&
		played(l) >= MIN_GAMES_FOR_STANDINGS &&
		l.rankBefore !== undefined &&
		l.rank > l.rankBefore &&
		l.rankBefore <= picture(l)
	) {
		const L = cap(theNick(ctx.loser));
		const ln = theNick(ctx.loser);
		options.push(
			pick(
				rng,
				[
					`The loss dropped ${ln} to ${ordinal(l.rank)} in the ${l.conf}.`,
					`${L} slipped to ${ordinal(l.rank)} in the ${l.conf}.`,
					// "It left the Bucks second ..., 0 games off the top." The
					// "It" had no clear antecedent, and nothing is 0 games off.
					...(l.gb > 0
						? [
								`The loss left ${ln} ${ordinal(l.rank)} in the ${l.conf}, ${gbText(l.gb)} off the top.`,
							]
						: []),
				],
				"standingsDown",
			),
		);
	}

	return options.length > 0 ? pick(rng, options) : undefined;
};

// ---------------------------------------------------------------- THE SERIES

export const seriesBeat = (ctx: BeatContext, rng: Rng): string | undefined => {
	if (ctx.game.playoffs) {
		return undefined;
	}
	const s = ctx.winner.seasonSeries;
	if (!s || s.won + s.lost === 0) {
		return undefined;
	}
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const L = cap(theNick(ctx.loser));
	const ln = theNick(ctx.loser);
	const wonNow = s.won + 1;
	const total = s.won + s.lost + 1;
	const options: string[] = [];

	// The last meeting of the season decides the series, and that is the
	// line: a sweep completed, or a series taken.
	if (s.left === 0 && total >= 2) {
		if (s.lost === 0) {
			return pick(
				rng,
				[
					`${W} completed a season sweep of ${ln}, ${total}-0.`,
					`${W} swept the season series with ${ln}, ${total}-0.`,
					// "all two meetings" is not English. Two of anything is
					// "both" - the ongoing-series branch below already knew
					// that, and this one did not.
					total === 2
						? `${W} took both meetings with ${ln} this season.`
						: `${W} took all ${numWord(total)} meetings with ${ln} this season.`,
				],
				"seriesSweepDone",
			);
		}
		if (wonNow > s.lost) {
			return pick(
				rng,
				[
					`${W} took the season series with ${ln}, ${wonNow}-${s.lost}.`,
					`The win gave ${wn} the season series over ${ln}, ${wonNow}-${s.lost}.`,
				],
				"seriesTaken",
			);
		}
		// "The Hawks and the Kings split their season series 1-1" closed one
		// recap in twenty and told nobody anything; two-and-two can stand.
		if (wonNow === s.lost) {
			return total > 2
				? `${W} and ${ln} split their season series ${wonNow}-${wonNow}.`
				: undefined;
		}
	}

	if (s.lost === 0 && total === 2 && rng() < 0.5) {
		return undefined;
	}
	if (s.lost === 0) {
		options.push(
			pick(
				rng,
				total === 2
					? [
							`${W} have won both meetings with ${ln} this season.`,
							`That is two for two against ${ln} this season for ${wn}.`,
							`${W} have yet to lose to ${ln} this season.`,
						]
					: [
							`${W} have won all ${numWord(total)} meetings with ${ln} this season.`,
							`That is ${numWord(total)} for ${numWord(total)} against ${ln} this season for ${wn}.`,
							`${W} have yet to lose to ${ln} this season, ${numWord(total)} meetings in.`,
						],
				"seriesSweep",
			),
		);
	} else if (wonNow === s.lost) {
		// Not one-all: a split of two meetings is no news.
		if (total > 2) {
			options.push(
				pick(
					rng,
					// Both clubs named. "The season series with the Bulls is level"
					// in a paragraph that has just been talking about the Bulls left
					// the reader to guess whose series it was.
					[
						`The win squared the season series between ${wn} and ${ln} at ${wonNow}-${wonNow}.`,
						`${W} and ${ln} have split ${numWord(total)} meetings this season.`,
						`${W} evened the season series with ${ln} at ${wonNow}-${wonNow}.`,
					],
					"seriesLevel",
				),
			);
		}
	} else if (wonNow > s.lost) {
		options.push(
			pick(
				rng,
				[
					`${W} lead the season series with ${ln} ${wonNow}-${s.lost}.`,
					`The win put ${wn} up ${wonNow}-${s.lost} on ${ln} for the season.`,
					`It was ${poss(wn)} ${ordinal(wonNow)} win in ${numWord(total)} meetings with ${ln} this season.`,
				],
				"seriesLead",
			),
		);
	} else if (wonNow === 1) {
		options.push(
			pick(
				rng,
				[
					`${L} had taken the first ${numWord(s.lost)} meetings this season; this was ${poss(wn)} first.`,
					`It was ${poss(wn)} first win in ${numWord(total)} meetings with ${ln} this season.`,
					`${W} still trail the season series ${s.lost}-${wonNow}, but they are on the board.`,
				],
				"seriesFirstWin",
			),
		);
	} else {
		options.push(
			pick(
				rng,
				[
					`${W} still trail the season series ${s.lost}-${wonNow}.`,
					`${L} lead the season series ${s.lost}-${wonNow} even so.`,
					`${L} still have the edge in the season series, ${s.lost}-${wonNow}.`,
				],
				"seriesTrail",
			),
		);
	}

	// The last meeting, when it went the other way - a revenge angle a beat
	// writer never leaves on the table.
	if (s.last && !s.last.won && s.last.oppPts - s.last.pts >= 10) {
		options.push(
			pick(
				rng,
				[
					`${W} avenged a ${s.last.oppPts}-${s.last.pts} loss to ${ln} in the teams' previous meeting.`,
					`The previous meeting had gone to ${ln}, ${s.last.oppPts}-${s.last.pts}.`,
					`${W} had lost the last meeting by ${s.last.oppPts - s.last.pts}.`,
				],
				"seriesRevenge",
			),
		);
	}

	if (options.length === 0) {
		return undefined;
	}
	let text = pick(rng, options);
	if (s.left === 1 && text.includes("season series")) {
		text = `${text.slice(0, -1)}, with one meeting to go.`;
	}
	return text;
};

// ---------------------------------------------------------------- THE VENUE

export const homeRoadBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (ctx.game.playoffs || ctx.game.neutral) {
		return undefined;
	}
	// A record has already been given ("improved to 30-8"); a venue record on
	// top of it is the same kind of number twice.
	if (
		/\b(?:improved|moved|pushed \w+ \w+|dropped|fell) to \d+-\d+/.test(
			ctx.written,
		)
	) {
		return undefined;
	}
	const options: string[] = [];
	const winnerHome = ctx.game.teams[0].tid === ctx.winner.tid;
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const L = cap(theNick(ctx.loser));
	const ln = theNick(ctx.loser);

	const wa = ctx.winner.awayRecord;
	const wh = ctx.winner.homeRecord;
	const la = ctx.loser.awayRecord;
	const lh = ctx.loser.homeRecord;
	const games = (r: { won: number; lost: number }) => r.won + r.lost;

	if (
		!winnerHome &&
		wa &&
		games(wa) >= 8 &&
		wa.won >= 5 &&
		wa.won >= wa.lost * 1.5
	) {
		options.push(
			pick(
				rng,
				[
					`${W} improved to ${wa.won}-${wa.lost} on the road.`,
					`That is ${numWord(wa.won)} road wins in ${numWord(games(wa))} tries for ${wn}.`,
					`${W} are ${wa.won}-${wa.lost} on the road.`,
				],
				"roadRecord",
			),
		);
	}
	if (
		winnerHome &&
		wh &&
		games(wh) >= 8 &&
		wh.won >= 6 &&
		wh.won >= games(wh) * 0.75
	) {
		options.push(
			pick(
				rng,
				[
					`${W} improved to ${wh.won}-${wh.lost} at home.`,
					`${W} have now won ${numWord(wh.won)} of ${numWord(games(wh))} at home.`,
					`Home has been kind to ${wn}: ${wh.won}-${wh.lost} there this season.`,
				],
				"homeRecord",
			),
		);
	}
	if (!winnerHome && lh && games(lh) >= 8 && lh.lost >= 6 && lh.lost > lh.won) {
		options.push(
			pick(
				rng,
				[
					`${L} fell to ${lh.won}-${lh.lost} at home.`,
					`That is ${numWord(lh.lost)} home losses in ${numWord(games(lh))} for ${ln}.`,
					`${L} are ${lh.won}-${lh.lost} in their own building.`,
				],
				"homeStruggles",
			),
		);
	}
	if (
		winnerHome &&
		la &&
		games(la) >= 8 &&
		la.lost >= 6 &&
		la.lost >= la.won * 2
	) {
		options.push(
			pick(
				rng,
				[
					`${L} dropped to ${la.won}-${la.lost} on the road.`,
					`${L} have won just ${numWord(la.won)} of ${numWord(games(la))} on the road.`,
					`${L} are ${la.won}-${la.lost} on the road this season.`,
				],
				"roadStruggles",
			),
		);
	}
	return options.length > 0 ? pick(rng, options) : undefined;
};

// ---------------------------------------------------------------- NO CALENDAR
//
// There used to be a rest beat here: "the second night of a back-to-back",
// "had not played in four days". A league's schedule has an ORDER - who
// plays whom next - but no real calendar under it, so any sentence about how
// many days apart two games were, or how rested a team was, is invented.
// Nothing in a recap says when anything happens, only what comes next.

// ---------------------------------------------------------------- SEASON HIGHS

export const teamHighBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (ctx.game.playoffs) {
		return undefined;
	}
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const ln = theNick(ctx.loser);
	const h = ctx.winner.seasonHighs;
	if (h && h.priorGames >= 10) {
		if (h.leaguePts && h.priorGames >= 15) {
			return pick(
				rng,
				[
					`No team had scored ${ctx.winner.pts} in a game this season.`,
					`The ${ctx.winner.pts} points were the most any team has managed this season.`,
					`It was the highest-scoring night any team has had this season.`,
				],
				"leagueHighPts",
			);
		}
		if (h.pts) {
			return pick(
				rng,
				[
					`The ${ctx.winner.pts} points were a season high for ${wn}.`,
					`${W} had not scored that many in a game all season.`,
					`It was the most ${wn} have scored in a game this season.`,
					`No ${nick(ctx.winner)} game this season had produced more points.`,
					`${W} put up more than they had in any game this season.`,
				],
				"teamHighPts",
			);
		}
		if (h.margin && ctx.margin >= 15) {
			return pick(
				rng,
				[
					`The ${ctx.margin}-point margin was ${poss(wn)} biggest win of the season.`,
					`${W} had not won by that much all season.`,
					`It was ${poss(wn)} most lopsided win of the season.`,
				],
				"teamHighMargin",
			);
		}
	}
	const lh = ctx.loser.seasonHighs;
	if (lh && lh.priorGames >= 10 && lh.pts && ctx.loser.pts >= 110) {
		return pick(
			rng,
			[
				`The ${ctx.loser.pts} points were a season high for ${ln}, and it still was not enough.`,
				`${cap(ln)} scored more than they had in any game this season and lost anyway.`,
				`It was a season-high night for ${ln} on the scoreboard, for all the good it did.`,
			],
			"loserHighPts",
		);
	}
	return undefined;
};

// "It was his 12th 30-point game of the season." A count a beat writer
// keeps and the box score does not show. Only once the count means
// something: a fourth 30-point game, a second 40-point one.
export const playerCountBeat = (
	p: RecapPlayer,
	rng: Rng,
	written = "",
): string | undefined => {
	const c = p.entering?.counts;
	if (!c) {
		return undefined;
	}
	// The streak beat has already put his run of big games on the page.
	if (
		written
			.split(/(?<=[!.?])(?<!\bNo\.)\s+/)
			.some(
				(s) => s.includes(p.name) && /-plus|or more|straight|in a row/.test(s),
			)
	) {
		return undefined;
	}
	// In the playoffs the count is this postseason's: "his third 30-point
	// game of the season" from the playoff games alone was false of a man
	// with ten in the regular season.
	const { of, during } = countSpan(p.entering);
	if (p.pts >= 40 && c.forty + 1 >= 2) {
		const n = c.forty + 1;
		return pick(
			rng,
			[
				`It was ${poss(p.name)} ${ordinal(n)} 40-point game ${of}.`,
				`That is ${numWord(n)} 40-point games ${during} for ${p.name}.`,
			],
			"count40",
		);
	}
	if (p.pts >= 30 && c.thirty + 1 >= 4) {
		const n = c.thirty + 1;
		return pick(
			rng,
			[
				`It was ${poss(p.name)} ${ordinal(n)} 30-point game ${of}.`,
				`${p.name} now has ${numWord(n)} 30-point games ${during}.`,
				`${p.name} has scored 30 or more ${numWord(n)} times ${during}.`,
			],
			"count30",
		);
	}
	return undefined;
};

// A scoring night that makes a high worth a sentence: a high by a point in
// a 22-point night is a footnote; clearing the old mark by a few, or a
// genuinely big night, is news.
const ptsHigh = (pts: number, prev: number): boolean =>
	pts >= 22 && pts > prev && (pts - prev >= 2 || pts >= 30);

// The column he set a high in tonight, by the bars playerHighBeat uses:
// points first, then rebounds, then assists. A season high is over the
// whole season, the regular season too in the playoffs; failing that, in
// the playoffs, the best of these playoffs.
export const seasonHighOf = (
	p: RecapPlayer,
):
	| {
			n: number;
			unit: "points" | "rebounds" | "assists";
			scope: "season" | "playoff";
	  }
	| undefined => {
	const e = p.entering;
	if (!e) {
		return undefined;
	}
	for (const { scope, gp, high } of highScopes(e)) {
		if (gp < 10) {
			continue;
		}
		if (ptsHigh(p.pts, high.pts)) {
			return { n: p.pts, unit: "points", scope };
		}
		if (p.reb >= 12 && p.reb > high.reb) {
			return { n: p.reb, unit: "rebounds", scope };
		}
		if (p.ast >= 10 && p.ast > high.ast) {
			return { n: p.ast, unit: "assists", scope };
		}
	}
	return undefined;
};

// The high his line should call: a career high over a season high over a
// playoff high, in the columns a line carries (points, rebounds, assists).
export const highOf = (
	p: RecapPlayer,
):
	| {
			n: number;
			unit: "points" | "rebounds" | "assists";
			label: "career-high" | "season-high" | "playoff-high";
	  }
	| undefined => {
	const career = careerHighOf(p);
	if (career && career.key !== "tp") {
		return {
			n: career.n,
			unit: career.unit as "points" | "rebounds" | "assists",
			label: "career-high",
		};
	}
	const high = seasonHighOf(p);
	return high
		? { n: high.n, unit: high.unit, label: `${high.scope}-high` }
		: undefined;
};

// THE SEASON HIGH IN HIS LINE. "Walker Green racked up 32 points, 6
// assists, and 4 steals..." and a paragraph later "Walker Green's previous
// season high was 31." - a footnote, with the subtraction left to the
// reader. The wire writes "racked up a season-high 32 points". When his line
// is already on the page, the high goes into it: the figure after his name,
// or before it in "...from Walker Green", with no other man named between.
// The paragraphs are edited in place; false when no line of his had the
// figure, and the footnote is then still the way to say it.
export const foldSeasonHigh = (
	paragraphs: string[][],
	p: RecapPlayer,
	// Every other man in the game, so a figure in someone else's clause is
	// never taken for his.
	others: string[],
): boolean => {
	const high = highOf(p);
	if (!high) {
		return false;
	}
	// Points also as "got his 35 on 14-of-28 shooting", where the headline
	// had the figure and the body refers back to it.
	const figure = new RegExp(
		high.unit === "points"
			? String.raw`\b${high.n} points\b(?! apiece)|(?<=\bhis )${high.n}\b(?!-| (?:rebounds|assists|steals|blocks|minutes|shots|games))`
			: String.raw`\b${high.n} ${high.unit}\b(?! apiece)`,
	);
	for (const texts of paragraphs) {
		for (let i = 0; i < texts.length; i++) {
			const sentences = texts[i]!.split(/(?<=[!.?])(?<!\bNo\.)\s+/);
			for (let j = 0; j < sentences.length; j++) {
				const s = sentences[j]!;
				const at = s.indexOf(p.name);
				const m = at < 0 ? null : figure.exec(s);
				if (!m) {
					continue;
				}
				const after = m.index > at;
				if (!after && !/\bfrom $/.test(s.slice(0, at))) {
					continue;
				}
				const between = after
					? s.slice(at + p.name.length, m.index)
					: s.slice(m.index, at);
				if (others.some((o) => between.includes(o))) {
					continue;
				}
				const before = s.slice(0, m.index);
				sentences[j] =
					`${before}${/(?:'s|'|\bhis) $/.test(before) ? "" : "a "}${high.label} ${s.slice(m.index)}`;
				texts[i] = sentences.join(" ");
				return true;
			}
		}
	}
	return false;
};

export const playerHighBeat = (
	p: RecapPlayer,
	rng: Rng,
	// What the piece has said so far. A sentence measuring his night against
	// his scoring average has already made this observation with different
	// arithmetic, and the two land side by side: "It was a long way past the
	// 14.9 a night Lonnie Ingram had been putting up. Lonnie Ingram topped his
	// season high of 30."
	//
	// Checked per SENTENCE and against the name in either position - the
	// average clause can put it after the number ("the 14.9 a night Lonnie
	// Ingram had been putting up") as readily as before it - and it suppresses
	// only the POINTS high. A rebounding or passing high is a different fact,
	// and dropping it because his scoring was discussed loses a real story.
	written = "",
): string | undefined => {
	const scoringTold = written
		.split(/(?<=[!.?])(?<!\bNo\.)\s+/)
		.some(
			(sentence) =>
				sentence.includes(p.name) &&
				/averag|a night|a game|per game|(?:season|playoff) high|scored more than/.test(
					sentence,
				),
		);
	const e = p.entering;
	// A career high is the bigger note, and careerNote has it.
	if (!e || careerHighOf(p)) {
		return undefined;
	}
	// The season first - the regular season too, in the playoffs - then
	// these playoffs alone.
	for (const { scope, gp, high } of highScopes(e)) {
		if (gp < 10) {
			continue;
		}
		if (!scoringTold && ptsHigh(p.pts, high.pts)) {
			return pick(
				rng,
				// Not "had not scored more than 31 in a game this season" or "had
				// never gone past 31": the long way round, in the negative, to a
				// season high - and one recap in thirty carried one.
				[
					`It was a ${scope} high for ${p.name}, whose previous best was ${high.pts}.`,
					`${p.name} topped his ${scope} high of ${high.pts}.`,
					// Not "No night of his season had gone better than 31", which
					// left the reader to supply what the 31 was. Bare, so it is
					// never read as this game's line.
					`${poss(p.name)} previous ${scope} high was ${high.pts}.`,
				],
				`${scope}HighPts`,
			);
		}
		// With the figure: a board or passing high reaches this footnote when
		// his line on the page did not carry the number (foldSeasonHigh puts
		// it there when it did), and "It was Cade Hayes' best night on the
		// glass this season" left the reader to guess how good.
		if (p.reb >= 12 && p.reb > high.reb) {
			return `The ${p.reb} rebounds were a ${scope} high for ${p.name}.`;
		}
		if (p.ast >= 10 && p.ast > high.ast) {
			return `The ${p.ast} assists were a ${scope} high for ${p.name}.`;
		}
	}
	return undefined;
};

// ---------------------------------------------------------------- STREAKS

export const playerStreakBeat = (
	p: RecapPlayer,
	rng: Rng,
): string | undefined => {
	const e = p.entering;
	if (!e) {
		return undefined;
	}
	if (p.pts >= 30 && e.streaks.thirty >= 2) {
		const n = e.streaks.thirty + 1;
		return pick(
			rng,
			[
				`That is ${numWord(n)} straight games of 30 or more for ${p.name}.`,
				`${p.name} has scored 30-plus in ${numWord(n)} straight.`,
				`It was the ${ordinal(n)} game in a row ${p.name} has reached 30.`,
			],
			"streak30",
		);
	}
	if (p.pts >= 20 && e.streaks.twenty >= 4) {
		const n = e.streaks.twenty + 1;
		return pick(
			rng,
			[
				`That is ${numWord(n)} straight games of 20 or more for ${p.name}.`,
				`${p.name} has scored 20-plus in ${numWord(n)} straight.`,
				`It was the ${ordinal(n)} game in a row ${p.name} has reached 20.`,
				`${p.name} has not been held under 20 in ${numWord(n)} games.`,
				`Make it ${numWord(n)} in a row over 20 for ${p.name}.`,
			],
			"streak20",
		);
	}
	if (doubleCategories(p).length >= 2 && e.streaks.doubleDouble >= 3) {
		const n = e.streaks.doubleDouble + 1;
		return pick(
			rng,
			[
				`${p.name} has a double-double in ${numWord(n)} straight games.`,
				`That is ${numWord(n)} double-doubles in a row for ${p.name}.`,
				`It was ${poss(p.name)} ${ordinal(n)} straight double-double.`,
			],
			"streakDoubleDouble",
		);
	}
	return undefined;
};

// ---------------------------------------------------------------- MILESTONES

const STAT_WORD = {
	pts: "points",
	reb: "rebounds",
	ast: "assists",
	tp: "three-pointers",
} as const;

const STAT_ONE = {
	pts: "point",
	reb: "rebound",
	ast: "assist",
	tp: "three",
} as const;

const fmtNum = (n: number) => n.toLocaleString("en-US");

// An average to a decimal place, without a bare ".0": "came in averaging
// 99.0" is a calculator talking.
const fmtAvg = (n: number): string => {
	const r = Math.round(n * 10) / 10;
	return Number.isInteger(r) ? String(r) : r.toFixed(1);
};

// One milestone per recap: the biggest one on the floor, career over season,
// points over the rest.
export const milestoneBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	const rank = (p: RecapPlayer) => {
		const m = p.milestone!;
		return (
			(m.scope === "career" ? 1000 : 0) +
			(m.stat === "pts" ? 100 : 0) +
			m.mark / 1000
		);
	};
	const p = [...ctx.winner.players, ...ctx.loser.players]
		.filter((x) => x.milestone)
		.sort((a, b) => rank(b) - rank(a))[0];
	if (!p || !p.milestone) {
		return undefined;
	}
	const m = p.milestone;
	const word = STAT_WORD[m.stat];
	const one = STAT_ONE[m.stat];
	ctx.said.add(p.name);
	if (m.scope === "career") {
		return pick(
			rng,
			[
				`${p.name} passed ${fmtNum(m.mark)} career ${word} along the way.`,
				`Somewhere in there, ${p.name} went past ${fmtNum(m.mark)} ${word} for his career.`,
				// Not "tonight": a recap is read the next day, and a league plays
				// afternoons too.
				`${p.name} now has ${fmtNum(m.total)} career ${word}, having crossed ${fmtNum(m.mark)} in this one.`,
				`The night also took ${p.name} past ${fmtNum(m.mark)} career ${word}.`,
			],
			"milestoneCareer",
		);
	}
	return pick(
		rng,
		[
			`${p.name} went past the ${fmtNum(m.mark)}-${one} mark for the season.`,
			`That took ${p.name} past ${fmtNum(m.mark)} ${word} on the season.`,
			`${p.name} now has ${fmtNum(m.total)} ${word} on the season.`,
		],
		"milestoneSeason",
	);
};

// ---------------------------------------------------------------- THE RETURN

export const returnBeat = (ctx: BeatContext, rng: Rng): string | undefined => {
	// News when the absence was long or the man matters: "The Clippers'
	// Tyrese Green was back after missing three games with a sprained toe,
	// and had 8 points" was a bench player's short absence, one return note
	// in four.
	const p = [...ctx.winner.players, ...ctx.loser.players]
		.filter(
			(x) =>
				x.returnFrom &&
				x.min >= 12 &&
				(x.returnFrom.games >= 5 ||
					x.starter === true ||
					x.pts >= 15 ||
					doubleCategories(x).length >= 2 ||
					ctx.said.has(x.name)),
		)
		.sort((a, b) => b.pts - a.pts)[0];
	if (!p || !p.returnFrom) {
		return undefined;
	}
	const r = p.returnFrom;
	// His line has already been written when the piece has named him - as the
	// headline subject, the lead, the supporting cast. Printing "27 points and
	// 13 rebounds" a third time is not news; that he was out is.
	if (ctx.said.has(p.name)) {
		return pick(
			rng,
			[
				`It was ${poss(p.name)} first game back after ${injuryPhrase(r.type)} cost him ${numWord(r.games)} games.`,
				`${p.name} had missed the previous ${numWord(r.games)} games with ${injuryPhrase(r.type)}.`,
				// Not "That was Xavier King in his first game since...": "That"
				// points at the sentence before, which was about something else.
				`${p.name} was playing for the first time since ${injuryPhrase(r.type)} sidelined him for ${numWord(r.games)} games.`,
			],
			"returnFromInjuryTold",
		);
	}
	ctx.said.add(p.name);
	// A man the piece has not named comes with his team. These notes sit at
	// the foot of the recap, often straight after the losers' lines, and "In
	// his first game since a sore quadriceps cost him three games, Miles
	// Jackson threw in 10 points" read as one of the losers.
	const team = ctx.winner.players.includes(p) ? ctx.winner : ctx.loser;
	const who = `${poss(theNick(team))} ${p.name}`;
	// A quiet line is not the news; that he was back is. "In his first game
	// since a strained groin cost him four games, Franz Brooks chipped in 3
	// points" made the return sound like a letdown.
	if (p.pts < 8 && doubleCategories(p).length === 0) {
		return pick(
			rng,
			[
				`${cap(who)} was back after missing ${numWord(r.games)} games with ${injuryPhrase(r.type)}.`,
				`${cap(who)} returned from ${aWord(`${numWord(r.games)}-game`)} absence (${lowerInjury(r.type)}).`,
			],
			"returnFromInjuryQuiet",
		);
	}
	return pick(
		rng,
		[
			`${cap(who)} was back after missing ${numWord(r.games)} games with ${injuryPhrase(r.type)}, and had ${statPhrase(p)}.`,
			`In his first game since ${injuryPhrase(r.type)} cost him ${numWord(r.games)} games, ${who} ${scoredVerb(rng)} ${statPhrase(p)}.`,
			`${cap(who)} returned from ${aWord(`${numWord(r.games)}-game`)} absence (${lowerInjury(r.type)}) with ${statPhrase(p)}.`,
		],
		"returnFromInjury",
	);
};

// ---------------------------------------------------------------- THE BENCH

const benchPoints = (t: RecapTeam) =>
	t.players
		.filter((p) => p.starter === false)
		.reduce((acc, p) => acc + p.pts, 0);

// A rotation the reader would recognise: five starters marked, and the bench
// scoring less than the starters. When the flags say the reserves outscored
// the first five - which happens when a league's minutes are spread evenly
// enough that "starter" stops meaning anything - a sentence comparing the two
// benches describes nothing a reader can picture, so there is nothing worth
// saying.
const startersKnown = (t: RecapTeam) => {
	const starters = t.players.filter((p) => p.starter === true);
	if (starters.length < 5) {
		return false;
	}
	const starterPts = starters.reduce((acc, p) => acc + p.pts, 0);
	return benchPoints(t) < starterPts;
};

export const benchBeat = (ctx: BeatContext, rng: Rng): string | undefined => {
	if (!startersKnown(ctx.winner) || !startersKnown(ctx.loser)) {
		return undefined;
	}
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const L = cap(theNick(ctx.loser));
	const ln = theNick(ctx.loser);
	const wb = benchPoints(ctx.winner);
	const lb = benchPoints(ctx.loser);
	if (wb >= 45 && wb - lb >= 20) {
		return pick(
			rng,
			[
				`${W} got ${wb} points from the bench, to ${lb} for ${ln}.`,
				`The ${nick(ctx.winner)} bench outscored ${poss(ln)} ${wb}-${lb}.`,
				`${poss(W)} reserves chipped in ${wb} points, ${wb - lb} more than ${poss(ln)} did.`,
				`The bench was the difference: ${wb} points from ${poss(wn)} reserves, ${lb} from ${poss(ln)}.`,
				`${W} went deeper: ${wb} bench points to ${lb}.`,
			],
			"benchEdge",
		);
	}
	if (lb >= 50 && lb - wb >= 20) {
		return pick(
			rng,
			[
				`${L} got ${lb} points from their bench, and it still was not enough.`,
				`${poss(L)} reserves outscored ${poss(wn)} ${lb}-${wb} in a losing cause.`,
				`The ${nick(ctx.loser)} bench had ${lb} points, ${lb - wb} more than ${poss(wn)}.`,
			],
			"benchLoser",
		);
	}
	const spark = ctx.winner.players
		.filter((p) => p.starter === false && p.pts >= 22 && !ctx.said.has(p.name))
		.sort((a, b) => b.pts - a.pts)[0];
	if (spark) {
		ctx.said.add(spark.name);
		return pick(
			rng,
			[
				`${spark.name} gave ${wn} ${plural(spark.pts, "point")} off the bench.`,
				`${spark.name} ${scoredVerb(rng)} ${statPhrase(spark)} in a reserve role.`,
				`Off the bench, ${spark.name} ${scoredVerb(rng)} ${statPhrase(spark)}.`,
			],
			"benchSpark",
		);
	}
	return undefined;
};

// ---------------------------------------------------------------- UP NEXT

// "Game 5 is in Milwaukee." The series' next game, when the
// series is not over: the game number from the wins entering this one, the
// venue from whose floor it is on.
//
// This closes nearly every playoff recap that did not clinch, and for a long
// time it had exactly ONE phrasing - which made it the most repeated sentence
// in the whole corpus by a distance (69 of 315 pieces, one shape). The facts
// are fixed; the frame around them is not.
const nextPlayoffGame = (ctx: BeatContext, rng: Rng): string | undefined => {
	const ser = ctx.game.series;
	const next = ctx.winner.nextGame;
	if (!ser || !next || next.oppTid !== ctx.loser.tid || next.daysAway < 1) {
		return undefined;
	}
	const winnerHome = ctx.winner.abbrev === ser.homeAbbrev;
	const wWins = (winnerHome ? ser.homeWon : ser.awayWon) + 1;
	const need = ser.bestOf !== undefined ? Math.ceil(ser.bestOf / 2) : undefined;
	if (need !== undefined && wWins >= need) {
		return undefined;
	}
	const gameNo = ser.homeWon + ser.awayWon + 2;
	const host = next.home ? ctx.winner : ctx.loser;
	// "Game 2 in Golden State" is not a place; "at the Warriors' place" is.
	const city = placeOf(host);
	const where = city ? ` in ${city}` : ` at ${poss(theNick(host))} place`;
	const hostNick = theNick(host);
	// The stakes sentence already named the game - "Nothing short of four
	// straight saves the Pelicans, and Game 4 could end it. Next is Game 4 in
	// New Orleans." - so this one says only where the series goes.
	if (new RegExp(String.raw`\bGame ${gameNo}\b`).test(ctx.written)) {
		const stays = ctx.game.teams[0].tid === host.tid;
		// Not "That one is in Los Angeles": the injury line can land between
		// it and the sentence that named the game.
		return city
			? stays
				? `The series stays in ${city}.`
				: pick(
						rng,
						[`The series shifts to ${city}.`, `The series heads to ${city}.`],
						"nextPlayoffGameShifts",
					)
			: stays
				? `${cap(hostNick)} stay at home for the next one.`
				: `${cap(hostNick)} have home court for the next one.`;
	}
	return pick(
		rng,
		[
			`Game ${gameNo} is${where}.`,
			`The series moves on to Game ${gameNo}${where}.`,
			`Next is Game ${gameNo}${where}.`,
			`${cap(hostNick)} host Game ${gameNo}.`,
		],
		"nextPlayoffGame",
	);
};

export const nextGameBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (ctx.game.playoffs) {
		return nextPlayoffGame(ctx, rng);
	}
	// Most recaps close on it, not all - a page where every piece ends the
	// same way reads as a form.
	if (rng() < 0.4) {
		return undefined;
	}
	const usable = (t: RecapTeam) => {
		const n = t.nextGame;
		return n && n.oppName && n.daysAway >= 1 ? n : undefined;
	};
	const wNext = usable(ctx.winner);
	const lNext = usable(ctx.loser);
	if (!wNext && !lNext) {
		return undefined;
	}
	// Who and where, never when - see NO CALENDAR above.
	const line = (t: RecapTeam, n: NonNullable<RecapTeam["nextGame"]>) => {
		const T = cap(theNick(t));
		const tn = theNick(t);
		const opp = `the ${n.oppName}`;
		return pick(
			rng,
			[
				`${T} face ${opp} next, ${n.home ? "at home" : "on the road"}.`,
				`Up next for ${tn}: ${opp}, ${n.home ? "at home" : "on the road"}.`,
				`${T} ${n.home ? "host" : "visit"} ${opp} next.`,
				`Next up for ${tn} is ${opp}, ${n.home ? "at home" : "on the road"}.`,
				`${T} get ${opp} next${n.home ? ", at home" : ""}.`,
				// Not "The Heat are next on the schedule for the Trail Blazers":
				// backwards, and the only shape that never said where.
				`${T} play ${opp} next, ${n.home ? "at home" : "on the road"}.`,
			],
			"nextGame",
		);
	};
	// The same two teams again - a home-and-home. Said once from each side
	// ("The Bulls visit the Trail Blazers in two days; the Trail Blazers host
	// the Bulls in two days") it read as two different games.
	if (
		wNext &&
		lNext &&
		wNext.daysAway === lNext.daysAway &&
		wNext.oppName === ctx.loser.name &&
		lNext.oppName === ctx.winner.name
	) {
		const hostTeam = wNext.home ? ctx.winner : ctx.loser;
		const host = theNick(hostTeam);
		// Not "Same two teams next time out, this time at the Magic's place":
		// "this time" claimed the last one was somewhere else.
		return pick(
			rng,
			[
				`The two go again next, with ${host} at home.`,
				`The two meet again in the next game, ${host} hosting.`,
				placeOf(hostTeam)
					? `The teams meet again next, in ${placeOf(hostTeam)!}.`
					: `The teams meet again next, at ${poss(host)} place.`,
			],
			"nextGameRematch",
		);
	}
	if (wNext && lNext && rng() < 0.3) {
		const wn = theNick(ctx.winner);
		const ln = theNick(ctx.loser);
		return `Next, ${wn} ${wNext.home ? "host" : "visit"} the ${wNext.oppName} and ${ln} ${lNext.home ? "host" : "visit"} the ${lNext.oppName}.`;
	}
	if (wNext && (!lNext || rng() < 0.75)) {
		return line(ctx.winner, wNext);
	}
	return lNext ? line(ctx.loser, lNext) : undefined;
};

// ---------------------------------------------------------------- THE NORM

// The scoreboard against what the two clubs had been doing all season. A
// 128-point night means one thing from a team averaging 96 and another from
// one averaging 124, and nothing in the recap could tell them apart.
export const scoringNormBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (ctx.game.playoffs) {
		return undefined;
	}
	const options: string[] = [];
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const L = cap(theNick(ctx.loser));
	const ln = theNick(ctx.loser);

	// The season-high beat has already described this team's scoring; a second
	// sentence measuring the same points against the same season is the same
	// observation with different arithmetic.
	const highTold =
		/season high|had not scored|most .* have scored|any game this season|more than they had in any/.test(
			ctx.written,
		);

	const wNorm = ctx.winner.norm;
	// Not after an overtime: five extra minutes put a team over its average
	// on their own, and "17 more than their season average" was crediting the
	// clock.
	if (wNorm && wNorm.gp >= 12 && !highTold && ctx.game.overtimes === 0) {
		const over = Math.round(ctx.winner.pts - wNorm.pts);
		if (over >= 14) {
			options.push(
				pick(
					rng,
					[
						`${W} had been averaging ${fmtAvg(wNorm.pts)} a game coming in, and put up ${ctx.winner.pts}.`,
						// Every shape names the team: these land in a paragraph with
						// other clubs in it, and "That is 17 more" two sentences after
						// the last mention of them attaches to the wrong one.
						`The ${ctx.winner.pts} were ${numWord(over)} more than ${poss(wn)} season average of ${fmtAvg(wNorm.pts)}.`,
						`${W} topped their season scoring average by ${numWord(over)}.`,
						`${W} scored ${numWord(over)} more than their ${fmtAvg(wNorm.pts)}-point average.`,
					],
					"normWinnerHigh",
				),
			);
		}
	}

	const lNorm = ctx.loser.norm;
	if (lNorm && lNorm.gp >= 12) {
		const under = Math.round(lNorm.pts - ctx.loser.pts);
		if (under >= 14) {
			options.push(
				pick(
					rng,
					[
						`${L} came in averaging ${fmtAvg(lNorm.pts)} and never got near it.`,
						`${L} were held to ${ctx.loser.pts}, ${numWord(under)} under their season average.`,
						`${L} had been scoring ${fmtAvg(lNorm.pts)} a game and managed ${ctx.loser.pts}.`,
					],
					"normLoserLow",
				),
			);
		}
	}

	// A defensive night measured against what the other side usually gets.
	if (
		lNorm &&
		lNorm.gp >= 12 &&
		lNorm.pts - ctx.loser.pts >= 10 &&
		ctx.margin >= 8
	) {
		options.push(
			pick(
				rng,
				[
					`${W} held an offense averaging ${fmtAvg(lNorm.pts)} points a game to ${ctx.loser.pts}.`,
					// Not "Holding the Knicks to 93 was 13 below what they
					// usually get."
					`${cap(ln)}, who average ${fmtAvg(lNorm.pts)} points a game, were held to ${ctx.loser.pts}.`,
					`${cap(ln)} were kept well under their ${fmtAvg(lNorm.pts)} points a game.`,
				],
				"normDefense",
			),
		);
	}

	return options.length > 0 ? pick(rng, options) : undefined;
};

// ---------------------------------------------------------------- THE MATCHUP

// What the star had done to this opponent before tonight. Two shapes of
// story: he keeps doing it, or he had never done it until now.
export const vsOpponentBeat = (
	p: RecapPlayer,
	oppName: string,
	rng: Rng,
): string | undefined => {
	const v = p.vsOpponent;
	if (!v || v.games < 2 || p.pts < 20) {
		return undefined;
	}
	const opp = `the ${oppName}`;
	// "This" is tonight, so tonight has to look like it: "Marcus Ellis has
	// made a habit of this against the Bulls, 43.5 a game in two earlier
	// meetings" sat under a 24-point night.
	if (v.avgPts >= 24 && p.pts >= 24 && p.pts >= v.avgPts * 0.85) {
		return pick(
			rng,
			[
				`${p.name} has made a habit of this against ${opp}, ${fmtAvg(v.avgPts)} a game in ${numWord(v.games)} earlier meetings.`,
				`${cap(opp)} have no answer for him: ${fmtAvg(v.avgPts)} a game from ${p.name} across their ${numWord(v.games)} previous meetings.`,
				`${p.name} had already been averaging ${fmtAvg(v.avgPts)} against ${opp} this season.`,
			],
			"vsOppHabit",
		);
	}
	if (p.pts >= v.bestPts + 8 && v.bestPts <= 18) {
		return pick(
			rng,
			[
				`${p.name} had not managed more than ${plural(v.bestPts, "point")} against ${opp} this season.`,
				// Not "His previous best against the Warriors was 7": 7 of what.
				`${p.name} had not scored more than ${v.bestPts} in ${numWord(v.games)} earlier games against ${opp}.`,
				`${cap(opp)} had held ${p.name} to ${v.bestPts} or fewer in every earlier meeting.`,
			],
			"vsOppBreakout",
		);
	}
	return undefined;
};

// ---------------------------------------------------------------- THE SERIES

// What kind of series this has been. A postseason recap's closing paragraph
// had almost nothing to work with - the standings, the season series, the
// venue records and the schedule are all regular-season beats, and every one
// of them sits out the playoffs. The series' own shape is the thing a
// postseason writer reaches for instead: who has held serve, how close the
// games have been, whether tonight broke the pattern.
export const seriesShapeBeat = (
	ctx: BeatContext,
	rng: Rng,
): string | undefined => {
	if (!ctx.game.playoffs) {
		return undefined;
	}
	const prior = ctx.winner.seriesSoFar;
	if (!prior || prior.length < 2) {
		return undefined;
	}
	const W = cap(theNick(ctx.winner));
	const wn = theNick(ctx.winner);
	const ln = theNick(ctx.loser);
	const options: string[] = [];
	const winnerHome = ctx.game.teams[0].tid === ctx.winner.tid;
	// The night the series ended. Where its games were won is ledger work
	// then: "It is the first championship in franchise history. That is two
	// wins on the Grizzlies' floor for the Warriors in the series."
	const s = ctx.game.series;
	const over =
		!!s &&
		typeof s.bestOf === "number" &&
		(ctx.winner.abbrev === s.homeAbbrev ? s.homeWon : s.awayWon) + 1 >
			s.bestOf / 2;

	// Home advantage: every game so far, tonight included, has gone the way of
	// whoever was at home.
	const allHeldServe = prior.every((g) => g.won === g.home) && winnerHome;
	if (over) {
		// Nothing about the venues.
	} else if (allHeldServe) {
		options.push(
			pick(
				rng,
				[
					`Home has decided every game of the series so far.`,
					`Nobody has won on the road in this series yet.`,
					`That is ${numWord(prior.length + 1)} games, and ${numWord(prior.length + 1)} wins for the home team.`,
				],
				"seriesHomeHold",
			),
		);
	} else if (!winnerHome) {
		const roadWins = prior.filter((g) => g.won && !g.home).length + 1;
		const roadLosses = prior.filter((g) => !g.won && !g.home).length;
		options.push(
			roadWins === 1
				? // "Their first win on the Hornets' floor in the series" of the
					// first game there is true of every road team that wins one.
					roadLosses === 0
					? `${W} took the first road game of the series.`
					: pick(
							rng,
							[
								`It was ${poss(wn)} first win on ${poss(ln)} floor in the series.`,
								// "Finally" needs a wait behind it - after ONE road loss it
								// read like relief nobody had earned.
								roadLosses >= 2
									? `${W} finally won one on the road, after ${numWord(roadLosses)} losses there.`
									: `${W} have split the two games on ${poss(ln)} floor.`,
							],
							"seriesFirstRoadWin",
						)
				: pick(
						rng,
						[
							`That is ${numWord(roadWins)} wins on ${poss(ln)} floor for ${wn} in the series.`,
							`${W} have now won ${numWord(roadWins)} in ${poss(ln)} building.`,
							`${W} took another one on ${poss(ln)} floor.`,
						],
						"seriesRoadWin",
					),
		);
	}

	// How close it has been.
	const margins = [...prior.map((g) => Math.abs(g.pts - g.oppPts)), ctx.margin];
	const tight = margins.filter((m) => m <= 5).length;
	if (tight === margins.length && margins.length >= 3) {
		options.push(
			pick(
				rng,
				[
					`No game in the series has been decided by more than five.`,
					`Every game of it has come down to the last minute.`,
					`${cap(spelledNum(margins.length))} games, none of them by more than five points.`,
				],
				"seriesTight",
			),
		);
	} else if (ctx.margin >= 18 && margins.slice(0, -1).every((m) => m <= 8)) {
		options.push(
			pick(
				rng,
				[
					`None of the earlier games had been decided by more than eight.`,
					`After ${numWord(prior.length)} tight games, this one was not close.`,
					`It was the first game of the series not decided late.`,
				],
				"seriesBreak",
			),
		);
	}

	// A team that has been outscored across the series but leads it, or the
	// reverse - the sort of thing a series scoreboard hides.
	const forTotal = prior.reduce((acc, g) => acc + g.pts, 0) + ctx.winner.pts;
	const againstTotal =
		prior.reduce((acc, g) => acc + g.oppPts, 0) + ctx.loser.pts;
	// Only that: the side that leads the series having also scored more is
	// what a series lead usually means, and "Across the series the Heat
	// have outscored the Magic by 40" ran under a sweep.
	const wWins = prior.filter((g) => g.won).length + 1;
	const lWins = prior.length + 1 - wWins;
	const diff = Math.abs(forTotal - againstTotal);
	const pointsToWinner = forTotal > againstTotal;
	const pointsLeaderTrails =
		wWins === lWins || pointsToWinner !== wWins > lWins;
	if (diff >= 15 && margins.length >= 3 && pointsLeaderTrails) {
		const ahead = pointsToWinner ? wn : ln;
		const behind = pointsToWinner ? ln : wn;
		options.push(
			wWins === lWins
				? `The series is even, but ${ahead} have outscored ${behind} by ${diff} in it.`
				: over
					? `${cap(ahead)} outscored ${behind} by ${diff} across the series and still lost it.`
					: `${cap(ahead)} have outscored ${behind} by ${diff} across the series and still trail it.`,
		);
	}

	return options.length > 0 ? pick(rng, options) : undefined;
};

// ---------------------------------------------------------------- THE NIGHT
//
// The day wrap's own beats. A league wrap that lists results tells you what
// happened; these tell you what it meant to the season - who moved in the
// table, where the race stands at the cut line, who is hot and who cannot buy
// a win, the round numbers passed, the season highs set, and what is on
// tomorrow. Same rules as the game beats: pooled phrasings, nothing said
// twice, undefined when the night gives them nothing.

export type DayBeatContext = {
	games: RecapGame[];
	standings?: {
		playoffSpots?: number;
		confs: {
			name: string;
			teams: {
				tid?: number;
				name?: string;
				abbrev: string;
				rank: number;
				won: number;
				lost: number;
				gb: number;
			}[];
		}[];
	};
	// Teams and players the wrap has already given a sentence to.
	saidTids: Set<number>;
	saidPlayers: Set<string>;
};

const realGames = (games: RecapGame[]) => games.filter((g) => !g.allStar);

const sidesOf = (game: RecapGame) => {
	const [home, away] = game.teams;
	const winner = game.winnerTid === home.tid ? home : away;
	const loser = winner === home ? away : home;
	return { winner, loser };
};

// Enough of a sample for a rank to mean anything.
const MIN_GAMES_FOR_RACE = 15;

// The cut line - who is in the playoff picture and who is out of it - is a
// story from the middle of the season on. "Moved into a playoff spot" after
// eighteen games is a line nobody writes.
const MIN_GAMES_FOR_CUT_LINE = 30;

// Who moved in the playoff picture tonight. Only inside it: a climb to
// thirteenth is not news, and neither is a slide between two lottery places.
// "the East" for "Eastern Conference", where a wrap names it four times in
// two sentences; any other conference name is used as it is.
const confShort = (name: string): string => {
	const m = /^(east|west|north|south)(?:ern)? conference$/i.exec(name);
	return m
		? `the ${m[1]![0]!.toUpperCase()}${m[1]!.slice(1).toLowerCase()}`
		: `the ${name}`;
};

export const dayStandingsMovers = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	type Move = { text: string; tid: number; size: number; conf: string };
	const moves: Move[] = [];
	for (const game of realGames(ctx.games)) {
		if (game.playoffs) {
			continue;
		}
		for (const t of game.teams) {
			const st = t.standing;
			if (
				!st ||
				st.rankBefore === undefined ||
				st.rank === st.rankBefore ||
				st.won + st.lost < MIN_GAMES_FOR_RACE ||
				ctx.saidTids.has(t.tid)
			) {
				continue;
			}
			const spots = ctx.standings?.playoffSpots ?? Math.ceil(st.teams / 2);
			const up = st.rank < st.rankBefore;
			const deep = st.won + st.lost >= MIN_GAMES_FOR_CUT_LINE;
			const intoThePicture =
				deep && up && st.rank <= spots && st.rankBefore > spots;
			const outOfIt = deep && !up && st.rank > spots && st.rankBefore <= spots;
			// No commas inside a clause: these are joined into one list, and a
			// clause carrying its own comma runs the list together.
			const conf = confShort(st.conf);
			if (intoThePicture) {
				moves.push({
					tid: t.tid,
					size: 3,
					conf,
					text: `${theNick(t)} moved into a playoff spot in ${conf} at ${ordinal(st.rank)}`,
				});
			} else if (outOfIt) {
				moves.push({
					tid: t.tid,
					size: 3,
					conf,
					text: `${theNick(t)} slid out of the playoff spots in ${conf} to ${ordinal(st.rank)}`,
				});
			} else if (st.rank <= spots && up) {
				moves.push({
					tid: t.tid,
					size: st.rank <= 3 ? 2 : 1,
					conf,
					text: `${theNick(t)} climbed to ${ordinal(st.rank)} in ${conf}`,
				});
			}
		}
	}
	if (moves.length === 0) {
		return undefined;
	}
	moves.sort((a, b) => b.size - a.size);
	const top = moves.slice(0, 3);
	for (const m of top) {
		ctx.saidTids.add(m.tid);
	}
	// Three climbs in one conference say the conference once: "in the West,
	// the Magic climbed to third, the Kings to second, and the Hornets to
	// fourth" - not "in the West" three times down the sentence.
	const oneConf = top.length >= 2 && top.every((m) => m.conf === top[0]!.conf);
	const allClimbs = top.every((m) => m.text.includes(" climbed to "));
	const list =
		oneConf && allClimbs
			? `in ${top[0]!.conf}, ${naturalList(
					top.map((m, i) =>
						i === 0
							? m.text.replace(` in ${m.conf}`, "")
							: m.text
									.replace(" climbed to ", " to ")
									.replace(` in ${m.conf}`, ""),
					),
				)}`
			: // Across conferences the verb is said once too: "the Magic climbed
				// to fifth in the West, the Pistons to seventh in the East" - not
				// "climbed" three times.
				naturalList(
					top.map((m, i) =>
						i > 0 &&
						top[0]!.text.includes(" climbed to ") &&
						m.text.includes(" climbed to ")
							? m.text.replace(" climbed to ", " to ")
							: m.text,
					),
				);
	// Not "In the standings": the conference-picture sentence in the paragraph
	// above owns that opener, and the wrap was running two paragraphs in a row
	// that both began with it.
	return pick(
		rng,
		[
			`${cap(list)}.`,
			`The standings moved with them: ${list}.`,
			`It shuffled the order too - ${list}.`,
			`The night moved the order as well: ${list}.`,
		],
		"dayMovers",
	);
};

// The cut line: who is holding the last playoff place and by how much.
export const dayRaceSentence = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	const standings = ctx.standings;
	const spots = standings?.playoffSpots;
	if (!standings || !spots) {
		return undefined;
	}
	const bits: string[] = [];
	for (const conf of standings.confs) {
		const last = conf.teams.find((t) => t.rank === spots);
		const first = conf.teams.find((t) => t.rank === spots + 1);
		if (!last || !first || last.won + last.lost < MIN_GAMES_FOR_CUT_LINE) {
			continue;
		}
		const gap = Math.round((first.gb - last.gb) * 2) / 2;
		const lastName = last.name ? `the ${last.name}` : last.abbrev;
		const firstName = first.name ? `the ${first.name}` : first.abbrev;
		// "Playoff spot" once; the second conference gets "the last spot".
		const spot = bits.length === 0 ? "the last playoff spot" : "the last spot";
		if (gap <= 0) {
			bits.push(
				`${lastName} and ${firstName} are tied for ${spot} in ${confShort(conf.name)}`,
			);
		} else if (gap <= 3) {
			bits.push(
				`${lastName} hold ${spot} in ${confShort(conf.name)} by ${gbText(gap)} over ${firstName}`,
			);
		}
	}
	if (bits.length === 0) {
		return undefined;
	}
	return pick(
		rng,
		[
			`On the cut line, ${naturalList(bits)}.`,
			`The race for the last places: ${naturalList(bits)}.`,
			`At the bottom of the bracket, ${naturalList(bits)}.`,
			`Down at the cut line, ${naturalList(bits)}.`,
		],
		"dayRace",
	);
};

// The team nobody can beat, and the team that cannot win. The hot side is
// already covered by the wrap's own streak sentence; this is the cold one,
// which had no voice at all.
export const dayColdStreak = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	let worst: { team: RecapTeam; count: number } | undefined;
	for (const game of realGames(ctx.games)) {
		const { loser } = sidesOf(game);
		const s = loser.streak;
		if (
			s &&
			!s.won &&
			s.count >= 6 &&
			!ctx.saidTids.has(loser.tid) &&
			(!worst || s.count > worst.count)
		) {
			worst = { team: loser, count: s.count };
		}
	}
	if (!worst) {
		return undefined;
	}
	ctx.saidTids.add(worst.team.tid);
	const t = theNick(worst.team);
	const T = cap(t);
	return pickByDay(
		ctx.games[0]?.day,
		rng,
		[
			// "The Grizzlies have now lost 6 straight": a count in prose is a
			// word.
			`${T} have now lost ${numWord(worst.count)} straight.`,
			// Not "That is six losses in a row for the Lakers": in a wrap the
			// sentence before is about somebody else's game.
			`${T} have dropped ${numWord(worst.count)} in a row.`,
			`${T} have not won in ${numWord(worst.count)} games.`,
			`The skid reached ${numWord(worst.count)} for ${t}.`,
		],
		"dayCold",
	);
};

// Round numbers passed across the league tonight.
export const dayMilestones = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	type Hit = {
		text: string;
		tail: string;
		name: string;
		who: string;
		weight: number;
	};
	const hits: Hit[] = [];
	for (const game of realGames(ctx.games)) {
		for (const t of game.teams) {
			for (const p of t.players) {
				const m = p.milestone;
				if (!m || ctx.saidPlayers.has(p.name)) {
					continue;
				}
				const word = STAT_WORD[m.stat];
				const tail =
					m.scope === "career"
						? `${fmtNum(m.mark)} career ${word}`
						: `${fmtNum(m.mark)} ${word} for the season`;
				// Not named above, so with his team: "the Bulls' Franz Nance
				// went past 1,000 career rebounds".
				const who = `${poss(theNick(t))} ${p.name}`;
				hits.push({
					name: p.name,
					who,
					tail,
					weight: (m.scope === "career" ? 100 : 0) + m.mark / 100,
					text: `${who} went past ${tail}`,
				});
			}
		}
	}
	if (hits.length === 0) {
		return undefined;
	}
	hits.sort((a, b) => b.weight - a.weight);
	const top = hits.slice(0, 2);
	for (const h of top) {
		ctx.saidPlayers.add(h.name);
	}
	// Two men past the same mark share the clause: "X and Y both went past
	// 500 points for the season", not the same sentence twice.
	const list =
		top.length === 2 && top[0]!.tail === top[1]!.tail
			? `${top[0]!.who} and ${top[1]!.who} both went past ${top[0]!.tail}`
			: naturalList(top.map((h) => h.text));
	return pick(
		rng,
		[
			`${cap(list)}.`,
			`Milestones on the night: ${list}.`,
			`Round numbers fell too - ${list}.`,
			`Somewhere in it all, ${list}.`,
		],
		"dayMilestones",
	);
};

// Season highs set across the league tonight.
export const daySeasonHighs = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	const bits: string[] = [];
	const names: string[] = [];
	for (const game of realGames(ctx.games)) {
		if (game.playoffs) {
			continue;
		}
		const { winner } = sidesOf(game);
		const h = winner.seasonHighs;
		if (
			h?.leaguePts &&
			h.priorGames >= MIN_GAMES_FOR_RACE &&
			!ctx.saidTids.has(winner.tid)
		) {
			ctx.saidTids.add(winner.tid);
			bits.push(
				`${poss(theNick(winner))} ${winner.pts} were the most any team has scored this season`,
			);
		}
		for (const t of game.teams) {
			for (const p of t.players) {
				const e = p.entering;
				if (
					!e ||
					e.gp < 15 ||
					ctx.saidPlayers.has(p.name) ||
					names.length >= 2 ||
					!(p.pts >= 30 && p.pts > e.high.pts && p.pts - e.high.pts >= 3)
				) {
					continue;
				}
				ctx.saidPlayers.add(p.name);
				// Nothing above has named him, so whose man: "Marcus Vaughn set
				// a season high with 32 points" closed a wrap that had not
				// mentioned the Thunder's game.
				names.push(
					`${poss(theNick(t))} ${p.name} set a season high with ${plural(p.pts, "point")}`,
				);
			}
		}
	}
	const all = [...bits, ...names];
	if (all.length === 0) {
		return undefined;
	}
	// "Season bests on the night:" introducing one name is a list of one.
	if (all.length === 1) {
		return `${cap(all[0]!)}.`;
	}
	return pick(
		rng,
		[
			`${cap(naturalList(all))}.`,
			`Season bests on the night: ${naturalList(all)}.`,
			`Season highs fell too - ${naturalList(all)}.`,
		],
		"dayHighs",
	);
};

// What is on the next day of the schedule, from the teams that played tonight.
// Said as "next on the schedule", never "tomorrow" - see NO CALENDAR. The pick is the
// matchup between the two best records, because that is the one a reader
// would circle.
export const dayNextSlate = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	type Fixture = { home: RecapTeam; awayName: string; weight: number };
	// (Not a college night's: a hundred games follow it, not these schools'.)
	if (ctx.games.some((game) => game.college)) {
		return undefined;
	}
	const fixtures: Fixture[] = [];
	for (const game of realGames(ctx.games)) {
		if (game.playoffs) {
			continue;
		}
		for (const t of game.teams) {
			const n = t.nextGame;
			if (!n || n.daysAway !== 1 || !n.home || !n.oppName) {
				continue;
			}
			const rec = t.record;
			const wpct =
				rec && rec.won + rec.lost > 0 ? rec.won / (rec.won + rec.lost) : 0;
			fixtures.push({ home: t, awayName: n.oppName, weight: wpct });
		}
	}
	if (fixtures.length === 0) {
		return undefined;
	}
	fixtures.sort((a, b) => b.weight - a.weight);
	const best = fixtures[0]!;
	const rest = fixtures.length - 1;
	const matchup = `the ${best.awayName} at ${theNick(best.home)}`;
	// A second game is named, not counted: "and one other game" told the
	// reader there was something and not what.
	const second = fixtures[1];
	const tail =
		rest === 1 && second
			? ` and the ${second.awayName} at ${theNick(second.home)}`
			: rest > 0
				? ` and ${numWord(rest)} other games`
				: "";
	return pickByDay(
		ctx.games[0]?.day,
		rng,
		[
			`Next on the schedule: ${matchup}${tail}.`,
			`Up next: ${matchup}${tail}.`,
			`Coming up: ${matchup}${tail}.`,
		],
		"dayNextSlate",
	);
};

// ---------------------------------------------------------------- THE BRACKET

// The postseason day wrap's closing context: who plays for their season
// next. The wrap tells each series' state on its result ("...to even the
// series 2-2", "...to force a Game 7"); this is what those set up, and only
// that - "the Bucks and the Heat are tied 2-2" a paragraph after "to even the
// series 2-2" was the same fact twice.
export const dayBracketWatch = (
	ctx: DayBeatContext,
	rng: Rng,
): string | undefined => {
	type Watch = { text: string; weight: number };
	const out: Watch[] = [];
	for (const game of ctx.games) {
		const s = game.series;
		if (!s || typeof s.bestOf !== "number" || s.bestOf <= 1) {
			continue;
		}
		const { winner, loser } = sidesOf(game);
		if (ctx.saidTids.has(winner.tid) && ctx.saidTids.has(loser.tid)) {
			continue;
		}
		const winnerIsHome = winner.abbrev === s.homeAbbrev;
		const wAfter = (winnerIsHome ? s.homeWon : s.awayWon) + 1;
		const lAfter = winnerIsHome ? s.awayWon : s.homeWon;
		const need = Math.floor(s.bestOf / 2) + 1;
		const nextGame = wAfter + lAfter + 1;
		if (wAfter >= need) {
			continue; // the series is over; the wrap has it as a result
		}
		if (wAfter === need - 1 && lAfter < need - 1) {
			out.push({
				weight: 3,
				text: `${theNick(loser)} face elimination in Game ${nextGame}`,
			});
		}
		ctx.saidTids.add(winner.tid);
		ctx.saidTids.add(loser.tid);
	}
	if (out.length === 0) {
		return undefined;
	}
	out.sort((a, b) => b.weight - a.weight);
	// Three series on the brink on the same night is normal, and spelling it
	// out gave "the Clippers face elimination in Game 6, the Timberwolves face
	// elimination in Game 6, and the Heat face elimination in Game 6". Clauses
	// that end the same way are collapsed onto one tail.
	const chosen = out.slice(0, 3);
	const byTail = new Map<string, string[]>();
	for (const item of chosen) {
		const m =
			/ (face elimination in Game \d+|go to a decider in Game \d+)$/.exec(
				item.text,
			);
		const tail = m ? m[1]! : "";
		const subject = m ? item.text.slice(0, m.index) : item.text;
		byTail.set(tail, [...(byTail.get(tail) ?? []), subject]);
	}
	const clauses: string[] = [];
	for (const [tail, subjects] of byTail) {
		if (!tail) {
			clauses.push(...subjects);
		} else if (subjects.length === 1) {
			clauses.push(`${subjects[0]} ${tail}`);
		} else {
			clauses.push(
				`${naturalList(subjects)} ${subjects.length === 2 ? "both" : "all"} ${tail}`,
			);
		}
	}
	const list = naturalList(clauses);
	return pick(
		rng,
		[
			`Looking ahead, ${list}.`,
			`What it sets up: ${list}.`,
			`Next time out, ${list}.`,
			`The bracket now: ${list}.`,
		],
		"dayBracket",
	);
};
