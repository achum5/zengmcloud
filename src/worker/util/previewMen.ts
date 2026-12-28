import type { PreviewGame, PreviewMan, PreviewSide } from "./gamePreviews.ts";
import {
	avg,
	BIG_SCORER,
	count,
	ENOUGH_GAMES,
	gamesOf,
	SETTLED_GAMES,
	whenOf,
	type Storyline,
	type Words,
} from "./previewWords.ts";
import { cap, injuryPhrase, numWord, ordinal } from "./recapText.ts";

// THE PLAYERS' STORYLINES in a game to come (previewStorylines.ts): two stars
// across from each other, a man back at his old club or from a long time out,
// a milestone in reach, a hot hand or a cold one, and who won't be there.

const MARK_NAMES = {
	pts: "points",
	reb: "rebounds",
	ast: "assists",
	tp: "threes",
} as const;

export const menStorylines = (
	game: PreviewGame,
	{ college, city, inCity, league, nm, the, v, vs, at, last }: Words,
	{
		enough,
		playoffs,
		underWay,
	}: { enough: boolean; playoffs: boolean; underWay: boolean },
): Storyline[] => {
	const { home, away } = game;
	const out: Storyline[] = [];
	const add = (s: Storyline) => {
		out.push(s);
	};
	const sides = [
		[away, home],
		[home, away],
	] as const;
	const meetings = game.meetings ?? [];
	const p = (m: { pid: number }) => `{p${m.pid}}`;

	const [h, a] = [home.man, away.man];
	// (In a series, how they're doing in it says more.)
	if (
		enough &&
		h &&
		a &&
		h.pts >= BIG_SCORER &&
		a.pts >= BIG_SCORER &&
		!(playoffs && meetings.length > 0)
	) {
		const [hi, lo] = a.pts > h.pts ? [a, h] : [h, a];
		const oneTwo = hi.ptsRank === 1 && lo.ptsRank === 2;
		const topFive = (h.ptsRank ?? 99) <= 5 && (a.ptsRank ?? 99) <= 5;
		add({
			kind: "duel",
			topic: "stars",
			uses: [`man${h.pid}`, `man${a.pid}`],
			weight:
				(oneTwo ? 40 : topFive ? 26 : 17) +
				(h.pts + a.pts - 2 * BIG_SCORER) * 0.8,
			side: hi === a ? away : home,
			keeps: true,
			heads: [
				oneTwo
					? `${cap(league)}'s top two scorers meet: ${last(a)} against ${last(h)}`
					: `${last(a)}, at ${avg(a.pts)} a game, meets ${last(h)}, at ${avg(h.pts)}`,
				`Star power${inCity}: ${last(a)} against ${last(h)}`,
				`${last(a)}, ${last(h)} go head to head as ${nm(away)} ${v("visit")} ${nm(home)}`,
			],
			opens: [
				...(oneTwo
					? [
							`Nobody in the ${league} scores more than ${p(hi)} at ${avg(hi.pts)} points a game. The only one close is ${p(lo)}, at ${avg(lo.pts)}, and he is on the other side of this one.`,
							`The scoring race runs through this game. ${p(hi)} leads the ${league} at ${avg(hi.pts)} points a night and ${p(lo)} is right behind at ${avg(lo.pts)}.`,
						]
					: topFive
						? [
								`Two of the ${league}'s top five scorers share the floor. ${p(hi)} averages ${avg(hi.pts)} for {${at(hi === a ? away : home)}}, ${p(lo)} ${avg(lo.pts)} for {${at(lo === a ? away : home)}}.`,
								`${p(a)} against ${p(h)} is reason enough to watch. They are ${ordinal(a.ptsRank!)} and ${ordinal(h.ptsRank!)} in the ${league} in scoring.`,
							]
						: [
								`Start with the two names at the top. ${p(a)} averages ${avg(a.pts)} points for {a}, and ${p(h)} ${avg(h.pts)} for {h}.`,
								`Both teams know where the points are coming from: ${p(a)} at ${avg(a.pts)} a game on one side, ${p(h)} at ${avg(h.pts)} on the other.`,
							]),
			],
			says: [
				oneTwo
					? `it matches the ${league}'s top two scorers, ${p(hi)} and ${p(lo)}`
					: topFive
						? `it matches two of the ${league}'s top five scorers in ${p(a)} and ${p(h)}`
						: `${p(a)} (${avg(a.pts)}) and ${p(h)} (${avg(h.pts)}) both average more than ${Math.floor(Math.min(h.pts, a.pts))} points`,
			],
		});
	}
	const rookies = [away, home].map((t) =>
		(t.men ?? []).find((m) => m.rookiePick !== undefined && m.rookiePick <= 5),
	);
	if (!playoffs && rookies[0] && rookies[1]) {
		const [ra, rh] = [rookies[0], rookies[1]];
		const [hi, lo] = ra.rookiePick! < rh.rookiePick! ? [ra, rh] : [rh, ra];
		const first = meetings.length === 0;
		const started = gamesOf(home) > 2 && gamesOf(away) > 2 && hi.pts > 0;
		add({
			kind: "rookies",
			topic: "stars",
			uses: [`man${hi.pid}`, `man${lo.pid}`],
			weight:
				(hi.rookiePick === 1 && lo.rookiePick === 2 ? 32 : 17) -
				(first ? 0 : 12) +
				Math.min(6, (hi.pts + lo.pts) / 8),
			side: hi === ra ? away : home,
			man: hi,
			keeps: true,
			heads: [
				`No. ${hi.rookiePick} pick ${last(hi)} meets No. ${lo.rookiePick} pick ${last(lo)}`,
				`Prized rookies ${last(ra)}, ${last(rh)} meet${inCity}`,
			],
			opens: [
				`${p(hi)} went No. ${hi.rookiePick} in the last draft and ${p(lo)} went No. ${lo.rookiePick}. ${first ? "This is the first time they have been on the same floor as pros." : "They get another look at each other here."}`,
				...(started
					? [
							`${lo.rookiePick === 2 ? "The first two" : `Two of the first ${numWord(lo.rookiePick!)}`} picks in the last draft meet here. ${p(hi)}, who went No. ${hi.rookiePick}, averages ${avg(hi.pts)} points; ${p(lo)}, No. ${lo.rookiePick}, averages ${avg(lo.pts)}.`,
						]
					: []),
			],
			says: [
				`it matches No. ${hi.rookiePick} pick ${p(hi)} and No. ${lo.rookiePick} pick ${p(lo)}`,
			],
		});
	}

	for (const [t, opp] of sides) {
		const isStar = (m: PreviewMan) => m.pid === t.man?.pid;
		const beaten = t.prev?.opp ? the(t.prev.opp) : undefined;
		const when = (t.prev && whenOf(t.prev)) ?? "last time out";
		const wonLast = t.prev && t.prev.pts > t.prev.oppPts;
		for (const m of t.men ?? (t.man ? [t.man] : [])) {
			const n = last(m);
			const own = { side: t, man: m, topic: `man${m.pid}` };
			const level = m.level ?? m.pts;
			// Back where he used to play, or new here.
			if (m.former && level >= 10) {
				const traded = m.former.via === "trade";
				const since = traded ? "the trade" : "leaving";
				add({
					...own,
					kind: "former",
					weight: 16 + Math.min(18, level * 0.7),
					keeps: true,
					heads: [
						t === away
							? `${n} goes back to face ${opp.name}, his old team`
							: `${n} sees his old team as ${nm(t)} ${v("host")} ${nm(opp)}`,
						`${n} meets old teammates when ${nm(t)} ${v("play")} ${nm(opp)}`,
						`${n} faces ${opp.name} for first time since ${traded ? "trade" : "leaving"}`,
					],
					opens: [
						...(t === away && !game.neutral
							? [
									`{m} knows his way around this building. He is back in it for the first time since ${since}, on the visitors' side with {t}.`,
								]
							: [
									`Some of the faces on the visitors' bench will be familiar to {m}. He has not played {o} since ${since}.`,
								]),
						`{m} used to be on {o's} side of this. He gets {othem} for the first time since ${traded ? "the trade that sent him to {t}" : "leaving"}.`,
					],
					says: [
						`{m} plays his old team for the first time since ${traded ? "being traded" : "leaving"}`,
					],
				});
			}
			if (m.debut && m.debut.pts >= 10) {
				const from = m.debut.from
					? ` for ${the(m.debut.from)}${m.debut.midSeason ? " before the move" : " last season"}`
					: "";
				add({
					...own,
					kind: "debut",
					uses: ["debut"],
					weight: 18 + Math.min(18, m.debut.pts * 0.7),
					good: true,
					heads: [
						`${n} in line for ${t.name} debut ${vs(t)}`,
						`${nm(t)} set to unveil ${n} ${vs(t)}`,
						`New-look ${nm(t)} ${v("get")} first look at ${n}`,
					],
					opens: [
						`The new man should be in uniform for {t}. {m} averaged ${avg(m.debut.pts)} points${from}.`,
						`{t} {t:get} {their} first look at {m} in a real game. He averaged ${avg(m.debut.pts)} points${from}.`,
						`{m} has a new uniform and a first game to play in it. He averaged ${avg(m.debut.pts)} points${from}, and {t} will take the same.`,
					],
					says: [`{m} is in line to make his debut for {t}`],
				});
			}
			if (m.back && level >= 12) {
				const { games, won, lost } = m.back;
				const without =
					won !== undefined && lost !== undefined && won + lost >= 3
						? { won, lost }
						: undefined;
				add({
					...own,
					kind: "back",
					weight: 10 + Math.min(16, level * 0.5) + Math.min(8, games / 3),
					good: true,
					heads: [
						`${n} due back for ${nm(t)} ${vs(t)}`,
						`${nm(t)} ${v("expect")} ${n} back after ${numWord(games)} games out`,
					],
					opens: [
						...(without
							? [
									without.won < without.lost
										? `{t} went ${without.won}-${without.lost} without {m}. The wait should be over {tonight}.`
										: `{t} managed fine without {m}, going ${without.won}-${without.lost}. Now {they} {t:get} him back.`,
								]
							: []),
						`{m} has missed ${numWord(games)} games. He is due back {tonight}, and {t} {t:get} ${avg(level)} points a night back with him.`,
					],
					says: [`{t} {t:get} {m} back after ${numWord(games)} games out`],
				});
			}
			if (m.mark) {
				const { stat, at: mark, need } = m.mark;
				const name = MARK_NAMES[stat];
				const one = need === 1 ? name.slice(0, -1) : name;
				const few = need < 10 ? numWord(need) : need;
				const round = mark.toLocaleString("en-US");
				const big =
					stat === "pts"
						? mark / 1000
						: stat === "tp"
							? mark / 160
							: mark / 500;
				add({
					...own,
					kind: "mark",
					weight: 6 + Math.min(34, big * 1.6),
					good: true,
					heads: [
						`${n} ${few} ${one} shy of ${round} going into game ${vs(t)}`,
						`${n} closes in on ${round} career ${name}`,
					],
					opens: [
						`An ordinary night gets {m} to ${round} career ${name}. He needs ${few} and averages ${avg(m[stat] ?? 0)}.`,
						`{m} needs ${few} more ${one} for ${round} in his career, and he usually gets about ${numWord(Math.round(m[stat] ?? 0))} a night.`,
					],
					says: [`{m} needs ${few} ${one} for ${round} in his career`],
				});
			}
			if (playoffs || gamesOf(t) < 1) {
				continue;
			}
			// What he's been doing lately.
			const lg = m.lastGame;
			const early = gamesOf(t) < 3;
			if (lg && lg.pts >= 40) {
				add({
					...own,
					kind: "bigNight",
					uses: [`lastGame:${at(t)}`],
					weight: 14 + (lg.pts - 40) * 0.9,
					good: true,
					heads: [
						`What does ${n} do for an encore after ${lg.pts}?`,
						`${n} follows up ${lg.pts}-point night ${vs(t)}`,
						`Coming off ${lg.pts} points, ${n} leads ${nm(t)} ${t === away ? "into" : "against"} ${t === away ? (city ?? nm(opp)) : nm(opp)}`,
					],
					opens: [
						`{m} scored ${lg.pts} ${when}${beaten ? ` ${wonLast ? "to beat" : "in a loss to"} ${beaten}` : ""}. {o} {o:get} to see what he has left.`,
						`It is hard to know what to expect from {m} after what he did ${when}. He had ${lg.pts} points${beaten ? ` against ${beaten}` : ""}${wonLast === false ? " and {t} lost anyway" : ""}.`,
					],
					says: [
						`{m} scored ${lg.pts}${beaten ? ` against ${beaten}` : ""} ${when}`,
					],
				});
			} else if (lg && lg.pts >= 10 && lg.reb >= 10 && lg.ast >= 10) {
				add({
					...own,
					kind: "tripleDouble",
					uses: [`lastGame:${at(t)}`],
					weight: isStar(m) ? 11 : 13,
					good: true,
					heads: [
						`Fresh off a triple-double, ${n} faces ${nm(opp)}`,
						`${n} did it all last time out. ${nm(opp)} ${v("are")} next`,
					],
					opens: [
						`{m} did a little of everything ${when}: ${lg.pts} points, ${lg.reb} rebounds and ${lg.ast} assists${beaten ? ` in a ${wonLast ? "win over" : "loss to"} ${beaten}` : ""}.`,
						`{m} brings a triple-double with him. He had ${lg.pts} points, ${lg.reb} rebounds and ${lg.ast} assists${beaten ? ` against ${beaten}` : ""} ${when}.`,
					],
					says: [
						`{m} is coming off a triple-double${beaten ? ` against ${beaten}` : ""}`,
					],
				});
			}
			if (early) {
				continue;
			}
			if ((m.thirties ?? 0) >= 3) {
				const straight = numWord(m.thirties!);
				add({
					...own,
					kind: "thirties",
					weight: 15 + m.thirties! * 3,
					good: true,
					heads: [
						`${n} goes for ${ordinal(m.thirties! + 1)} straight 30-point game ${vs(t)}`,
						`${n} is on a tear, and ${nm(opp)} ${v("are")} next`,
					],
					opens: [
						`{m} has scored 30 or more in ${straight} straight games, and {o} {o:are} the next to try to slow him down.`,
						`{m} has gone for at least 30 in ${straight} games running. {o} would like to be where it stops.`,
					],
					says: [`{m} has scored 30 or more in ${straight} straight games`],
				});
			} else if (
				gamesOf(t) >= SETTLED_GAMES &&
				m.last5 !== undefined &&
				m.last5 >= 24 &&
				m.last5 - m.pts >= 4.5
			) {
				add({
					...own,
					kind: "heating",
					weight: 9 + (m.last5 - m.pts) * 1.3 + (m.last5 - 24) * 0.4,
					good: true,
					heads: [
						`${nm(opp)} ${v("catch")} ${n} at a bad time`,
						`Red-hot ${n} leads ${nm(t)} ${vs(t)}`,
						`${n} is heating up as ${nm(t)} ${v(t === away ? "visit" : "host")} ${nm(opp)}`,
					],
					opens: [
						`{m} has been a bigger problem than usual lately. He is averaging ${avg(m.last5)} points over his last five games, well above his ${avg(m.pts)} for the season.`,
						`This is not a good time to run into {m}. He has averaged ${avg(m.last5)} points in his last five games.`,
						`{m} was already averaging ${avg(m.pts)} points a game. Over his last five it is ${avg(m.last5)}, and {o} {o:get} him next.`,
						`{o} {o:draw} {m} at the wrong moment. He is putting up ${avg(m.last5)} points a night over his last five games.`,
					],
					says: [
						`{m} has averaged ${avg(m.last5)} points over his last five games`,
					],
				});
			} else if (
				gamesOf(t) >= SETTLED_GAMES &&
				m.last5 !== undefined &&
				m.pts >= 20 &&
				m.pts - m.last5 >= 6
			) {
				add({
					...own,
					kind: "slump",
					weight: 6 + (m.pts - m.last5) * 0.8,
					good: false,
					heads: [
						`${nm(t)} ${v("wait")} on ${n} to find his shot`,
						`${n} tries to break out of slump ${vs(t)}`,
					],
					opens: [
						`{m} averages ${avg(m.pts)} points a game, just not lately. Over his last five it is ${avg(m.last5)}.`,
						`Points have been harder to come by for {m}, down to ${avg(m.last5)} a game over his last five.`,
					],
					says: [
						`{m} is down to ${avg(m.last5)} points a game over his last five`,
					],
				});
			} else if ((m.doubles ?? 0) >= 8) {
				add({
					...own,
					kind: "doubles",
					weight: 6 + m.doubles! * 0.4,
					good: true,
					heads: [
						`${n} takes streak of ${m.doubles} double-doubles into game ${vs(t)}`,
					],
					opens: [
						`{m} has made double-doubles a habit. He has ${numWord(m.doubles!)} in a row.`,
					],
					says: [`{m} has ${numWord(m.doubles!)} double-doubles in a row`],
				});
			}
			if (gamesOf(t) >= SETTLED_GAMES) {
				const stat = (
					[
						["pts", m.ptsRank],
						["reb", m.rebRank],
						["ast", m.astRank],
					] as const
				).find(([, rank]) => rank === 1)?.[0];
				if (stat) {
					const word = { pts: "scorer", reb: "rebounder", ast: "passer" }[stat];
					const unit = { pts: "points", reb: "rebounds", ast: "assists" }[stat];
					const does = {
						pts: "scores more",
						reb: "grabs more rebounds",
						ast: "hands out more assists",
					}[stat];
					add({
						...own,
						kind: `lead-${stat}`,
						weight: stat === "pts" ? 15 : 8,
						good: true,
						keeps: true,
						heads: [
							`${nm(opp)} ${v("get")} a turn against ${n}, ${league}'s top ${word}`,
							`${n}, ${league}'s leading ${word}, ${t === away ? `comes to ${city ?? nm(opp)}` : `awaits ${nm(opp)}`}`,
						],
						opens: [
							`Nobody in the ${league} ${does} than {m}, who averages ${avg(m[stat])} a game. {o} {o:are} the next to deal with him.`,
							`{m} leads the ${league} with ${avg(m[stat])} ${unit} a game. That makes him the first thing {o} {o:have} to solve.`,
						],
						says: [`{m} leads the ${league} at ${avg(m[stat])} ${unit} a game`],
					});
				}
			}
			if (
				gamesOf(t) >= SETTLED_GAMES &&
				m.pts >= BIG_SCORER &&
				m.ptsRank !== undefined &&
				m.ptsRank >= 2 &&
				m.ptsRank <= 5
			) {
				add({
					...own,
					kind: "topScorer",
					weight: 7 + (m.pts - BIG_SCORER) * 0.7,
					good: true,
					keeps: true,
					heads: [
						`${nm(opp)} ${v("try")} to contain ${n}, averaging ${avg(m.pts)}`,
						`${n} and ${avg(m.pts)} points a game ${t === away ? `come to ${city ?? nm(opp)}` : `await ${nm(opp)}`}`,
						`High-scoring ${n} leads ${nm(t)} ${vs(t)}`,
					],
					opens: [
						`Any plan for beating {t} starts with {m}. Only ${m.ptsRank === 2 ? "one player scores" : `${numWord(m.ptsRank - 1)} players score`} more than his ${avg(m.pts)} points a game.`,
						`{o} {o:have} a decision to make about {m}, who is ${ordinal(m.ptsRank)} in the ${league} at ${avg(m.pts)} points a game.`,
					],
					says: [
						`{m} is ${ordinal(m.ptsRank)} in the ${league} in scoring at ${avg(m.pts)} a game`,
					],
				});
			}
			if (m.mvp) {
				add({
					...own,
					kind: "mvp",
					weight: 9 + (gamesOf(t) < ENOUGH_GAMES ? 5 : 0),
					good: true,
					keeps: true,
					heads: [
						t === away
							? `Reigning MVP ${n} comes to ${city ?? nm(opp)} with ${nm(t)}`
							: `Reigning MVP ${n}, ${nm(t)} host ${nm(opp)}`,
					],
					opens: [
						`{m} was the best player in the ${league} last season, and he has the MVP trophy to show for it. {o} {o:get} him {tonight}.`,
						`The MVP is on the floor for this one. {m} won it last season, and {t} {t:go} where he takes {them}.`,
					],
					says: [`{m} is the reigning MVP`],
				});
			}
			if (
				m.versus &&
				m.versus.games >= 2 &&
				m.versus.avg >= 28 &&
				m.versus.avg - m.pts >= 4
			) {
				add({
					...own,
					kind: "versus",
					weight: 9 + (m.versus.avg - m.pts) * 0.8,
					good: true,
					keeps: true,
					heads: [
						`${n} has owned ${nm(opp)}: ${avg(m.versus.avg)} a game this season`,
						`${nm(opp)} still searching for an answer to ${n}`,
					],
					opens: [
						`{o} {o:have} not found a way to guard {m}. He is averaging ${avg(m.versus.avg)} points in ${count(m.versus.games, "game")} against {othem} this season.`,
						`{m} saves some of his best for {o}. He averages ${avg(m.versus.avg)} points against {othem}, up from ${avg(m.pts)} against everyone.`,
					],
					says: [
						`{m} is averaging ${avg(m.versus.avg)} points against {o} this season`,
					],
				});
			}
		}
		// The man who won't be there.
		const missing = t.out?.[0];
		if (missing && missing.pts >= 15) {
			const n = last(missing);
			const who = p(missing);
			add({
				kind: "missing",
				topic: "health",
				uses: [`man${missing.pid}`],
				weight:
					4 +
					(missing.pts - 15) * 0.9 +
					(missing.fresh ? 9 : 0) +
					(playoffs ? 12 : 0),
				side: t,
				good: false,
				heads: playoffs
					? []
					: missing.fresh
						? [
								`${nm(t)} ${v("begin")} life without ${n} ${vs(t)}`,
								...(t.man
									? [
											`Down ${n}, ${nm(t)} ${v("turn")} to ${last(t.man)} ${vs(t)}`,
										]
									: []),
							]
						: [
								`Short-handed ${nm(t)} ${v("carry")} on without ${n} ${vs(t)}`,
								`${nm(t)} still without ${n} ${vs(t)}`,
							],
				opens: missing.fresh
					? [
							`{t} lost ${avg(missing.pts)} points a game when ${who} went down with ${injuryPhrase(missing.type)}. This is the first night without him.`,
							`${who} is out with ${injuryPhrase(missing.type)}, and {t} {t:have} to find ${avg(missing.pts)} points a game somewhere else, starting {tonight}.`,
						]
					: [
							`{t} {t:are} still getting by without ${who}, who averages ${avg(missing.pts)} points and is out with ${injuryPhrase(missing.type)}.`,
							`The injury report still has ${who} on it, and that takes ${avg(missing.pts)} points a game away from {t}.`,
						],
				says: [
					`{t} {t:are} without ${who}, who averages ${avg(missing.pts)} points`,
					`{t} {t:are} missing ${who} and his ${avg(missing.pts)} points a game`,
				],
			});
		}
		// The load, shared or not.
		if (!playoffs && gamesOf(t) >= SETTLED_GAMES) {
			const scorers = (t.men ?? []).filter((m) => m.pts >= 18);
			if (scorers.length >= 3) {
				add({
					kind: "trio",
					topic: `scorers:${at(t)}`,
					weight: 6,
					side: t,
					good: true,
					keeps: true,
					heads: [],
					says: [
						`{t} {t:have} ${numWord(scorers.length)} men averaging at least 18 points`,
					],
				});
			}
		}
	}

	if (playoffs) {
		const inSeries = [away, home].map((t) => bestInSeries(t));
		if (meetings.length >= 2 && inSeries[0] && inSeries[1]) {
			const [sa, sh] = [inSeries[0], inSeries[1]];
			const [hi, lo] = sa.inSeries! > sh.inSeries! ? [sa, sh] : [sh, sa];
			const gap = hi.inSeries! - lo.inSeries!;
			add({
				kind: "seriesMen",
				topic: "seriesMen",
				uses: [`man${sa.pid}`, `man${sh.pid}`],
				weight: 18,
				heads: [],
				says: [
					gap >= 8
						? `${p(hi)} leads everybody in the series at ${avg(hi.inSeries!)} points a game`
						: `${p(hi)} is averaging ${avg(hi.inSeries!)} points for {${hi === sh ? "h" : "a"}} in the series and ${p(lo)} ${avg(lo.inSeries!)} for {${lo === sh ? "h" : "a"}}`,
				],
			});
		}
		const close = meetings.filter((m) => Math.abs(m.home - m.away) <= 5).length;
		if (meetings.length >= 3 && close >= 3) {
			add({
				kind: "seriesClose",
				topic: "seriesClose",
				weight: 14,
				heads: [],
				says: [
					`${close === meetings.length ? "all" : `${numWord(close)} of the`} ${numWord(meetings.length)} games have been decided by five points or fewer`,
				],
			});
		}
		const met = game.regularSeries;
		if (!underWay && met && met.home + met.away > 0) {
			const [most, few, t] =
				met.home >= met.away
					? [met.home, met.away, home]
					: [met.away, met.home, away];
			add({
				kind: "regularSeries",
				topic: "regularSeries",
				weight: 12,
				heads: [],
				side: t,
				...(most === few ? {} : { good: true }),
				says: [
					most === few
						? `the two teams split their ${numWord(most + few)} regular-season games`
						: few === 0 && most === 1
							? "{t} won the only regular-season meeting"
							: few === 0
								? `{t} won ${most === 2 ? "both" : `all ${numWord(most)}`} regular-season meetings`
								: `{t} won ${numWord(most)} of ${numWord(most + few)} in the regular season`,
				],
			});
		}
	}
	return out;
};

const bestInSeries = (t: PreviewSide) =>
	(t.men ?? [])
		.filter((m) => m.inSeries !== undefined)
		.reduce<PreviewMan | undefined>(
			(best, m) => (m.inSeries! > (best?.inSeries ?? 0) ? m : best),
			undefined,
		);
