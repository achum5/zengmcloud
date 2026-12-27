import type { PreviewGame, PreviewSide } from "./gamePreviews.ts";
import {
	scoreOf,
	wordsOf,
	type Opening,
	type Storyline,
} from "./previewWords.ts";
import { cap, numWord, poss } from "./recapText.ts";

// A PLAYOFF GAME'S STORYLINE IS ITS SERIES: where it stands, how it got there
// and what tonight can do to it. (Their season's other storylines,
// previewStorylines.ts, go under it.)

const roundName = (game: PreviewGame): string | undefined => {
	const { round, numRounds } = game;
	if (game.finals) {
		return "the finals";
	}
	if (round === undefined || numRounds === undefined) {
		return undefined;
	}
	return round === numRounds - 1
		? "the conference finals"
		: round === numRounds - 2
			? "the second round"
			: undefined;
};

export const seriesStoryline = (game: PreviewGame): Storyline | undefined => {
	const { home, away, toWin } = game;
	if (
		toWin === undefined ||
		home.series === undefined ||
		away.series === undefined
	) {
		return undefined;
	}
	const { v, city, at: k } = wordsOf(game);
	const at = game.neutral
		? `${away.name} against ${home.name}`
		: `${away.name} at ${home.name}`;
	const next = roundName({
		...game,
		round: game.round === undefined ? undefined : game.round + 1,
		finals: game.round !== undefined && game.round + 1 === game.numRounds,
	});
	const base = { kind: "series", topic: "series" };
	if (toWin <= 1) {
		const p = game.playIn;
		if (p) {
			const seed = p.seed ? `No. ${p.seed} seed` : "playoff spot";
			return p.kind === "first"
				? {
						...base,
						weight: 74,
						heads: [
							`${at}, with the ${seed} going to the winner`,
							`Win and in: ${away.name}, ${home.name} play for ${seed}`,
						],
						opens: [
							`The winner is the ${seed} and gets to exhale. The loser has to do this again, with the season riding on it.`,
							`{h} and {a} each have two chances to make the playoffs, and the first one comes with the ${seed}.`,
						],
					}
				: p.kind === "second"
					? {
							...base,
							weight: 78,
							heads: [
								`${at}, loser goes home`,
								`Lose and out: ${away.name}, ${home.name} fight to extend season`,
							],
							opens: [
								`One of these seasons ends {tonight}. The winner plays once more, for the last playoff spot.`,
								`{h} or {a}, somebody is done after this. The other gets one more game to reach the playoffs.`,
							],
						}
					: {
							...base,
							weight: 88,
							heads: [
								`${at}, for the last playoff spot`,
								`One spot left, and ${away.name}, ${home.name} both want it`,
							],
							opens: [
								`It has come down to one game. The winner of {h} and {a} is in the playoffs and the loser's season is over.`,
								`There is one place left in the playoffs. {h} and {a} have {tonight} to decide who gets it.`,
							],
						};
		}
		return {
			...base,
			weight: 90,
			heads: game.finals
				? [`${at}, one game for the title`]
				: [`${at}, winner moves on`],
			opens: game.finals
				? [
						`There is one game left and a title for whoever wins it.`,
						`{h} and {a} are the last two standing, and one game settles it.`,
					]
				: [
						`One game, and one of them goes home.`,
						`There are no second chances here. The winner of {h} and {a} moves on.`,
					],
		};
	}
	const number = home.series + away.series + 1;
	const [lead, trail] =
		home.series >= away.series ? [home, away] : [away, home];
	const [hi, lo] = [lead.series!, trail.series!];
	const so = game.meetings ?? [];
	const lastOne = so.at(-1);
	const winnerOf = (m: { home: number; away: number }) =>
		m.home > m.away ? home : away;
	const lastWinner = lastOne ? winnerOf(lastOne) : undefined;
	// How the last one went.
	const star =
		lastOne?.star && lastOne.star.pts >= 28 ? lastOne.star : undefined;
	const w = lastWinner ? `{${k(lastWinner)}}` : "";
	const lastSays = lastOne
		? `${w} won Game ${number - 1} ${scoreOf(lastOne.home, lastOne.away)}${lastOne.ot ? " in overtime" : ""}${
				star
					? star.tid === lastWinner!.tid
						? ` behind ${star.pts} points from {p${star.pid}}`
						: ` in spite of ${star.pts} points from {p${star.pid}}`
					: ""
			}`
		: undefined;
	const lastUses = star ? [`man${star.pid}`] : [];
	// Straight wins, ending with the last game.
	let run = 0;
	for (const m of so.toReversed()) {
		if (winnerOf(m) !== lastWinner) {
			break;
		}
		run += 1;
	}
	const homeOnly =
		!game.neutral && so.length >= 3 && so.every((m) => m.homeWon);
	const upset =
		lead.seed !== undefined &&
		trail.seed !== undefined &&
		lead.seed - trail.seed >= 3;
	const title = game.finals;
	const drought = (t: PreviewSide) =>
		t.titleDrought && t.titleDrought.years >= 8
			? t.titleDrought.since
				? `{${k(t)}} {${k(t)}:have} not won a title in ${t.titleDrought.years} years`
				: `{${k(t)}} {${k(t)}:have} gone at least ${t.titleDrought.years} seasons without a title`
			: undefined;
	// A sentence after another, with what it tells.
	const then = (
		s: string,
		more: string | undefined,
		uses: string[] = [],
	): Opening => (more ? { s: `${s} ${cap(more)}.`, uses } : { s });
	const [T, O] = [`{${k(lead)}}`, `{${k(trail)}}`];
	const vT = (verb: string) => `{${k(lead)}:${verb}}`;
	const vO = (verb: string) => `{${k(trail)}:${verb}}`;
	const place = game.neutral ? "" : city ? ` in ${city}` : ` at ${home.name}`;

	if (number === 2 * toWin - 1) {
		const played = numWord(number - 1);
		return {
			...base,
			weight: 100,
			heads: [
				title
					? `One game for the title: ${away.name}, ${home.name} reach Game ${number}`
					: `Winner take all: ${away.name}, ${home.name} go to Game ${number}`,
				`${away.name}, ${home.name} have one game left to settle it`,
				...(next && !title
					? [`Spot in ${next} rides on Game ${number}${place}`]
					: []),
			],
			opens: [
				...(homeOnly
					? [
							`${cap(played)} games, and the home team has won every one of them. {h} would like that to hold up once more.`,
						]
					: []),
				...(run >= 2 && lastWinner
					? [
							{
								s: `${w} {${k(lastWinner)}:have} won ${numWord(run)} straight to force a Game ${number}, and now nothing before it matters.`,
							},
						]
					: []),
				then(
					`${cap(played)} games were not enough to separate {h} and {a}.`,
					title ? "one more decides the championship" : lastSays,
					title ? [] : lastUses,
				),
				title
					? `Everybody else has gone home. {h} and {a} have one night left and a title to give to one of them.`
					: `The winner plays on${next ? ` in ${next}` : ""} and the loser has a long summer. That is a Game ${number}.`,
			],
		};
	}
	if (hi === toWin - 1) {
		const sweep = lo === 0;
		const force = lo === hi - 1;
		return {
			...base,
			weight: 80 + lo * 3 + (title ? 10 : 0),
			side: lead,
			good: true,
			heads: title
				? [
						`${lead.name} one win from the title, up ${hi}-${lo} on ${trail.name}`,
						`${lead.name} can win it all in Game ${number}${lead === home && !game.neutral ? " at home" : place}`,
						`${trail.name} ${v("try")} to keep ${lead.name} from the title in Game ${number}`,
					]
				: [
						...(upset
							? [
									`No. ${lead.seed} seed ${lead.name} one win from knocking out No. ${trail.seed} ${trail.name}`,
								]
							: []),
						sweep
							? `${lead.name} ${v("go")} for sweep of ${trail.name} in Game ${number}`
							: `${lead.name} can finish off ${trail.name} in Game ${number}`,
						force
							? `${trail.name} ${v("try")} to force Game ${number + 1}${trail === home && !game.neutral ? " at home" : place}`
							: `${trail.name} ${v("face")} elimination, down ${hi}-${lo}`,
						`${trail.name} ${v("try")} to keep season alive against ${lead.name}`,
					],
			opens: title
				? [
						then(
							`One more win and {${k(lead)}!} {${k(lead)}:are} champions.`,
							drought(lead) ?? lastSays,
							drought(lead) ? [] : lastUses,
						),
						then(
							`The trophy will be in the building. ${T} can leave with it, and ${O} can only put it off.`,
							lastSays,
							lastUses,
						),
						...(sweep
							? [
									`${O} ${vO("have")} ${numWord(toWin)} games to win in a row, starting {tonight}, or ${T} ${vT("take")} the title.`,
								]
							: []),
					]
				: [
						then(
							sweep
								? `${O} ${vO("have")} lost all ${numWord(hi)} and ${vO("need")} the next ${numWord(toWin)}.`
								: force
									? `Win and ${O} ${vO("get")} a Game ${number + 1}. Lose and the season is over.`
									: `${O} can no longer afford a loss. From here it takes ${numWord(toWin - lo)} straight wins.`,
							lastSays,
							lastUses,
						),
						...(lastOne
							? [
									lastWinner === lead
										? `${T} took Game ${number - 1}, ${scoreOf(lastOne.home, lastOne.away)}, and one more win ends it. ${O} ${vO("have")} to win ${toWin - lo === 1 ? "this one" : `${numWord(toWin - lo)} in a row`} to see ${next ?? "the next round"}.`
										: `${O} bought another night with a ${scoreOf(lastOne.home, lastOne.away)} win in Game ${number - 1}. ${T} still ${vT("need")} only one.`,
								]
							: []),
						then(
							`One more loss and the season is over for ${O}.`,
							lastSays,
							lastUses,
						),
						then(
							next
								? `${T} ${vT("are")} one win from ${next}.`
								: `${T} ${vT("are")} one win from the next round.`,
							lastSays,
							lastUses,
						),
						...(run >= 2 && lastWinner && !sweep
							? [
									lastWinner === lead
										? `${T} ${vT("have")} won ${numWord(run)} in a row to get within a game of finishing this series.`
										: `${O} ${vO("have")} won ${numWord(run)} straight to make a series of it, but ${T} still ${vT("have")} ${numWord(2 * toWin - number)} chances to end it.`,
								]
							: []),
						...(upset
							? [
									`The No. ${lead.seed} seed is one win from sending the No. ${trail.seed} home. ${T} ${vT("lead")} ${O} ${hi}-${lo}.`,
								]
							: []),
					],
		};
	}
	if (hi === 0) {
		const [hs, as] = [home.seed, away.seed];
		const reg = game.regularSeries;
		const seeds =
			hs !== undefined && as !== undefined && hs !== as && !title
				? { hs, as }
				: undefined;
		const better =
			reg && reg.home !== reg.away
				? reg.home > reg.away
					? { t: home, won: reg.home, lost: reg.away }
					: { t: away, won: reg.away, lost: reg.home }
				: undefined;
		const long = drought(away) ?? drought(home);
		const [hm, am] = [home.man, away.man];
		return {
			...base,
			weight: 55 + (title ? 20 : 0),
			side: home,
			heads: [
				title
					? `${away.name} and ${home.name} open the finals`
					: `${away.name} and ${home.name} open their series`,
				...(title ? [`The finals begin: ${at}`] : []),
				...(seeds
					? [
							`No. ${seeds.as} ${away.name} at No. ${seeds.hs} ${home.name} in Game 1`,
						]
					: []),
				`${home.name} ${v("host")} ${away.name} in Game 1${title ? " of the finals" : ""}`,
			].filter((x) => !game.neutral || !/ at | host/.test(x)),
			opens: [
				...(title
					? [
							then(`Two teams are left.`, long),
							`${cap(numWord(toWin))} more wins for either {h} or {a} and the season has its champion.`,
						]
					: []),
				...(better && better.won >= 2
					? [
							{
								s: `{${k(better.t)}} won ${better.lost === 0 ? (better.won === 2 ? "both meetings" : `all ${numWord(better.won)} meetings`) : `${numWord(better.won)} of ${numWord(better.won + better.lost)}`} in the regular season. That counts for nothing now.`,
								uses: ["regularSeries"],
							},
							...(better.lost === 0
								? [
										{
											s: `{${k(better.t === home ? away : home)}} could not beat {${k(better.t)}} once in ${numWord(better.won)} tries in the regular season. Now it takes ${numWord(toWin)} wins.`,
											uses: ["regularSeries"],
										},
									]
								: [
										{
											s: `If the regular season is any guide, {${k(better.t)}} {${k(better.t)}:have} the edge here. {${k(better.t)}} won ${numWord(better.won)} of the ${numWord(better.won + better.lost)} meetings.`,
											uses: ["regularSeries"],
										},
									]),
						]
					: []),
				...(hm && am && Math.min(hm.pts, am.pts) >= 18
					? [
							{
								s: `{p${hm.pid}} averaged ${hm.pts.toFixed(1)} points for {h} this season, {p${am.pid}} ${am.pts.toFixed(1)} for {a}. Only one of them gets past this series.`,
								uses: [`man${hm.pid}`, `man${am.pid}`],
							},
						]
					: []),
				...(!title && home.won > away.won + 4 && !game.neutral
					? [
							`{h} won ${home.won} games to {a's} ${away.won}. What that buys is the first night at home, and that is about all.`,
						]
					: []),
				...(seeds && Math.abs(seeds.hs - seeds.as) >= 4
					? [
							seeds.as > seeds.hs
								? `{h} {h:are} the No. ${seeds.hs} seed and {a} the No. ${seeds.as}, so the pressure sits with the home team.`
								: `The seeds say {a}, No. ${seeds.as}, should win this. {h}, No. ${seeds.hs}, {h:get} the first chance to argue.`,
						]
					: seeds && Math.abs(seeds.hs - seeds.as) <= 2
						? [
								`There is not much between a No. ${Math.min(seeds.hs, seeds.as)} seed and a No. ${Math.max(seeds.hs, seeds.as)}, and {h} and {a} have up to ${numWord(2 * toWin - 1)} games to find out how much.`,
							]
						: []),
				...(title
					? []
					: [
							game.round === 1
								? `The regular season is done with. {h} and {a} start over at 0-0, with ${next ? `a place in ${next}` : "the next round"} for whoever wins ${numWord(toWin)}.`
								: `${cap(numWord(toWin))} more wins and either {h} or {a} {h:are} in ${next ?? "the next round"}.`,
						]),
			],
		};
	}
	if (hi === lo) {
		const left = 2 * (toWin - hi) - 1;
		return {
			...base,
			weight: 65 + hi * 4 + (title ? 15 : 0),
			heads: [
				`${away.name}, ${home.name} tied ${hi}-${lo} going into Game ${number}`,
				`Control of ${title ? "the finals" : "the series"} up for grabs in Game ${number}${place}`,
				...(number === 2 * toWin - 3
					? [
							`Pivotal Game ${number}: ${away.name} at ${home.name}, ${hi}-${lo}`,
						]
					: []),
			].filter((x) => !game.neutral || !/ at /.test(x)),
			opens: [
				...(lastOne && run < 2
					? [
							{
								s: `${w} evened the series with a ${scoreOf(lastOne.home, lastOne.away)} win in Game ${number - 1}. Whoever takes this one ${toWin - hi === 2 ? "is a game from finishing it" : `goes up ${hi + 1}-${lo}`}.`,
							},
						]
					: []),
				then(
					`A best-of-${numWord(2 * toWin - 1)} is down to a best-of-${numWord(left)}.`,
					lastSays,
					lastUses,
				),
				...(homeOnly
					? [
							`Home teams are ${number - 1}-0 in this series, and {h} {h:have} the building {tonight}.`,
						]
					: []),
				...(run >= 2 && lastWinner
					? [
							`${w} {${k(lastWinner)}:have} won ${numWord(run)} straight to pull even. The next win puts somebody ${toWin - hi === 2 ? "a game from finishing it" : "in front"}.`,
						]
					: []),
				then(
					`{h} and {a} have traded wins and nobody has an edge yet.`,
					lastSays,
					lastUses,
				),
			].filter(
				(x, i, all) =>
					// "Traded wins" of a run isn't so.
					run < 2 || i !== all.length - 1,
			),
		};
	}
	const homeFirst =
		!game.neutral &&
		trail === home &&
		lo === 0 &&
		hi >= 2 &&
		so.length > 0 &&
		so.every((m) => m.homeWon);
	return {
		...base,
		weight: 60 + hi * 3 + (title ? 15 : 0),
		side: trail,
		good: false,
		heads: [
			`${trail.name} ${v("try")} to cut into ${poss(lead.name)} ${hi}-${lo} lead`,
			hi === 1
				? `${lead.name} ${v("aim")} for 2-0 lead on ${trail.name}`
				: `${lead.name} can go up ${hi + 1}-${lo} on ${trail.name} in Game ${number}`,
			...(homeFirst
				? [`${trail.name} ${v("come")} home down ${hi}-0 to ${lead.name}`]
				: lo === hi - 1
					? [`${trail.name} can pull even with ${lead.name} in Game ${number}`]
					: []),
		],
		opens: [
			...(homeFirst
				? [
						then(
							`${O} ${vO("are")} finally home, and not a game too soon, down ${hi}-0.`,
							lastSays,
							lastUses,
						),
					]
				: []),
			...(hi === 1 && lastOne
				? [
						{
							s: `${T} struck first with a ${scoreOf(lastOne.home, lastOne.away)} win in Game 1. ${O} ${vO("get")} a chance to answer {tonight}.`,
						},
						{
							s: `Game 1 went to ${T} by ${numWord(Math.abs(lastOne.home - lastOne.away))}. ${O} can square the series in Game 2.`,
						},
					]
				: []),
			...(lo === 0 && hi === 2 && so.length === 2
				? [
						`${T} won Game 1 by ${numWord(Math.abs(so[0]!.home - so[0]!.away))} and Game 2 by ${numWord(Math.abs(so[1]!.home - so[1]!.away))}. ${O} ${vO("have")} not found the answer yet and ${vO("are")} running out of time to look.`,
						...(toWin === 4
							? [
									then(
										`${T} ${vT("are")} halfway to ${title ? "a title" : (next ?? "the next round")}.`,
										lastSays,
										lastUses,
									),
								]
							: []),
					]
				: []),
			...(hi === 1
				? [
						then(
							trail === away
								? `${O} would love to steal one before the series moves.`
								: lastOne?.homeWon === false
									? `${O} already let one get away at home and cannot let it become two.`
									: `It is only one game, but ${O} ${vO("do")} not want it to become two.`,
							lastSays,
							lastUses,
						),
					]
				: []),
			...(lo === hi - 1 && hi > 1 && lastOne
				? lastWinner === trail
					? [
							`${O} got back into this with a ${scoreOf(lastOne.home, lastOne.away)} win in Game ${number - 1}. Another one {tonight} ties the series.`,
							{
								s: `${lastSays} to cut into the lead. ${T} still ${vT("have")} the edge at ${hi}-${lo}.`,
								uses: lastUses,
							},
						]
					: [
							`${T} took the lead with a ${scoreOf(lastOne.home, lastOne.away)} win in Game ${number - 1}. ${O} ${vO("get")} the chance to answer {tonight}.`,
						]
				: []),
			then(
				lo === hi - 1
					? `A win {tonight} pulls ${O} even.`
					: `${O} ${vO("have")} to win one soon. Down ${hi}-${lo}, another loss leaves ${hi + 1 === toWin - 1 ? "no room at all" : "very little room"}.`,
				lastSays,
				lastUses,
			),
			...(run >= 2 && lastWinner === lead && lo > 0
				? [
						`${T} ${vT("have")} taken over this series with ${numWord(run)} straight wins. ${O} ${vO("need")} to stop it here.`,
					]
				: []),
		],
	};
};
