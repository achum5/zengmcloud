import { formatGameDate } from "../../common/calendarDates.ts";
import type {
	PreviewGame,
	PreviewMan,
	PreviewMeeting,
	PreviewSide,
} from "./gamePreviews.ts";
import { shortNames } from "./recapNames.ts";
import {
	aNumWord,
	cap,
	gbText,
	lowerInjury,
	numWord,
	ordinal,
	placeName,
	poss,
} from "./recapText.ts";

// EVERYTHING THERE IS TO SAY OF A GAME TO COME. Each storyline is one thing
// true of the game going in (first place on the line, a man back at his old
// club, the best offense at the best defense), with the headlines that could
// tell it, the sentence that tells it under another's headline, and a weight:
// how much more of a story it is than the game's others. gamePreviews.ts
// picks. Nothing is guessed: a storyline whose facts aren't there isn't told.

export type Storyline = {
	kind: string;
	// What it's about: a preview says one thing of each.
	topic: string;
	weight: number;
	// Whose it is, and which of his men: the one shown.
	side?: PreviewSide;
	man?: PreviewMan;
	// Ways to headline it. None: only ever said under another's.
	heads: string[];
	// It in a sentence, under another's headline.
	says?: string;
	// What backs it up, under its own.
	more?: string;
	// As true a night from now, whatever happens before it.
	keeps?: true;
	// Only who plays whom.
	plain?: true;
};

// Before this many games, a record or an average says little.
const ENOUGH_GAMES = 5;
const LONG_STREAK = 4;
// Ten games in, the league's bests are its bests.
const SETTLED_GAMES = 10;
const BIG_SCORER = 25;
// A line this long and a ranked school's night is a formality.
const ROUT = 25;
const UNDERDOG = 9;

export const gamesOf = (t: PreviewSide) => t.won + t.lost + (t.others ?? 0);
const pct = (t: PreviewSide) => (gamesOf(t) > 0 ? t.won / gamesOf(t) : 0);
const rec = (t: { won: number; lost: number; others?: number }) =>
	`${t.won}-${t.lost}${t.others ? `-${t.others}` : ""}`;
const avg = (x: number) => x.toFixed(1);
const allOf = (n: number) => (n === 2 ? "both" : `all ${numWord(n)}`);
const gamesText = (gb: number) => (gb === 1 ? "a game" : gbText(gb));

// "goes" of a school, "go" of a club: a school is one, a club's nickname
// many.
const IRREGULAR: Record<string, string> = { have: "has", are: "is" };
const third = (verb: string) =>
	IRREGULAR[verb] ??
	(/(?:[osxz]|sh|ch)$/.test(verb)
		? `${verb}es`
		: /[^aeiou]y$/.test(verb)
			? `${verb.slice(0, -1)}ies`
			: `${verb}s`);

// "the East" for "Eastern Conference", as anybody says it.
const confShort = (name: string, college: boolean): string => {
	const m = /^(east|west|north|south)(?:ern)? conference$/i.exec(name.trim());
	return m
		? `the ${cap(m[1]!.toLowerCase())}`
		: college || !/conference|division|league/i.test(name)
			? `the ${name.replace(/^the /i, "")}`
			: `the ${name}`;
};

const MARK_NAMES = {
	pts: "points",
	reb: "rebounds",
	ast: "assists",
	tp: "threes",
} as const;

export const storylinesOf = (game: PreviewGame): Storyline[] => {
	const { home, away } = game;
	const college = !!game.college;
	const out: Storyline[] = [];
	const add = (s: Storyline) => {
		out.push(s);
	};

	// ------------------------------------------------------------ the words
	const men = [home, away].flatMap((t) => [
		...(t.man ? [t.man] : []),
		...(t.men ?? []),
		...(t.out ?? []),
	]);
	const surnames = shortNames(
		men.map((m) => m.name),
		[home, away].map((t) => ({
			name: t.nickname ?? t.name,
			region: t.region ?? "",
		})),
	);
	// A man in a headline: by his surname, unless there's another here.
	const last = (m: { name: string }) => surnames.get(m.name.trim()) ?? m.name;
	const v = (verb: string) => (college ? third(verb) : verb);
	// As a headline names it: a school with its place in the Top 25.
	const nm = (t: PreviewSide) =>
		college && t.poll !== undefined ? `No. ${t.poll} ${t.name}` : t.name;
	// As a sentence does.
	const the = (t: PreviewSide) => (college ? t.name : `the ${t.name}`);
	const The = (t: PreviewSide) => cap(the(t));
	const across = (t: PreviewSide) => (t === home ? away : home);
	const vs = (t: PreviewSide) =>
		`${t === away ? "at" : "against"} ${nm(across(t))}`;
	const city = college ? undefined : placeName(home.region);
	const inCity = city ? ` in ${city}` : "";
	const enough = gamesOf(home) >= ENOUGH_GAMES && gamesOf(away) >= ENOUGH_GAMES;
	const settled =
		gamesOf(home) >= SETTLED_GAMES && gamesOf(away) >= SETTLED_GAMES;
	// How far into the season it is, 0 to 1: a race is more of one late.
	const far = Math.min(
		1,
		Math.min(gamesOf(home), gamesOf(away)) / (game.numGames ?? 82),
	);
	const sides = [
		[away, home],
		[home, away],
	] as const;
	const playoffs = game.toWin !== undefined;
	const league = college ? "country" : "league";
	// A series past its first game is told by its games.
	const underWay = playoffs && (home.series ?? 0) + (away.series ?? 0) > 0;

	// ------------------------------------------------------- WHERE THEY STAND
	if (
		!playoffs &&
		enough &&
		home.rank !== undefined &&
		away.rank !== undefined
	) {
		const [top, next] = home.rank < away.rank ? [home, away] : [away, home];
		const [hi, lo] = [
			Math.min(home.rank, away.rank),
			Math.max(home.rank, away.rank),
		];
		const gap = (next.gb ?? 0) - (top.gb ?? 0);
		if (home.conf !== undefined && home.conf === away.conf) {
			const where = confShort(home.conf, college);
			// (A win makes up a game: first place can change hands.)
			if (hi === 1 && lo === 2 && gap <= 1) {
				add({
					kind: "firstPlace",
					topic: "standing",
					weight: 50 + far * 30,
					side: top,
					heads: [
						`${nm(away)} at ${nm(home)} with first place in ${where} at stake`,
						gap <= 0
							? `Level atop ${where}, ${nm(away)} and ${nm(home)} settle it${inCity}`
							: gap < 1
								? `${nm(next)} can take over first in ${where} with win ${vs(next)}`
								: `${nm(next)} can catch ${nm(top)} for first in ${where}`,
						`Top spot in ${where} on the line as ${nm(away)} ${v("visit")} ${nm(home)}`,
					],
					says:
						gap <= 0
							? `They are level at the top of ${where}`
							: `${The(top)} ${v("lead")} ${where} by ${gamesText(gap)} over ${the(next)}`,
					more:
						gap <= 0
							? `They are ${rec(top)} and ${rec(next)}, nothing between them`
							: `${The(top)} ${v("lead")} by ${gamesText(gap)}`,
				});
			} else if (
				game.cuts?.some((c) => hi === c.place && lo === c.place + 1) &&
				far >= 0.45 &&
				gap <= 1.5
			) {
				const cut = game.cuts.find((c) => c.place === hi)!;
				add({
					kind: "cutLine",
					topic: "standing",
					weight: 24 + far * 34,
					side: next,
					heads: [
						`${nm(next)} ${v("chase")} ${nm(top)} for ${cut.name} in ${where}`,
						`${cap(cut.name)} in ${where} up for grabs as ${nm(away)} ${v("visit")} ${nm(home)}`,
						`${nm(top)} ${v("try")} to hold off ${nm(next)} for ${cut.name}`,
					],
					says:
						gap <= 0
							? `They are tied for ${cut.name} in ${where}`
							: `${The(top)} ${v("hold")} ${cut.name} in ${where}, ${gamesText(gap)} up on ${the(next)}`,
				});
			} else if (lo - hi <= 2 && lo <= 8 && gap <= 1.5 && settled) {
				const places = `${ordinal(hi)} and ${ordinal(lo)}`;
				add({
					kind: "closeRace",
					topic: "standing",
					weight: 13 + far * 20 + (hi <= 3 ? 6 : 0),
					side: top,
					heads: [
						`${cap(ordinal(away.rank))}-place ${nm(away)} ${v("visit")} ${ordinal(home.rank)}-place ${nm(home)}`,
						gap <= 0
							? `Nothing between ${nm(away)} and ${nm(home)} in ${where} going in`
							: `${nm(next)} ${v("eye")} ${nm(top)}, just ${gamesText(gap)} ahead in ${where}`,
						`${nm(away)}, ${nm(home)} jockey for position in ${where}`,
					],
					says:
						gap <= 0
							? `They are level in ${where}, ${places}`
							: `They are ${gamesText(gap)} apart in ${where}, ${places}`,
				});
			}
		} else if (hi === 1 && lo === 1) {
			const lead = (t: PreviewSide) =>
				/^the (East|West|North|South)$/.test(confShort(t.conf!, college))
					? `${confShort(t.conf!, college).slice(4)}-leading ${nm(t)}`
					: `${nm(t)}, tops in ${confShort(t.conf!, college)},`;
			add({
				kind: "leadersMeet",
				topic: "standing",
				weight: 48 + far * 16,
				side: pct(away) > pct(home) ? away : home,
				heads: [
					`${nm(away)} at ${nm(home)} in a meeting of conference leaders`,
					`${cap(lead(away))} ${v("visit")} ${lead(home).replace(/,$/, "")}`,
					`Conference leaders collide as ${nm(away)} ${v("visit")} ${nm(home)}`,
				],
				says: "Both lead their conferences",
			});
		}
	}

	for (const [t, opp] of sides) {
		const where = t.conf !== undefined ? confShort(t.conf, college) : undefined;
		// What a win tonight settles, or a loss.
		if (t.clinch) {
			const what =
				t.clinch === "top"
					? `the top seed${where && game.cuts ? ` in ${where}` : ""}`
					: t.clinch === "playoffs"
						? "a playoff spot"
						: "at least a play-in spot";
			add({
				kind: "clinch",
				topic: "standing",
				weight: t.clinch === "top" ? 70 : t.clinch === "playoffs" ? 58 : 34,
				side: t,
				heads: [
					`${nm(t)} can clinch ${what} with win ${vs(t)}`,
					`${nm(t)} one win from clinching ${what}`,
					`${cap(what)} there for ${nm(t)} to clinch ${vs(t)}`,
				],
				says: `${The(t)} can clinch ${what} with a win`,
			});
		} else if (t.lastStand) {
			add({
				kind: "lastStand",
				topic: "standing",
				weight: 44,
				side: t,
				heads: [
					`${nm(t)}, a loss from elimination, ${v("make")} last stand ${vs(t)}`,
					`Season on the line for ${nm(t)} ${vs(t)}`,
					`${nm(t)} ${v("try")} to stay in playoff race ${vs(t)}`,
				],
				says: `A loss would knock ${the(t)} out of the playoff race`,
			});
		}

		// Round numbers of wins.
		if (!college && t.won + 1 >= 50 && (t.won + 1) % 10 === 0) {
			add({
				kind: "roundWins",
				topic: "record",
				weight: 26 + (t.won - 49) * 0.8 + (game.mostWins === t.won ? 6 : 0),
				side: t,
				heads: [
					`${nm(t)} ${v("go")} for win No. ${t.won + 1} ${vs(t)}`,
					`${nm(t)} one win from ${t.won + 1} going into game ${vs(t)}`,
				],
				says: `${The(t)} ${v("are")} a win from ${t.won + 1}`,
			});
		} else if (
			!college &&
			t.won + 1 >= 20 &&
			(t.won + 1) % 10 === 0 &&
			game.mostWins === t.won &&
			game.soleLeader === t.tid
		) {
			add({
				kind: "firstTo",
				topic: "record",
				weight: 28,
				side: t,
				heads: [
					`${nm(t)} can be first to ${t.won + 1} wins with victory ${vs(t)}`,
					`${nm(t)} ${v("aim")} to be first in league to ${t.won + 1} wins`,
				],
				says: `${The(t)} can be the first team to ${t.won + 1} wins`,
			});
		}

		// The best record there is.
		if (
			settled &&
			game.soleLeader === t.tid &&
			!(t.lost + (t.others ?? 0) === 0)
		) {
			add({
				kind: "bestRecord",
				topic: "record",
				weight: 20 + far * 6,
				side: t,
				heads: [
					t === away
						? `${nm(t)} ${v("bring")} ${league}'s best record to ${city ?? nm(opp)}`
						: `${nm(opp)} ${v("get")} crack at ${nm(t)}, owners of ${league}'s best record`,
					`${nm(opp)} ${v("measure")} up against ${league}-best ${nm(t)}`,
				],
				says: `${The(t)} ${v("own")} the best record in the ${league} at ${rec(t)}`,
				more:
					pct(opp) < 0.5
						? `${The(t)} ${v("are")} ${rec(t)}; ${the(opp)} ${v("are")} still under .500 at ${rec(opp)}`
						: `${The(t)} ${v("are")} ${rec(t)}, ${the(opp)} ${rec(opp)}`,
			});
		}

		// Against the season before.
		const was = t.lastYear;
		if (was && was.won + was.lost >= 20 && !underWay) {
			const wasPct = was.won / (was.won + was.lost);
			if (gamesOf(t) >= SETTLED_GAMES && pct(t) - wasPct >= 0.25) {
				add({
					kind: "turnaround",
					topic: "record",
					weight: (17 + (pct(t) - wasPct - 0.25) * 40) * (1.1 - far * 0.7),
					side: t,
					heads: [
						`From ${was.won}-${was.lost} to ${rec(t)}: ${poss(nm(t))} turnaround rolls into game ${vs(t)}`,
						`${nm(t)}, ${was.won}-${was.lost} a year ago, ${v("take")} ${rec(t)} mark into game ${vs(t)}`,
						`Reborn ${nm(t)} ${v("look")} to keep climbing ${vs(t)}`,
					],
					says: `${The(t)} ${v("are")} ${rec(t)} after going ${was.won}-${was.lost} last season`,
				});
			} else if (gamesOf(t) >= SETTLED_GAMES && wasPct - pct(t) >= 0.25) {
				add({
					kind: "falloff",
					topic: "record",
					weight: (11 + (wasPct - pct(t) - 0.25) * 30) * (1.1 - far * 0.7),
					side: t,
					heads: [
						`${nm(t)}, winners of ${was.won} last season, ${v("search")} for answers ${vs(t)}`,
						`Far from last season's ${was.won} wins, ${nm(t)} ${v("look")} for spark ${vs(t)}`,
					],
					says: `${The(t)} won ${was.won} last season and ${v("are")} ${rec(t)} now`,
				});
			} else if (t.won === was.won && far >= 0.3) {
				add({
					kind: "passLastYear",
					topic: "record",
					weight: 24 * Math.min(1.2, 1.7 - far),
					side: t,
					heads: [
						`One more win tops all of last season for ${nm(t)}`,
						`${nm(t)} can pass last season's win total ${vs(t)}`,
					],
					says: `One more win beats ${poss(the(t))} total from last season, ${was.won}`,
				});
			}
			if (was.champion) {
				add({
					kind: "champions",
					topic: "champions",
					weight: gamesOf(t) === 0 ? 46 : 11,
					side: t,
					keeps: true,
					heads:
						gamesOf(t) === 0
							? [
									`Champion ${nm(t)} open title defense ${vs(t)}`,
									`${poss(nm(t))} title defense begins ${vs(t)}`,
								]
							: [
									t === away
										? `Champion ${nm(t)} come to ${city ?? nm(opp)}`
										: `${nm(opp)} ${v("get")} a shot at the champion ${nm(t)}`,
									`${nm(opp)} ${v("test")} themselves against defending champion ${nm(t)}`,
								],
					says: `${The(t)} ${v("are")} the defending champions`,
				});
			}
		}

		// The first night.
		if (gamesOf(t) === 0 && !playoffs) {
			const both = gamesOf(opp) === 0;
			add({
				kind: "opener",
				topic: "record",
				weight:
					9 +
					(was ? (was.won / Math.max(1, was.won + was.lost)) * 14 : 0) +
					(t === home ? 1 : 0),
				side: t,
				heads: [
					both
						? `${nm(away)}, ${nm(home)} open the season${inCity}`
						: `${nm(t)} ${v("open")} season ${vs(t)}`,
					`New season starts for ${nm(t)} ${vs(t)}`,
					...(t.man
						? [`${last(t.man)}, ${nm(t)} begin new season ${vs(t)}`]
						: []),
				],
				says:
					was && was.won + was.lost >= 20
						? `${The(t)} went ${was.won}-${was.lost} last season${was.exit ? ` and ${was.exit}` : ""}`
						: undefined,
				more:
					was && was.won + was.lost >= 20
						? `${The(t)} went ${was.won}-${was.lost} last season${was.exit ? ` and ${was.exit}` : ""}`
						: undefined,
			});
		}

		// The middle line.
		if (
			!playoffs &&
			gamesOf(t) >= SETTLED_GAMES &&
			!t.others &&
			(t.won === t.lost || t.won + 1 === t.lost)
		) {
			const climb = t.won === t.lost;
			add({
				kind: "even",
				topic: "record",
				weight: 5 + pct(opp) * 4,
				side: t,
				heads: climb
					? [
							`${nm(t)}, ${rec(t)}, ${v("try")} to get over .500 ${vs(t)}`,
							`Winning record within reach for ${nm(t)} ${vs(t)}`,
						]
					: [
							`${nm(t)} can get back to .500 with win ${vs(t)}`,
							`${nm(t)}, a game under, ${v("aim")} for .500 ${vs(t)}`,
						],
				says: climb
					? `A win puts ${the(t)} over .500`
					: `A win gets ${the(t)} to .500`,
			});
		}
	}
	if (settled && !playoffs && pct(home) <= 0.35 && pct(away) <= 0.35) {
		const same = home.won === away.won && home.lost === away.lost;
		add({
			kind: "cellar",
			topic: "record",
			weight: 12,
			heads: [
				same
					? `${nm(away)}, ${nm(home)}, both ${rec(home)}, look for a way up`
					: `Something has to give as struggling ${nm(away)} ${v("visit")} struggling ${nm(home)}`,
				`${rec(away)} ${nm(away)} and ${rec(home)} ${nm(home)} badly need this one`,
				`${nm(away)}, ${nm(home)} meet in search of a turnaround`,
			],
			says: `They have ${home.won + away.won} wins between them`,
			more: `They have ${home.won + away.won} wins in ${gamesOf(home) + gamesOf(away)} games between them`,
		});
	}
	if (enough && !playoffs && pct(home) >= 0.6 && pct(away) >= 0.6) {
		add({
			kind: "goodTeams",
			topic: "record",
			weight: 15 + (pct(home) + pct(away) - 1.2) * 40,
			side: pct(away) > pct(home) ? away : home,
			heads: [
				`${rec(away)} ${nm(away)} visit ${rec(home)} ${nm(home)}`,
				`Heavyweights meet${inCity}: ${nm(away)}, ${rec(away)}, at ${nm(home)}, ${rec(home)}`,
				`${nm(away)}, ${nm(home)} put strong starts on the line`,
			]
				.filter((_, i) => i !== 2 || far < 0.35)
				.map((h) => (college ? h.replace(" visit ", " visits ") : h)),
		});
	}

	// ------------------------------------------------------------- THE STREAKS
	const [as, hs] = [away.streak, home.streak];
	if (
		!playoffs &&
		as?.won &&
		hs?.won &&
		as.count >= LONG_STREAK &&
		hs.count >= LONG_STREAK
	) {
		add({
			kind: "streaksMeet",
			topic: "streak",
			weight: 32 + (as.count + hs.count) * 1.5,
			side: as.count > hs.count ? away : home,
			heads: [
				`Something has to give: ${nm(away)} have won ${numWord(as.count)} straight, ${nm(home)} ${numWord(hs.count)}`,
				`One streak ends when ${nm(away)} ${v("visit")} ${nm(home)}`,
				`${poss(nm(away))} ${numWord(as.count)}-game streak meets ${poss(nm(home))} ${numWord(hs.count)}-game run`,
			].map((h) => (college ? h.replace(" have won ", " has won ") : h)),
			says: `${The(away)} ${v("have")} won ${numWord(as.count)} straight, ${the(home)} ${numWord(hs.count)}`,
		});
	}
	for (const [t, opp] of playoffs ? [] : sides) {
		const s = t.streak;
		if (t.lost + (t.others ?? 0) === 0 && t.won >= ENOUGH_GAMES) {
			add({
				kind: "unbeaten",
				topic: "streak",
				weight: 45 + t.won,
				side: t,
				heads: [
					`${nm(t)} ${v("put")} ${t.won}-0 start on the line ${vs(t)}`,
					`Can ${nm(opp)} hand ${nm(t)} a first loss?`,
					`Perfect at ${t.won}-0, ${nm(t)} ${v("take")} on ${nm(opp)}`,
				],
				says: `${The(t)} ${v("are")} still unbeaten at ${t.won}-0`,
			});
		} else if (t.won === 0 && gamesOf(t) >= 2) {
			add({
				kind: "winless",
				topic: "streak",
				weight: gamesOf(t) >= ENOUGH_GAMES ? 25 + t.lost : 8 + t.lost * 2,
				side: t,
				heads: [
					`${nm(t)}, 0-${t.lost}, ${v("look")} for first win ${vs(t)}`,
					`Still winless at 0-${t.lost}, ${nm(t)} ${v("try")} ${nm(opp)}`,
					`First win still eludes ${nm(t)} going into game ${vs(t)}`,
				],
				says: `${The(t)} ${v("are")} still without a win at 0-${t.lost}`,
			});
		} else if (s && s.count >= LONG_STREAK) {
			const n = numWord(s.count);
			add(
				s.won
					? {
							kind: "winStreak",
							topic: "streak",
							weight: 23 + s.count * 2,
							side: t,
							heads: [
								`${nm(t)} ${v("go")} for ${ordinal(s.count + 1)} straight win ${vs(t)}`,
								`Winners of ${n} straight, ${nm(t)} ${v("take")} on ${nm(opp)}`,
								t === away
									? `Surging ${nm(t)} ${v("take")} ${n}-game win streak to ${city ?? nm(opp)}`
									: `${nm(opp)} ${v("try")} to cool off ${nm(t)}, winners of ${n} straight`,
								`Can ${nm(opp)} stop ${nm(t)}? Streak stands at ${s.count}`,
							],
							says: `${The(t)} ${v("have")} won ${n} straight`,
						}
					: {
							kind: "skid",
							topic: "streak",
							weight: 12 + s.count * 2,
							side: t,
							heads: [
								`${nm(t)} ${v("try")} to end ${s.count}-game skid ${vs(t)}`,
								`Losers of ${n} straight, ${nm(t)} ${v("need")} an answer ${vs(t)}`,
								`${nm(t)} ${v("look")} to stop the slide at ${n} ${vs(t)}`,
							],
							says: `${The(t)} ${v("have")} dropped ${n} in a row`,
						},
			);
		} else if (t.last10 && t.last10.won + t.last10.lost === 10) {
			const { won } = t.last10;
			if (won >= 8) {
				add({
					kind: "hot",
					topic: "streak",
					weight: 9 + (won - 8) * 5,
					side: t,
					heads: [
						`Red-hot ${nm(t)}, ${won}-${10 - won} in last 10, ${v("face")} ${nm(opp)}`,
						`${nm(t)} ${v("bring")} ${numWord(won)} wins in 10 games into matchup ${t === away ? "at" : "with"} ${nm(opp)}`,
					],
					says: `${The(t)} ${v("have")} won ${numWord(won)} of 10`,
				});
			} else if (won <= 2) {
				add({
					kind: "cold",
					topic: "streak",
					weight: 7 + (2 - won) * 4,
					side: t,
					heads: [
						`${nm(t)}, ${won}-${10 - won} in last 10, ${v("try")} to turn it around ${vs(t)}`,
						`Reeling ${nm(t)} ${v("look")} to steady themselves ${vs(t)}`,
					].map((h) => (college ? h.replace("themselves", "itself") : h)),
					says: `${The(t)} ${v("have")} lost ${numWord(10 - won)} of 10`,
				});
			}
		}
	}

	// At home, on the road.
	{
		const h = home.atHome;
		const a = away.onRoad;
		const fortress = h && h.won >= 5 && h.won / (h.won + h.lost) >= 0.85;
		const lost = a && a.lost >= 5 && a.won / (a.won + a.lost) <= 0.15;
		const roadMen =
			a && a.won >= 5 && a.won / (a.won + a.lost) >= 0.75 ? a : undefined;
		if (!playoffs && fortress) {
			add({
				kind: "fortress",
				topic: "place",
				weight: (h.lost === 0 ? 14 : 8) + Math.min(10, h.won * 0.6),
				side: home,
				heads: [
					h.lost === 0
						? `${nm(home)} ${v("put")} perfect ${rec(h)} home record on the line against ${nm(away)}`
						: `${nm(away)} ${v("walk")} into tough building: ${nm(home)} are ${rec(h)} at home`.replace(
								" are ",
								` ${v("are")} `,
							),
					h.lost === 0
						? `No visitor has beaten ${nm(home)} yet. ${nm(away)} ${v("try")} next`
						: `${nm(home)}, ${rec(h)} at home, ${v("host")} ${nm(away)}`,
				],
				says:
					h.lost === 0
						? `${The(home)} ${v("are")} unbeaten at home, ${rec(h)}`
						: `${The(home)} ${v("are")} ${rec(h)} at home`,
				...(lost
					? { more: `${The(away)} ${v("are")} ${rec(a)} on the road` }
					: {}),
			});
		} else if (!playoffs && lost) {
			add({
				kind: "roadWoes",
				topic: "place",
				weight: (a.won === 0 ? 13 : 6) + Math.min(10, a.lost * 0.6),
				side: away,
				heads: [
					a.won === 0
						? `${nm(away)}, 0-${a.lost} away from home, still ${v("seek")} first road win at ${nm(home)}`
						: `Road woes follow ${nm(away)}, ${rec(a)} away, to ${city ?? nm(home)}`,
				],
				says:
					a.won === 0
						? `${The(away)} ${v("have")} yet to win on the road, 0-${a.lost}`
						: `${The(away)} ${v("are")} ${rec(a)} on the road`,
			});
		} else if (!playoffs && roadMen) {
			add({
				kind: "roadMen",
				topic: "place",
				weight: 9 + Math.min(8, roadMen.won * 0.5),
				side: away,
				heads: [
					`Road warriors: ${nm(away)}, ${rec(roadMen)} away, ${v("visit")} ${nm(home)}`,
					`${nm(away)} ${v("take")} ${rec(roadMen)} road record to ${city ?? nm(home)}`,
				].slice(/warriors/i.test(`${home.name} ${away.name}`) ? 1 : 0),
				says: `${The(away)} ${v("are")} ${rec(roadMen)} on the road`,
			});
		}
	}

	// ------------------------------------------------------- WHAT CAME BEFORE
	const meetings = game.meetings ?? [];
	const met: PreviewMeeting | undefined = meetings.at(-1) ?? game.last;
	if (!playoffs && met && met.home !== met.away) {
		const wins = {
			home: meetings.filter((m) => m.home > m.away).length,
			away: meetings.filter((m) => m.away > m.home).length,
		};
		const [t, opp] = met.home < met.away ? [home, away] : [away, home];
		const mine = t === home ? wins.home : wins.away;
		const theirs = t === home ? wins.away : wins.home;
		const margin = Math.abs(met.home - met.away);
		const score = `${Math.max(met.home, met.away)}-${Math.min(met.home, met.away)}`;
		const when = met.date ? ` on ${formatGameDate(met.date, "monthDay")}` : "";
		const star = met.star;
		const starSays = star
			? `${last(star)} had ${star.pts} in the last meeting`
			: undefined;
		const lastSays = `${The(opp)} won the last one ${score}${when}${met.ot ? " in overtime" : ""}`;
		const known = meetings.length > 0;
		if (known && game.meetingsLeft === 0 && theirs >= 2 && mine === 0) {
			add({
				kind: "sweep",
				topic: "series",
				weight: 16 + theirs * 2,
				side: opp,
				heads: [
					`${nm(opp)} ${v("go")} for season sweep of ${nm(t)}`,
					`Last chance for ${nm(t)} to avoid season sweep by ${nm(opp)}`,
				],
				says: `${The(opp)} ${v("have")} won ${allOf(theirs)} meetings this season`,
				more: lastSays,
			});
		} else if (known && game.meetingsLeft === 0 && mine === theirs) {
			add({
				kind: "rubber",
				topic: "series",
				weight: 15,
				side: t,
				heads: [
					`Rubber match: ${nm(away)}, ${nm(home)} settle season series${inCity}`,
					`Season series up for grabs as ${nm(away)} ${v("visit")} ${nm(home)}`,
				],
				says: `The season series is tied ${mine}-${theirs}, and this is the last meeting`,
				more: starSays ?? lastSays,
			});
		} else if (met.ot || margin <= 3) {
			add({
				kind: "thriller",
				topic: "series",
				weight: met.ot ? 17 : 14,
				side: star ? sideOfMan(star, home, away) : t,
				...(star ? { man: manOf(star, home, away) } : {}),
				heads: [
					met.ot
						? `${nm(away)}, ${nm(home)} meet again after overtime battle`
						: `${nm(away)}, ${nm(home)} run it back after ${score} nail-biter`,
					`${nm(t)}, ${met.ot ? "beaten in overtime" : `edged ${score}`} last time, get another go at ${nm(opp)}`.replace(
						" get ",
						` ${v("get")} `,
					),
				],
				says: `The last meeting went ${met.ot ? "to overtime" : "down to the wire"}, ${score} to ${the(opp)}${when}`,
				more: `${The(opp)} won that one ${score}${when}`,
			});
		} else {
			const even = known && mine + 1 === theirs;
			const shy = theirs >= 2 && mine === 0;
			add({
				kind: "payback",
				topic: "series",
				weight: 6 + Math.min(9, margin / 4) + (shy ? theirs * 2 : 0),
				side: t,
				keeps: true,
				heads: [
					shy
						? `${nm(t)}, 0-${theirs} against ${nm(opp)} this season, ${v("try")} again`
						: margin >= 20
							? `${nm(t)} ${v("seek")} payback for ${margin}-point loss to ${nm(opp)}`
							: `${nm(t)} ${v("look")} to turn the tables on ${nm(opp)}`,
					...(margin >= 20
						? [
								`${nm(t)} ${v("have")} not forgotten: ${nm(opp)} won last meeting by ${margin}`,
							]
						: []),
					...(even
						? [`${nm(t)} ${v("try")} to even season series with ${nm(opp)}`]
						: []),
					...(star && star.tid === opp.tid && star.pts >= 30
						? [
								`${nm(t)} ${v("get")} another look at ${last(star)}, who dropped ${star.pts} on them`,
							].map((h) => (college ? h.replace("on them", "last time") : h))
						: []),
				],
				says: shy
					? `${The(opp)} ${v("have")} won ${allOf(theirs)} meetings this season`
					: `${The(opp)} won the last meeting ${score}${when}`,
				more:
					star && star.pts >= 28
						? `${lastSays}, ${star.tid === opp.tid ? "with" : "despite"} ${star.pts} from ${last(star)}`
						: lastSays,
			});
		}
	}
	const rematch = game.lastPlayoffs;
	if (rematch) {
		const [w, l] = rematch.winnerTid === home.tid ? [home, away] : [away, home];
		const first = meetings.length === 0;
		const what = rematch.finals ? "the finals" : "last season's playoffs";
		add({
			kind: "rematch",
			topic: "series",
			weight: playoffs
				? 14
				: rematch.finals
					? first
						? 52
						: 24
					: first
						? 24
						: 9,
			side: playoffs ? l : w,
			keeps: true,
			heads: playoffs
				? []
				: rematch.finals
					? [
							`Finals rematch: ${nm(away)} at ${nm(home)}`,
							`${nm(l)} ${v("get")} another crack at team that beat them in the finals`,
							`${nm(w)}, ${nm(l)} meet ${first ? "for first time since" : "again after"} last season's finals`,
						]
					: [
							`${nm(l)} ${v("see")} ${nm(w)} ${first ? "for first time since" : "again after"} playoff exit`,
							`Playoff rematch: ${nm(away)} at ${nm(home)}`,
							`${nm(l)} ${v("face")} team that ended their season`,
						],
			says: `${The(w)} beat ${the(l)} ${rematch.score} in ${rematch.finals ? "last season's finals" : what}`,
			more: `${The(w)} won ${rematch.finals ? "the title" : "that series"} ${rematch.score}`,
		});
	}

	for (const [t, opp] of playoffs ? [] : sides) {
		const p = t.prev;
		if (!p) {
			continue;
		}
		const margin = p.pts - p.oppPts;
		const to = p.opp ? `${college ? "" : "the "}${p.opp}` : undefined;
		if (margin <= -20) {
			add({
				kind: "bounceBack",
				topic: "lastGame",
				weight: 7 + Math.min(12, (-margin - 20) * 0.6),
				side: t,
				heads: playoffs
					? []
					: [
							`${nm(t)} ${v("look")} to bounce back from ${-margin}-point rout ${vs(t)}`,
							`Humbled by ${-margin} last time out, ${nm(t)} ${v("regroup")} ${vs(t)}`,
						],
				says: `${The(t)} lost by ${-margin} last time out${to && !playoffs ? `, to ${to}` : ""}`,
			});
		} else if (margin >= 25 && !playoffs) {
			add({
				kind: "afterRout",
				topic: "lastGame",
				weight: 6 + Math.min(10, (margin - 25) * 0.5),
				side: t,
				heads: [
					`Fresh off ${margin}-point win, ${nm(t)} ${v("take")} on ${nm(opp)}`,
					`${nm(t)} ${v("follow")} up ${margin}-point romp ${vs(t)}`,
				],
				says: `${The(t)} won ${to ? `by ${margin} over ${to}` : `by ${margin}`} last time out`,
			});
		} else if (p.pts >= 140 && !playoffs) {
			add({
				kind: "bigScore",
				topic: "lastGame",
				weight: 10 + (p.pts - 140) * 0.5,
				side: t,
				heads: [
					`After hanging ${p.pts} on ${p.opp ?? "last opponent"}, ${nm(t)} ${v("take")} on ${nm(opp)}`,
				],
				says: `${The(t)} put up ${p.pts} last time out`,
			});
		}
	}

	// ----------------------------------------------------------- THE SCHEDULE
	const [ha, hh] = [away.secondNight, home.secondNight];
	if (!playoffs && (ha || hh)) {
		const t = ha ? away : home;
		const opp = across(t);
		add({
			kind: "backToBack",
			topic: "schedule",
			weight: ha && hh ? 4 : 6,
			side: ha && hh ? undefined : opp,
			heads:
				ha && hh
					? []
					: [
							`Rested ${nm(opp)} ${v(opp === home ? "host" : "visit")} ${nm(t)} on second night of back-to-back`,
							`No rest for ${nm(t)}: second game in two nights is ${vs(t)}`,
						],
			says:
				ha && hh
					? "Both played last night"
					: `${The(t)} played last night; ${the(opp)} did not`,
		});
	}
	for (const [t, opp] of playoffs ? [] : sides) {
		const s = t.stretch;
		if (!s || s.games < (s.home ? 5 : 4)) {
			continue;
		}
		const what = s.home ? "homestand" : "road trip";
		const n = `${numWord(s.games)}-game ${what}`;
		const ending = s.game === s.games;
		if (s.game !== 1 && !ending) {
			if (s.games >= 5 && s.game >= 3) {
				add({
					kind: "trip",
					topic: "schedule",
					weight: 4,
					heads: [],
					says: `It is stop ${numWord(s.game)} of ${aNumWord(s.games)}-game ${what} for ${the(t)}, ${s.won}-${s.lost} on it so far`.replace(
						"stop",
						s.home ? "game" : "stop",
					),
				});
			}
			continue;
		}
		add({
			kind: "trip",
			topic: "schedule",
			weight: (s.home ? 5 : 8) + s.games,
			side: t,
			heads: ending
				? [
						`${nm(t)} ${v("wrap")} up ${n} ${vs(t)}`,
						s.won > s.lost
							? `${nm(t)} ${v("try")} to finish ${n} on a high ${vs(t)}`
							: s.won === s.lost
								? `${nm(t)} ${v("try")} to make it a winning ${what} ${vs(t)}`
								: `${nm(t)} ${v("try")} to salvage end of ${n} ${vs(t)}`,
					]
				: [
						`${nm(t)} ${v("open")} ${n} ${vs(t)}`,
						s.home
							? `Home cooking: ${nm(t)} ${v("start")} ${n} against ${nm(opp)}`
							: `Long road starts at ${nm(opp)} for ${nm(t)}`,
					],
			says: ending
				? `${The(t)} ${v("are")} ${s.won}-${s.lost} on ${aNumWord(s.games)}-game ${what} that ends here`
				: `It is the first of ${numWord(s.games)} straight ${s.home ? "at home" : "on the road"} for ${the(t)}`,
		});
	}

	// ------------------------------------------------------------ HOW THEY PLAY
	if (!playoffs && settled && game.numTeams) {
		const few = Math.min(5, Math.floor(game.numTeams / 6));
		const [clash] = sides
			.filter(
				([t, opp]) =>
					t.offense !== undefined &&
					opp.defense !== undefined &&
					t.offense.rank <= few &&
					opp.defense.rank <= few,
			)
			.sort(
				([a, b], [c, d]) =>
					a.offense!.rank + b.defense!.rank - c.offense!.rank - d.defense!.rank,
			);
		const place = (rank: number) => (rank === 1 ? "" : `${ordinal(rank)}-`);
		if (clash) {
			const [t, opp] = clash;
			const [o, d] = [t.offense!, opp.defense!];
			const sum = o.rank + d.rank;
			add({
				kind: "clash",
				topic: "style",
				weight: 36 - sum * 2.4,
				side: t,
				keeps: true,
				heads: [
					sum === 2
						? `${cap(league)}'s top offense meets its stingiest defense: ${nm(away)} at ${nm(home)}`
						: `High-scoring ${nm(t)} ${v("run")} into stingy ${nm(opp)} defense`,
					`Can ${nm(opp)} slow down ${nm(t)}? Elite defense meets elite offense`,
					`${poss(nm(t))} ${avg(o.per)} points a game meet ${poss(nm(opp))} wall`,
				],
				says: `${The(t)} ${v("are")} ${place(o.rank)}best in scoring at ${avg(o.per)} a game and ${the(opp)} ${place(d.rank)}best in points allowed at ${avg(d.per)}`.replace(
					"second-best in scoring",
					"second in scoring",
				),
				more: `${The(t)} ${v("score")} ${avg(o.per)} a game, ${ordinal(o.rank)} in the ${league}; ${the(opp)} ${v("allow")} ${avg(d.per)}, ${d.rank === 1 ? "the" : ordinal(d.rank)} fewest`,
			});
		} else if (
			home.offense &&
			away.offense &&
			home.offense.rank <= few &&
			away.offense.rank <= few
		) {
			add({
				kind: "shootout",
				topic: "style",
				weight: 22 - (home.offense.rank + away.offense.rank),
				side: home.offense.rank < away.offense.rank ? home : away,
				keeps: true,
				heads: [
					`Points in the forecast as high-scoring ${nm(away)} ${v("visit")} ${nm(home)}`,
					`${nm(away)}, ${nm(home)} bring two of ${league}'s top offenses to ${city ?? nm(home)}`,
				],
				says: `Both are among the ${league}'s top ${numWord(few)} in scoring`,
				more: `${The(away)} ${v("score")} ${avg(away.offense.per)} a game, ${the(home)} ${avg(home.offense.per)}`,
			});
		} else if (
			home.defense &&
			away.defense &&
			home.defense.rank <= few &&
			away.defense.rank <= few
		) {
			add({
				kind: "slugfest",
				topic: "style",
				weight: 19 - (home.defense.rank + away.defense.rank),
				side: home.defense.rank < away.defense.rank ? home : away,
				keeps: true,
				heads: [
					`Points at a premium when stingy ${nm(away)} ${v("visit")} ${nm(home)}`,
					`Two of ${league}'s best defenses dig in${inCity}`,
				],
				says: `Both are among the ${league}'s top ${numWord(few)} in points allowed`,
				more: `${The(away)} ${v("allow")} ${avg(away.defense.per)} a game, ${the(home)} ${avg(home.defense.per)}`,
			});
		} else {
			for (const [t] of sides) {
				if (t.offense?.rank === 1) {
					add({
						kind: "topOffense",
						topic: "style",
						weight: 9,
						side: t,
						keeps: true,
						heads: [
							`${nm(across(t))} ${v("try")} to slow ${nm(t)}, ${league}'s top-scoring team`,
						],
						says: `${The(t)} ${v("lead")} the ${league} in scoring at ${avg(t.offense.per)} a game`,
					});
				} else if (t.defense?.rank === 1) {
					add({
						kind: "topDefense",
						topic: "style",
						weight: 9,
						side: t,
						keeps: true,
						heads: [
							`${nm(across(t))} ${v("take")} on ${nm(t)}, ${league}'s stingiest defense`,
						],
						says: `Nobody allows fewer points than ${the(t)}, ${avg(t.defense.per)} a game`,
					});
				}
			}
		}
	}

	// ------------------------------------------------------------------ THE LINE
	if (game.spread !== undefined && !playoffs) {
		const line = Math.abs(game.spread);
		const [fav, dog] = game.spread > 0 ? [home, away] : [away, home];
		if (line >= UNDERDOG && enough) {
			add({
				kind: "underdog",
				topic: "line",
				weight: 5 + Math.min(4, (line - UNDERDOG) / 3),
				side: dog,
				heads: [
					`${nm(dog)}, ${line}-point underdogs, ${v("chase")} upset ${vs(dog)}`,
					`${nm(dog)} ${v("hope")} to spring a surprise on heavily favored ${nm(fav)}`,
				].map((h) => (college ? h.replace("underdogs", "underdog") : h)),
				says: `${The(fav)} ${v("are")} favored by ${line}`,
			});
		} else if (line <= 1) {
			add({
				kind: "pickEm",
				topic: "line",
				weight: 4,
				heads: [],
				says: "It is as close to a coin flip as the line gets",
			});
		}
	}

	// ----------------------------------------------------------------- THE MEN
	const [h, a] = [home.man, away.man];
	const both = `${a ? last(a) : ""} and ${h ? last(h) : ""}`;
	if (enough && h && a && h.pts >= BIG_SCORER && a.pts >= BIG_SCORER) {
		const oneTwo =
			(h.ptsRank === 1 && a.ptsRank === 2) ||
			(h.ptsRank === 2 && a.ptsRank === 1);
		const topFive = (h.ptsRank ?? 99) <= 5 && (a.ptsRank ?? 99) <= 5;
		const star = a.pts > h.pts ? away : home;
		add({
			kind: "duel",
			topic: "stars",
			weight:
				(oneTwo ? 40 : topFive ? 26 : 17) +
				(h.pts + a.pts - 2 * BIG_SCORER) * 0.8,
			side: star,
			keeps: true,
			heads: [
				oneTwo
					? `${cap(league)}'s top two scorers square off: ${last(a)} meets ${last(h)}`
					: `${last(a)}, at ${avg(a.pts)} a game, meets ${last(h)}, at ${avg(h.pts)}`,
				`Star power${inCity}: ${last(a)} against ${last(h)}`,
				`${last(a)}, ${last(h)} go head to head as ${nm(away)} ${v("visit")} ${nm(home)}`,
			],
			says: `${cap(both)} are ${oneTwo ? `first and second in the ${league} in scoring` : topFive ? `both in the ${league}'s top five in scoring` : `both over ${Math.floor(Math.min(h.pts, a.pts))} a game`}`,
			more: `${last(a)} is ${a.ptsRank && a.ptsRank <= 10 ? `${ordinal(a.ptsRank)} in the ${league} at` : "at"} ${avg(a.pts)} a game, ${last(h)} ${h.ptsRank && h.ptsRank <= 10 ? `${ordinal(h.ptsRank)} at` : "at"} ${avg(h.pts)}`,
		});
	}
	const rookies = [away, home].map((t) =>
		(t.men ?? []).find((m) => m.rookiePick !== undefined && m.rookiePick <= 5),
	);
	if (!playoffs && rookies[0] && rookies[1]) {
		const [ra, rh] = [rookies[0], rookies[1]];
		const [hi, lo] = ra.rookiePick! < rh.rookiePick! ? [ra, rh] : [rh, ra];
		add({
			kind: "rookies",
			topic: "stars",
			weight:
				(hi.rookiePick === 1 && lo.rookiePick === 2 ? 32 : 17) -
				(meetings.length > 0 ? 12 : 0) +
				Math.min(6, (hi.pts + lo.pts) / 8),
			side: sideOfMan(hi, home, away),
			man: hi,
			keeps: true,
			heads: [
				`No. ${hi.rookiePick} pick ${last(hi)} meets No. ${lo.rookiePick} pick ${last(lo)}`,
				`Prized rookies ${last(ra)}, ${last(rh)} meet${inCity}`,
			],
			says: `It matches No. ${hi.rookiePick} pick ${last(hi)} and No. ${lo.rookiePick} pick ${last(lo)}`,
			more:
				gamesOf(home) > 0 && hi.pts > 0
					? `${last(hi)} is averaging ${avg(hi.pts)} points as a rookie, ${last(lo)} ${avg(lo.pts)}`
					: undefined,
		});
	}

	for (const [t, opp] of sides) {
		const isStar = (m: PreviewMan) => m.pid === t.man?.pid;
		for (const m of t.men ?? (t.man ? [t.man] : [])) {
			const n = last(m);
			const own = { side: t, man: m, topic: `man${m.pid}` };
			const level = m.level ?? m.pts;
			// Back where he used to play, or new here.
			if (m.former && level >= 10) {
				const via = m.former.via === "trade" ? "trade" : "leaving";
				add({
					...own,
					kind: "former",
					weight: 16 + Math.min(18, level * 0.7),
					keeps: true,
					heads: [
						t === away
							? `${n} returns to face former team as ${nm(t)} ${v("visit")} ${nm(opp)}`
							: `${n} sees former team for first time as ${nm(t)} ${v("host")} ${nm(opp)}`,
						`${n} meets old teammates when ${nm(t)} ${v("play")} ${nm(opp)}`,
						`${n} faces ${opp.name} for first time since ${via}`,
					],
					says: `${n} faces ${the(opp)} for the first time since ${via === "trade" ? "they made the trade" : "leaving"}`,
					more:
						m.pts > 0
							? `${n} is averaging ${avg(m.pts)} points for ${the(t)}`
							: undefined,
				});
			}
			if (m.debut && m.debut.pts >= 10) {
				add({
					...own,
					kind: "debut",
					topic: "debut",
					weight: 18 + Math.min(18, m.debut.pts * 0.7),
					heads: [
						`${n} in line for ${t.name} debut ${vs(t)}`,
						`${nm(t)} set to unveil ${n} ${vs(t)}`,
					],
					says: `${n} is in line for a first game with ${the(t)}`,
					more: m.debut.from
						? `${n} averaged ${avg(m.debut.pts)} points for the ${m.debut.from}`
						: undefined,
				});
			}
			if (m.back && level >= 12) {
				add({
					...own,
					kind: "back",
					weight:
						10 + Math.min(16, level * 0.5) + Math.min(8, m.back.games / 3),
					heads: [
						`${n} due back for ${nm(t)} ${vs(t)}`,
						`${nm(t)} ${v("expect")} ${n} back after ${numWord(m.back.games)} games out`,
					],
					says: `${n} is due back after missing ${numWord(m.back.games)} games`,
				});
			}
			if (m.mark) {
				const { stat, at, need } = m.mark;
				const name = MARK_NAMES[stat];
				const big =
					stat === "pts" ? at / 1000 : stat === "tp" ? at / 160 : at / 500;
				add({
					...own,
					kind: "mark",
					weight: 6 + Math.min(34, big * 1.6),
					heads: [
						`${n} ${need} ${need === 1 ? name.slice(0, -1) : name} shy of ${at.toLocaleString("en-US")} going into game ${vs(t)}`,
						`${n} closes in on ${at.toLocaleString("en-US")} career ${name} ${vs(t)}`,
					],
					says: `${n} needs ${need} for ${at.toLocaleString("en-US")} career ${name}`,
					more: `${n} averages ${avg(m[stat === "tp" ? "tp" : stat] ?? 0)} ${name} a game`,
				});
			}
			if (playoffs || gamesOf(t) < 3) {
				continue;
			}
			// What he's been doing lately.
			const lg = m.lastGame;
			if (lg && lg.pts >= 40) {
				add({
					...own,
					kind: "bigNight",
					weight: 14 + (lg.pts - 40) * 0.9,
					heads: [
						`What does ${n} do for an encore? ${lg.pts} last time, ${nm(opp)} next`,
						`${n} follows up ${lg.pts}-point night ${vs(t)}`,
						`Coming off ${lg.pts} points, ${n} leads ${nm(t)} ${t === away ? "into" : "against"} ${t === away ? (city ?? nm(opp)) : nm(opp)}`,
					],
					says: `${n} went for ${lg.pts} last time out`,
				});
			} else if (lg && lg.pts >= 10 && lg.reb >= 10 && lg.ast >= 10) {
				add({
					...own,
					kind: "tripleDouble",
					weight: isStar(m) ? 11 : 13,
					heads: [
						`${n} brings triple-double form into game ${vs(t)}`,
						`Fresh off a triple-double, ${n} faces ${nm(opp)}`,
					],
					says: `${n} is coming off a triple-double: ${lg.pts} points, ${lg.reb} rebounds, ${lg.ast} assists`,
				});
			}
			if ((m.thirties ?? 0) >= 3) {
				add({
					...own,
					kind: "thirties",
					weight: 15 + m.thirties! * 3,
					heads: [
						`${n} goes for ${ordinal(m.thirties! + 1)} straight 30-point game ${vs(t)}`,
						`${n} is on a tear, and ${nm(opp)} ${v("are")} next`,
					],
					says: `${n} has scored 30 or more in ${numWord(m.thirties!)} straight`,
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
					heads: [
						`${nm(opp)} ${v("catch")} ${n} at a bad time: ${avg(m.last5)} a game over last five`,
						`Red-hot ${n} leads ${nm(t)} ${vs(t)}`,
						`${n} is heating up as ${nm(t)} ${v(t === away ? "visit" : "host")} ${nm(opp)}`,
					],
					says: `${n} is averaging ${avg(m.last5)} points over the last five`,
				});
			} else if ((m.doubles ?? 0) >= 8) {
				add({
					...own,
					kind: "doubles",
					weight: 6 + m.doubles! * 0.4,
					heads: [
						`${n} takes streak of ${m.doubles} double-doubles into game ${vs(t)}`,
					],
					says: `${n} has ${numWord(m.doubles!)} double-doubles in a row`,
				});
			}
			if (gamesOf(t) >= SETTLED_GAMES) {
				const tops = [
					m.ptsRank === 1 ? ("pts" as const) : undefined,
					m.rebRank === 1 ? ("reb" as const) : undefined,
					m.astRank === 1 ? ("ast" as const) : undefined,
				].filter((x) => x !== undefined);
				const stat = tops[0];
				if (stat) {
					const word = { pts: "scorer", reb: "rebounder", ast: "passer" }[stat];
					const unit = { pts: "points", reb: "rebounds", ast: "assists" }[stat];
					add({
						...own,
						kind: `lead-${stat}`,
						weight: stat === "pts" ? 15 : 8,
						keeps: true,
						heads: [
							`${nm(opp)} ${v("get")} their turn against ${n}, ${league}'s top ${word}`.replace(
								"their",
								college ? "its" : "their",
							),
							`${n}, ${league}'s leading ${word}, ${t === away ? `comes to ${city ?? nm(opp)}` : `hosts ${nm(opp)}`}`,
						],
						says: `${n} leads the ${league} in ${unit} at ${avg(m[stat])} a game`,
						more: `${n} averages ${avg(m[stat])} ${unit} a game`,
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
					keeps: true,
					heads: [
						`${nm(opp)} ${v("try")} to contain ${n}, averaging ${avg(m.pts)}`,
						`${n} and ${avg(m.pts)} points a game ${t === away ? `come to ${city ?? nm(opp)}` : `await ${nm(opp)}`}`,
						`High-scoring ${n} leads ${nm(t)} ${vs(t)}`,
					],
					says: `${n} is ${ordinal(m.ptsRank)} in the ${league} in scoring at ${avg(m.pts)} a game`,
				});
			}
			if (m.mvp) {
				add({
					...own,
					kind: "mvp",
					weight: 9 + (gamesOf(t) < ENOUGH_GAMES ? 5 : 0),
					keeps: true,
					heads: [
						t === away
							? `Reigning MVP ${n} comes to ${city ?? nm(opp)} with ${nm(t)}`
							: `Reigning MVP ${n}, ${nm(t)} host ${nm(opp)}`,
					],
					says: `${n} is the reigning MVP`,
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
					keeps: true,
					heads: [
						`${n} has owned ${nm(opp)}: ${avg(m.versus.avg)} a game this season`,
						`${nm(opp)} still ${v("search")} for answer to ${n}`,
					],
					says: `${n} is averaging ${avg(m.versus.avg)} against ${the(opp)} this season`,
				});
			}
		}
		// The man who won't be there.
		const missing = t.out?.[0];
		if (missing && missing.pts >= 15) {
			const n = last(missing);
			add({
				kind: "missing",
				topic: "health",
				weight:
					2 +
					(missing.pts - 15) * 0.7 +
					(missing.fresh ? 9 : 0) +
					(playoffs ? 12 : 0),
				side: t,
				heads: playoffs
					? []
					: missing.fresh
						? [
								`${nm(t)} ${v("begin")} life without ${n} ${vs(t)}`,
								`Down ${n}, ${nm(t)} ${v("turn")} to ${t.man ? last(t.man) : "bench"} ${vs(t)}`,
							]
						: [
								`Short-handed ${nm(t)} ${v("carry")} on without ${n} ${vs(t)}`,
								`${nm(t)} still without ${n} ${vs(t)}`,
							],
				says: `${The(t)} ${v("are")} without ${n}, ${avg(missing.pts)} points a game`,
				more: `${n} (${lowerInjury(missing.type)}) averages ${avg(missing.pts)} points`,
			});
		}
	}

	// ------------------------------------------------------ ONLY EVER UNDER ONE
	const under = (topic: string, weight: number, says: string) => {
		add({ kind: topic, topic, weight, heads: [], says, keeps: true });
	};
	if (playoffs) {
		const inSeries = [away, home].map((t) =>
			(t.men ?? [])
				.filter((m) => m.inSeries !== undefined)
				.reduce<PreviewMan | undefined>(
					(best, m) => (m.inSeries! > (best?.inSeries ?? 0) ? m : best),
					undefined,
				),
		);
		if (meetings.length >= 2 && inSeries[0] && inSeries[1]) {
			const [sa, sh] = [inSeries[0], inSeries[1]];
			under(
				"seriesMen",
				18,
				`${last(sa)} is averaging ${avg(sa.inSeries!)} in the series, ${last(sh)} ${avg(sh.inSeries!)}`,
			);
		}
		const close = meetings.filter((m) => Math.abs(m.home - m.away) <= 5).length;
		if (meetings.length >= 3 && close >= 3) {
			under(
				"seriesClose",
				14,
				`${cap(numWord(close))} of the ${numWord(meetings.length)} games have been decided by five points or fewer`,
			);
		}
		const met = game.regularSeries;
		if (!underWay && met && met.home + met.away > 0) {
			const [most, few, t] =
				met.home >= met.away
					? [met.home, met.away, home]
					: [met.away, met.home, away];
			under(
				"regularSeries",
				12,
				most === few
					? `They split ${numWord(most + few)} games in the regular season`
					: few === 0 && most === 1
						? `${The(t)} won their only regular-season meeting`
						: few === 0
							? `${The(t)} won ${allOf(most)} regular-season meetings`
							: `${The(t)} won ${numWord(most)} of ${numWord(most + few)} in the regular season`,
			);
		}
	} else if (enough) {
		if (game.meetings?.length === 0) {
			under(
				"firstMeeting",
				2,
				game.meetingsLeft === 0
					? "It is their only meeting of the season"
					: `It is the first of ${numWord(game.meetingsLeft! + 1)} meetings this season`,
			);
		}
		if (settled && home.last10 && away.last10) {
			under(
				"streak",
				1.5,
				`${The(away)} ${v("are")} ${rec(away.last10)} in ${college ? "the" : "their"} last 10, ${the(home)} ${rec(home.last10)}`,
			);
		}
	}
	if (h && a && h.pts > 0 && a.pts > 0 && !underWay) {
		under(
			"leadingMen",
			1,
			`${last(a)} averages ${avg(a.pts)} points for ${the(away)}, ${last(h)} ${avg(h.pts)} for ${the(home)}`,
		);
	}

	// ------------------------------------------------------------ NOTHING ELSE
	const best = (h?.pts ?? 0) > (a?.pts ?? 0) ? home : away;
	const anyPoll = home.poll !== undefined || away.poll !== undefined;
	add({
		kind: "plain",
		topic: "plain",
		weight: college ? 5 : (pct(home) + pct(away)) * 4,
		keeps: true,
		...(anyPoll ? {} : { plain: true as const }),
		side: college
			? (away.poll ?? Infinity) < (home.poll ?? Infinity)
				? away
				: home
			: best,
		heads: college
			? [`${nm(away)} at ${nm(home)}`, `${nm(away)} visits ${nm(home)}`]
			: enough && h && a
				? [
						`${last(a)} and ${away.name} visit ${last(h)} and ${home.name}`,
						`${home.name} host ${last(a)} and ${away.name}`,
						`${last(h)}, ${home.name} welcome ${away.name}`,
					]
				: [`${away.name} visit ${home.name}`, `${home.name} host ${away.name}`],
	});

	if (college) {
		rankedStorylines(game, nm, add);
	}
	return out;
};

const sideOfMan = (m: { tid: number }, home: PreviewSide, away: PreviewSide) =>
	m.tid === home.tid ? home : away;
const manOf = (
	m: { pid: number; tid: number },
	home: PreviewSide,
	away: PreviewSide,
) => {
	const t = sideOfMan(m, home, away);
	return (t.men ?? []).find((x) => x.pid === m.pid);
};

// A ranked school's night, by the two places in the Top 25.
const rankedStorylines = (
	{ home, away, spread }: PreviewGame,
	nm: (t: PreviewSide) => string,
	add: (s: Storyline) => void,
) => {
	const [hp, ap] = [home.poll, away.poll];
	if (hp === undefined && ap === undefined) {
		return;
	}
	const both = hp !== undefined && ap !== undefined;
	const better = (ap ?? Infinity) < (hp ?? Infinity) ? away : home;
	const other = better === home ? away : home;
	add({
		kind: "ranked",
		topic: "poll",
		weight: both ? 40 : 20,
		side: better,
		keeps: true,
		heads: both
			? [
					`${nm(away)} at ${nm(home)}`,
					hp <= 10 && ap <= 10
						? `Top-10 showdown: ${nm(away)} at ${nm(home)}`
						: `Ranked foes meet as ${nm(away)} visits ${nm(home)}`,
					`${nm(better)} gets a test from ${nm(other)}`,
				]
			: Math.abs(spread ?? 0) <= 5
				? [
						other === home
							? `${nm(better)} walks into a trap at ${nm(other)}`
							: `Upset watch: ${nm(other)} at ${nm(better)}`,
						`${nm(away)} at ${nm(home)}`,
					]
				: [
						`${nm(away)} at ${nm(home)}`,
						`Unranked ${nm(other)} takes its shot at ${nm(better)}`,
					],
	});
};

// How much of a story a school's game is on the night, by the poll: both
// ranked first, and a rout in the making last.
export const collegeWeight = ({ home, away, spread }: PreviewGame) => {
	let weight = 5;
	for (const t of [home, away]) {
		if (t.poll !== undefined) {
			weight += 26 - t.poll;
		}
	}
	if (home.poll !== undefined && away.poll !== undefined) {
		weight += 25;
	}
	// (Half the Top 25's early nights are buy games: the close one first.)
	return spread === undefined
		? weight
		: weight * Math.max(0.2, 1 - Math.abs(spread) / ROUT);
};

// ------------------------------------------------------------- THE PLAYOFFS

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

// A playoff game's storyline is its series: where it stands and what tonight
// can do to it. (Their season's other storylines go under it.)
export const seriesStoryline = (game: PreviewGame): Storyline | undefined => {
	const { home, away, toWin } = game;
	if (
		toWin === undefined ||
		home.series === undefined ||
		away.series === undefined
	) {
		return undefined;
	}
	const v = (verb: string) => (game.college ? third(verb) : verb);
	const the = (t: PreviewSide) => (game.college ? t.name : `the ${t.name}`);
	const The = (t: PreviewSide) => cap(the(t));
	const at = `${away.name} at ${home.name}`;
	const city = game.college ? undefined : placeName(home.region);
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
						more: "The loser gets one more chance",
					}
				: p.kind === "second"
					? {
							...base,
							weight: 78,
							heads: [
								`${at}, loser goes home`,
								`Lose and out: ${away.name}, ${home.name} fight to extend season`,
							],
							more: "The winner plays once more for the last playoff spot",
						}
					: {
							...base,
							weight: 88,
							heads: [
								`${at}, for the last playoff spot`,
								`One spot left, and ${away.name}, ${home.name} both want it`,
							],
							more: "The loser's season is over",
						};
		}
		return {
			...base,
			weight: 90,
			heads: game.finals
				? [`${at}, one game for the title`]
				: [`${at}, winner moves on`],
		};
	}
	const number = home.series + away.series + 1;
	const [lead, trail] =
		home.series >= away.series ? [home, away] : [away, home];
	const [hi, lo] = [lead.series!, trail.series!];
	const so = game.meetings ?? [];
	const lastOne = so.at(-1);
	const score = lastOne
		? `${Math.max(lastOne.home, lastOne.away)}-${Math.min(lastOne.home, lastOne.away)}`
		: undefined;
	const lastWinner = lastOne
		? lastOne.home > lastOne.away
			? home
			: away
		: undefined;
	// How the last one went, for under the headline.
	const lastSays =
		lastWinner && score
			? `${The(lastWinner)} won Game ${number - 1} ${score}${lastOne!.ot ? " in overtime" : ""}${lastOne!.star && lastOne!.star.pts >= 28 ? `, ${lastOne!.star.tid === lastWinner.tid ? "with" : "despite"} ${lastOne!.star.pts} from ${lastOne!.star.name}` : ""}`
			: undefined;
	// Straight wins, ending with the last game.
	let run = 0;
	for (const m of so.toReversed()) {
		if ((m.home > m.away ? home : away) !== lastWinner) {
			break;
		}
		run += 1;
	}
	const homeOnly = so.length >= 3 && so.every((m) => m.homeWon);
	const seeds =
		lead.seed !== undefined &&
		trail.seed !== undefined &&
		lead.seed - trail.seed >= 3;
	const title = game.finals;
	const drought = (t: PreviewSide) =>
		t.titleDrought && t.titleDrought.years >= 8
			? t.titleDrought.since
				? `${The(t)} last won it all ${t.titleDrought.years} years ago`
				: `${The(t)} ${v("have")} gone at least ${t.titleDrought.years} seasons without a title`
			: undefined;

	if (number === 2 * toWin - 1) {
		return {
			...base,
			weight: 100,
			heads: [
				`${at} in a deciding Game ${number}`,
				title
					? `One game for the title: ${away.name}, ${home.name} reach Game ${number}`
					: `Winner take all: ${away.name}, ${home.name} go to Game ${number}`,
				...(next && !title
					? [
							`Spot in ${next} rides on Game ${number} ${city ? `in ${city}` : `at ${home.name}`}`,
						]
					: []),
			],
			more: homeOnly
				? "The home team has won every game so far"
				: run >= 2 && lastWinner
					? `${The(lastWinner)} ${v("have")} won ${numWord(run)} straight to get here`
					: lastSays,
		};
	}
	if (hi === toWin - 1) {
		const sweep = lo === 0;
		const force = lo === hi - 1;
		return {
			...base,
			weight: 80 + lo * 3 + (title ? 10 : 0),
			side: lead,
			heads: title
				? [
						`${lead.name} one win from the title, up ${hi}-${lo} on ${trail.name}`,
						`${lead.name} can win it all in Game ${number} ${lead === home ? "at home" : `at ${home.name}`}`,
						`${trail.name} ${v("try")} to keep ${lead.name} from the title in Game ${number}`,
					]
				: [
						...(seeds
							? [
									`No. ${lead.seed} seed ${lead.name} one win from knocking out No. ${trail.seed} ${trail.name}`,
								]
							: []),
						sweep
							? `${lead.name} ${v("go")} for sweep of ${trail.name} in Game ${number}`
							: `${lead.name} can finish off ${trail.name} in Game ${number}`,
						force
							? `${trail.name} ${v("try")} to force Game ${number + 1} ${trail === home ? "at home" : `at ${home.name}`}`
							: `${trail.name} ${v("face")} elimination ${trail === home ? "at home" : `at ${home.name}`}, down ${hi}-${lo}`,
						`${trail.name} ${v("try")} to keep season alive against ${lead.name}`,
					],
			more:
				(title ? drought(lead) : undefined) ??
				(run >= 2 && lastWinner && !sweep
					? `${The(lastWinner)} ${v("have")} won ${numWord(run)} straight`
					: lastSays),
		};
	}
	if (hi === 0) {
		const [hs, as] = [home.seed, away.seed];
		return {
			...base,
			weight: 55 + (title ? 20 : 0),
			side: home,
			heads: [
				title
					? `${away.name} and ${home.name} open the finals`
					: `${away.name} and ${home.name} open their series`,
				...(title ? [`The finals begin: ${at}`] : []),
				...(hs !== undefined && as !== undefined && hs !== as && !title
					? [`No. ${as} ${away.name} at No. ${hs} ${home.name} in Game 1`]
					: []),
				`${home.name} ${v("host")} ${away.name} in Game 1${title ? " of the finals" : ""}`,
			],
			more: title ? (drought(away) ?? drought(home)) : undefined,
		};
	}
	if (hi === lo) {
		return {
			...base,
			weight: 65 + hi * 4 + (title ? 15 : 0),
			heads: [
				`${away.name}, ${home.name} tied ${hi}-${lo} going into Game ${number}`,
				`Control of ${title ? "the finals" : "the series"} up for grabs in Game ${number} ${city ? `in ${city}` : `at ${home.name}`}`,
				...(number === 2 * toWin - 3
					? [
							`Pivotal Game ${number}: ${away.name} at ${home.name}, ${hi}-${lo}`,
						]
					: []),
			],
			more: homeOnly
				? "The home team has won every game so far"
				: run >= 2 && lastWinner
					? `${The(lastWinner)} ${v("have")} won ${numWord(run)} straight to tie it`
					: lastSays,
		};
	}
	return {
		...base,
		weight: 60 + hi * 3 + (title ? 15 : 0),
		side: trail,
		heads: [
			`${trail.name} ${v("try")} to cut into ${poss(lead.name)} ${hi}-${lo} lead`,
			hi === 1
				? `${lead.name} ${v("aim")} for 2-0 lead ${lead === home ? "over" : "at"} ${trail.name}`
				: `${lead.name} can go up ${hi + 1}-${lo} on ${trail.name} in Game ${number}`,
			...(trail === home && lo === 0 && hi >= 2
				? [`${trail.name} ${v("come")} home down ${hi}-0 to ${lead.name}`]
				: lo === hi - 1
					? [`${trail.name} can pull even with ${lead.name} in Game ${number}`]
					: []),
		],
		more:
			run >= 2 && lastWinner && lo > 0
				? `${The(lastWinner)} ${v("have")} won ${numWord(run)} straight`
				: lastSays,
	};
};
