import { menStorylines } from "./previewMen.ts";
import type {
	PreviewGame,
	PreviewMeeting,
	PreviewSide,
} from "./gamePreviews.ts";
import {
	allOf,
	avg,
	confShort,
	count,
	ENOUGH_GAMES,
	gamesOf,
	gamesText,
	playedLast,
	lineText,
	LONG_STREAK,
	pct,
	rec,
	scoreOf,
	SETTLED_GAMES,
	whenOf,
	wordsOf,
	type Storyline,
	type Words,
} from "./previewWords.ts";
import { cap, numWord, ordinal, poss } from "./recapText.ts";

// EVERYTHING THERE IS TO SAY OF A GAME TO COME. Each storyline is one thing
// true of the game going in (first place on the line, a man back at his old
// club, the best offense at the best defense), with the headlines that could
// tell it, the ways a preview could open with it, a sentence for when it
// follows another, and a weight: how much more of a story it is than the
// game's others. gamePreviews.ts picks and puts them together. Nothing is
// guessed: a storyline whose facts aren't there isn't told, and nobody is
// said to feel or think anything.
//
// (The players' storylines are in previewMen.ts, a playoff series' in
// previewSeries.ts.)

// A line this long and a ranked school's night is a formality.
const ROUT = 25;
const UNDERDOG = 9;

export const storylinesOf = (game: PreviewGame): Storyline[] => {
	const words = wordsOf(game);
	const { college, city, inCity, league, across, nm, the, v, vs, at } = words;
	const { result, resultNoun, last } = words;
	const { home, away } = game;
	const out: Storyline[] = [];
	const add = (s: Storyline) => {
		out.push(s);
	};
	const enough = gamesOf(home) >= ENOUGH_GAMES && gamesOf(away) >= ENOUGH_GAMES;
	const settled =
		gamesOf(home) >= SETTLED_GAMES && gamesOf(away) >= SETTLED_GAMES;
	// How far into the season it is, 0 to 1: a race is more of one late.
	const far = Math.min(
		1,
		Math.min(gamesOf(home), gamesOf(away)) / (game.numGames ?? 82),
	);
	const leftOf = (t: PreviewSide) =>
		game.numGames === undefined ? undefined : game.numGames - gamesOf(t);
	const sides = [
		[away, home],
		[home, away],
	] as const;
	const playoffs = game.toWin !== undefined;
	// A series past its first game is told by its games.
	const underWay = playoffs && (home.series ?? 0) + (away.series ?? 0) > 0;
	const where = (t: PreviewSide) =>
		t.conf === undefined ? undefined : confShort(t.conf, college);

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
		const records = ["record:h", "record:a"];
		if (home.conf !== undefined && home.conf === away.conf) {
			const conf = where(home)!;
			const left = leftOf(next);
			const withLeft =
				left !== undefined && left <= 25 && left >= 2
					? ` with ${count(left, "game")} left`
					: "";
			// (A win makes up a game: first place can change hands.)
			if (hi === 1 && lo === 2 && gap <= 1) {
				add({
					kind: "firstPlace",
					topic: "standing",
					uses: records,
					weight: 50 + far * 30,
					side: top,
					heads: [
						`First place in ${conf} is on the line${inCity}`,
						gap <= 0
							? `${nm(away)}, ${nm(home)} play for sole possession of first`
							: gap < 1
								? `${nm(next)} can take over first in ${conf} with a win`
								: `${nm(next)} can catch ${nm(top)} for first in ${conf}`,
						`Top spot in ${conf} at stake as ${nm(away)} ${v("visit")} ${nm(home)}`,
					],
					opens:
						gap <= 0
							? [
									`Nothing separates {h} and {a} at the top of ${conf}, and only one of them stays there after {tonight}.`,
									`Two teams are tied for the lead in ${conf}, and they get each other {tonight}. {h} {h:are} ${rec(home)}, {a} ${rec(away)}.`,
								]
							: gap < 1
								? [
										`{t} {t:have} the lead in ${conf}, but only by half a game. If {o} {o:win} {tonight}, it belongs to {othem}.`,
										`Half a game is all {t} {t:have} on {o} in ${conf}. A loss {tonight} and first place is gone.`,
									]
								: [
										`{t} {t:lead} ${conf} by one game, and the team chasing {them} is on the other bench {tonight}.`,
										`{o} {o:have} been looking up at {t} in ${conf}. One win {tonight} and the two are even.`,
									],
					says: [
						gap <= 0
							? `the two teams are level at the top of ${conf}`
							: `{t} {t:lead} ${conf} by ${gamesText(gap)} over {o}`,
					],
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
					uses: records,
					weight: 24 + far * 34,
					side: next,
					heads: [
						`${nm(next)} ${v("chase")} ${nm(top)} for ${cut.name} in ${conf}`,
						`${cap(cut.name)} in ${conf} is up for grabs${inCity}`,
						`${nm(top)} ${v("try")} to hold off ${nm(next)} for ${cut.name}`,
					],
					opens:
						gap <= 0
							? [
									`There is one spot and two teams for it. {h} and {a} are tied for the ${cut.name} in ${conf}${withLeft}.`,
									`{t} and {o} have the same claim to the ${cut.name} in ${conf}. By the end of {tonight}, one of them has the better one.`,
								]
							: [
									`{o} {o:hold} the ${cut.name} in ${conf}, and the team trying to take it is {t}, ${gamesText(gap)} back${withLeft}.`,
									`The ${cut.name} in ${conf} belongs to {o} for now. {t} {t:are} ${gamesText(gap)} behind${withLeft} and {t:get} to do something about it {tonight}.`,
								],
					says: [
						gap <= 0
							? `the two teams are tied for the ${cut.name} in ${conf}`
							: `{o} {o:hold} the ${cut.name} in ${conf}, ${gamesText(gap)} up on {t}`,
					],
				});
			} else if (lo - hi <= 2 && lo <= 8 && gap <= 1.5 && settled) {
				add({
					kind: "closeRace",
					topic: "standing",
					weight: 13 + far * 20 + (hi <= 3 ? 6 : 0),
					side: top,
					heads: [
						gap <= 0
							? `Nothing between ${nm(away)} and ${nm(home)} in ${conf}`
							: `${nm(next)} ${v("close")} in on ${nm(top)} in ${conf}`,
						`${cap(ordinal(away.rank))}-place ${nm(away)} ${v("visit")} ${ordinal(home.rank)}-place ${nm(home)}`,
						`${nm(away)}, ${nm(home)} jockey for position in ${conf}`,
					],
					opens:
						gap <= 0
							? [
									`{t} and {o} are dead even in ${conf}, which makes this one count double.`,
									`Look at the standings in ${conf} and {t} and {o} are side by side. {tonight} breaks the tie.`,
								]
							: [
									`Only ${gamesText(gap)} ${gap > 1 ? "separate" : "separates"} {t}, ${ordinal(hi)} in ${conf}, from {o} in ${ordinal(lo)}, so this one counts double.`,
									`{t} {t:sit} ${ordinal(hi)} in ${conf} and {o} ${ordinal(lo)}, ${gamesText(gap)} apart. A win {tonight} goes a long way for either.`,
								],
					says: [
						gap <= 0
							? `the two teams are even in ${conf}`
							: `only ${gamesText(gap)} ${gap > 1 ? "separate" : "separates"} the two teams in ${conf}`,
					],
				});
			}
		} else if (hi === 1 && lo === 1) {
			const lead = (t: PreviewSide) => {
				const conf = where(t)!;
				return /^the (East|West|North|South)$/.test(conf)
					? `${conf.slice(4)}-leading ${nm(t)}`
					: nm(t);
			};
			add({
				kind: "leadersMeet",
				topic: "standing",
				uses: records,
				weight: 48 + far * 16,
				side: pct(away) > pct(home) ? away : home,
				heads: [
					`${lead(away)} ${v("visit")} ${lead(home)}`,
					`Conference leaders meet as ${nm(away)} ${v("visit")} ${nm(home)}`,
					`Best of ${where(away)}, best of ${where(home)} meet${inCity}`,
				],
				opens: [
					`The best team in ${where(away)} so far meets the best in ${where(home)}. {a} {a:are} ${rec(away)}, {h} ${rec(home)}.`,
					`{a} {a:lead} ${where(away)} at ${rec(away)}. {h} {h:lead} ${where(home)} at ${rec(home)}. They get each other {tonight}.`,
				],
				says: ["both lead their conferences"],
			});
		}
	}

	for (const [t, opp] of sides) {
		const own = {
			side: t,
			topic: `record:${at(t)}`,
		};
		const conf = where(t);
		// What a win tonight settles, or a loss.
		if (t.clinch) {
			const what =
				t.clinch === "top"
					? `the top seed${conf && game.cuts ? ` in ${conf}` : ""}`
					: t.clinch === "playoffs"
						? "a playoff spot"
						: "at least a play-in spot";
			add({
				kind: "clinch",
				topic: "standing",
				uses: [own.topic],
				weight: t.clinch === "top" ? 70 : t.clinch === "playoffs" ? 58 : 34,
				side: t,
				good: true,
				heads: [
					`${nm(t)} can clinch ${what} with win ${vs(t)}`,
					`${nm(t)} one win from clinching ${what}`,
					`${cap(what)} there for ${nm(t)} to clinch ${vs(t)}`,
				],
				opens: [
					`One more win and ${what} belongs to {t!}, {who} can finish the job {tonight} against {o}.`,
					`{t} {t:are} ${rec(t)} and a win away from locking up ${what}. {o}, ${rec(opp)}, {o:are} all that is in the way {tonight}.`,
					`{t} can wrap up ${what} {tonight}. All it takes is a win over {o}.`,
				],
				says: [`{t} can clinch ${what} with a win`],
			});
		} else if (t.lastStand) {
			add({
				kind: "lastStand",
				topic: "standing",
				uses: [own.topic],
				weight: 44,
				side: t,
				good: false,
				heads: [
					`${nm(t)}, a loss from elimination, ${v("make")} last stand ${vs(t)}`,
					`Season on the line for ${nm(t)} ${vs(t)}`,
					`${nm(t)} ${v("try")} to stay in playoff race ${vs(t)}`,
				],
				opens: [
					`The math is simple for {t} now. One more loss and the playoffs are out of reach.`,
					`{t} {t:are} ${rec(t)} and out of room. A loss {tonight} would end the playoff chase for good.`,
				],
				says: [`a loss would knock {t} out of the playoff race`],
			});
		}

		// Round numbers of wins.
		const nextWin = t.won + 1;
		if (!college && !playoffs && nextWin >= 50 && nextWin % 10 === 0) {
			const first = game.mostWins === t.won;
			add({
				...own,
				kind: "roundWins",
				weight: 26 + (t.won - 49) * 0.8 + (first ? 6 : 0),
				good: true,
				heads: [
					`${nm(t)} ${v("go")} for win No. ${nextWin} ${vs(t)}`,
					`${nm(t)} one win from ${nextWin}${inCity}`,
				],
				opens: [
					first
						? `Nobody in the ${league} has won ${nextWin} games yet. {t} can change that {tonight}.`
						: `{t} {t:are} one win from ${nextWin}, and {o} {o:are} next up.`,
					`Win No. ${nextWin} is there for {t} {tonight}, with ${leftOf(t) ? `${count(leftOf(t)!, "game")} still to play` : "games to spare"}.`,
				],
				says: [`{t} {t:are} a win from ${nextWin}`],
			});
		} else if (
			!college &&
			!playoffs &&
			nextWin >= 20 &&
			nextWin % 10 === 0 &&
			game.mostWins === t.won &&
			game.soleLeader === t.tid
		) {
			add({
				...own,
				kind: "firstTo",
				weight: 28,
				good: true,
				heads: [
					`${nm(t)} can be first to ${nextWin} wins`,
					`${nm(t)} ${v("aim")} to beat everyone to ${nextWin} wins`,
				],
				opens: [
					`Nobody in the ${league} has ${nextWin} wins yet. {t}, ${rec(t)}, can get there first {tonight}.`,
					`The first team to ${nextWin} wins could be decided {tonight}. {t} {t:have} ${t.won}, as many as anyone.`,
				],
				says: [`{t} can be the first team to ${nextWin} wins`],
			});
		}

		// How good it is, plainly: what the other side is up against.
		// (A ranked school's ranking says it.)
		const strong = pct(t) >= 0.63 && t.poll === undefined;
		if (settled && !playoffs && (strong || pct(t) <= 0.38)) {
			const place =
				strong && !college && conf && t.rank !== undefined && t.rank <= 4
					? `, ${t.rank === 1 ? "first" : ordinal(t.rank)} in ${conf}`
					: "";
			add({
				...own,
				kind: strong ? "strong" : "weak",
				weight: 8 + Math.abs(pct(t) - 0.5) * 20,
				good: strong,
				heads: [],
				says: [
					strong
						? `{t} {t:are} ${rec(t)}${place}`
						: `{t} {t:have} won only ${numWord(t.won)} of ${gamesOf(t)} games`,
				],
			});
		}

		// The best record there is.
		if (
			settled &&
			!playoffs &&
			game.soleLeader === t.tid &&
			!(t.lost + (t.others ?? 0) === 0)
		) {
			add({
				...own,
				kind: "bestRecord",
				weight: 20 + far * 6,
				good: true,
				heads: [
					t === away
						? `${nm(t)} ${v("bring")} ${league}'s best record to ${city ?? nm(opp)}`
						: `${nm(opp)} ${v("get")} their shot at the ${league}'s best team`,
					`${nm(opp)} ${v("measure")} up against ${league}-best ${nm(t)}`,
				].map((x) => (college ? x.replace(" their ", " its ") : x)),
				opens: [
					...(pct(opp) < 0.4
						? [
								{
									s: `On paper this is a mismatch. {t} {t:own} the best record in the ${league} at ${rec(t)}, and {o} {o:are} ${rec(opp)}.`,
									uses: [`record:${at(opp)}`],
								},
							]
						: []),
					...(pct(opp) >= 0.55
						? [
								{
									s: `{o} {o:find} out where {othey} {o:stand} {tonight}. {t} {t:have} the best record in the ${league} at ${rec(t)}; {o} {o:are} ${rec(opp)}.`,
									uses: [`record:${at(opp)}`],
								},
							]
						: []),
					`No team in the ${league} has a better record than {t} at ${rec(t)}. {o} {o:get} the job of doing something about it.`,
					`The road to the best record in the ${league} runs through {t}, ${rec(t)} and still in front of everyone.`,
				],
				says: [`{t} {t:own} the best record in the ${league} at ${rec(t)}`],
			});
		}

		// Against the season before.
		const was = t.lastYear;
		if (was && was.won + was.lost >= 20 && !underWay) {
			const wasPct = was.won / (was.won + was.lost);
			const wasRec = `${was.won}-${was.lost}`;
			if (gamesOf(t) >= SETTLED_GAMES && pct(t) - wasPct >= 0.25) {
				add({
					...own,
					kind: "turnaround",
					weight: (17 + (pct(t) - wasPct - 0.25) * 40) * (1.1 - far * 0.7),
					good: true,
					heads: [
						`From ${wasRec} to ${rec(t)}, ${nm(t)} ${v("keep")} climbing`,
						`${nm(t)}, ${wasRec} a year ago, ${v("take")} ${rec(t)} mark ${t === away ? "to" : "into game against"} ${t === away ? (city ?? nm(opp)) : nm(opp)}`,
						`${poss(nm(t))} turnaround gets a test from ${nm(opp)}`,
					],
					opens: [
						`{t} finished ${wasRec} last season. This is not that team: {they} {t:are} ${rec(t)}.`,
						...(t.won > was.won
							? [
									`{t} {t:have} already won more games than {they} did all of last season. The record is ${rec(t)}, up from ${wasRec}.`,
								]
							: []),
						...(wasPct <= 0.4
							? [
									`A year ago a night like this was usually a loss for {t!}, {who} went ${wasRec}. Now {they} {t:come} in at ${rec(t)}.`,
								]
							: []),
					],
					says: [`{t} {t:are} ${rec(t)} after going ${wasRec} last season`],
				});
			} else if (gamesOf(t) >= SETTLED_GAMES && wasPct - pct(t) >= 0.25) {
				add({
					...own,
					kind: "falloff",
					weight: (11 + (wasPct - pct(t) - 0.25) * 30) * (1.1 - far * 0.7),
					good: false,
					heads: [
						`${nm(t)}, winners of ${was.won} last season, still ${v("search")} for answers`,
						`Last season's ${was.won} wins feel far away for ${nm(t)}`,
						`What happened to ${nm(t)}? ${was.won} wins last season, ${rec(t)} now`,
					],
					opens: [
						`{t} won ${was.won} games last season. This season {they} {t:are} ${rec(t)}, and the losses keep coming.`,
						`It has been a long way down for {t}, from ${was.won} wins last season to ${rec(t)} in this one.`,
						`The team that won ${was.won} games last season has not shown up much. {t} {t:are} ${rec(t)}.`,
						`{t} went ${wasRec} last season. Nothing about ${rec(t)} looks like the same team.`,
					],
					says: [
						`{t} won ${was.won} games last season and {t:are} ${rec(t)} in this one`,
					],
				});
			} else if (t.won === was.won && far >= 0.3 && !playoffs) {
				const left = leftOf(t);
				add({
					...own,
					kind: "passLastYear",
					weight: 24 * Math.min(1.2, 1.7 - far),
					good: true,
					heads: [
						`One more win tops all of last season for ${nm(t)}`,
						`${nm(t)} can pass last season's win total ${vs(t)}`,
					],
					opens: [
						`{t} won ${was.won} games all of last season. {they} can top that {tonight}${left !== undefined && left >= 6 ? `, with ${numWord(left - 1)} games still to come` : ""}.`,
					],
					says: [
						`one more win gives {t} more than {they} had all of last season`,
					],
				});
			}
			if (was.champion) {
				const opening = gamesOf(t) === 0;
				add({
					kind: "champions",
					topic: `champions`,
					...(opening ? { uses: [own.topic] } : {}),
					weight: opening ? 46 : 11,
					side: t,
					good: true,
					keeps: true,
					heads: opening
						? [
								`Champion ${nm(t)} ${v("open")} title defense ${vs(t)}`,
								`${poss(nm(t))} title defense begins ${vs(t)}`,
							]
						: [
								t === away
									? `Champion ${nm(t)} ${v("come")} to ${city ?? nm(opp)}`
									: `${nm(opp)} ${v("get")} a shot at the champion ${nm(t)}`,
								`${nm(opp)} ${v("measure")} up against the champions`,
							],
					opens: opening
						? [
								`{t} won it all last season. Now everybody gets a turn at knocking {them} off, starting with {o}.`,
								`The title defense starts here. {t} went ${wasRec} on the way to last season's championship, and {o} {o:are} first in line to spoil the encore.`,
							]
						: [
								`{t!} {t:are} the champions until somebody says otherwise, and beating {them} still means something.`,
								`Everybody saves a good effort for the champions. {o} {o:get} to show {t} what {otheir} looks like.`,
							],
					says: [`{t!} {t:are} the defending champions`],
				});
			}
		}

		// The first night.
		if (gamesOf(t) === 0 && !playoffs) {
			const both = gamesOf(opp) === 0;
			const exit = was && was.won + was.lost >= 20 ? was.exit : undefined;
			const wasSays =
				was && was.won + was.lost >= 20
					? `{t} went ${was.won}-${was.lost} last season${exit ? ` and ${exit}` : ""}`
					: undefined;
			const round = exit?.startsWith("lost in ")
				? exit.slice("lost in ".length)
				: undefined;
			add({
				...own,
				kind: "opener",
				weight:
					9 +
					(was ? (was.won / Math.max(1, was.won + was.lost)) * 14 : 0) +
					(t === home ? 1 : 0),
				heads: [
					both
						? `${nm(away)}, ${nm(home)} open the season${inCity}`
						: `${nm(t)} ${v("open")} season ${vs(t)}`,
					`New season starts for ${nm(t)} ${vs(t)}`,
					...(t.man
						? [`${last(t.man)}, ${nm(t)} begin new season ${vs(t)}`]
						: []),
				],
				opens: [
					...(round
						? [
								`Last season ended in ${round} for {t}, ${was!.won} wins and all. The next one starts {tonight}.`,
								`{t} got as far as ${round} last season. The way back starts {tonight} against {o}.`,
							]
						: exit === "missed the playoffs"
							? [
									`{t} watched last season's playoffs from home after going ${was!.won}-${was!.lost}. The climb back starts {tonight}.`,
									`Last season got away from {t}, ${was!.won}-${was!.lost} and out of the playoffs. Everybody is even again {tonight}.`,
								]
							: wasSays
								? [`${wasSays}. It all goes back to zero {tonight}.`]
								: []),
					...(round || wasSays
						? []
						: [
								both
									? `Everybody is even on the first night, and {a} and {h} get to break the tie.`
									: `{t} {t:get} going {tonight} against {o}.`,
							]),
				],
				...(wasSays ? { says: [wasSays] } : {}),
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
				...own,
				kind: "even",
				weight: 5 + pct(opp) * 4,
				heads: climb
					? [
							`${nm(t)}, ${rec(t)}, ${v("try")} to get over .500 ${vs(t)}`,
							`Winning record within reach for ${nm(t)} ${vs(t)}`,
						]
					: [
							`${nm(t)} can get back to .500 with win ${vs(t)}`,
							`${nm(t)}, a game under, ${v("aim")} for .500 ${vs(t)}`,
						],
				opens: climb
					? [
							`It could go either way for {t}: ${rec(t)}, with a winning record or a losing one waiting {tonight}.`,
							`{t} {t:have} won ${t.won} and lost ${t.lost}. {tonight} tips it one way or the other.`,
						]
					: [
							`{t} {t:are} ${rec(t)}, one win from being back to even.`,
							`A win {tonight} squares the books for {t} at ${t.lost}-${t.lost}.`,
						],
				says: [
					climb
						? `a win would put {t} over .500`
						: `a win would get {t} back to .500`,
				],
			});
		}

		// By how much it beats them, or is beaten.
		if (!playoffs && settled && t.net && game.numTeams) {
			const { per, rank } = t.net;
			if (rank === 1 && per > 0) {
				add({
					kind: "bestNet",
					topic: "style",
					weight: 12,
					side: t,
					good: true,
					keeps: true,
					heads: [`${nm(opp)} ${v("try")} to keep up with ${nm(t)}`],
					opens: [
						`{t} {t:have} been winning by an average of ${avg(per)} points a night. No team in the ${league} does it by more.`,
					],
					says: [
						`{t} {t:are} beating teams by ${avg(per)} points a game, the widest margin in the ${league}`,
					],
				});
			} else if (rank === game.numTeams && per < 0) {
				add({
					kind: "worstNet",
					topic: "style",
					weight: 6,
					side: t,
					good: false,
					keeps: true,
					heads: [],
					says: [
						`{t} {t:have} been outscored by ${avg(-per)} points a game, the most in the ${league}`,
					],
				});
			}
		}
	}
	if (settled && !playoffs && pct(home) <= 0.35 && pct(away) <= 0.35) {
		add({
			kind: "cellar",
			topic: "record:h",
			uses: ["record:a"],
			weight: 12,
			heads: [
				`${rec(away)} ${nm(away)} and ${rec(home)} ${nm(home)} both need this one`,
				`Wins have been hard to find for ${nm(away)}, ${nm(home)}`,
				`${nm(away)}, ${nm(home)} meet in search of a turnaround`,
			],
			opens: [
				`Wins have been scarce for both of them. {a} {a:have} ${numWord(away.won)}, {h} {h:have} ${numWord(home.won)}, and somebody gets another {tonight}.`,
				`There are ${home.won + away.won} wins between these two in ${gamesOf(home) + gamesOf(away)} games. One of them is about to feel better.`,
				`Neither {h} at ${rec(home)} nor {a} at ${rec(away)} can afford to be picky, and each will see this as one to win.`,
			],
			says: [`the two have ${home.won + away.won} wins between them`],
		});
	}
	const good = settled ? 0.64 : 0.75;
	if (enough && !playoffs && pct(home) >= good && pct(away) >= good) {
		add({
			kind: "goodTeams",
			topic: "record:h",
			uses: ["record:a"],
			weight: 15 + (pct(home) + pct(away) - 1.2) * 40,
			side: pct(away) > pct(home) ? away : home,
			heads: [
				`${rec(away)} ${nm(away)} ${v("visit")} ${rec(home)} ${nm(home)}`,
				`Heavyweights meet${inCity}: ${nm(away)}, ${rec(away)}, at ${nm(home)}, ${rec(home)}`,
				...(far < 0.35
					? [`${nm(away)}, ${nm(home)} put strong starts on the line`]
					: [`Good teams, good test: ${nm(away)} at ${nm(home)}`]),
			],
			opens: [
				`{a} {a:are} ${rec(away)} and {h} {h:are} ${rec(home)}, and there is no better way to find out how real a record is.`,
				...(Math.min(pct(home), pct(away)) >= 0.7
					? [
							`Two teams that have not lost much get each other {tonight}. {a} {a:bring} a ${rec(away)} record, {h} {h:are} ${rec(home)}.`,
						]
					: []),
				`Good records meet good records only so often. {h} {h:are} ${rec(home)}, {a} ${rec(away)}.`,
			],
		});
	}

	// ------------------------------------------------------------- THE STREAKS
	const [as, hs] = [away.streak, home.streak];
	if (
		!playoffs &&
		home.won + away.won === 0 &&
		gamesOf(home) >= 2 &&
		gamesOf(away) >= 2
	) {
		add({
			kind: "bothWinless",
			topic: "streak:h",
			uses: ["streak:a", "record:h", "record:a"],
			weight: 30 + home.lost + away.lost,
			heads: [
				`Winless ${nm(away)}, winless ${nm(home)}: one gets off the mark`,
				`First win waits for ${nm(away)} or ${nm(home)}`,
			],
			opens: [
				`Somebody is getting a first win {tonight}. {a} {a:are} ${rec(away)}, {h} {h:are} ${rec(home)}, and the loser goes back to waiting.`,
				`Neither of these teams has won yet, which guarantees good news for one of them. {a} {a:are} ${rec(away)} and {h} {h:are} ${rec(home)}.`,
			],
		});
	}
	if (
		!playoffs &&
		as?.won &&
		hs?.won &&
		as.count >= LONG_STREAK &&
		hs.count >= LONG_STREAK
	) {
		add({
			kind: "streaksMeet",
			topic: "streak:h",
			uses: ["streak:a", "lastGame:h", "lastGame:a"],
			weight: 32 + (as.count + hs.count) * 1.5,
			side: as.count > hs.count ? away : home,
			heads: [
				`One streak ends when ${nm(away)} ${v("visit")} ${nm(home)}`,
				`${poss(nm(away))} ${numWord(as.count)}-game streak meets ${poss(nm(home))} ${numWord(hs.count)}-game run`,
				`Two hot teams, one streak left after ${nm(away)} ${v("meet")} ${nm(home)}`,
			],
			opens: [
				`{a} {a:have} won ${numWord(as.count)} straight. {h} {h:have} won ${numWord(hs.count)}. One of those numbers goes back to zero {tonight}.`,
				`Neither of these teams has lost lately. {a} {a:have} won ${numWord(as.count)} in a row and {h} ${numWord(hs.count)}, and both runs cannot last the night.`,
			],
		});
	}
	for (const [t, opp] of playoffs ? [] : sides) {
		const s = t.streak;
		const own = {
			side: t,
			topic: `streak:${at(t)}`,
		};
		const o = at(opp);
		// How long ago the last one that went the other way was.
		const since =
			t.since && whenOf(t.since) && t.since.opp
				? { ...t.since, when: whenOf(t.since)!, opp: the(t.since.opp) }
				: undefined;
		const lastOne = resultNoun(t);
		if (t.lost + (t.others ?? 0) === 0 && t.won >= 3) {
			const early = t.won < ENOUGH_GAMES;
			const p = t.prev;
			const rested = opp.prev?.days !== undefined && opp.prev.days >= 2;
			add({
				...own,
				kind: "unbeaten",
				uses: [`record:${at(t)}`],
				weight: early ? 14 + t.won * 5 : 45 + t.won,
				good: true,
				heads: [
					`${nm(t)} ${v("put")} ${t.won}-0 start on the line ${vs(t)}`,
					`Can ${nm(opp)} hand ${nm(t)} a first loss?`,
					t === away
						? `Unbeaten ${nm(t)} ${v("take")} ${t.won}-0 start to ${city ?? nm(opp)}`
						: `${nm(opp)} get first look at unbeaten ${nm(t)}`.replace(
								" get ",
								` ${v("get")} `,
							),
				],
				opens: [
					...(t.secondNight && rested && p?.opp
						? [
								{
									s: `{t} {t:have} yet to lose, but the schedule is about to make it harder. {they} beat ${the(p.opp)} last night, while {o} {o:have} been off since ${whenOf(opp.prev!)!.replace(/^on /, "")}.`,
									uses: [
										"schedule",
										`lastGame:${at(t)}`,
										`lastGame:${o}`,
										"flip",
									],
								},
							]
						: []),
					...(lastOne
						? [
								{
									s: `Nobody has figured out {t} yet. The latest to try and fail: ${the(p!.opp!)}, ${scoreOf(p!.pts, p!.oppPts)}${whenOf(p!) ? ` ${whenOf(p!)}` : ""}.`,
									uses: [`lastGame:${at(t)}`],
								},
							]
						: []),
					`{t} {t:have} played ${numWord(t.won)} and won ${numWord(t.won)}. {o} {o:get} the next chance to put a mark in the other column.`,
					{
						s: `The start could not be better for {t}, ${t.won}-0. {o}, ${rec(opp)}, would like to be the first to dent it.`,
						uses: [
							`record:${at(opp)}`,
							...(opp.won === 0 || opp.lost === 0 ? [`streak:${at(opp)}`] : []),
						],
					},
				],
				says: [`{t} {t:are} still unbeaten at ${t.won}-0`],
			});
		} else if (t.won === 0 && gamesOf(t) >= 2) {
			add({
				...own,
				kind: "winless",
				uses: [`record:${at(t)}`],
				weight: gamesOf(t) >= ENOUGH_GAMES ? 25 + t.lost : 8 + t.lost * 3,
				good: false,
				heads: [
					`${nm(t)}, 0-${t.lost}, ${v("look")} for first win ${vs(t)}`,
					`Still winless at 0-${t.lost}, ${nm(t)} ${v("try")} ${nm(opp)}`,
					`First win still eludes ${nm(t)}`,
				],
				opens: [
					...(t.lost <= 4
						? [
								`An 0-${t.lost} start is not what {t} had in mind.${lastOne ? ` The latest was ${lastOne}.` : ""}`,
							]
						: []),
					`{t} {t:are} still waiting on win No. 1, ${numWord(t.lost)} games in.`,
					`The first win is supposed to be the easy part. {t} {t:are} 0-${t.lost} and still looking for it.`,
				].map((x) => ({
					s: x,
					...(x.includes("latest") ? { uses: [`lastGame:${at(t)}`] } : {}),
				})),
				says: [`{t} {t:are} still without a win at 0-${t.lost}`],
			});
		} else if (s && s.count >= LONG_STREAK) {
			const n = numWord(s.count);
			add(
				s.won
					? {
							...own,
							kind: "winStreak",
							uses: [`lastGame:${at(t)}`],
							weight: 23 + s.count * 2,
							good: true,
							heads: [
								`${nm(t)} ${v("go")} for ${ordinal(s.count + 1)} straight win ${vs(t)}`,
								`${nm(opp)} next in line to try to stop ${nm(t)}`,
								t === away
									? `Surging ${nm(t)} ${v("take")} ${n}-game win streak to ${city ?? nm(opp)}`
									: `${nm(opp)} ${v("try")} to cool off ${nm(t)}, winners of ${n} straight`,
								`Can ${nm(opp)} end ${poss(nm(t))} ${n}-game win streak?`,
							],
							opens: [
								...(since
									? [
											`{t} {t:have} won ${n} straight since losing to ${since.opp} ${since.when}.`,
											`{t} {t:have} won ${n} in a row. The last team to beat {them} was ${since.opp} ${since.when}.`,
										]
									: []),
								`{t} {t:have} won ${n} straight, and {o} {o:are} next.`,
								...(lastOne
									? [`{t} made it ${n} wins in a row with ${lastOne}.`]
									: []),
							],
							says: [
								`{t} {t:have} won ${n} straight`,
								...(since ? [`{t} {t:have} not lost since ${since.when}`] : []),
							].map((x) => x.replace("since on ", "since ")),
						}
					: {
							...own,
							kind: "skid",
							uses: [`lastGame:${at(t)}`],
							weight: 12 + s.count * 2,
							good: false,
							heads: [
								`${nm(t)} ${v("try")} to end ${s.count}-game skid ${vs(t)}`,
								`Losers of ${n} straight, ${nm(t)} ${v("need")} an answer ${vs(t)}`,
								`${nm(t)} ${v("look")} to stop the slide at ${n}`,
							],
							opens: [
								...(since
									? [
											`{t} {t:have} lost ${n} straight since beating ${since.opp} ${since.when}.`,
											`{t} {t:have} lost ${n} in a row. {their} last win came against ${since.opp} ${since.when}.`,
										]
									: []),
								...(pct(opp) >= 0.6 && enough
									? [
											{
												s: `{t} {t:have} dropped ${n} in a row, and this is a hard place to look for relief: {o} {o:are} ${rec(opp)}.`,
												uses: [`record:${o}`],
											},
										]
									: []),
								...(pct(opp) <= 0.4 && enough
									? [
											{
												s: `If {t} {t:are} going to stop a ${n}-game slide, this looks like the night for it. {o} {o:are} ${rec(opp)}.`,
												uses: [`record:${o}`, "flip"],
											},
										]
									: []),
								`{t} {t:have} dropped ${n} straight${lastOne ? `, the latest ${lastOne}` : ""}.`,
							],
							says: [
								`{t} {t:have} dropped ${n} in a row`,
								...(since ? [`{t} {t:have} not won since ${since.when}`] : []),
							].map((x) => x.replace("since on ", "since ")),
						},
			);
		} else if (t.last10 && t.last10.won + t.last10.lost === 10) {
			const { won } = t.last10;
			if (won >= 8) {
				add({
					...own,
					kind: "hot",
					weight: 9 + (won - 8) * 5,
					good: true,
					heads: [
						`Red-hot ${nm(t)}, ${won}-${10 - won} in last 10, ${v("face")} ${nm(opp)}`,
						`${nm(t)}, rolling along, ${v("draw")} ${nm(opp)} next`,
					],
					opens: [
						`{t} {t:have} lost ${won === 10 ? "none of" : won === 9 ? "once in" : "twice in"} {their} last 10 games. Not many teams are playing better.`,
						`{t} {t:have} won ${won === 10 ? "10 in a row" : `${numWord(won)} of 10`}, and {o} {o:get} {them} right in the middle of it.`,
					],
					says: [
						won === 10
							? `{t} {t:have} not lost in {their} last 10 games`
							: `{t} {t:have} won ${numWord(won)} of {their} last 10`,
					],
				});
			} else if (won <= 2) {
				add({
					...own,
					kind: "cold",
					weight: 7 + (2 - won) * 4,
					good: false,
					heads: [
						`${nm(t)}, ${won}-${10 - won} in last 10, ${v("try")} to turn it around ${vs(t)}`,
						`${nm(t)} still looking for a way out of rough stretch`,
					],
					opens: [
						`Not much has gone right lately for {t}. {they} {t:have} won ${won === 0 ? "none" : numWord(won)} of the last 10.`,
						`{t} {t:have} lost ${numWord(10 - won)} of {their} last 10, and the hole is getting deeper.`,
					],
					says: [`{t} {t:have} lost ${numWord(10 - won)} of {their} last 10`],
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
		const awayHome = away.atHome;
		const betterAtHome =
			a &&
			awayHome &&
			awayHome.won / Math.max(1, awayHome.won + awayHome.lost) -
				a.won / Math.max(1, a.won + a.lost) >=
				0.2;
		if (!playoffs && !game.neutral && fortress) {
			add({
				kind: "fortress",
				topic: "place",
				weight: (h.lost === 0 ? 14 : 8) + Math.min(10, h.won * 0.6),
				side: home,
				good: true,
				heads: [
					h.lost === 0
						? `${nm(home)} ${v("put")} perfect ${rec(h)} home record on the line`
						: `${nm(away)} ${v("walk")} into a tough building against ${nm(home)}`,
					h.lost === 0
						? `No visitor has beaten ${nm(home)} yet. ${nm(away)} ${v("try")} next`
						: `${nm(home)}, ${rec(h)} at home, ${v("host")} ${nm(away)}`,
				],
				opens: [
					h.lost === 0
						? `Teams have come into {h's} building ${numWord(h.won)} times this season and left it with ${numWord(h.won)} losses.`
						: `Winning in {h's} building is not something many teams have managed. {h} {h:are} ${rec(h)} there.`,
					...(lost
						? [
								`Everything about the location favors {h}, ${rec(h)} at home. {a} {a:are} ${rec(a)} on the road.`,
							]
						: []),
				],
				says: [
					h.lost === 0
						? `nobody has beaten {h} at home yet in ${numWord(h.won)} tries`
						: `{h} {h:are} ${rec(h)} at home`,
				],
			});
		} else if (!playoffs && !game.neutral && lost) {
			add({
				kind: "roadWoes",
				topic: "place",
				weight: (a.won === 0 ? 13 : 6) + Math.min(10, a.lost * 0.6),
				side: away,
				good: false,
				heads: [
					a.won === 0
						? `${nm(away)}, 0-${a.lost} away from home, still ${v("seek")} first road win`
						: `Road woes follow ${nm(away)} to ${city ?? nm(home)}`,
				],
				opens: [
					a.won === 0
						? `{a} {a:have} played ${numWord(a.lost)} road games and lost every one. The next is against {h}.`
						: betterAtHome
							? [
									`Put {a} on a plane and everything changes. {a} {a:are} ${rec(a)} on the road, against ${rec(awayHome)} at home.`,
									`{a} {a:are} a different team at home, where {they} {a:are} ${rec(awayHome)}. This one is on the road, where it is ${rec(a)}.`,
									`Home has been fine for {a} at ${rec(awayHome)}. Everywhere else has been the problem: ${rec(a)} on the road.`,
								][game.gid % 3]!
							: `The road has been no kinder than anywhere else to {a}, ${rec(a)} away from home.`,
				],
				says: [
					a.won === 0
						? `{a} {a:have} yet to win on the road in ${numWord(a.lost)} tries`
						: `{a} {a:are} just ${rec(a)} on the road`,
				],
			});
		} else if (!playoffs && !game.neutral && roadMen) {
			add({
				kind: "roadMen",
				topic: "place",
				weight: 9 + Math.min(8, roadMen.won * 0.5),
				side: away,
				good: true,
				heads: [
					`Road has been kind to ${nm(away)}, ${rec(roadMen)} away from home`,
					`${nm(away)} ${v("take")} ${rec(roadMen)} road record to ${city ?? nm(home)}`,
				],
				opens: [
					`Playing away has not bothered {a} one bit. {they} {a:are} ${rec(roadMen)} on the road.`,
					`Some teams dread the road. {a} {a:are} ${rec(roadMen)} on it.`,
				],
				says: [`{a} {a:are} ${rec(roadMen)} on the road`],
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
		const score = scoreOf(met.home, met.away);
		const when = met.date ? ` on ${dateOf(met)}` : "";
		const star = met.star;
		// The man who did the most to win it for them.
		const hurt =
			star &&
			star.tid === opp.tid &&
			star.pts >= 25 &&
			!opp.out?.some((m) => m.pid === star.pid)
				? star
				: undefined;
		const lastSays = `{o} won the last meeting ${score}${when}`;
		const known = meetings.length > 0;
		const topics = { topic: "series", side: t };
		if (known && game.meetingsLeft === 0 && theirs >= 2 && mine === 0) {
			add({
				...topics,
				kind: "sweep",
				weight: 16 + theirs * 2,
				good: false,
				heads: [
					`${nm(opp)} ${v("go")} for season sweep of ${nm(t)}`,
					`Last chance for ${nm(t)} to avoid season sweep by ${nm(opp)}`,
				],
				opens: [
					`{o} {o:have} won ${allOf(theirs)} meetings this season, and {t} {t:get} one last try.`,
					`This is the last time {t} {t:see} {o} this season, and {they} {t:have} yet to beat {othem}. It is ${theirs}-0 so far.`,
				],
				says: [`{o} {o:have} won ${allOf(theirs)} meetings this season`],
			});
		} else if (known && game.meetingsLeft === 0 && mine === theirs) {
			add({
				...topics,
				kind: "rubber",
				weight: 15,
				heads: [
					`${nm(away)}, ${nm(home)} settle season series${inCity}`,
					`Season series up for grabs as ${nm(away)} ${v("visit")} ${nm(home)}`,
				],
				opens: [
					`They have split ${mine === 1 ? "the first two meetings" : `the first ${numWord(mine * 2)} meetings`}. The last one settles the season series, and it is {tonight}.`,
					`{t} and {o} are ${mine}-${theirs} against each other with one to play. {o} won the last one ${score}${when}.`,
				],
				says: [
					`the season series is tied ${mine}-${theirs} with this one to go`,
				],
			});
		} else if (met.ot || margin <= 3) {
			add({
				...topics,
				kind: "thriller",
				good: false,
				weight: met.ot ? 17 : 14,
				heads: [
					met.ot
						? `${nm(away)}, ${nm(home)} meet again after overtime battle`
						: `${nm(away)}, ${nm(home)} run it back after ${score} nail-biter`,
					`${nm(t)}, ${met.ot ? "beaten in overtime" : `edged ${score}`} last time, ${v("get")} another go at ${nm(opp)}`,
				],
				opens: [
					met.ot
						? `The last time they played, regulation was not enough. {o} won it ${score} in overtime${when}.`
						: `The last time they played it came down to ${margin === 1 ? "a single point" : `${numWord(margin)} points`}. {o} got it, ${score}${when}.`,
					`{t} came up just short against {o} last time, ${score}${met.ot ? " in overtime" : ""}${when}. Here is another try.`,
				],
				says: [
					`{o} won the last meeting ${score}${met.ot ? " in overtime" : ""}${when}`,
				],
			});
		} else {
			const even = known && mine + 1 === theirs;
			const shy = theirs >= 2 && mine === 0;
			const rout = margin >= 20;
			add({
				...topics,
				kind: "payback",
				weight: 6 + Math.min(9, margin / 4) + (shy ? theirs * 2 : 0),
				good: false,
				keeps: true,
				heads: [
					shy
						? `${nm(t)}, 0-${theirs} against ${nm(opp)} this season, ${v("try")} again`
						: rout
							? `${nm(t)} ${v("seek")} payback for ${margin}-point loss to ${nm(opp)}`
							: `${nm(t)} ${v("want")} a different result against ${nm(opp)}`,
					...(rout
						? [
								`${nm(t)} ${v("have")} a ${margin}-point loss to ${nm(opp)} to answer for`,
							]
						: []),
					...(even && !shy
						? [`${nm(t)} ${v("try")} to even season series with ${nm(opp)}`]
						: []),
					...(hurt && hurt.pts >= 30
						? [
								`${nm(t)} ${v("get")} another look at ${last(hurt)}, who scored ${hurt.pts} last time`,
							]
						: []),
				],
				opens: [
					...(shy
						? [
								`{t} {t:have} played {o} ${theirs === 2 ? "twice" : `${numWord(theirs)} times`} this season and lost ${theirs === 2 ? "both" : "every one"}, the last of them ${score}${when}.`,
							]
						: []),
					...(rout
						? [
								`{t} would rather not see a repeat of the last meeting. {o} won it by ${margin}, ${score}${when}.`,
								`It was not close the last time these two played. {o} won ${score}${when}.`,
							]
						: []),
					...(hurt
						? [
								`{t} already {t:know} what {p${hurt.pid}} can do. He had ${hurt.pts} points when {o} won the last meeting ${score}${when}.`,
								`{o} won the last meeting ${score}${when}, and {p${hurt.pid}} did the most damage with ${hurt.pts} points.`,
							]
						: []),
					...(rout || shy || hurt
						? []
						: [
								`{o} took the last meeting ${score}${when}. {t} {t:get} the chance to answer.`,
								even
									? `{o} {o:have} the edge in the season series after winning ${score}${when}, and {t} can wipe it out {tonight}.`
									: `The last one went to {o}, ${score}${when}, and {t} {t:have} not had a chance to return the favor until now.`,
							]),
				],
				says: [
					shy
						? `{o} {o:have} won ${allOf(theirs)} meetings this season`
						: hurt
							? `{o} won the last meeting ${score}${when} behind ${hurt.pts} points from {p${hurt.pid}}`
							: lastSays,
				],
			});
		}
	}
	const rematch = game.lastPlayoffs;
	if (rematch) {
		const [w, l] = rematch.winnerTid === home.tid ? [home, away] : [away, home];
		const first = meetings.length === 0;
		add({
			kind: "rematch",
			topic: "rematch",
			// (That they haven't met this season is part of it.)
			...(first ? { uses: ["series"] } : {}),
			weight: playoffs
				? 14
				: rematch.finals
					? first
						? 52
						: 24
					: first
						? 24
						: 9,
			side: w,
			keeps: true,
			heads: playoffs
				? []
				: rematch.finals
					? [
							`Finals rematch: ${nm(away)} at ${nm(home)}`,
							`${nm(l)} ${v("get")} another crack at the team that beat them in the finals`,
							`${nm(w)}, ${nm(l)} meet ${first ? "for first time since" : "again after"} last season's finals`,
						]
					: [
							`${nm(l)} ${v("see")} ${nm(w)} ${first ? "for first time since" : "again after"} playoff exit`,
							`Playoff rematch: ${nm(away)} at ${nm(home)}`,
							`${nm(l)} ${v("face")} the team that ended their season`,
						],
			opens: rematch.finals
				? [
						first
							? `The last time these two were on the floor together, {t} walked off it as champions. It took ${count(wonIn(rematch.score), "game")}.`
							: `{t} beat {o} ${rematch.score} for last season's title, and nobody on either side needs reminding.`,
						`{o} got all the way to the finals last season before losing to {t}, ${rematch.score}. ${first ? "This is the first meeting since." : "They know each other well by now."}`,
					]
				: [
						`{t} ended {o's} season last spring, ${rematch.score} in the playoffs. ${first ? "They have not met since." : "The teams have met since, but that one still counts for more."}`,
						`Last spring's playoff series between these two went to {t} in ${numWord(wonIn(rematch.score))} games${first ? ", and this is the first time they have seen each other since" : ""}.`,
					],
			says: [
				`{t} beat {o} ${rematch.score} in ${rematch.finals ? "last season's finals" : "last season's playoffs"}`,
			],
		});
	}

	for (const [t, opp] of playoffs ? [] : sides) {
		const p = t.prev;
		if (!p) {
			continue;
		}
		const margin = p.pts - p.oppPts;
		const beaten = p.opp ? the(p.opp) : undefined;
		const when = whenOf(p) ?? "last time out";
		const own = {
			side: t,
			topic: `lastGame:${at(t)}`,
		};
		const swing = p.swing;
		const atPoint =
			swing?.at === "half" ? "at halftime" : "after three quarters";
		if (swing && beaten && margin < 0 && swing.by >= 12) {
			add({
				...own,
				kind: "collapse",
				weight: 9 + (swing.by - 12) * 0.8,
				good: false,
				heads: [
					`${nm(t)} ${v("try")} to shake off blown ${swing.by}-point lead ${vs(t)}`,
					`After letting one get away, ${nm(t)} ${v("draw")} ${nm(opp)}`,
				],
				opens: [
					`{t} led ${beaten} by ${swing.by} ${atPoint} ${when} and still lost, ${scoreOf(p.pts, p.oppPts)}. That kind of loss is best followed by another game.`,
					`The last one was sitting there for {t}, up ${swing.by} on ${beaten} ${atPoint}. {they} lost it ${scoreOf(p.pts, p.oppPts)}.`,
				],
				says: [`{t} blew a ${swing.by}-point lead against ${beaten} ${when}`],
			});
		} else if (swing && beaten && margin > 0 && swing.by >= 12) {
			add({
				...own,
				kind: "comeback",
				weight: 9 + (swing.by - 12) * 0.8,
				good: true,
				heads: [
					`${nm(t)} ${v("follow")} up ${swing.by}-point comeback ${vs(t)}`,
					`Fresh off a rally, ${nm(t)} ${v("draw")} ${nm(opp)}`,
				],
				opens: [
					`{t} trailed ${beaten} by ${swing.by} ${atPoint} ${when} and won anyway, ${scoreOf(p.pts, p.oppPts)}. An easier night would be welcome.`,
					`No lead is safe against {t}, or at least it was not ${when}. Down ${swing.by} to ${beaten} ${atPoint}, {they} won ${scoreOf(p.pts, p.oppPts)}.`,
				],
				says: [`{t} came back from ${swing.by} down to beat ${beaten} ${when}`],
			});
		} else if (margin <= -20) {
			add({
				...own,
				kind: "bounceBack",
				weight: 7 + Math.min(12, (-margin - 20) * 0.6),
				good: false,
				heads: [
					`${nm(t)} ${v("look")} to bounce back from ${-margin}-point rout ${vs(t)}`,
					`Humbled by ${-margin} last time out, ${nm(t)} ${v("regroup")} ${vs(t)}`,
				],
				opens: [
					...(p.days === 1
						? [
								{
									s: `There was no time for {t} to dwell on a ${-margin}-point loss${beaten ? ` to ${beaten}` : ""}. {they} {t:are} right back at it a night later.`,
									uses: ["schedule"],
								},
							]
						: []),
					...(p.days !== undefined && p.days >= 3
						? [
								`{t} {t:have} had ${numWord(p.days - 1)} days off to think about a ${-margin}-point loss${beaten ? ` to ${beaten}` : ""}.`,
							]
						: []),
					`The good news for {t} is that there is another game to play. The last one was a ${-margin}-point loss${beaten ? ` to ${beaten}` : ""}.`,
					`{t} ${p.opp ? result(t) : `lost by ${-margin}`}. There is nowhere to go from there but up.`,
					`It got ugly for {t} ${when} in a ${-margin}-point loss${beaten ? ` to ${beaten}` : ""}. The answer is supposed to come {tonight}.`,
				],
				says: [
					`{t} lost by ${-margin}${beaten ? ` to ${beaten}` : ""} ${when}`,
				],
			});
		} else if (margin >= 25) {
			add({
				...own,
				kind: "afterRout",
				weight: 6 + Math.min(10, (margin - 25) * 0.5),
				good: true,
				heads: [
					`Fresh off ${margin}-point win, ${nm(t)} ${v("draw")} ${nm(opp)}`,
					`${nm(t)} ${v("follow")} up ${margin}-point romp ${vs(t)}`,
				],
				opens: [
					`{t} did not have to sweat the last one, a ${margin}-point win${beaten ? ` over ${beaten}` : ""}.`,
					`Everything worked for {t} ${when} in a ${margin}-point win${beaten ? ` over ${beaten}` : ""}. The trick is doing it twice.`,
				],
				says: [
					`{t} {t:are} coming off a ${margin}-point win${beaten ? ` over ${beaten}` : ""}`,
				],
			});
		} else if (p.pts >= 140 && margin > 0) {
			add({
				...own,
				kind: "bigScore",
				weight: 10 + (p.pts - 140) * 0.5,
				good: true,
				heads: [
					`After hanging ${p.pts} on ${p.opp ?? "last opponent"}, ${nm(t)} ${v("draw")} ${nm(opp)}`,
				],
				opens: [
					`{t} put up ${p.pts} points${beaten ? ` on ${beaten}` : ""} ${when}. {o} will settle for a good deal fewer.`,
				],
				says: [
					`{t} put up ${p.pts} points${beaten ? ` on ${beaten}` : ""} ${when}`,
				],
			});
		} else if (margin !== 0 && result(t)) {
			const top = p.top;
			const big =
				top &&
				(top.pts >= 25 || (top.pts >= 18 && (top.reb >= 10 || top.ast >= 10)));
			const won = margin > 0;
			add({
				...own,
				kind: won ? "afterWin" : "afterLoss",
				...(big ? { uses: [`man${top.pid}`] } : {}),
				weight: 5 + (big ? 2.5 : 0) + (p.ot ? 3 : 0),
				good: won,
				heads: [],
				says: [
					...(big
						? won
							? [
									`{t} beat ${beaten} ${when} behind ${lineText(top)} from {p${top.pid}}`,
								]
							: [
									`{t} lost to ${beaten} ${when} despite ${lineText(top)} from {p${top.pid}}`,
								]
						: [`{t} ${result(t)}`]),
				],
			});
		}
	}

	// ----------------------------------------------------------- THE SCHEDULE
	const [ha, hh] = [away.secondNight, home.secondNight];
	if (!playoffs && (ha || hh)) {
		if (ha && hh) {
			add({
				kind: "bothTired",
				topic: "schedule",
				weight: 3,
				heads: [],
				says: ["neither team had last night off"],
			});
		} else {
			const t = ha ? away : home;
			const opp = across(t);
			const off =
				opp.prev?.days !== undefined && opp.prev.days >= 2 && opp.prev.days <= 6
					? whenOf(opp.prev)!.replace(/^on /, "")
					: undefined;
			const noun = resultNoun(t);
			const from =
				t === away && t.prev?.in && city && t.prev.in !== home.region
					? t.prev.in
					: undefined;
			add({
				kind: "backToBack",
				topic: "schedule",
				weight: 8,
				side: t,
				good: false,
				heads: [
					`Rested ${nm(opp)} ${v(opp === home ? "host" : "visit")} ${nm(t)} on second night of back-to-back`,
					`No rest for ${nm(t)}, playing a second night in a row`,
				],
				opens: [
					...(from
						? [
								{
									s: `{t} played in ${from} last night and {t:are} in {place} {tonight}.${off ? ` {o} {o:have} been off since ${off}.` : ""}`,
									uses: ["trip", `lastGame:${at(t)}`],
								},
							]
						: []),
					...(noun
						? [
								{
									s: `{t} had less than a day to ${t.prev!.pts > t.prev!.oppPts ? "enjoy" : "get over"} ${noun}. {o} had last night off.`,
									uses: [`lastGame:${at(t)}`],
								},
							]
						: []),
					`Fresh legs could matter here. {t} played last night and {o} did not.`,
				],
				says: [
					`{t} {t:are} playing for the second night in a row`,
					`{t} played last night and {o} did not`,
				],
			});
		}
	}
	for (const [t, opp] of playoffs ? [] : sides) {
		const s = t.stretch;
		if (!s || s.games < (s.home ? 5 : 4)) {
			continue;
		}
		const what = s.home ? "homestand" : "road trip";
		const n = `${numWord(s.games)}-game ${what}`;
		const ending = s.game === s.games;
		const own = { side: t, topic: "trip" };
		if (s.game !== 1 && !ending) {
			if (s.games >= 5 && s.game >= 3) {
				add({
					...own,
					kind: "trip",
					weight: 4,
					heads: [],
					says: [`{t} {t:are} ${s.won}-${s.lost} so far on a ${n}`],
				});
			}
			continue;
		}
		add({
			...own,
			kind: "trip",
			weight: (s.home ? 4 : 7) + s.games,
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
							? `${nm(t)} ${v("settle")} in at home, starting with ${nm(opp)}`
							: `Long road trip starts here for ${nm(t)}`,
					],
			opens: ending
				? s.home
					? [
							`{t} {t:are} ${s.won}-${s.lost} on a ${n} that ends {tonight}.`,
							`This is the last home game for a bit for {t}, ${s.won}-${s.lost} on the ${n}.`,
						]
					: [
							`One more stop and {t} {t:get} to go home. {they} {t:are} ${s.won}-${s.lost} on a ${n}.`,
							`${cap(numWord(s.games))} games on the road come down to the last one for {t}, ${s.won}-${s.lost} on the trip.`,
						]
				: s.home
					? [
							`{t} {t:have} ${numWord(s.games)} straight at home, and {o} {o:are} the first one in the door.`,
							`The schedule is about to be kind to {t!}, {who} will not leave home for ${numWord(s.games)} games.`,
						]
					: [
							`{t} will be living out of suitcases for a while. This is the first of ${numWord(s.games)} straight on the road.`,
							`{t} {t:have} ${numWord(s.games)} in a row away from home, and the trip starts with {o}.`,
						],
			says: [
				ending
					? `{t} {t:are} ${s.won}-${s.lost} on a ${n} that ends here`
					: s.home
						? `it is the first of ${numWord(s.games)} straight at home for {t}`
						: `it is the first of ${numWord(s.games)} straight on the road for {t}`,
			],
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
		const most = (rank: number) =>
			rank === 1 ? "the most" : `${ordinal(rank)} most`;
		const fewest = (rank: number) =>
			rank === 1 ? "the fewest" : `${ordinal(rank)} fewest`;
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
						? `${cap(league)}'s top offense meets its stingiest defense`
						: `High-scoring ${nm(t)} ${v("run")} into stingy ${nm(opp)} defense`,
					`Can ${nm(opp)} slow down ${nm(t)}?`,
					`${poss(nm(t))} offense against ${poss(nm(opp))} defense: something gives`,
				],
				opens: [
					`{t} {t:score} ${avg(o.per)} points a game, ${most(o.rank)} in the ${league}. {o} {o:give} up ${avg(d.per)}, ${fewest(d.rank)}. Both cannot get their way.`,
					`One of the ${league}'s best offenses meets one of its best defenses. {t} {t:put} up ${avg(o.per)} points a night, and {o} {o:hold} teams to ${avg(d.per)}.`,
				],
				says: [
					`{t} {t:score} ${avg(o.per)} points a game and {o} {o:allow} only ${avg(d.per)}`,
				],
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
					`Points in the forecast as ${nm(away)} ${v("visit")} ${nm(home)}`,
					`Two of ${league}'s top offenses meet${inCity}`,
				],
				opens: [
					`Do not expect a low score. {a} {a:average} ${avg(away.offense.per)} points a game and {h} ${avg(home.offense.per)}, both among the ${league}'s top ${numWord(few)}.`,
					`Two teams that can score get a chance to trade baskets all night: {a} at ${avg(away.offense.per)} points a game, {h} at ${avg(home.offense.per)}.`,
				],
				says: [`both are among the ${league}'s top ${numWord(few)} in scoring`],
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
					`Points at a premium when ${nm(away)} ${v("visit")} ${nm(home)}`,
					`Two of ${league}'s best defenses dig in${inCity}`,
				],
				opens: [
					`Every basket will have to be earned. {h} {h:allow} ${avg(home.defense.per)} points a game and {a} ${avg(away.defense.per)}, both in the ${league}'s top ${numWord(few)}.`,
					`This one could be a grind. {a} {a:hold} teams to ${avg(away.defense.per)} points a game, {h} to ${avg(home.defense.per)}.`,
				],
				says: [
					`both are among the ${league}'s ${numWord(few)} stingiest defenses`,
				],
			});
		} else {
			for (const [t] of sides) {
				if (t.offense?.rank === 1) {
					add({
						kind: "topOffense",
						topic: "style",
						weight: 9,
						side: t,
						good: true,
						keeps: true,
						heads: [
							`${nm(across(t))} ${v("try")} to slow ${nm(t)}, ${league}'s top-scoring team`,
						],
						opens: [
							`Nobody in the ${league} scores more than {t}, ${avg(t.offense.per)} points a game. {o} {o:get} the assignment {tonight}.`,
							`Slowing down {t} has been too much for most. {they} {t:average} ${avg(t.offense.per)} points, the most in the ${league}.`,
						],
						says: [
							`nobody in the ${league} scores more than {t}, ${avg(t.offense.per)} points a game`,
						],
					});
				} else if (t.defense?.rank === 1) {
					add({
						kind: "topDefense",
						topic: "style",
						weight: 9,
						side: t,
						good: true,
						keeps: true,
						heads: [
							`${nm(across(t))} ${v("try")} to crack ${nm(t)}, ${league}'s stingiest defense`,
						],
						opens: [
							`Nobody in the ${league} is harder to score on than {t}. The average night against {them} ends with ${avg(t.defense.per)} points.`,
						],
						says: [
							`nobody in the ${league} allows fewer points than {t}, ${avg(t.defense.per)} a game`,
						],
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
				good: false,
				heads: [
					`${nm(dog)}, ${line}-point underdogs, ${v("chase")} upset ${vs(dog)}`,
					`${nm(dog)} ${v("hope")} to spring a surprise on heavily favored ${nm(fav)}`,
				].map((h) => (college ? h.replace("underdogs", "underdog") : h)),
				opens: [
					`The oddsmakers do not give {t} much of a chance. {o} {o:are} favored by ${line}.`,
					`{o} {o:are} favored by ${line}, which leaves {t} with nothing to lose.`,
				],
				says: [`{o} {o:are} favored by ${line}`],
			});
		} else if (line <= 1) {
			add({
				kind: "pickEm",
				topic: "line",
				weight: 5,
				heads: [],
				says: ["the line has it as close to a coin flip as it gets"],
			});
		}
	}

	out.push(
		...menStorylines(game, words, { enough, playoffs, underWay }),
		...formStorylines(game, words, playoffs),
	);

	// ------------------------------------------------------ ONLY EVER UNDER ONE
	if (!playoffs && enough && game.meetings?.length === 0) {
		add({
			kind: "firstMeeting",
			topic: "series",
			weight: 2,
			heads: [],
			keeps: true,
			says: [
				game.meetingsLeft === 0
					? "it is their only meeting of the season"
					: `it is the first of ${numWord(game.meetingsLeft! + 1)} meetings this season`,
			],
		});
	}

	// ------------------------------------------------------------ NOTHING ELSE
	const [h, a] = [home.man, away.man];
	const best = (h?.pts ?? 0) > (a?.pts ?? 0) ? home : away;
	const anyPoll = home.poll !== undefined || away.poll !== undefined;
	const played = gamesOf(home) > 0 && gamesOf(away) > 0;
	const [ahead, behind] = pct(home) > pct(away) ? ["h", "a"] : ["a", "h"];
	add({
		kind: "plain",
		topic: "plain",
		weight: college ? 5 : 4,
		keeps: true,
		...(anyPoll ? {} : { plain: true as const }),
		side: college
			? (away.poll ?? Infinity) < (home.poll ?? Infinity)
				? away
				: home
			: best,
		heads: game.neutral
			? [`${nm(away)}, ${nm(home)} meet on neutral floor`]
			: college
				? [`${nm(away)} at ${nm(home)}`, `${nm(away)} visits ${nm(home)}`]
				: enough && h && a
					? [
							`${last(a)} and ${away.name} visit ${last(h)} and ${home.name}`,
							`${home.name} host ${last(a)} and ${away.name}`,
							`${last(h)}, ${home.name} welcome ${away.name}`,
						]
					: [
							`${away.name} visit ${home.name}`,
							`${home.name} host ${away.name}`,
						],
		// (A night ahead, the records are still to change.)
		opens: game.ahead
			? h && a && h.pts > 0 && a.pts > 0
				? [
						`{p${a.pid}} leads {a} into this one at ${avg(a.pts)} points a game. {p${h.pid}} does the same for {h} at ${avg(h.pts)}.`,
					]
				: [`{h} and {a} meet with plenty of season still in front of them.`]
			: played
				? [
						...(h && a && h.pts >= 8 && a.pts >= 8 && gamesOf(home) >= 3
							? [
									{
										s: `{p${a.pid}} leads {a} into this one at ${avg(a.pts)} points a game. {p${h.pid}} does the same for {h} at ${avg(h.pts)}.`,
										uses: [`man${a.pid}`, `man${h.pid}`],
									},
									{
										s: `The scoring starts with {p${a.pid}} for {a} and {p${h.pid}} for {h}. One averages ${avg(a.pts)} points, the other ${avg(h.pts)}.`,
										uses: [`man${a.pid}`, `man${h.pid}`],
									},
								]
							: []),
						...(Math.abs(pct(home) - pct(away)) >= 0.25
							? [
									`{${ahead}} {${ahead}:have} the better record at ${rec(ahead === "h" ? home : away)}. {${behind}} {${behind}:are} ${rec(ahead === "h" ? away : home)} and could use this one.`,
									`The records say {${ahead}}, ${rec(ahead === "h" ? home : away)}. {${behind}} {${behind}:are} ${rec(ahead === "h" ? away : home)}${ahead === "a" ? " but {h:have} the home floor" : " and on the road"}.`,
								]
							: [
									`There is not much to choose between {a} at ${rec(away)} and {h} at ${rec(home)}.`,
									`{a} {a:come} in at ${rec(away)} and {h} at ${rec(home)}, about as even as two records get.`,
								]),
					]
				: [`The season is still brand new for {h} and {a}.`],
	});

	if (college) {
		rankedStorylines(game, words, add);
	}
	return out;
};

const dateOf = ({ date }: PreviewMeeting) =>
	whenOf({ date })!.replace(/^on /, "");
// "4-2" took six games.
const wonIn = (score: string) =>
	score.split("-").reduce((sum, x) => sum + Number(x), 0);

// HOW THEY COME IN: each side's last game, together. There's always one (but
// for the first night), so no preview has nothing to say.
const formStorylines = (
	game: PreviewGame,
	{ nm, v, vs, result, resultNoun, at, city, across, the }: Words,
	playoffs: boolean,
): Storyline[] => {
	const { home, away } = game;
	if (playoffs) {
		return [];
	}
	const out: Storyline[] = [];
	const [h, a] = [result(home), result(away)];
	const wonLast = (t: PreviewSide) => t.prev!.pts > t.prev!.oppPts;
	const big = (t: PreviewSide) => {
		const top = t.prev?.top;
		return top &&
			(top.pts >= 28 || (top.pts >= 20 && (top.reb >= 10 || top.ast >= 10)))
			? top
			: undefined;
	};
	// One man's night is the way in, where he had one.
	const stars = [away, home]
		.filter((t) => big(t) && result(t))
		.sort((x, y) => big(y)!.pts - big(x)!.pts);
	const [t] = stars;
	// (Against each other, it's their last meeting, told as that.)
	if (t && !playedLast(game)) {
		const top = big(t)!;
		const opp = across(t);
		const won = wonLast(t);
		const p = t.prev!;
		const when = whenOf(p) ?? "last time out";
		const oppWon = opp.prev && result(opp) ? wonLast(opp) : undefined;
		out.push({
			kind: "starLast",
			topic: `lastGame:${at(t)}`,
			uses: [`man${top.pid}`],
			weight: 9 + (top.pts - 28) * 0.35 + (won ? 1 : 0),
			side: t,
			...(t.men?.some((m) => m.pid === top.pid)
				? { man: t.men.find((m) => m.pid === top.pid) }
				: {}),
			good: won,
			heads: won
				? [
						`${nameOf(top, game)} ${t === away ? `takes hot hand to ${city ?? nm(opp)}` : `and ${nm(t)} await ${nm(opp)}`}`,
						`After beating ${p.opp}, ${nameOf(top, game)} and ${nm(t)} turn to ${nm(opp)}`,
					]
				: [
						`${nameOf(top, game)}, ${nm(t)} look to turn big numbers into a win`,
						`${nm(t)} ${v("need")} more help for ${nameOf(top, game)} ${vs(t)}`,
					],
			opens: won
				? [
						oppWon === false
							? {
									s: `{p${top.pid}} had ${lineText(top)} ${when} and {t} beat ${the(p.opp!)} ${scoreOf(p.pts, p.oppPts)}. It went the other way for {o!}, {owho} ${result(opp)}.`,
									uses: [`lastGame:${at(opp)}`],
								}
							: `{p${top.pid}} had ${lineText(top)} ${when} and {t} beat ${the(p.opp!)} ${scoreOf(p.pts, p.oppPts)}. Doing it again {tonight} is the hard part.`,
						`{t} leaned on {p${top.pid}} ${when}. He had ${lineText(top)} in ${resultNoun(t)}.`,
					]
				: [
						`{p${top.pid}} did about all he could ${when}. He had ${lineText(top)}, and {t} still lost to ${the(p.opp!)} ${scoreOf(p.pts, p.oppPts)}.`,
						`{p${top.pid}} had ${lineText(top)} ${when}, but {t} lost to ${the(p.opp!)} ${scoreOf(p.pts, p.oppPts)}.`,
					],
		});
	}
	if (h && a && !playedLast(game)) {
		const [hw, aw] = [wonLast(home), wonLast(away)];
		const both = hw === aw;
		const [good, bad] = hw ? [home, away] : [away, home];
		// (The same night for both is said once.)
		const night = whenOf(home.prev!);
		const same = night !== undefined && night === whenOf(away.prev!);
		const [ra, rh] = same
			? [result(away, false)!, result(home, false)!]
			: [a, h];
		const on = same ? `${cap(night)}, ` : "";
		out.push({
			kind: "form",
			topic: "lastGame:h",
			uses: ["lastGame:a", "schedule"],
			weight: 6.5,
			...(both ? {} : { side: good, good: true }),
			heads: both
				? hw
					? [
							`Both off wins, ${nm(away)} and ${nm(home)} meet${city ? ` in ${city}` : ""}`,
							`${nm(away)}, ${nm(home)} both try to make it two in a row`,
						].slice(
							0,
							(home.streak?.count ?? 1) === 1 && (away.streak?.count ?? 1) === 1
								? 2
								: 1,
						)
					: [
							`${nm(away)}, ${nm(home)} both look to shake off a loss`,
							`One of ${nm(away)}, ${nm(home)} gets back on track${city ? ` in ${city}` : ""}`,
						]
				: [
						`${nm(bad)} ${v("look")} to regroup ${vs(bad)}`,
						`${nm(good)}, off a win over ${good.prev!.opp}, ${v(good === away ? "visit" : "host")} ${nm(bad)}`,
						`${nm(good)} ${v("try")} to keep it going ${vs(good)}`,
					],
			opens: both
				? hw
					? [
							`Both come in off a win. ${on}{a} ${ra} and {h} ${rh}.`,
							`{a} ${a}. {h} ${h}. Only one of them keeps it going.`,
						]
					: [
							`Both could use a win. ${on}{a} ${ra} and {h} ${rh}.`,
							`Neither one won last time out. ${on}{a} ${ra}, and {h} ${rh}.`,
						]
				: [
						`{${at(good)}} ${result(good)}. {${at(bad)}} ${result(bad)}.`,
						`One team is trying to keep it going and the other to start over. {${at(good)}} ${result(good)}; {${at(bad)}} ${result(bad)}.`,
					],
		});
	}
	return out;
};
const nameOf = (m: { name: string }, game: PreviewGame) =>
	wordsOf(game).last(m);

// A ranked school's night, by the two places in the Top 25.
const rankedStorylines = (
	{ home, away, spread, tourney }: PreviewGame,
	{ nm, at }: Words,
	add: (s: Storyline) => void,
) => {
	const [hp, ap] = [home.poll, away.poll];
	// (In the national tournament it's the seeds that count.)
	if (tourney?.kind === "ncaa" || (hp === undefined && ap === undefined)) {
		return;
	}
	const both = hp !== undefined && ap !== undefined;
	const better = (ap ?? Infinity) < (hp ?? Infinity) ? away : home;
	const other = better === home ? away : home;
	const played = gamesOf(home) > 0 && gamesOf(away) > 0;
	const line = Math.abs(spread ?? 0);
	const close = line <= 5;
	const ranked = `No. ${better.poll}`;
	const records = [`record:${at(better)}`, `record:${at(other)}`];
	add({
		kind: "ranked",
		topic: "poll",
		weight: both ? 40 : 20,
		side: better,
		keeps: true,
		heads: both
			? [
					hp <= 10 && ap <= 10
						? `Top-10 showdown: ${nm(away)} at ${nm(home)}`
						: `Ranked foes meet as ${nm(away)} visits ${nm(home)}`,
					`${nm(better)} gets a test from ${nm(other)}`,
					`${nm(away)} at ${nm(home)}`,
				]
			: close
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
		opens: both
			? [
					...(played
						? [
								{
									s: `There is a number next to both names {tonight}. {t} {t:are} ${ranked} at ${rec(better)}, {o} No. ${other.poll} at ${rec(other)}.`,
									uses: records,
								},
							]
						: []),
					`A win over a ranked team is worth a lot in March, and one of these two gets it {tonight}.`,
					hp <= 10 && ap <= 10
						? `Two of the 10 best teams in the country, according to the poll, get to settle it on the floor.`
						: `{o} {o:have} the ranking of a good team. {t}, ${ranked}, is the chance to look like one.`,
				]
			: close
				? [
						`Rankings only say so much. {t} {t:are} ${ranked} and {o} {o:are} not ranked at all, and the line still has them ${line === 0 ? "even" : `within ${line} points`}.`,
						other === home
							? `This is the kind of trip that costs a ranked team. {t} {t:are} ${ranked}, but {o} at home will be no picnic.`
							: `{o} {o:come} in without a ranking and with a real chance. The line has {othem} within ${line} points of ${ranked} {t!}.`,
					]
				: [
						...(played
							? [
									{
										s: `{o} {o:get} the kind of game a season can turn on: {t}, ${ranked} in the country and ${rec(better)}.`,
										uses: records,
									},
								]
							: []),
						`Beating ${ranked} {t!} would be the kind of win {o} could hang on to all season.`,
						`The number next to {t's} name is ${better.poll}. {o} would love to knock it down a few spots.`,
						`Nobody will blame {o} for losing to ${ranked} {t!}. There are worse ways to walk into a game.`,
						`Nights like this are supposed to be easy for the ${ordinal(better.poll!)}-ranked team in the country. {o} would like to make {t} work for it.`,
						...(other === away
							? [
									`Most teams that visit ${ranked} {t!} leave with a loss. {o} {o:get} to find out if {othey} can be the exception.`,
								]
							: [
									`${cap(ranked)} {t!} {t:do} not come to town every night. {o} {o:get} {them} on {otheir} own floor.`,
								]),
						`{t} {t:are} ranked ${ranked} and expected to win this one. {o} {o:have} a night to make everybody look twice.`,
					],
		// (Under another headline it goes unsaid: a school's number is in its
		// name there.)
	});
};

// How much of a story a school's game is on the night, by the poll: both
// ranked first, and a rout in the making last.
export const collegeWeight = ({ home, away, spread, tourney }: PreviewGame) => {
	let weight = 5;
	if (tourney?.kind === "ncaa") {
		weight += 40;
	} else if (tourney?.left !== undefined && tourney.kind !== "event") {
		weight += tourney.left === 0 ? 25 : 5;
	}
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
