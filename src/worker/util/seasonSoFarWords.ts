import helpers from "./helpers.ts";
import { confInProse, type HubNews } from "./leagueNews.ts";
import { listOf } from "./newsStories.ts";
import type { SeasonSoFar, SoFarMan, SoFarTeam } from "./seasonSoFar.ts";

// THE SEASON SO FAR IN WORDS: the quickest way to catch up on it, a paragraph
// each on the league, its players, what has happened and your team. Written
// only from what the rest of the page has worked out (seasonSoFar.ts): a thing
// with nothing to say yet has no sentence.

// A sentence in pieces, a man's and a team's name each leading to him or it.
export type Bit = string | { text: string; link: HubNews["link"] };

const man = (p: Pick<SoFarMan, "pid" | "name">): Bit => ({
	text: p.name,
	link: { type: "player", pid: p.pid },
});
const club = (t: SoFarTeam): Bit => ({
	text: `the ${t.name}`,
	link: { type: "team", tid: t.tid },
});
const start = (bit: Bit): Bit =>
	typeof bit === "string"
		? helpers.upperCaseFirstLetter(bit)
		: { ...bit, text: helpers.upperCaseFirstLetter(bit.text) };

const PLACES = [
	"first",
	"second",
	"third",
	"fourth",
	"fifth",
	"sixth",
	"seventh",
	"eighth",
	"ninth",
	"10th",
];
const placeWord = (n: number) => PLACES[n - 1] ?? helpers.ordinal(n);
const winPct = (t: SoFarTeam) => t.won / Math.max(1, t.won + t.lost);
// (Never broken over two lines.)
const DASH = "\u2011";
const score = (won: number, lost: number) => `${won}${DASH}${lost}`;
const record = (t: SoFarTeam) => score(t.won, t.lost);
const last = (t: SoFarTeam) => t.last?.replaceAll("-", DASH);
const line = (p: SoFarMan) =>
	listOf([
		`${p.pts.toFixed(1)} points`,
		`${p.reb.toFixed(1)} rebounds`,
		`${p.ast.toFixed(1)} assists`,
	]);

export const words = (x: Omit<SeasonSoFar, "words">): Bit[][] => {
	const over = x.over;
	const early = x.gp < 5;
	const out: Bit[][] = [];

	// ---- the league
	const league: Bit[] = [];
	if (x.champion) {
		const { team, opp, games, mvp } = x.champion;
		league.push(start(club(team)), ` (${record(team)}) won the title`);
		if (opp) {
			league.push(
				", beating ",
				club(opp),
				games === undefined ? "" : ` in ${games} games`,
			);
		}
		league.push(". ");
		if (mvp) {
			league.push(man(mvp), " was Finals MVP. ");
		}
	} else if (x.playoffs) {
		const { finals, left, round } = x.playoffs;
		if (finals) {
			const [a, b] = finals.won[0] >= finals.won[1] ? [0, 1] : [1, 0];
			const [first, second] = [finals.teams[a]!, finals.teams[b]!];
			const [wa, wb] = [finals.won[a]!, finals.won[b]!];
			league.push(
				start(club(first)),
				" and ",
				club(second),
				" are in the Finals",
				wa + wb === 0
					? ". "
					: wa === wb
						? `, tied ${score(wa, wb)}. `
						: `, with ${first.name} up ${score(wa, wb)}. `,
			);
		} else {
			league.push(`The playoffs are in the ${round}`);
			if (left.length <= 4) {
				league.push(", with ");
				for (const [i, t] of left.entries()) {
					league.push(
						i === 0 ? "" : i === left.length - 1 ? " and " : ", ",
						club(t),
					);
				}
				league.push(" left");
			}
			league.push(". ");
		}
	}
	// (Till there is something to say of how it's going: how it began.)
	if (early && !over && !x.playoffs) {
		const { defending, favorite, summerMove } = x;
		if (favorite && favorite.tid === defending?.tid) {
			league.push(
				start(club(favorite)),
				` won the last title and are the favorites again, picked to win ${Math.round(favorite.picked!)}. `,
			);
		} else {
			if (defending) {
				league.push(start(club(defending)), " won the last title. ");
			}
			if (favorite) {
				league.push(
					start(club(favorite)),
					` are the favorites this time, picked to win ${Math.round(favorite.picked!)}. `,
				);
			}
		}
		if (summerMove) {
			league.push(
				"The biggest move of the summer: ",
				{
					text: summerMove.headline,
					link: summerMove.link,
				},
				". ",
			);
		}
	}
	const [best, ...others] = x.leaders;
	if (best && !early) {
		const tied = others.some((t) => winPct(t) === winPct(best));
		league.push(
			start(club(best)),
			best.tid === x.champion?.team.tid
				? ` also had ${tied ? "a share of " : ""}the best record`
				: over
					? ` had ${tied ? "a share of " : ""}the best record at ${record(best)}`
					: x.playoffs
						? ` came in with ${tied ? "a share of " : ""}the best record at ${record(best)}`
						: ` have ${tied ? "a share of " : ""}the best record in the league at ${record(best)}`,
		);
		const other = others.find((t) => t.conf !== best.conf);
		if (other) {
			league.push(
				", and ",
				club(other),
				` ${over || x.playoffs ? "led" : "lead"} the ${confInProse(other.conf!)} at ${record(other)}`,
			);
		}
		league.push(". ");
	}
	const [up] = x.surprises;
	if (up) {
		league.push(
			start(club(up)),
			up.picked === undefined
				? `${over ? " were" : " are"} the surprise of the year, ${record(up)} after going ${last(up)}. `
				: `${over ? " were" : " are"} the surprise of the year: picked to win ${Math.round(up.picked)}, they ${over || x.playoffs ? `won ${up.won}` : `are ${record(up)}`}. `,
		);
	}
	const [down] = x.letdowns;
	if (down) {
		league.push(
			start(club(down)),
			down.picked === undefined
				? `${over ? " were" : " are"} the biggest letdown, ${record(down)} after going ${last(down)}. `
				: `${over ? " were" : " are"} the biggest letdown, ${record(down)} after being picked to win ${Math.round(down.picked)}. `,
		);
	}
	out.push(league);

	// ---- its players
	const players: Bit[] = [];
	const [mvp, next] = x.races.find((race) => race.key === "mvp")?.men ?? [];
	if (mvp && x.awardsGiven) {
		players.push(man(mvp), ` won MVP with ${line(mvp)} a game. `);
	} else if (mvp && !early) {
		players.push(
			man(mvp),
			`${x.settled > 0.6 ? " leads" : " has the early lead in"} the MVP race with ${line(mvp)} a game`,
		);
		if (next) {
			players.push(", ahead of ", man(next));
		}
		players.push(". ");
	}
	const [breakout] = x.breakouts;
	if (breakout) {
		const more = (
			[
				["points", breakout.pts, breakout.was.pts, 1],
				["rebounds", breakout.reb, breakout.was.reb, 1.2],
				["assists", breakout.ast, breakout.was.ast, 1.3],
			] as const
		)
			.map(([word, now, was, worth]) => ({
				word,
				now,
				was,
				by: (now - was) * worth,
			}))
			.sort((a, b) => b.by - a.by)[0]!;
		players.push(
			man(breakout),
			` ${over ? "was the breakout player" : x.settled > 0.6 ? "is the breakout player" : "is off to a breakout start"}, up from ${more.was.toFixed(1)} ${more.word} a game to ${more.now.toFixed(1)}. `,
		);
	}
	const [rookie] = x.rookies;
	if (rookie && !early) {
		players.push(
			rookie.pick === undefined ? "" : `No. ${rookie.pick} pick `,
			man(rookie),
			` ${over ? "was" : "has been"} the best of the rookies with ${rookie.pts.toFixed(1)} points a game. `,
		);
	}
	const [game] = x.bestGames;
	if (game) {
		players.push(
			man(game),
			`${over || !early ? (over ? " had the game of the year" : " has had the game of the year") : " had the best game so far"}: `,
			{ text: game.line, link: { type: "game", gid: game.gid, tid: game.tid } },
			` in ${game.result}. `,
		);
	}
	out.push(players);

	// ---- what has happened off the floor
	const happened: Bit[] = [];
	const [move] = x.moves;
	if (move) {
		happened.push("The biggest move of the season: ", {
			text: `${move.headline}`,
			link: move.link,
		});
		if (move.since) {
			const { name, won, lost } = move.since;
			happened.push(
				over || x.playoffs
					? `. The ${name} went ${score(won, lost)} the rest of the way`
					: `. The ${name} are ${score(won, lost)} since`,
			);
		}
		happened.push(". ");
	}
	const [hurt] = x.absences;
	if (hurt) {
		happened.push(
			man(hurt),
			` ${over ? "missed" : "has missed"} ${hurt.missed} games`,
			hurt.won + hurt.lost >= 5
				? `, and ${hurt.team} ${over || x.playoffs ? "went" : "are"} ${score(hurt.won, hurt.lost)} in them. `
				: ". ",
		);
	}
	out.push(happened);

	// ---- your team
	const { user } = x;
	if (user && user.won + user.lost > 0) {
		const yours: Bit[] = [
			{
				text: `Your ${user.name}`,
				link: { type: "team", tid: user.tid },
			},
			` ${over || x.playoffs ? "finished" : "are"} ${record(user)}, ${placeWord(user.place)} in the ${user.conf ? confInProse(user.conf) : "league"}`,
		];
		if (user.last !== undefined) {
			yours.push(`, after going ${last(user)} last season`);
		}
		yours.push(".");
		out.push(yours);
	}
	return out.filter((bits) => bits.length > 0);
};
