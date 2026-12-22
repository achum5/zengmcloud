import type { NationalTag } from "../../common/types.ts";
import { ordinal, poss } from "./recapText.ts";

// A NIGHT'S GAMES STILL TO COME, told like its stories: each game's one most
// telling fact going in as a headline (a deciding game, first place, a long
// streak, two scorers meeting, a loss to even up), the man it is about, and a
// weight that ranks it against the rest of the night. Nothing here decides
// anything: it reads what the page's cards and standings already show, as
// they stand on screen.

export type PreviewMan = {
	pid: number;
	name: string;
	tid: number;
	pts: number;
	reb: number;
	ast: number;
};

export type PreviewSide = {
	tid: number;
	// As headlines name it: a club's nickname, a school's name.
	name: string;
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
	// Its wins in the series, going in.
	series?: number;
	// Its best player, unless he's out.
	man?: PreviewMan;
};

export type PreviewGame = {
	gid: number;
	home: PreviewSide;
	away: PreviewSide;
	tip?: number;
	national?: NationalTag;
	// Schools: one team each, "at" and not a verb between them.
	college?: boolean;
	// The line as the page shows it, either way.
	spread?: number;
	// A playoff game's: the wins its series takes, and whether it's the last.
	toWin?: number;
	finals?: boolean;
	// Their last meeting this season, home's points and away's by today's
	// sides.
	last?: { home: number; away: number };
	// The user's own team's.
	own?: boolean;
};

export type HubPreview = {
	gid: number;
	headline: string;
	weight: number;
	home: { tid: number; record: string; rank?: number };
	away: { tid: number; record: string; rank?: number };
	tip?: number;
	national?: NationalTag;
	man?: PreviewMan;
	// The user's own team's.
	own?: boolean;
};

// Before this many games, a record or an average says little.
const ENOUGH_GAMES = 5;
const LONG_STREAK = 4;
// A line this long and a ranked school's night is a formality.
const ROUT = 25;
const BIG_SCORER = 25;

const games = (t: PreviewSide) => t.won + t.lost + (t.others ?? 0);
const pct = (t: PreviewSide) => (games(t) > 0 ? t.won / games(t) : 0);
const lastName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? name.slice(space + 1) : name;
};

type Fact = {
	headline: string;
	weight: number;
	// Whose fact it is: his man is the one shown.
	side?: PreviewSide;
};

const seriesFact = (game: PreviewGame): Fact | undefined => {
	const { home, away, toWin } = game;
	if (
		toWin === undefined ||
		home.series === undefined ||
		away.series === undefined
	) {
		return undefined;
	}
	const at = `${away.name} at ${home.name}`;
	if (toWin <= 1) {
		return {
			headline: game.finals
				? `${at}, one game for the title`
				: `${at}, winner moves on`,
			weight: 90,
		};
	}
	const number = home.series + away.series + 1;
	const [lead, trail] =
		home.series >= away.series ? [home, away] : [away, home];
	const [hi, lo] = [lead.series!, trail.series!];
	if (number === 2 * toWin - 1) {
		return {
			headline: `${at} in a deciding Game ${number}`,
			weight: 100,
		};
	}
	if (hi === toWin - 1) {
		return {
			headline: game.finals
				? `${lead.name} one win from the title, up ${hi}-${lo} on ${trail.name}`
				: `${lead.name} can finish off ${trail.name} in Game ${number}`,
			weight: 80 + lo * 3,
			side: lead,
		};
	}
	if (hi === 0) {
		return {
			headline: game.finals
				? `${away.name} and ${home.name} open the finals`
				: `${away.name} and ${home.name} open their series`,
			weight: 55,
		};
	}
	return hi === lo
		? {
				headline: `${away.name}, ${home.name} tied ${hi}-${lo} going into Game ${number}`,
				weight: 65,
			}
		: {
				headline: `${trail.name} try to cut into ${poss(lead.name)} ${hi}-${lo} lead`,
				weight: 60,
				side: trail,
			};
};

const collegeFact = ({ home, away, spread }: PreviewGame): Fact => {
	const named = (t: PreviewSide) =>
		t.poll === undefined ? t.name : `No. ${t.poll} ${t.name}`;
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
	if (spread !== undefined) {
		weight *= Math.max(0.2, 1 - Math.abs(spread) / ROUT);
	}
	const better =
		(away.poll ?? Infinity) < (home.poll ?? Infinity) ? away : home;
	return {
		headline: `${named(away)} at ${named(home)}`,
		weight,
		side: better,
	};
};

const seasonFacts = (game: PreviewGame): Fact[] => {
	const { home, away, last } = game;
	const facts: Fact[] = [];
	const enough = games(home) >= ENOUGH_GAMES && games(away) >= ENOUGH_GAMES;

	if (enough && home.rank !== undefined && away.rank !== undefined) {
		const [top, next] = home.rank < away.rank ? [home, away] : [away, home];
		if (home.conf === away.conf) {
			// (A win makes up a game: first place can change hands.)
			if (top.rank === 1 && next.rank === 2 && (next.gb ?? 0) <= 1) {
				facts.push({
					headline: `${away.name} at ${home.name} with first place at stake`,
					weight: 60,
					side: top,
				});
			}
		} else if (top.rank === 1 && next.rank === 1) {
			facts.push({
				headline: `${away.name} at ${home.name} in a meeting of conference leaders`,
				weight: 58,
				side: pct(away) > pct(home) ? away : home,
			});
		}
	}

	for (const [t, opp] of [
		[away, home],
		[home, away],
	] as const) {
		const at = t === away ? "at" : "against";
		const s = t.streak;
		if (t.lost + (t.others ?? 0) === 0 && t.won >= ENOUGH_GAMES) {
			facts.push({
				headline: `${t.name} put ${t.won}-0 start on the line ${at} ${opp.name}`,
				weight: 45 + t.won,
				side: t,
			});
		} else if (t.won === 0 && games(t) >= ENOUGH_GAMES) {
			facts.push({
				headline: `${t.name}, 0-${t.lost}, look for first win ${at} ${opp.name}`,
				weight: 25 + t.lost,
				side: t,
			});
		} else if (s && s.count >= LONG_STREAK) {
			facts.push(
				s.won
					? {
							headline: `${t.name} go for ${ordinal(s.count + 1)} straight win ${at} ${opp.name}`,
							weight: 25 + s.count * 2,
							side: t,
						}
					: {
							headline: `${t.name} try to end ${s.count}-game skid ${at} ${opp.name}`,
							weight: 12 + s.count * 2,
							side: t,
						},
			);
		}
	}

	const [h, a] = [home.man, away.man];
	if (enough && h && a && h.pts >= BIG_SCORER && a.pts >= BIG_SCORER) {
		facts.push({
			headline: `${lastName(a.name)}, at ${a.pts.toFixed(1)} a game, meets ${lastName(h.name)}, at ${h.pts.toFixed(1)}`,
			weight: 20 + (h.pts + a.pts - 2 * BIG_SCORER) * 1.5,
			side: a.pts > h.pts ? away : home,
		});
	}

	if (enough && pct(home) >= 0.6 && pct(away) >= 0.6) {
		facts.push({
			headline: `${away.won}-${away.lost} ${away.name} visit ${home.won}-${home.lost} ${home.name}`,
			weight: 15 + (pct(home) + pct(away) - 1.2) * 40,
			side: pct(away) > pct(home) ? away : home,
		});
	}

	if (last && last.home !== last.away) {
		const [t, opp] = last.home < last.away ? [home, away] : [away, home];
		facts.push({
			headline: `${t.name} get another shot at ${opp.name} after ${Math.max(last.home, last.away)}-${Math.min(last.home, last.away)} loss`,
			weight: 12,
			side: t,
		});
	}

	// (Nothing to say of it but who, where.)
	const best = (h?.pts ?? 0) > (a?.pts ?? 0) ? home : away;
	facts.push({
		headline: `${away.name} visit ${home.name}`,
		weight: (pct(home) + pct(away)) * 4,
		side: best,
	});
	return facts;
};

const recordOf = (t: PreviewSide) =>
	t.series !== undefined
		? `${t.series}`
		: `${t.won}-${t.lost}${t.others ? `-${t.others}` : ""}`;

export const previewOf = (game: PreviewGame): HubPreview => {
	const { home, away } = game;
	const series = seriesFact(game);
	const facts = series
		? [series]
		: game.college
			? [collegeFact(game)]
			: seasonFacts(game);
	facts.sort((a, b) => b.weight - a.weight);
	const top = facts[0]!;
	const scorer =
		(home.man?.pts ?? -1) > (away.man?.pts ?? -1) ? home.man : away.man;
	const man = top.side?.man ?? scorer;
	const side = (t: PreviewSide) => ({
		tid: t.tid,
		record: recordOf(t),
		...(t.poll !== undefined ? { rank: t.poll } : {}),
	});
	return {
		gid: game.gid,
		headline: top.headline,
		// (More than one thing to it, or the country watching, is more of a
		// game.)
		weight:
			top.weight +
			facts.slice(1).reduce((sum, f) => sum + f.weight * 0.15, 0) +
			(game.national ? 8 : 0),
		home: side(home),
		away: side(away),
		...(game.tip !== undefined ? { tip: game.tip } : {}),
		...(game.national ? { national: game.national } : {}),
		...(man ? { man } : {}),
		...(game.own ? { own: true } : {}),
	};
};

// The night's games to come worth a story, the user's own first, then by
// weight.
export const previewsOf = (night: PreviewGame[], max: number): HubPreview[] =>
	night
		.map(previewOf)
		.sort((a, b) => Number(!!b.own) - Number(!!a.own) || b.weight - a.weight)
		.slice(0, max);
