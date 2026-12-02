import { PHASE } from "./constants.ts";
import { fromDayNumber, weekdayName } from "./calendarDates.ts";
import type { Phase } from "./types.ts";

// WHAT A TEAM IS DOING TODAY, from its schedule and the phase alone: on its
// plane, in its locker room, at shootaround, at practice, in the war room -
// for the 3D picture over its pages (see TeamDay.tsx). "Today" is the night
// to be played next, where the league always sits between sims, so it is
// never after a game nobody has seen: nothing in it gives a result away. The
// same team on the same day is the same thing on every device.

// One of its games, on its night: the date's day number on the NBA calendar,
// the schedule's day without it.
export type TeamDayGame = {
	gid: number;
	at: number;
	homeTid: number;
	awayTid: number;
	// Played, as the pages show it (a game still being played live isn't).
	played: boolean;
	// Played: its score, home then away, and whether it was in the playoffs
	// (none on a game still being played live).
	pts?: [number, number];
	playoffs?: boolean;
	// The win that took its playoff series.
	clinched?: boolean;
};

// HOW ITS LAST GAME WENT, as its pages show it: won or lost (by 0, tied), by
// how many, and how many running have gone the same way, that one too. For
// the mood in its rooms the days after (see court3d/teamDay).
export type TeamDayLast = {
	won: boolean;
	by: number;
	streak: number;
	playoffs?: boolean;
	// The win that took a playoff series.
	clinched?: boolean;
};

// HOW THEY ARE AFTER IT (Alex 2026-12-02): calm after a loss, happy after a
// win, a little happier after a win in the playoffs, very happy after the
// one that took a series.
export type TeamDayMood = "calm" | "happy" | "happier" | "elated";
export const moodOf = (last: TeamDayLast | undefined): TeamDayMood =>
	!last?.won
		? "calm"
		: last.clinched
			? "elated"
			: last.playoffs
				? "happier"
				: "happy";

export type TeamDayKind =
	| "live"
	| "shootaround"
	| "lockerRoom"
	| "postgame"
	| "plane"
	| "practice"
	| "recovery"
	| "allStarBreak"
	| "tradeDeadline"
	| "exitInterviews"
	| "seasonOver"
	| "champions"
	| "draftLottery"
	| "draft"
	| "workouts"
	| "freeAgency"
	| "trainingCamp";

export type TeamDay = {
	kind: TeamDayKind;
	tid: number;
	// The game it's about: tonight's, or the next one.
	game?: TeamDayGame;
	// How many nights off that game is (0 tonight). With no NBA calendar a
	// night is a day of the schedule.
	inNights?: number;
	// Its date, on the NBA calendar.
	date?: string;
	// The second of two nights running.
	b2b?: boolean;
	// Its season: nothing of it from before its time (see teamDayOf, and
	// court3d/teamDay/scenes.ts).
	season?: number;
	// Its last game this season, in the season or the playoffs.
	last?: TeamDayLast;
	// Away from its own city today: playing there, or between games there -
	// and which city.
	road?: boolean;
	city?: string;
};

// Teams have had a shootaround the morning of a game since 1971, and
// exit-interview press conferences since about 1990 - before that, the
// locker room that night, and the season simply over.
export const SHOOTAROUND_FROM = 1971;
export const EXIT_INTERVIEWS_FROM = 1990;

// As a team's pages have it (see worker/util/teamDay.ts).
export type TeamDayShown = {
	day: TeamDay;
	caption: string;
	// Its colors (main, trim, third), for the room.
	colors: [string, string, string];
};

export type TeamDayInput = {
	tid: number;
	// As the pages show it (see liveGameGate.ts getPhaseShown).
	phase: Phase;
	// On the NBA calendar: `at` is a date's day number.
	dated: boolean;
	// Tonight: the night to be played next (none: the season's are all
	// played).
	today: number | undefined;
	// The team's games this season, played and to come, by night.
	games: TeamDayGame[];
	// Its game being played live right now, if there is one.
	liveGid?: number;
	allStar?: number;
	tradeDeadline?: number;
	// In the playoffs: still in them, or waiting on its next series.
	alive?: boolean;
	champion?: boolean;
	// The last night of the league's played, as shown.
	lastNight?: number;
	// The season it is (none: as things are now).
	season?: number;
	// Where a team plays (the same for two teams of one city).
	cityOf: (tid: number) => string;
};

export const teamDayOf = (input: TeamDayInput): TeamDay => {
	const day = dayOf(input);
	if (input.season !== undefined) {
		day.season = input.season;
	}
	if (
		input.phase >= PHASE.REGULAR_SEASON &&
		input.phase <= PHASE.PLAYOFFS &&
		day.kind !== "live"
	) {
		const last = lastOf(input.tid, input.games);
		if (last) {
			day.last = last;
		}
	}
	return day;
};

// (Only games already shown, with their scores: never one still live.)
const lastOf = (tid: number, games: TeamDayGame[]): TeamDayLast | undefined => {
	const played = games
		.filter((game) => game.played && game.pts !== undefined)
		.toSorted((a, b) => a.at - b.at || a.gid - b.gid);
	const margin = (game: TeamDayGame) => {
		const [home, away] = game.pts!;
		return game.homeTid === tid ? home - away : away - home;
	};
	const sign = (game: TeamDayGame) => Math.sign(margin(game));
	const game = played.at(-1);
	if (!game) {
		return;
	}
	let streak = 0;
	for (let i = played.length - 1; i >= 0; i--) {
		if (sign(played[i]!) !== sign(game)) {
			break;
		}
		streak += 1;
	}
	const last: TeamDayLast = {
		won: margin(game) > 0,
		by: Math.abs(margin(game)),
		streak,
	};
	if (game.playoffs) {
		last.playoffs = true;
	}
	if (game.clinched && last.won) {
		last.clinched = true;
	}
	return last;
};

const dayOf = (input: TeamDayInput): TeamDay => {
	const { cityOf, phase, season, tid, today } = input;
	const since = (year: number) => season === undefined || season >= year;
	if (
		phase === PHASE.EXPANSION_DRAFT ||
		phase === PHASE.FANTASY_DRAFT ||
		phase === PHASE.DRAFT
	) {
		return { kind: "draft", tid };
	}
	if (phase === PHASE.PRESEASON) {
		return { kind: "trainingCamp", tid };
	}
	if (phase === PHASE.DRAFT_LOTTERY) {
		return { kind: input.champion ? "champions" : "draftLottery", tid };
	}
	if (phase === PHASE.AFTER_DRAFT || phase === PHASE.RESIGN_PLAYERS) {
		return { kind: "workouts", tid };
	}
	if (phase === PHASE.FREE_AGENCY) {
		return { kind: "freeAgency", tid };
	}

	// The season: the regular season or the playoffs.
	const games = input.games.toSorted((a, b) => a.at - b.at);
	const live =
		input.liveGid === undefined
			? undefined
			: games.find((game) => game.gid === input.liveGid);
	const about = (game: TeamDayGame | undefined, kind: TeamDayKind) => {
		const day: TeamDay = { kind, tid };
		if (game) {
			day.game = game;
			if (today !== undefined) {
				day.inNights = Math.max(0, game.at - today);
			}
			if (input.dated) {
				day.date = fromDayNumber(game.at);
			}
		}
		return day;
	};
	if (live) {
		return about(live, "live");
	}

	const last = games.findLast((game) => game.played);
	if (phase === PHASE.PLAYOFFS && !input.alive) {
		// Knocked out (or never in): the morning after its last game, its
		// exit interviews; then nothing till the draft lottery.
		return {
			kind:
				last !== undefined &&
				input.lastNight !== undefined &&
				last.at >= input.lastNight &&
				since(EXIT_INTERVIEWS_FROM)
					? "exitInterviews"
					: "seasonOver",
			tid,
		};
	}

	const next = games.find(
		(game) => !game.played && (today === undefined || game.at >= today),
	);
	if (today !== undefined && input.tradeDeadline === today) {
		return about(next, "tradeDeadline");
	}
	// Its game played today, the day itself not over yet - played on its own
	// (live, in a shared league), the rest of the league's still to come: in
	// the locker room after it. Once the day is over they are gone, home or
	// on to the next city that night (Alex 2026-12-02).
	if (last !== undefined && today !== undefined && last.at === today) {
		const day = about(last, "postgame");
		delete day.inNights;
		if (cityOf(last.homeTid) !== cityOf(tid)) {
			day.road = true;
			day.city = cityOf(last.homeTid);
		}
		return day;
	}
	if (today === undefined) {
		return about(next, "practice");
	}

	// Where it is: where its last game was (home, before its first).
	const here = cityOf(last ? last.homeTid : tid);
	if (next && next.at === today) {
		const home = next.homeTid === tid;
		// Off the NBA calendar a night is the next game, not a day: no
		// days between to travel on, so the plane is the day of a game away
		// from where it last played (home, it flew back after that game).
		if (!input.dated && !home && cityOf(next.homeTid) !== here) {
			return about(next, "plane");
		}
		// The day of a game, home or away: at shootaround that morning or in
		// the locker room before it - one game the one, the next the other
		// (both are seen over a season); never shootaround the second night
		// of a back-to-back, or before there was any.
		const b2b = input.dated && last !== undefined && last.at === today - 1;
		const day = about(
			next,
			!b2b && next.gid % 2 === 0 && since(SHOOTAROUND_FROM)
				? "shootaround"
				: "lockerRoom",
		);
		if (b2b) {
			day.b2b = true;
		}
		if (cityOf(next.homeTid) !== cityOf(tid)) {
			day.road = true;
			day.city = cityOf(next.homeTid);
		}
		return day;
	}

	// No game today.
	if (
		input.allStar !== undefined &&
		next !== undefined &&
		next.at > input.allStar &&
		(last === undefined || last.at < input.allStar)
	) {
		return about(next, "allStarBreak");
	}
	const practice = (city: string) => {
		const day = about(next, "practice");
		if (city !== cityOf(tid)) {
			day.road = true;
			day.city = city;
		}
		return day;
	};
	// DAYS BETWEEN GAMES (Alex 2026-12-02, and how teams go about them: a
	// charter out the night of a road game; two practices a week or so; a
	// day after a game with more days off to come for treatment and rest).
	// Days since its last game, days to its next, and the days off between.
	const daysSince = last ? today - last.at : Infinity;
	const daysTo = next ? next.at - today : Infinity;
	const off = daysSince + daysTo - 1;
	// The first of two or more days off: its recovery day, at home - home
	// that night from a road game.
	const recovery = daysSince === 1 && off >= 2;
	if (!input.dated) {
		// (Off the NBA calendar: practice where it last played, but for
		// that.)
		return recovery ? about(next, "recovery") : practice(here);
	}
	const homeCity = cityOf(tid);
	const there = next ? cityOf(next.homeTid) : homeCity;
	if (there === homeCity) {
		// Its next game at home: home that night from a road game.
		return recovery ? about(next, "recovery") : practice(homeCity);
	}
	// Its next game away. Still there between two games in one city; with
	// a day between from a road game somewhere else, on there that night.
	if (last && cityOf(last.homeTid) === there) {
		return practice(there);
	}
	if (last && here !== homeCity && off === 1) {
		return practice(there);
	}
	// Otherwise flown there from home: the day before it, two days off or
	// fewer (or before its first game); the day before that, more - and
	// at practice in somebody else's gym there the day before the game.
	const fly = last === undefined || off <= 2 ? 1 : 2;
	if (daysTo === fly) {
		return about(next, "plane");
	}
	if (daysTo < fly) {
		return practice(there);
	}
	return recovery ? about(next, "recovery") : practice(homeCity);
};

// Its line under the picture: "Flying to Denver · at Nuggets tomorrow".
export const teamDayCaption = (
	day: TeamDay,
	teamOf: (tid: number) => { region: string; name: string } | undefined,
): string => {
	const game = day.game;
	const home = game !== undefined && game.homeTid === day.tid;
	const opp = game
		? teamOf(home ? game.awayTid : game.homeTid)?.name
		: undefined;
	const vs = game && opp ? `${home ? "vs" : "at"} ${opp}` : undefined;
	let when = "";
	if (day.inNights === 0) {
		when = " tonight";
	} else if (day.inNights === 1) {
		when = " tomorrow";
	} else if (day.date !== undefined) {
		when = ` ${weekdayName(day.date)}`;
	}
	const and = (text: string, rest: string | undefined) =>
		rest ? `${text} · ${rest}` : text;

	switch (day.kind) {
		case "live":
			return and("Live", vs);
		case "shootaround":
			return and("Shootaround", vs && `${vs}${when}`);
		case "lockerRoom":
			return and(
				home ? "Locker room" : "Visitors' locker room",
				vs && `${vs}${when}`,
			);
		case "postgame": {
			// Its score first: "W 112-104 vs Nuggets".
			const pts = game?.pts;
			if (!pts) {
				return and("Postgame", vs);
			}
			const [mine, theirs] = home ? pts : [pts[1], pts[0]];
			const res = mine > theirs ? "W" : mine < theirs ? "L" : "T";
			return and("Postgame", `${res} ${mine}-${theirs}${vs ? ` ${vs}` : ""}`);
		}
		case "plane": {
			const to = game ? teamOf(game.homeTid)?.region : undefined;
			const where = home ? "Flying home" : to ? `Flying to ${to}` : "Flying";
			return and(where, vs && `${vs}${when}`);
		}
		case "practice":
			return and("Practice", vs && `next: ${vs}${when}`);
		case "recovery":
			return and("Recovery day", vs && `next: ${vs}${when}`);
		case "allStarBreak":
			return "All-Star break";
		case "tradeDeadline":
			return "Trade deadline day";
		case "exitInterviews":
			return "Exit interviews";
		case "seasonOver":
			return "Season over";
		case "champions":
			return "Champions";
		case "draftLottery":
			return "Draft lottery";
		case "draft":
			return "Draft night";
		case "workouts":
			return "Offseason workouts";
		case "freeAgency":
			return "Free agency";
		case "trainingCamp":
			return "Training camp";
	}
};
