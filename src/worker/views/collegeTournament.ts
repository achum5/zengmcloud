import { schoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import type {
	BracketGame,
	BracketSlot,
	CollegeBracket,
	SchoolSeason,
} from "../../common/collegeTypes.ts";
import type { PlayoffSeriesTeamAugmented } from "../../common/types.ts";
import { g } from "../util/index.ts";
import {
	getSchoolGames,
	getSchools,
	getSchoolSeasons,
} from "../core/collegeLevel/read.ts";
import {
	bracketOrder,
	REGION_NAMES,
	REGION_ORDER,
	REGIONS_DOWN,
} from "../core/collegeLevel/postseason.ts";

// The college level's national tournament on the playoffs page
// (/playoffs/<season>/college): the bracket as the pro page draws it, a
// region at a time, plus the opening round, the national semifinals, and the
// season's conference tournament and early-season event winners. This
// season's comes from the live brackets (postseason.ts); a past season's is
// put back together from each school's seed, region and rounds won.

export type CollegeSeries = {
	home: PlayoffSeriesTeamAugmented;
	away?: PlayoffSeriesTeamAugmented;
	gids?: number[];
};

// A past season's national bracket from the schools' season rows.
export const rebuildNational = (
	rows: SchoolSeason[],
): CollegeBracket | undefined => {
	const field = rows.filter(
		(ss) =>
			ss.playoffRoundsWon >= 0 &&
			ss.seed !== undefined &&
			ss.tourneyRegion !== undefined,
	);
	if (field.length === 0) {
		return;
	}
	const roundsWon = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.playoffRoundsWon]),
	);
	const opening: BracketGame[] = [];
	const slotFor = (region: number, seed: number): BracketSlot => {
		const here = field.filter(
			(ss) => ss.tourneyRegion === region && ss.seed === seed,
		);
		if (here.length === 1) {
			return { sid: sidOfTid(here[0]!.tid), seed };
		}
		if (here.length === 2) {
			const winnerSs = here.find((ss) => ss.tourneyOpening === "won");
			const winner = winnerSs ? sidOfTid(winnerSs.tid) : undefined;
			opening.push({
				slots: [
					{ sid: sidOfTid(here[0]!.tid), seed },
					{ sid: sidOfTid(here[1]!.tid), seed },
				],
				day: 0,
				region,
				winner,
			});
			return { sid: winner, seed };
		}
		return {};
	};
	const rounds: BracketGame[][] = [opening, []];
	for (const region of REGIONS_DOWN) {
		for (let i = 0; i < 16; i += 2) {
			rounds[1]!.push({
				slots: [
					slotFor(region, REGION_ORDER[i]!),
					slotFor(region, REGION_ORDER[i + 1]!),
				],
				day: 0,
				region,
			});
		}
	}
	for (let r = 1; r <= 6; r++) {
		const games = rounds[r]!;
		for (const game of games) {
			game.winner = game.slots.find(
				(slot) => slot.sid !== undefined && roundsWon.get(slot.sid)! >= r,
			)?.sid;
		}
		if (r < 6) {
			const next: BracketGame[] = [];
			for (let i = 0; i < games.length; i += 2) {
				const seedOf = (game: BracketGame) =>
					game.slots.find((slot) => slot.sid === game.winner)?.seed;
				next.push({
					slots: [
						{ sid: games[i]!.winner, seed: seedOf(games[i]!) },
						{ sid: games[i + 1]!.winner, seed: seedOf(games[i + 1]!) },
					],
					day: 0,
					region: games.length >= 8 ? games[i]!.region : undefined,
				});
			}
			rounds.push(next);
		}
	}
	return {
		id: "national",
		kind: "ncaa",
		name: g.get("collegeTourneyName") || "National Tournament",
		regions: REGION_NAMES,
		rounds,
		champion: rounds[6]![0]!.winner,
	};
};

// A past season's second tournament, from seeds and rounds won.
export const rebuildSecond = (
	rows: SchoolSeason[],
): CollegeBracket | undefined => {
	const field = rows
		.filter((ss) => ss.secondSeed !== undefined)
		.sort((a, b) => a.secondSeed! - b.secondSeed!);
	const size = field.length;
	if (size < 2 || 2 ** Math.round(Math.log2(size)) !== size) {
		return;
	}
	const order = bracketOrder(size);
	const won = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.secondRoundsWon ?? 0]),
	);
	let games: BracketGame[] = [];
	for (let i = 0; i < size; i += 2) {
		games.push({
			slots: [
				{ sid: sidOfTid(field[order[i]! - 1]!.tid), seed: order[i] },
				{ sid: sidOfTid(field[order[i + 1]! - 1]!.tid), seed: order[i + 1] },
			],
			day: 0,
		});
	}
	const rounds: BracketGame[][] = [];
	for (let r = 1; games.length > 0; r++) {
		for (const game of games) {
			game.winner = game.slots.find(
				(slot) => slot.sid !== undefined && won.get(slot.sid)! >= r,
			)?.sid;
		}
		rounds.push(games);
		if (games.length === 1) {
			break;
		}
		const next: BracketGame[] = [];
		for (let i = 0; i < games.length; i += 2) {
			const pick = (game: BracketGame) =>
				game.slots.find((slot) => slot.sid === game.winner) ?? {};
			next.push({ slots: [pick(games[i]!), pick(games[i + 1]!)], day: 0 });
		}
		games = next;
	}
	return {
		id: "second",
		kind: "nit",
		name: g.get("collegeSecondTourneyName") || "Invitational",
		rounds,
		champion: rounds.at(-1)![0]!.winner,
	};
};

// A past season's conference tournament, from each school's seed and wins
// (a bye counts as getting through its round), with the scores of games
// whose box scores are still kept.
export const rebuildConf = async (
	rows: SchoolSeason[],
	cid: number,
	name: string,
): Promise<CollegeBracket | undefined> => {
	const field = rows
		.filter((ss) => ss.cid === cid && ss.confSeed !== undefined)
		.sort((a, b) => a.confSeed! - b.confSeed!);
	if (field.length < 2 || field.some((ss, i) => ss.confSeed !== i + 1)) {
		return;
	}
	const size = 2 ** Math.ceil(Math.log2(field.length));
	const order = bracketOrder(size);
	const advanced = new Map(
		field.map((ss) => [sidOfTid(ss.tid), ss.confTourneyRoundsWon]),
	);
	const played = new Map<string, { gid: number; pts: Map<number, number> }>();
	for (const ss of field) {
		for (const game of await getSchoolGames(sidOfTid(ss.tid), ss.season)) {
			if (game.kind === "confTourney") {
				played.set(
					[sidOfTid(game.won.tid), sidOfTid(game.lost.tid)].sort().join("-"),
					{
						gid: game.gid,
						pts: new Map(game.teams.map((t) => [sidOfTid(t.tid), t.pts])),
					},
				);
			}
		}
	}
	let games: BracketGame[] = [];
	for (let i = 0; i < size; i += 2) {
		const slot = (seed: number): BracketSlot => {
			const ss = field[seed - 1];
			return ss ? { sid: sidOfTid(ss.tid), seed } : {};
		};
		games.push({ slots: [slot(order[i]!), slot(order[i + 1]!)], day: 0 });
	}
	const rounds: BracketGame[][] = [];
	for (let r = 1; games.length > 0; r++) {
		for (const game of games) {
			const [a, b] = game.slots;
			if (a.sid === undefined || b.sid === undefined) {
				// A bye: through without a game.
				game.winner = a.sid ?? b.sid;
				if (game.winner !== undefined) {
					advanced.set(game.winner, advanced.get(game.winner)! + 1);
				}
				continue;
			}
			game.winner = game.slots.find(
				(slot) => advanced.get(slot.sid!)! >= r,
			)?.sid;
			const box = played.get([a.sid, b.sid].sort().join("-"));
			if (box) {
				game.gid = box.gid;
				game.pts = [box.pts.get(a.sid) ?? 0, box.pts.get(b.sid) ?? 0];
			}
		}
		rounds.push(games);
		if (games.length === 1) {
			break;
		}
		const next: BracketGame[] = [];
		for (let i = 0; i < games.length; i += 2) {
			const pick = (game: BracketGame) =>
				game.slots.find(
					(slot) => slot.sid !== undefined && slot.sid === game.winner,
				) ?? {};
			next.push({ slots: [pick(games[i]!), pick(games[i + 1]!)], day: 0 });
		}
		games = next;
	}
	return {
		id: `conf-${cid}`,
		kind: "confTourney",
		name,
		cid,
		rounds,
		champion: rounds.at(-1)![0]!.winner,
	};
};

export const collegeTournament = async (season: number) => {
	const live = g.get("collegePostseason");
	const current = live?.season === season ? live : undefined;
	const rows = await getSchoolSeasons(season);
	const bySid = new Map(rows.map((ss) => [sidOfTid(ss.tid), ss]));
	const schools = await getSchools();
	const national =
		current?.brackets.find((b) => b.kind === "ncaa") ?? rebuildNational(rows);
	const secondBracket =
		current?.brackets.find((b) => b.kind === "nit") ?? rebuildSecond(rows);

	// Postseason tournament games each school has won and lost, to show its
	// record going in.
	const tourneyWon = new Map<number, number>();
	const tourneyLost = new Map<number, number>();
	for (const round of [
		...(national?.rounds ?? []),
		...(secondBracket?.rounds ?? []),
	]) {
		for (const game of round) {
			if (game.winner === undefined) {
				continue;
			}
			for (const slot of game.slots) {
				if (slot.sid !== undefined) {
					const map = slot.sid === game.winner ? tourneyWon : tourneyLost;
					map.set(slot.sid, (map.get(slot.sid) ?? 0) + 1);
				}
			}
		}
	}

	const team = (
		slot: BracketSlot,
		game: BracketGame,
		index: number,
	): PlayoffSeriesTeamAugmented | undefined => {
		const sid = slot.sid;
		if (sid === undefined) {
			return undefined;
		}
		const s = schools.get(sid);
		const ss = bySid.get(sid);
		const out: PlayoffSeriesTeamAugmented = {
			tid: schoolTid(sid),
			cid: s?.cid ?? 0,
			seed: slot.seed ?? 0,
			won: game.winner === sid ? 1 : 0,
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			colors: s?.colors ?? ["#000000", "#cccccc", "#ffffff"],
			imgURL: s ? schoolLogo(s) : undefined,
			regularSeason: {
				won: (ss?.won ?? 0) - (tourneyWon.get(sid) ?? 0),
				lost: (ss?.lost ?? 0) - (tourneyLost.get(sid) ?? 0),
			},
		};
		if (game.pts) {
			out.pts = game.pts[index];
		}
		return out;
	};
	// A slot waiting on an opening round game.
	const pending = (slot: BracketSlot): PlayoffSeriesTeamAugmented => ({
		tid: -1,
		cid: -1,
		seed: slot.seed ?? 0,
		won: 0,
		pendingPlayIn: true,
		abbrev: "",
		region: "",
		colors: ["#000000", "#cccccc", "#ffffff"],
		regularSeason: { won: 0, lost: 0 },
	});
	const toSeries = (
		game: BracketGame | undefined,
		fromOpening: boolean,
	): CollegeSeries | undefined => {
		if (!game) {
			return undefined;
		}
		const teams = game.slots.map((slot, i) => {
			const t = team(slot, game, i);
			if (t) {
				return t;
			}
			return fromOpening && slot.from ? pending(slot) : undefined;
		});
		const [a, b] = teams;
		// Drawn once both teams are known (or one is, the other waiting on
		// an opening round game), as the pro bracket is.
		if (!a || !b || (a.pendingPlayIn && b.pendingPlayIn)) {
			return undefined;
		}
		const gids = game.gid !== undefined ? [game.gid] : undefined;
		return a.pendingPlayIn
			? { home: b, away: a, gids }
			: { home: a, away: b, gids };
	};

	const rounds = national?.rounds ?? [];
	// Each region: its 8 first games, then 4, 2, 1 (bracket order).
	const regions = REGION_NAMES.map((_, region) => {
		const position = REGIONS_DOWN.indexOf(region);
		return [1, 2, 3, 4].map((r) => {
			const perRegion = 8 / 2 ** (r - 1);
			const games = rounds[r] ?? [];
			return games
				.slice(position * perRegion, (position + 1) * perRegion)
				.map((game) => toSeries(game, r === 1));
		});
	});
	const finalFour = [5, 6].map((r) =>
		(rounds[r] ?? []).map((game) => toSeries(game, false)),
	);
	const opening = (rounds[0] ?? []).map((game) => ({
		region: REGION_NAMES[game.region ?? 0]!,
		series: toSeries(game, false),
	}));

	const schoolName = (sid: number | undefined) => {
		const s = sid === undefined ? undefined : schools.get(sid);
		return s
			? {
					tid: schoolTid(s.sid),
					abbrev: s.abbrev,
					name: `${s.region} ${s.name}`,
				}
			: undefined;
	};
	const confs = g.get("collegeConfs") ?? [];
	const otherBrackets = (kind: "event" | "confTourney") =>
		current
			? current.brackets
					.filter((b) => b.kind === kind)
					.map((b) => ({
						name: b.name,
						champion: schoolName(b.champion),
						mvp: b.mvp ? { pid: b.mvp.pid, name: b.mvp.name } : undefined,
					}))
			: rows
					.filter((ss) =>
						kind === "event" ? ss.eventWon !== undefined : ss.confTourneyWon,
					)
					.map((ss) => ({
						name:
							kind === "event"
								? ss.eventWon!
								: `${confs.find((c) => c.cid === ss.cid)?.name ?? ""} Tournament`,
						champion: schoolName(sidOfTid(ss.tid)),
						mvp: undefined,
					}))
					.sort((a, b) => a.name.localeCompare(b.name));

	// Every conference's bracket: this season's live, a past one put back
	// together (none for seasons before seeds were kept).
	const userSid = g.get("userSid");
	const userCid = userSid !== undefined ? schools.get(userSid)?.cid : undefined;
	const confBrackets = [];
	for (const conf of confs) {
		const bracket = current
			? current.brackets.find(
					(b) => b.kind === "confTourney" && b.cid === conf.cid,
				)
			: await rebuildConf(rows, conf.cid, `${conf.name} Tournament`);
		if (!bracket || bracket.rounds.length === 0) {
			continue;
		}
		confBrackets.push({
			cid: conf.cid,
			name: bracket.name,
			rounds: bracket.rounds.map((games) =>
				games.map((game) => toSeries(game, false)),
			),
			champion: schoolName(bracket.champion),
			mvp: bracket.mvp
				? { pid: bracket.mvp.pid, name: bracket.mvp.name }
				: undefined,
		});
	}
	confBrackets.sort((a, b) => a.name.localeCompare(b.name));

	return {
		college: true as const,
		season,
		confBrackets,
		userCid,
		name:
			national?.name ?? (g.get("collegeTourneyName") || "National Tournament"),
		regionNames: REGION_NAMES,
		hasNational: !!national,
		opening,
		regions,
		finalFour,
		champion: schoolName(national?.champion),
		mvp: national?.mvp
			? { pid: national.mvp.pid, name: national.mvp.name }
			: undefined,
		second: secondBracket
			? {
					name: secondBracket.name,
					rounds: secondBracket.rounds.map((games) =>
						games.map((game) => toSeries(game, false)),
					),
					champion: schoolName(secondBracket.champion),
					mvp: secondBracket.mvp
						? { pid: secondBracket.mvp.pid, name: secondBracket.mvp.name }
						: undefined,
				}
			: undefined,
		events: otherBrackets("event"),
		confTourneys: otherBrackets("confTourney"),
		userTid: g.get("userTid"),
	};
};
