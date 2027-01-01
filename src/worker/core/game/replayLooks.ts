import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { DEFAULT_TEAM_COLORS } from "../../../common/constants.ts";
import type {
	ArenaLooks,
	BannerHonor,
	GameSite,
	ReplayLooks,
	Team,
	TeamSeason,
	VenueName,
} from "../../../common/types.ts";
import { isSchoolTid, sidOfTid } from "../../../common/college.ts";
import {
	bannersWantNames,
	type BannerSet,
} from "../../../common/realBanners.ts";
import { courtOf } from "../../../common/stockCourts.ts";
import { hurtsOf } from "../../../common/hurtGear.ts";
import { cleanPlayerGear } from "../../../common/playerGear.ts";
import { leagueGearFor } from "../../util/realGear.ts";
import { leagueShoeFor } from "../../util/realShoes.ts";

// WHAT A TEAM'S BANNERS IN ITS OWN STYLE HANG FOR (see BannerHonor): its
// titles, the conference titles it won without one (the finals it lost, in
// a league in conferences), its division titles (the best record in its
// division, in a league in divisions) - each before `season`, as the team
// was that season. Kept for a team and season, the seasons before it done.
const honorsKept = new Map<string, BannerHonor[]>();
const winp = (ts: TeamSeason) => {
	const gp = ts.won + ts.lost + (ts.tied ?? 0) + (ts.otl ?? 0);
	return gp > 0 ? (ts.won + 0.5 * (ts.tied ?? 0)) / gp : 0;
};
// The teams with the best record in their division a season gone (ties
// broken by wins; still tied, each of them) - kept, as they never change.
const winnersKept = new Map<string, Set<number>>();
const divisionWinners = async (season: number): Promise<Set<number>> => {
	const key = `${g.get("lid")}:${season}`;
	const kept = winnersKept.get(key);
	if (kept) {
		return kept;
	}
	const best = new Map<number, TeamSeason[]>();
	const size = new Map<number, number>();
	for (const ts of await idb.merged.teamSeasons.getAll({ season })) {
		size.set(ts.did, (size.get(ts.did) ?? 0) + 1);
		const top = best.get(ts.did);
		const a = winp(ts);
		const b = top ? winp(top[0]!) : -1;
		if (!top || a > b || (a === b && ts.won > top[0]!.won)) {
			best.set(ts.did, [ts]);
		} else if (a === b && ts.won === top[0]!.won) {
			top.push(ts);
		}
	}
	const out = new Set<number>();
	for (const [did, top] of best) {
		// (A division of one wins nothing.)
		if ((size.get(did) ?? 0) < 2) {
			continue;
		}
		for (const ts of top) {
			out.add(ts.tid);
		}
	}
	if (winnersKept.size > 500) {
		winnersKept.clear();
	}
	winnersKept.set(key, out);
	return out;
};
// Who played for a team each of these seasons, most minutes first.
const ROSTER_MOST = 15;
const rostersOf = async (
	tid: number,
	seasons: number[],
): Promise<Map<number, string[]>> => {
	const want = new Set(seasons);
	const mins = new Map<number, { name: string; min: number }[]>();
	if (want.size > 0) {
		for (const p of await idb.merged.players.getAll({ statsTid: tid })) {
			const by = new Map<number, number>();
			for (const st of p.stats) {
				if (st.tid === tid && want.has(st.season)) {
					by.set(st.season, (by.get(st.season) ?? 0) + (st.min ?? 0));
				}
			}
			for (const [s, min] of by) {
				const list = mins.get(s) ?? [];
				list.push({ name: `${p.firstName} ${p.lastName}`.trim(), min });
				mins.set(s, list);
			}
		}
	}
	return new Map(
		[...mins].map(([s, list]) => [
			s,
			list
				.sort((a, b) => b.min - a.min)
				.slice(0, ROSTER_MOST)
				.map((x) => x.name),
		]),
	);
};

const honorsOf = async (
	t: Team,
	teamSeasons: TeamSeason[],
	season: number,
	withRoster: boolean,
): Promise<BannerHonor[]> => {
	const key = `${g.get("lid")}:${t.tid}:${season}:${withRoster}`;
	const kept = honorsKept.get(key);
	if (kept) {
		return kept;
	}
	const out: BannerHonor[] = [];
	const named = (s: number) => {
		try {
			return {
				confs: g.get("confs", s),
				divs: g.get("divs", s),
			};
		} catch {
			return { confs: [], divs: [] };
		}
	};
	for (const ts of teamSeasons) {
		if (ts.season >= season) {
			continue;
		}
		const { confs, divs } = named(ts.season);
		const rounds = g.get("numGamesPlayoffSeries", ts.season).length;
		const imgURL = ts.imgURL || ts.imgURLSmall || t.imgURL || t.imgURLSmall;
		const conf = confs.find((c) => c.cid === ts.cid)?.name;
		const div = divs.find((d) => d.did === ts.did)?.name;
		const base = {
			season: ts.season,
			region: ts.region ?? t.region,
			name: ts.name ?? t.name,
			abbrev: ts.abbrev ?? t.abbrev,
			colors: ts.colors ?? t.colors ?? DEFAULT_TEAM_COLORS,
			...(imgURL ? { imgURL } : {}),
			...(conf ? { conf } : {}),
			...(div ? { div } : {}),
		};
		if (ts.playoffRoundsWon >= 0 && ts.playoffRoundsWon === rounds) {
			out.push({ kind: "title", ...base });
		} else if (
			confs.length > 1 &&
			rounds >= 2 &&
			ts.playoffRoundsWon === rounds - 1
		) {
			out.push({ kind: "conf", ...base });
		}
		// (Not a losing team's: no need to look at the rest of its division.)
		if (
			divs.length > confs.length &&
			div !== undefined &&
			winp(ts) >= 0.5 &&
			(await divisionWinners(ts.season)).has(ts.tid)
		) {
			out.push({ kind: "div", ...base });
		}
	}
	out.sort((a, b) => a.season - b.season);
	if (withRoster) {
		const rosters = await rostersOf(
			t.tid,
			out.filter((h) => h.kind === "title").map((h) => h.season),
		);
		for (const h of out) {
			const roster = h.kind === "title" ? rosters.get(h.season) : undefined;
			if (roster && roster.length > 0) {
				h.roster = roster;
			}
		}
	}
	if (honorsKept.size > 64) {
		honorsKept.clear();
	}
	honorsKept.set(key, out);
	return out;
};

// (Of a team's or school's venue: what its signs say, and the town it is in.)
export const venueName = ({
	name,
	city,
	state,
	sign,
	signEnd,
	board,
	ads,
}: VenueName): VenueName => ({
	name,
	...(city ? { city } : {}),
	...(state ? { state } : {}),
	...(sign ? { sign } : {}),
	...(signEnd ? { signEnd } : {}),
	...(board ? { board } : {}),
	...(ads?.length ? { ads } : {}),
});

// The home team's building for a game in `season` (see ArenaLooks): its
// capacity and the team's hype that season, the titles it won before it, and
// the numbers it had retired by then. Cosmetic, like the rest: undefined when there's no real
// home team (an All-Star side), or nothing can be read.
// (`bannerStyle`: its banners' style that season, as Apply Team Info has it
// - null, none; left out, the team's own today. `venue`: what the building
// was called, the same way.)
export const takeArenaLooks = async (
	tid: number,
	season: number,
	site?: GameSite,
	{
		bannerStyle,
		venue,
	}: { bannerStyle?: BannerSet | null; venue?: VenueName | null } = {},
	opponentTid?: number,
): Promise<ArenaLooks | undefined> => {
	if (tid < 0) {
		return undefined;
	}
	// A neutral floor (a college tournament's, an event's): the site's
	// building, its crowd, nobody's banners.
	if (site) {
		return {
			capacity: site.seats,
			...(site.crowd ? { hype: site.crowd.energy } : {}),
			site,
			titles: [],
			retired: [],
		};
	}
	try {
		const looks: ArenaLooks = { titles: [], retired: [] };
		const teamSeasons = await idb.merged.teamSeasons.getAll({ tid });
		const t = await idb.cache.teams.get(tid);
		// A school's own building, from School Info - and what a building is
		// called.
		let barnPhotos = false;
		let named: VenueName | undefined = t?.venue;
		if (isSchoolTid(tid)) {
			const school = await idb.cache.schools.get(sidOfTid(tid));
			if (school?.arena) {
				looks.own = school.arena;
			}
			// MSG hosts the full league slate plus the Iona and Syracuse
			// home dates. The Hall of Fame Series is a separate event.
			if (
				season === 2027 && school?.abbrev === "QNS" && !school.arena &&
				opponentTid !== undefined && isSchoolTid(opponentTid)
			) {
				const sid = sidOfTid(opponentTid);
				const opponent = await idb.cache.schools.get(sid);
				// The 2026–27 Garden slate follows the opponents even after
				// realignment. See tools/court3d-arena/msg.md for the dates.
				if (opponent && BUILT_IN_ABBREVS[sid] === opponent.abbrev) {
					if (["IND", "STO", "OMA", "CHI", "WAS", "MIL", "PRV", "SOR", "MLN", "QCY"].includes(opponent.abbrev)) {
						looks.conferenceHome = true;
					} else if (opponent.abbrev === "NRO" || opponent.abbrev === "SYR") {
						looks.gardenHome = true;
					}
				} else if (school.cid !== undefined && opponent?.cid === school.cid) {
					// No real schedule for a custom opponent.
					looks.conferenceHome = true;
				}
			}
			// Villanova's Philadelphia home series. The Big Five Classic
			// has its own event floor. Never guess from attendance.
			if (
				season === 2027 && school?.abbrev === "MLN" && !school.arena &&
				opponentTid !== undefined && isSchoolTid(opponentTid)
			) {
				const sid = sidOfTid(opponentTid);
				const code = BUILT_IN_ABBREVS[sid];
				if (code && ["ANN", "MAD", "QNS", "STO"].includes(code) &&
					(await idb.cache.schools.get(sid))?.abbrev === code) {
					looks.phillyHome = true;
				}
			}
			named = school?.venue;
			if (looks.phillyHome && named?.name.includes("Finneran Pavilion")) {
				named = undefined;
			}
			// A campus default must not suppress the Garden board and lights.
			// An explicit game venue below still takes precedence.
			if ((looks.conferenceHome || looks.gardenHome) && named?.name === "Carnesecca Arena") {
				named = undefined;
			}
			barnPhotos = season === 2026 && school?.abbrev === "MIN" && !school.arena;
		}
		if (venue !== undefined) {
			named = venue ?? undefined;
		}
		if (named) {
			looks.named = venueName(named);
		}
		// Each title's banner as the team was that season (see the team
		// history page's).
		const won: {
			season: number;
			colors: [string, string, string];
			imgURL?: string;
		}[] = [];
		for (const ts of teamSeasons) {
			if (ts.season === season) {
				looks.capacity = ts.stadiumCapacity;
				if (typeof ts.hype === "number" && Number.isFinite(ts.hype)) {
					looks.hype = Math.round(ts.hype * 1000) / 1000;
				}
			} else if (
				ts.season < season &&
				ts.playoffRoundsWon >= 0 &&
				ts.playoffRoundsWon === g.get("numGamesPlayoffSeries", ts.season).length
			) {
				const imgURL =
					ts.imgURL || ts.imgURLSmall || t?.imgURL || t?.imgURLSmall;
				won.push({
					season: ts.season,
					colors: ts.colors ?? t?.colors ?? DEFAULT_TEAM_COLORS,
					...(imgURL ? { imgURL } : {}),
				});
			}
		}
		won.sort((a, b) => a.season - b.season);
		looks.titles = won.map((w) => w.season);
		looks.titleLooks = won.map(({ colors, imgURL }) => ({
			colors,
			...(imgURL ? { imgURL } : {}),
		}));
		// (Its banners in a style of its own, from Team Info: what they say
		// beyond the game's own.)
		const styled =
			bannerStyle === undefined ? t?.banners : (bannerStyle ?? undefined);
		for (const row of t?.retiredJerseyNumbers ?? []) {
			if (row.seasonRetired > season) {
				continue;
			}
			let name: string | undefined;
			let portraitURL: string | undefined;
			let more: Partial<ArenaLooks["retired"][number]> = {};
			if (row.pid !== undefined) {
				const p = await idb.merged.players.get(row.pid);
				name = p?.lastName || undefined;
				// Avoid copying embedded pictures into each saved game.
				if (barnPhotos && !styled &&
					p?.imgURL && !/^data:|^blob:/i.test(p.imgURL)) {
					portraitURL = p.imgURL;
				}
				if (p && styled) {
					const here = p.stats
						.filter((st) => st.tid === tid)
						.map((st) => st.season);
					more = {
						first: p.firstName,
						last: p.lastName,
						...(here.length > 0
							? { tenure: [Math.min(...here), Math.max(...here)] }
							: {}),
						...(p.hof ? { hof: true } : {}),
					};
				}
			}
			// A number retired for someone who never played here.
			if (name === undefined && row.text && row.text.length <= 14) {
				name = row.text;
			}
			const shown = teamSeasons.find((ts) => ts.season === row.seasonTeamInfo);
			const colors = shown?.colors ?? t?.colors;
			const imgURL = styled
				? shown?.imgURL || shown?.imgURLSmall || t?.imgURL || t?.imgURLSmall
				: undefined;
			looks.retired.push({
				number: row.number,
				name,
				...(colors ? { colors } : {}),
				...more,
				...(portraitURL ? { portraitURL } : {}),
				...(styled
					? {
							season: row.seasonRetired,
							...(row.text ? { text: row.text } : {}),
							...(imgURL ? { imgURL } : {}),
							// (The team as named the season it's shown in.)
							...(shown?.region ? { region: shown.region } : {}),
							...(shown?.name ? { team: shown.name } : {}),
						}
					: {}),
			});
		}
		if (styled && t) {
			const from = styled.from ?? -Infinity;
			looks.bannerStyle = styled;
			looks.honors = (
				await honorsOf(t, teamSeasons, season, bannersWantNames(styled))
			).filter((h) => h.season >= from);
			looks.retired = looks.retired.filter(
				(r) => r.season === undefined || r.season >= from,
			);
		}
		return looks;
	} catch {
		return undefined;
	}
};

// How the players and teams in a game look right now, as the game is played -
// saved with its replay so it can be shown that way for good (see
// ReplayLooks). Cosmetic: anything that can't be read is just left out.
export const takeReplayLooks = async (
	tids: number[],
	pids: number[],
	site?: GameSite,
): Promise<ReplayLooks> => {
	const looks: ReplayLooks = { players: {}, teams: {} };
	for (const pid of pids) {
		const p = await idb.cache.players.get(pid);
		if (!p) {
			continue;
		}
		const gear = cleanPlayerGear(p.gear);
		const realShoe = leagueShoeFor(p, g.get("season"));
		const hurt =
			__SPORT === "basketball" ? hurtsOf(p, g.get("season")) : undefined;
		const realGear = leagueGearFor(p, g.get("season"));
		looks.players[pid] = {
			face: p.face,
			imgURL: p.imgURL || undefined,
			hgt: p.hgt,
			weight: p.weight,
			...(gear ? { gear } : {}),
			...(realShoe !== undefined ? { realShoe } : {}),
			...(hurt ? { hurt } : {}),
			...(realGear ? { realGear } : {}),
			...(p.real !== true && p.srID === undefined
				? { madeUp: true as const }
				: {}),
			...(__SPORT === "basketball"
				? { age: g.get("season") - p.born.year }
				: {}),
		};
	}
	for (const tid of tids) {
		// An All-Star side has no team of its own.
		if (tid < 0) {
			continue;
		}
		const t = await idb.cache.teams.get(tid);
		if (!t) {
			continue;
		}
		looks.teams[tid] = {
			region: t.region,
			name: t.name,
			abbrev: t.abbrev,
			imgURL: t.imgURL,
			colors: t.colors,
			jersey: t.jersey,
			court: __SPORT === "basketball" ? courtOf(t) : t.court,
			jerseySkins: t.jerseySkins,
			...(t.gear ? { gear: t.gear } : {}),
			// (Its score bug: none is kept as none, so it isn't today's.)
			...(__SPORT === "basketball" ? { scoreBug: t.scoreBug ?? null } : {}),
			...(__SPORT === "football"
				? { helmet: t.helmet, stadium: t.stadium }
				: {}),
		};
	}
	// The first team is at home.
	if (tids[0] !== undefined) {
		looks.arena = await takeArenaLooks(tids[0], g.get("season"), site, {}, tids[1]);
	}
	return looks;
};
