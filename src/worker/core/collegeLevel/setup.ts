import { collegeBrandsOf } from "../../../common/collegeBrands.ts";
import {
	collegeLevelPlayers,
	placeCollegePlayer,
	placeCollegePlayers,
} from "./players.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { defaultCollegeSeats } from "../../../common/collegeArenas.ts";
import {
	COLLEGE_SEASONS,
	moveLegacyCommittedProspect,
	SCHOOL_TID_OFFSET,
	schoolInfoCacheOf,
	scoutedFuzz,
	seasonsWatched,
} from "../../../common/college.ts";
import { PLAYER, RATINGS } from "../../../common/constants.ts";
import type { CollegeConf, School } from "../../../common/collegeTypes.ts";
import type { PlayerWithoutKey } from "../../../common/types.ts";
import { realGauss, shuffle } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { builtInTown } from "../../../common/collegeTowns.ts";
import {
	applySchoolInfoTo,
	collegeTourneyNamesOf,
	putCollegeNetworks,
	putSchoolLooks,
} from "./schoolInfo.ts";
import { rivalriesFromFile } from "./rivalries.ts";
import { giveHomeStates } from "./homeStates.ts";
import { g, helpers } from "../../util/index.ts";
import { league, player } from "../index.ts";
import { starsForRank } from "../college/util.ts";
import { potEstimatorBasketballWithoutNoise } from "../player/potEstimator.ts";
import valueCombineOvrPot from "../player/valueCombineOvrPot.ts";
import { nilPaidAt, recruitNilValue } from "../../../common/collegeNil.ts";
import { nilScale, returningNilAsk } from "./nilMoney.ts";
import {
	collegeFeedsDraft,
	draftYearsByRank,
	isFromCollege,
	keepsRealDraftYear,
	leaversByYear,
	OVERSEAS_SHARE,
	overseasTarget,
	pickOverseas,
} from "./draftClass.ts";
import { fullRealClassYears, realClassYear } from "./realDraft.ts";
import { turnOnDeclarers } from "./declare.ts";
import {
	getDraftClassSize,
	makeSpecialPlayers,
} from "../draft/genPlayersWithoutSaving.ts";
import { getProspectReshape } from "../draft/prospectReshape.ts";
import type { Player } from "../../../common/types.ts";
import { schoolTeamRow } from "../../../common/collegeSchoolRow.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { collegeKeyOf } from "./bbgmColleges.ts";
import { hideRealProspects, recruitedLater } from "./realRecruits.ts";
import { catchUpFace, faceBackToAge } from "../../util/face.ts";
import {
	applyRealLeagueLogos,
	applyRealLeagueNames,
} from "../../util/courtPictures.ts";
import { historyClosedClass } from "../../util/collegeHistoryMode.ts";

// Setting up a pro league's college level: the schools in their conferences
// and five classes of players on every roster.

export const ROSTER_SIZE = 14;

// High school seniors a year: about four per school, more than there are
// scholarships, so the bottom of a class goes unsigned.
export const classSizeFor = (numSchools: number) => numSchools * 4;

export const makeSchools = () => {
	const confs: CollegeConf[] = [];
	const schools: School[] = [];
	for (const [cid, conf] of COLLEGE_CONFERENCES.entries()) {
		confs.push({ cid, name: conf.name, abbrev: conf.abbrev, tier: conf.tier });
		for (const s of conf.schools) {
			schools.push(
				schoolTeamRow({
					sid: schools.length,
					cid,
					region: s.region,
					name: s.name,
					abbrev: s.abbrev,
					colors: s.colors,
					state: s.state,
					location: builtInTown(s.abbrev),
					prestige: s.prestige,
					facilities: Math.round(
						helpers.bound(s.prestige + realGauss(0, 8), 5, 99),
					),
					pop: Math.round((0.3 + s.prestige / 25) * 100) / 100,
					stadiumCapacity: defaultCollegeSeats(s.abbrev, s.prestige),
					keepRosterSorted: true,
				}),
			);
		}
	}
	return { confs, schools };
};

// Every rating but height `by` lower (higher when negative): BBGM's
// player.bonus, which moves a draft class's extra prospects
// (genPlayersWithoutSaving), keeping his height, which a high school kid has
// whatever his skills.
export const lowerRatings = (p: PlayerWithoutKey, by: number) => {
	player.bonus(p, -by, true);
};

// A freshman is 19 by the spring the season is named for, the youngest a
// draft prospect can be (draftAges).
export const FRESHMAN_AGE = 19;

// An incoming freshman for the season `year0`, his ratings as of then.
// player.develop takes his age from his ratings' season, so it has to be
// the season he's playing (and is moved along every preseason).
export const genFreshman = async (year0: number, scoutingLevel: number) => {
	const name = await player.name();
	// Made at his age now, as BBGM makes every player: his face is drawn for
	// it (Realistic Faces), so a high school senior recruited a season ahead
	// is drawn at 18 and grows into his freshman face at the preseason he
	// enrolls, a year older, like everyone else (collegePreseason).
	const p = player.generate(
		PLAYER.COLLEGE,
		FRESHMAN_AGE - (year0 - g.get("season")),
		year0 + COLLEGE_SEASONS - 1,
		false,
		scoutingLevel,
		name,
	);
	p.born.year = year0 - FRESHMAN_AGE;
	p.ratings[0].season = year0;
	p.college = "";
	// Realistic/Specialized Draft Prospects shape him now, as he's made, not
	// when he reaches the draft (prospectReshape.ts).
	getProspectReshape()?.(p);
	await player.develop(p, 0);
	return p;
};

// A player who enrolled `classIndex` seasons ago (0 = freshman): made a
// freshman now, then developed (and aged) a season at a time by
// genRosters.
const genPlayer = async (scoutingLevel: number) => {
	return genFreshman(g.get("season"), scoutingLevel);
};

// Players generated the normal way are all pro prospects, a high school
// class about twenty times a pro draft class. A pro class's worth of them,
// picked at random so they're as good as a normal class (the best of a much
// bigger pool would be far better), stay as they are; the rest are made
// worse. A class's NORMAL size (two rounds' worth): a league with more
// draft rounds, or forced retirement, has bigger classes, and BBGM makes
// the extra prospects scrubs (genPlayersWithoutSaving), so the extra college
// leavers come from the made-worse rest here too. (Before 2026-12-08 the
// pros came from the bigger size, so such a league got that many more
// pro-level players a season: college-pro audit.)
export const PROS_PER_CLASS = () =>
	Math.round(getDraftClassSize().normalNumPlayers * (1 - OVERSEAS_SHARE));

// The pros still to come in a class (calibrateClass) entering college in
// year0: a normal class's, less those `already` in it. None for a class
// whose every draft was made before the college level fed the draft
// (College History's, history.ts): that class's pros are the players those
// drafts took, already in it; nor for one College History leaves to the
// league's own players.
export const classPros = (year0: number, already = 0) =>
	year0 + COLLEGE_SEASONS - 1 < (g.get("collegeDraftFrom") ?? Infinity) ||
	historyClosedClass(year0)
		? 0
		: Math.max(0, PROS_PER_CLASS() - already);

// The rest keep their order, squeezed below the pros: a generated
// 19-year-old's ovr is about 28 in the middle of a class (19 to 42 from the
// bottom 5% to the top 1%), and a non-pro's is NON_PRO_MID there, moving
// NON_PRO_SLOPE for each point he'd have had. So the best high school
// players who won't make the pros are still clearly better than the rest,
// and the programs that land them stay ahead (before 2026-12-04 everyone
// above the middle was cut to the same 17, and talent by conference evened
// out within four seasons). NON_PRO_MID was 16 until 2026-12-08: the
// best of ~1,460 leavers a class after up to four seasons of development
// filled the pros' second round, so a league with college had pros about
// 4 ovr deeper than plain BBGM (60+ players ~90 vs ~63 after ten years);
// Alex picked half a step down (college-pro talent check).
const RAW_MID = 28;
const NON_PRO_MID = 12;
const NON_PRO_SLOPE = 0.5;
// Below the top of the class (RAW_TOP, about the 85th percentile) a
// non-pro falls away faster, NON_PRO_SLOPE_BELOW a point: the kids who end
// up at mid- and low-majors are clearly worse than the ones big programs
// get, so a power team beats a low-major about 95% of the time and a
// mid-major about 90%, team strength spreads like real D1 (about 8 points a
// game, 1 SD), and nothing changes for the players good enough to be drafted
// (12-04: at 0.5 everywhere a power program beat a low-major ~75%).
// Under KNEE the fall eases to BELOW_KNEE_SLOPE a point, so the bottom of a
// class doesn't pile up on the ratings floor (0) with the lower mid; the
// kids there play little at low-majors, so tiers stay as far apart.
export const NON_PRO_TUNING = {
	mid: NON_PRO_MID,
	slope: NON_PRO_SLOPE,
	rawTop: 34,
	slopeBelow: 1.1,
	knee: 4,
	belowKneeSlope: 0.4,
	walkOnBelowMid: 3,
};

const nonProOvr = (ovr: number, walkOn = false) => {
	const {
		mid,
		slope,
		rawTop,
		slopeBelow,
		knee,
		belowKneeSlope,
		walkOnBelowMid,
	} = NON_PRO_TUNING;
	const atTop = mid + slope * (rawTop - RAW_MID);
	const steep =
		ovr >= rawTop
			? mid + slope * (ovr - RAW_MID)
			: atTop - slopeBelow * (rawTop - ovr);
	const target =
		steep >= knee
			? steep
			: knee - ((knee - steep) * belowKneeSlope) / slopeBelow;
	// Walk-ons: never better than the bottom quarter of a recruited class.
	const walkOnMax = atTop - slopeBelow * (rawTop - RAW_MID) - walkOnBelowMid;
	return walkOn ? Math.min(target, walkOnMax) : target;
};

// A class entering college in year0 (calibrateClass), next to the real
// draft classes: `realYears`, the draft years real classes fill
// (realFilledDraftYears), and the players from draft classes already in it
// (`already`, `alreadyReal` of them from a class real players fill: its real
// players, and its made-up ones, BBGM's scrubs).
export type ClassAmongReal = {
	year0: number;
	realYears: ReadonlySet<number>;
	already: number;
	alreadyReal: number;
};

// `pros` of the made-up players stay pros (fewer the `already` of a
// ClassAmongReal); the rest are made worse. With real draft classes around
// (`among`), a pro class's worth of made-up players is ranked as its pros
// would go to the draft (draftClass.ts draftYearsByRank), and those who'd go
// in a year a real class fills are made worse too: there, as in a mostly real
// BBGM draft class, the real players are the class and the made-up ones its
// scrubs (genPlayersWithoutSaving). Before 2026-12-15 real players only took
// their number off the made-up pros, chosen at random: a real league's first
// classes held the real prospects AND a made-up class's stars, and Alex's
// league's 2027 draft had 48 of its top 60 at pot 60+ (BBGM's real 2027
// class: 14).
export const calibrateClass = async (
	players: PlayerWithoutKey[],
	pros: number = PROS_PER_CLASS(),
	walkOns = false,
	among?: ClassAmongReal,
) => {
	const shuffled = [...players];
	shuffle(shuffled);

	const years = among
		? draftYearsByRank(among.year0, among.year0, pros, leaversByYear(pros))
		: [];
	const covered = years.map((year) => among!.realYears.has(year));

	let kept: Set<PlayerWithoutKey>;
	if (!covered.includes(true)) {
		// About one special player a class, as a normal draft class has:
		// BBGM's chance for each of the top few (genPlayersWithoutSaving), of
		// the pros there are (a class smaller than that has them all).
		const top = shuffled
			.slice(0, Math.max(0, pros - (among?.already ?? 0)))
			.sort((a, b) => last(b.ratings).pot - last(a.ratings).pot);
		await makeSpecialPlayers(top, top.length);
		kept = new Set(top);
	} else {
		const top = shuffled
			.slice(0, pros)
			.sort((a, b) => last(b.ratings).pot - last(a.ratings).pot);
		await makeSpecialPlayers(top, top.length);
		const ranked = top
			.map((p) => ({ p, value: player.value(p, { ovrMean: 47, ovrStd: 10 }) }))
			.sort((a, b) => b.value - a.value)
			.map((row) => row.p);
		const open = ranked.filter((p, i) => !covered[i]);
		// The class's other players from draft classes take places of their
		// own, as they take a BBGM class's (fewer made up).
		shuffle(open);
		kept = new Set(
			open.slice(Math.max(0, among!.already - among!.alreadyReal)),
		);
	}

	for (const p of shuffled) {
		if (kept.has(p)) {
			continue;
		}
		await makeNonPro(p, last(p.ratings).ovr, walkOns);
	}
	for (const p of players) {
		p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
	}
};

// One of a class's made-up players made a non-pro, as calibrateClass makes
// them: worse by as much as nonProOvr takes off his ovr as a freshman
// (`freshmanOvr`, his ovr now for one being made).
export const makeNonPro = async (
	p: PlayerWithoutKey,
	freshmanOvr: number,
	walkOn = false,
) => {
	lowerOvrBy(p, freshmanOvr - nonProOvr(freshmanOvr, walkOn));
	await player.develop(p, 0);
};

// The draft years real classes fill (realDraft.ts fullRealClassYears), from
// everyone still to be drafted: prospects, high schoolers and college
// players.
export const realFilledDraftYears = async () =>
	fullRealClassYears(
		[
			...(await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.UNDRAFTED,
			)),
			...(await collegeLevelPlayers()),
		],
		0.5 * getDraftClassSize().normalNumPlayers,
	);

// The players from draft classes in a class, and how many of them came from
// a class real players fill. A made-up player's draft year names his class
// till he's at a school (putAtSchool moves it): convertMadeUpClasses counts
// those it placed itself (`madeUpFromReal`).
export const classAmongReal = (
	year0: number,
	realYears: ReadonlySet<number>,
	already: Pick<Player, "real" | "draft" | "collegeRealTarget" | "school">[],
	madeUpFromReal = 0,
): ClassAmongReal => ({
	year0,
	realYears,
	already: already.length,
	alreadyReal:
		madeUpFromReal +
		already.filter(
			(p) => (p.real || !p.school) && realYears.has(realClassYear(p)),
		).length,
});

// The first class made next to the real draft classes (calibrateClass's
// `among`), from 2026-12-15 on: kept for Fix College Classes
// (classesFit.ts), which fixes the classes before it once.
export const markClassesFitFrom = async (year0: number) => {
	if (g.get("collegeClassesFitFrom") === undefined) {
		await league.setGameAttributes({ collegeClassesFitFrom: year0 });
	}
};

export const pickWeighted = <T>(items: T[], weight: (item: T) => number) => {
	let total = 0;
	const weights = items.map((item) => {
		const w = Math.max(0, weight(item));
		total += w;
		return w;
	});
	let r = Math.random() * total;
	for (let i = 0; i < items.length; i++) {
		r -= weights[i]!;
		if (r <= 0) {
			return items[i]!;
		}
	}
	return items.at(-1)!;
};

// Spreads a ranked class over the schools with open spots, the best players
// landing at the biggest programs more often than not. Their stars are the
// caller's: a class's come from its rank in the whole class
// (giveArrivalStars, the preseason's class of old), and a walk-on has none,
// unranked as real walk-ons are (before 2026-12-09 the best of any group
// placed was a five-star, a lone walk-on too).
export const placeClass = (
	ranked: PlayerWithoutKey[],
	schools: Pick<School, "sid" | "prestige">[],
	openSpots: Map<number, number>,
	year0: number,
) => {
	const placed: PlayerWithoutKey[] = [];
	for (const p of ranked) {
		const open = schools.filter((s) => (openSpots.get(s.sid) ?? 0) > 0);
		if (open.length === 0) {
			break;
		}
		const s = pickWeighted(open, (s2) => Math.exp(s2.prestige / 15));
		openSpots.set(s.sid, openSpots.get(s.sid)! - 1);
		putAtSchool(p, s.sid, year0);
		placed.push(p);
	}
	return placed;
};

const putAtSchool = (p: PlayerWithoutKey, sid: number, year0: number) => {
	p.tid = PLAYER.COLLEGE;
	// (A real player whose real class is kept goes in his real draft year.)
	if (!keepsRealDraftYear(p)) {
		p.draft.year = year0 + COLLEGE_SEASONS - 1;
	}
	p.school = { sid, year0 };
	placeCollegePlayer(p);
};

// Each class's places on a school's roster (genRosters), its classes from
// freshmen (0) to fifth-years: 14, one class a place short. Which class is
// short goes round the schools, so every class has about 2.8 a school, as a
// league's rosters settle to once it has run a few seasons (players stay
// five seasons, transfers come and go in every class). With the short class
// always the fifth-years, a new league graduated ~300 fewer players after its
// first season than later ones, and about 300 more of its first high school
// class found no spot.
export const perClassAt = (sid: number, classIndex: number) =>
	classIndex >= 0 &&
	classIndex < COLLEGE_SEASONS &&
	classIndex === sid % COLLEGE_SEASONS
		? 2
		: 3;

// The school a prospect's College line names (BBGM's college names, real
// players' data), if the league has it.
export const ownSchoolSid = (
	p: PlayerWithoutKey,
	sids: ReadonlySet<number>,
): number | undefined => {
	const key = collegeKeyOf(p.college);
	if (key === undefined) {
		return;
	}
	const sid = BUILT_IN_ABBREVS.indexOf(key);
	return sid >= 0 && sids.has(sid) ? sid : undefined;
};

// Five classes on every roster, as if the league had always been running:
// older classes have already lost their pro prospects to the draft.
export const genRosters = async (
	schools: School[],
	// Spots already taken in each class (by its first season) at each school.
	taken: Map<number, Map<number, number>> = new Map(),
	// Of those, made-up players from classes real players fill, by class
	// (convertMadeUpClasses).
	madeUpFromReal: Map<number, number> = new Map(),
) => {
	const season = g.get("season");
	const classSize = classSizeFor(schools.length);
	const players: PlayerWithoutKey[] = [];
	// (Players from draft classes already placed, by class.)
	const realYears = await realFilledDraftYears();
	const placed = Map.groupBy(
		(await collegeLevelPlayers()).filter((p) => p.school),
		(p) => p.school!.year0,
	);
	for (let classIndex = 0; classIndex < COLLEGE_SEASONS; classIndex++) {
		const pool: PlayerWithoutKey[] = [];
		let places = 0;
		for (const s of schools) {
			places += perClassAt(s.sid, classIndex);
		}
		// (None made up for a class College History doesn't make: its
		// players are the league's own, history.ts.)
		const poolSize = historyClosedClass(season - classIndex)
			? 0
			: Math.round(Math.min(classSize, places * 1.25));
		for (let i = 0; i < poolSize; i++) {
			pool.push(await genPlayer(0));
		}
		// The pros from made-up draft classes are already in this class.
		const takenHere = taken.get(season - classIndex);
		let converted = 0;
		for (const n of takenHere?.values() ?? []) {
			converted += n;
		}
		const year0 = season - classIndex;
		await calibrateClass(pool, classPros(year0), false, {
			...classAmongReal(
				year0,
				realYears,
				placed.get(year0) ?? [],
				madeUpFromReal.get(year0),
			),
			already: converted,
		});
		giveHomeStates(pool);
		// Placed by how good they were as high school seniors, as recruiting
		// places them, not by how they turned out.
		const recruitValue = new Map(pool.map((p) => [p, p.value]));
		for (const p of pool) {
			await player.develop(p, classIndex, true);
			p.ratings[0].season = season;
			p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
		}
		// Those who'd have declared already are gone.
		let stayed = pool;
		for (let year = 1; year <= classIndex; year++) {
			const declared = new Set(
				turnOnDeclarers(
					stayed.map((p) => ({ p, year, year0: season - classIndex })),
				),
			);
			stayed = stayed.filter((p) => !declared.has(p));
		}
		stayed.sort((a, b) => recruitValue.get(b)! - recruitValue.get(a)!);
		const openSpots = new Map(
			schools.map((s) => [
				s.sid,
				Math.max(
					0,
					perClassAt(s.sid, classIndex) - (takenHere?.get(s.sid) ?? 0),
				),
			]),
		);
		players.push(
			...placeClass(stayed, schools, openSpots, season - classIndex),
		);
	}
	return players;
};

// Turns the college level on in this league: the schools and their rosters.
// Run at a preseason (newPhasePreseason), so the college season starts with
// the next pro regular season. Does nothing if the schools are already there.
export const enableCollegeLevel = async () => {
	if ((await idb.cache.schools.getAll()).length > 0) {
		return;
	}
	const { confs, schools } = makeSchools();
	// Real names, colors and logos, if Global Settings has School Info.
	const info = await getMetaAttribute("realSchoolInfo");
	if (info) {
		applySchoolInfoTo(info, schools, confs);
		await putSchoolLooks(info, schools);
	}
	await league.setGameAttributes({
		collegeConfs: confs,
		schoolInfoCache: schoolInfoCacheOf(schools),
		collegeDraftFrom: g.get("season"),
		// (Its rivalries too, if it lists any - rivalries.ts.)
		...(info?.rivalries && info.rivalries.length > 0
			? { collegeRivalries: rivalriesFromFile(info.rivalries) }
			: {}),
		...(info?.tourneyNames?.national
			? { collegeTourneyName: info.tourneyNames.national }
			: {}),
		...(info?.tourneyNames?.second
			? { collegeSecondTourneyName: info.tourneyNames.second }
			: {}),
		...(info?.tourneyNames
			? { collegeTourneyNames: collegeTourneyNamesOf(info) }
			: {}),
		...(info?.brands ? { collegeBrands: collegeBrandsOf(info.brands) } : {}),
	});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	// Its TV networks' score bugs (cosmetic: a list that doesn't check out
	// is left off).
	if (info) {
		try {
			await putCollegeNetworks(info);
		} catch (error) {
			console.error(error);
		}
	}
	// And the college league's own logo and name, whatever the pro teams are
	// (the pro league's go on with its real teams - createStream).
	const logos = await getMetaAttribute("realLeagueLogos");
	await applyRealLeagueLogos({ college: logos?.college }, (x) =>
		league.setGameAttributes(x),
	);
	const names = await getMetaAttribute("realLeagueNames");
	await applyRealLeagueNames({ college: names?.college }, (x) =>
		league.setGameAttributes(x),
	);
	const { taken, madeUpFromReal } = await convertMadeUpClasses(schools);
	// Real prospects still in high school: recruited when their class comes.
	await hideRealProspects();
	const players = await genRosters(schools, taken, madeUpFromReal);
	await markClassesFitFrom(g.get("season") - COLLEGE_SEASONS + 1);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
		// His face has lived his seasons at school too, as a new league's
		// players' have (createStream): drawn at 19 and aged a season at a
		// time to his age now, with his own traits (from his pid, so once he
		// has one).
		catchUpFace(p, FRESHMAN_AGE);
		await idb.cache.players.put(p);
	}
	await placeCollegePlayers();
	// Every class's high school stars, each ranked whole.
	await giveArrivalStars();
	await scoutClassesInSchool();
	await seedStartingNil();
	// Deals in the real-life NIL money (common/collegeNil.ts) from the start.
	await league.setGameAttributes({ collegeNilModel: 2 });
};

// When the schools arrive, the scouts have watched each player at school as
// many seasons as he's played there, this one included (scoutedFuzz), as if
// the league had always been running.
export const scoutClassesInSchool = async () => {
	const season = g.get("season");
	for (const p of await collegeLevelPlayers()) {
		if (
			!p.school ||
			p.school.exit !== undefined ||
			p.recruit ||
			p.school.year0 > season
		) {
			continue;
		}
		const row = p.ratings.at(-1)!;
		row.fuzz = scoutedFuzz(row.fuzz, seasonsWatched(p.school.year0, season));
		await player.updateValues(p);
		await idb.cache.players.put(p);
	}
};

// Everyone on a roster when the schools arrive is on a one-year NIL deal,
// as if the league had always been running: a returning player what his
// ask was (stay.ts, which computer schools pay: his value rank among college
// players), a freshman what a computer school pays a recruit of his rank
// (recruiting.ts cpuNil), ranked by value as recruiting ranks a class (a
// prospect moved from a made-up draft class too, whatever his stars). Only
// players without a deal get one. Before 2026-12-07 nobody had one, so every
// NIL payroll was $0 until the next season.
export const seedStartingNil = async () => {
	const season = g.get("season");
	const scale = nilScale();
	const prestige = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.prestige]),
	);
	const onRosters = (await collegeLevelPlayers()).filter(
		(p) =>
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= season,
	);
	const pct = new Map(
		[...onRosters]
			.sort((a, b) => b.value - a.value)
			.map((p, i) => [p.pid, i / onRosters.length]),
	);
	// Freshmen ranked as a recruiting class is (recruiting.ts, by value), in
	// a class of a recruiting class's size.
	const classSize = classSizeFor(prestige.size);
	const freshmen = onRosters
		.filter((p) => p.school!.year0 === season)
		.sort((a, b) => b.value - a.value);
	const rank = new Map(freshmen.map((p, i) => [p.pid, i + 1]));
	for (const p of onRosters) {
		const ps = p.school!;
		if (ps.nil !== undefined) {
			continue;
		}
		const r = rank.get(p.pid);
		const schoolPrestige = prestige.get(ps.sid) ?? 50;
		if (r !== undefined) {
			const ask = Math.max(
				1,
				Math.round(recruitNilValue(r, classSize) * scale),
			);
			ps.nil = nilPaidAt(ask, schoolPrestige);
		} else {
			ps.nil = returningNilAsk(pct.get(p.pid)!, schoolPrestige);
		}
		await idb.cache.players.put(p);
	}
};

// Ratings a player gains in a season at each age (player.develop, measured
// 2026-12-04 over 400 players an age).
export const gainAtAge = (age: number) =>
	age <= 17 ? 3.6 : age === 18 ? 4.3 : age <= 20 ? 4.1 : age === 21 ? 3.2 : 2.5;

// What an average player gains from the season after `from` through `to`,
// at his age each season (gainAtAge).
export const gainsBetween = (bornYear: number, from: number, to: number) => {
	let gain = 0;
	for (let s = from + 1; s <= to; s++) {
		gain += gainAtAge(s - bornYear - 1);
	}
	return gain;
};

// A draft prospect's ovr this season, from his ratings as of a later one
// (a prospect's are as of his draft): less what a player gains each year at
// his age in between. For Draft Scouting, which shows prospects as they are
// now (Alex, 2026-12-04).
export const ovrNow = (
	ovr: number,
	bornYear: number,
	ratingsSeason: number,
	season: number,
) =>
	Math.max(0, Math.round(ovr - gainsBetween(bornYear, season, ratingsSeason)));

// A real player's ratings as of his real draft day (the season his
// prospect's ratings are dated), before they're moved: what his college
// progs head for (realProgs.ts).
export const rememberRealTarget = (p: Player) => {
	if (!p.real || p.collegeRealTarget) {
		return;
	}
	const row = last(p.ratings);
	const ratings: Record<string, number> = {};
	for (const key of RATINGS) {
		ratings[key] = (row as any)[key];
	}
	p.collegeRealTarget = { season: row.season, ratings };
};

// A player's ratings are as of their row's season: BBGM dates a draft
// prospect's row his draft year (league files, draft classes), and develop()
// takes his age from it. This moves them to `season`: back by what an
// average player gains each season in between (a prospect arriving at
// school, a high schooler being recruited), or on by BBGM's own progs, a
// season at a time (a recruit nobody signed, back to his draft). It never
// goes by draft.year, which only says which draft he's in and which college
// moves (a college player's is his last season of eligibility). Before
// 2026-12-08 it did, after the move: a real freshman was taken back four
// seasons from his draft day, not none (AJ Dybantsa 53 ovr -> 38), and every
// prospect moved to school lost a season or more too many.
export const ratingsAsOf = async (p: Player, season: number) => {
	rememberRealTarget(p);
	const row = last(p.ratings);
	if (row.season > season) {
		lowerOvrNear(p, row.ovr - gainsBetween(p.born.year, season, row.season));
		row.season = season;
		await player.develop(p, 0);
	}
	while (row.season < season) {
		row.season += 1;
		await player.develop(p, 1);
	}
};

// HIGH SCHOOL STARS FOR THE CLASSES AT SCHOOL WHEN THE SCHOOLS ARRIVE, as a
// recruiting service gives a class (247/ESPN: about 30 five-stars a class,
// college/util.ts starsForRank): by his rank in his whole high school class,
// as good as he looked as a senior (with the services' error, as recruiting
// ranks a class), whoever he is: a real prospect, one moved from a made-up
// draft class, or a made-up player. The whole class takes in the classmates
// who've gone pro already (drafted out of college before the schools
// arrived), who were the best of it: a senior class keeps only a few
// five-stars, as in real D1. Before 2026-12-09 each group was ranked on its
// own and nobody who'd left counted, so a class had about 58 five-stars and
// every real prospect at school was one (Alex's league file).
//
// `players`: anyone in the league (others are passed over). Those ranked:
// everyone with a school in a class at school then (p.school.year0 <= from)
// who wasn't recruited (recruiting.ts gives a recruit his stars), wherever
// he is now, by his ratings as of `from` (the season the schools arrived);
// and the pros who left college before then (drafted young; a real one
// from a college), in the class their age puts them in, by their ratings on
// draft day. Returns the stars of the first ones, by pid.
export const starsForArrivalClasses = (
	players: Pick<
		Player,
		"pid" | "born" | "college" | "draft" | "ratings" | "real" | "school"
	>[],
	from: number,
	classSize: number,
) => {
	const classes = new Map<number, { pid?: number; look: number }[]>();
	const add = (
		p: (typeof players)[number],
		year0: number,
		asOf: number,
		pid?: number,
	) => {
		const row = p.ratings.findLast((r) => r.season <= asOf) ?? p.ratings[0]!;
		// His ovr as a freshman, and what that's worth at that age (as
		// player.value has a high schooler), plus the services' error.
		const ovr = row.ovr - gainsBetween(p.born.year, year0, row.season);
		const pot = potEstimatorBasketballWithoutNoise(ovr, FRESHMAN_AGE);
		const look =
			valueCombineOvrPot(ovr, Math.max(ovr, pot), FRESHMAN_AGE) +
			realGauss(0, 3);
		const group = classes.get(year0) ?? [];
		group.push({ pid, look });
		classes.set(year0, group);
	};
	for (const p of players) {
		if (p.school) {
			if (!p.school.recruited && p.school.year0 <= from) {
				add(p, p.school.year0, from, p.pid);
			}
			continue;
		}
		const year0 = p.born.year + FRESHMAN_AGE;
		if (
			p.draft.round > 0 &&
			(!p.real || p.college !== "") &&
			year0 > from - COLLEGE_SEASONS &&
			year0 <= p.draft.year &&
			p.draft.year < from
		) {
			add(p, year0, p.draft.year);
		}
	}
	const stars = new Map<number, number>();
	for (const group of classes.values()) {
		group.sort((a, b) => b.look - a.look);
		for (const [i, { pid }] of group.entries()) {
			if (pid !== undefined) {
				stars.set(pid, starsForRank(i + 1, classSize));
			}
		}
	}
	return stars;
};

// Gives the classes at school when the schools arrived their high school
// stars (starsForArrivalClasses), and marks the league's as following the
// rule (collegeArrivalStars: an older league's are fixed once by
// starsRepair.ts, which passes its retirees too). `players`: everyone in the
// league to rank with (the cache's by default). Returns how many changed.
export const giveArrivalStars = async (players?: Player[]) => {
	const from = g.get("collegeDraftFrom");
	const schools = await idb.cache.schools.getAll();
	if (from === undefined || schools.length === 0) {
		return 0;
	}
	const everyone = players ?? (await idb.cache.players.getAllWithSchools());
	const stars = starsForArrivalClasses(
		everyone,
		from,
		classSizeFor(schools.length),
	);
	let changed = 0;
	for (const p of everyone) {
		const s = stars.get(p.pid);
		if (s !== undefined && p.school!.stars !== s) {
			p.school!.stars = s;
			await idb.cache.players.put(p);
			changed += 1;
		}
	}
	await league.setGameAttributes({ collegeArrivalStars: true });
	return changed;
};

// Lowers all his ratings (not height) together until his ovr is `drop`
// lower.
export const lowerOvrBy = (p: PlayerWithoutKey, drop: number) => {
	const ratings = last(p.ratings);
	const target = ratings.ovr - drop;
	const original = { ...ratings };
	for (let by = 1; by <= 30; by++) {
		Object.assign(ratings, original);
		lowerRatings(p, by);
		if (player.ovr(ratings as any) <= target) {
			break;
		}
	}
};

// Lowers all his ratings (not height) together, by as much as brings his ovr
// nearest `target` (as Draft Scouting's ovrNow rounds it). (lowerOvrBy stops
// at the first step at or under it: a point under on average, taking a
// prospect back.)
const lowerOvrNear = (p: PlayerWithoutKey, target: number) => {
	const ratings = last(p.ratings);
	const original = { ...ratings };
	let best = 0;
	let bestOff = Math.abs(player.ovr(ratings as any) - target);
	for (let by = 1; by <= 30; by++) {
		Object.assign(ratings, original);
		lowerRatings(p, by);
		const ovr = player.ovr(ratings as any);
		if (Math.abs(ovr - target) < bestOff) {
			best = by;
			bestOff = Math.abs(ovr - target);
		}
		if (ovr <= target) {
			break;
		}
	}
	Object.assign(ratings, original);
	if (best > 0) {
		lowerRatings(p, best);
	}
};

// A draft prospect from a made-up class arriving at his school (p.school
// set): a college player as of this season.
export const enrollProspect = async (p: Player) => {
	const season = g.get("season");
	p.tid = PLAYER.COLLEGE;
	placeCollegePlayer(p);
	p.college = "";
	if (!keepsRealDraftYear(p)) {
		p.draft.year = p.school!.year0 + COLLEGE_SEASONS - 1;
	}
	await ratingsAsOf(p, season);
	await player.updateValues(p);
	await idb.cache.players.put(p);
};

// Made-up draft classes already in the league when the schools arrive keep
// about 1 in 5, mostly international and never one whose College line is a
// school; the rest go to college (Alex, 2026-12-04). Those 19 or older
// enroll now, in the class their age puts them in; younger ones commit to a
// school and stay in their draft class until they're 19, when they enroll
// (collegePreseason). With college replacing real classes, their players go
// the same way (Alex, 2026-12-04). Each goes to the school his College line
// names while its class has places (Alex, 2026-12-07: "Kentucky" to
// Kentucky), the rest as recruiting would place them. A real class the
// league keeps stays a class, but its players whose college is a school
// play there until their real draft (keepsRealDraftYear; Alex, 2026-12-07),
// always at their own school - those already in college then: real high
// schoolers are recruited when their class comes (realRecruits.ts; Alex,
// 2026-12-07). Placed before the rosters are made:
// genRosters makes only the places left. Returns the spots taken now in
// each class (by its first season) at each school. `realOnly`: only those
// real players (placeRealProspects).
// Past college age this season: his seasons at school (COLLEGE_SEASONS from
// the one he's 19 in, the college level's ages) were over before it. One in
// this season's own draft class gets two more (a fifth-year senior who sat a
// season out, as real players' data has them: Alex Karaban and Graham Ike,
// 24 in 2026). Anyone past that is a pro already, wherever his College line
// says he went (Alpha Diallo, 29 in 2026, Providence 2016-19; Pat Burke, 27
// in 2000): he stays a draft prospect. (Before 2026-12-08 such players were
// put on a school's roster as fifth-years.)
export const pastCollegeAge = (
	p: { born: { year: number }; draft: { year: number } },
	season: number,
) =>
	season >
	p.born.year +
		FRESHMAN_AGE +
		COLLEGE_SEASONS -
		1 +
		(p.draft.year === season ? 2 : 0);

export const convertMadeUpClasses = async (
	schools: Pick<School, "sid" | "prestige" | "name">[],
	{ realOnly = false } = {},
) => {
	const season = g.get("season");
	const prospects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	// (Whose made-up players are BBGM's scrubs, counted for calibrateClass.)
	const realYears = await realFilledDraftYears();
	const classOf = new Map(prospects.map((p) => [p, p.draft.year]));
	const sids = new Set(schools.map((s) => s.sid));
	const year0Of = (p: Player) =>
		Math.max(season - COLLEGE_SEASONS + 1, p.born.year + FRESHMAN_AGE);
	const toCollege: Player[] = [];
	for (const [draftYear, classPlayers] of Map.groupBy(
		prospects,
		(p) => p.draft.year,
	)) {
		if (draftYear < season) {
			continue;
		}
		if (!collegeFeedsDraft(draftYear, classPlayers)) {
			// (Not one who'd start college after his draft.)
			toCollege.push(
				...classPlayers.filter(
					(p) =>
						p.real &&
						!isFromCollege(p) &&
						ownSchoolSid(p, sids) !== undefined &&
						year0Of(p) <= draftYear &&
						!recruitedLater(p, season) &&
						!pastCollegeAge(p, season),
				),
			);
			continue;
		}
		if (realOnly) {
			continue;
		}
		// Everyone whose College line is a school goes to college; the 1 in 5
		// kept come from the rest (a class short of them is topped up at the
		// draft, genPlayers).
		// (Real high schoolers are recruited instead: realRecruits.ts.)
		const candidates = classPlayers.filter(
			(p) =>
				!isFromCollege(p) &&
				!recruitedLater(p, season) &&
				!pastCollegeAge(p, season),
		);
		const { kept, dropped } = pickOverseas(
			candidates.filter((p) => ownSchoolSid(p, sids) === undefined),
			overseasTarget(),
		);
		dropped.push(
			...candidates.filter((p) => ownSchoolSid(p, sids) !== undefined),
		);
		for (const p of kept) {
			// A real prospect keeps his real college.
			if (!p.real) {
				p.college = "";
			}
			await idb.cache.players.put(p);
		}
		toCollege.push(...dropped);
	}

	// Those still in high school commit to nobody yet: recruited with their
	// class when it comes, as real high schoolers are (realRecruits.ts;
	// Alex, 2026-12-08: shown at a school they weren't on, they had committed
	// a year or two early). Each waits in his draft class till then, at least
	// a one-and-done's.
	const enrolling: Player[] = [];
	for (const p of toCollege) {
		const year0 = year0Of(p);
		if (year0 <= season) {
			enrolling.push(p);
			continue;
		}
		// His face back to the age he enrolls at (it was built for his
		// draft), as a committed one's was.
		faceBackToAge(p, p.draft.year - p.born.year, year0 - p.born.year);
		p.collegeRecruitYear0 = year0;
		p.college = "";
		if (p.draft.year < year0) {
			p.draft.year = year0;
		}
		await idb.cache.players.put(p);
	}

	const taken = new Map<number, Map<number, number>>();
	const madeUpFromReal = new Map<number, number>();
	const byYear0 = Map.groupBy(enrolling, year0Of);
	for (const [year0, players] of byYear0) {
		// The age each one's face was built for: his draft day (before he's
		// placed, which moves his draft year).
		const faceBuiltFor = new Map(
			players.map((p) => [p, p.draft.year - p.born.year]),
		);
		players.sort((a, b) => b.value - a.value);
		const rankOf = new Map(players.map((p, i) => [p, i]));
		// His own college first, up to its whole class (one on a roster that
		// already has all its places is placed like the rest), real players
		// first.
		const own = new Map<number, number>();
		const placed: Player[] = [];
		const rest: Player[] = [];
		const realFirst = [
			...players.filter((p) => p.real),
			...players.filter((p) => !p.real),
		];
		for (const p of realFirst) {
			const sid = ownSchoolSid(p, sids);
			// (A real player one past it too.)
			const places =
				(sid === undefined ? 0 : perClassAt(sid, season - year0)) +
				(p.real ? 1 : 0);
			if (sid !== undefined && (own.get(sid) ?? 0) < places) {
				own.set(sid, (own.get(sid) ?? 0) + 1);
				putAtSchool(p, sid, year0);
				placed.push(p);
			} else if (keepsRealDraftYear(p)) {
				// No room at his own school: a draft prospect still.
				continue;
			} else {
				rest.push(p);
			}
		}
		// The rest, as before: up to 2 a school in a class, counting those
		// already there.
		const openSpots = new Map(
			schools.map((s) => [s.sid, Math.max(0, 2 - (own.get(s.sid) ?? 0))]),
		);
		placed.push(...(placeClass(rest, schools, openSpots, year0) as Player[]));
		placed.sort((a, b) => rankOf.get(a)! - rankOf.get(b)!);
		const takenHere = new Map<number, number>();
		for (const p of placed) {
			if (!p.real && realYears.has(classOf.get(p)!)) {
				madeUpFromReal.set(year0, (madeUpFromReal.get(year0) ?? 0) + 1);
			}
			giveHomeStates([p]);
			// His face back to his age now, as his ratings go (enrollProspect).
			faceBackToAge(p, faceBuiltFor.get(p)!, season - p.born.year);
			await enrollProspect(p);
			const sid = p.school!.sid;
			takenHere.set(sid, (takenHere.get(sid) ?? 0) + 1);
		}
		taken.set(year0, takenHere);
	}
	return { taken, madeUpFromReal };
};

// A league whose schools arrived before real prospects went to college
// (before 2026-12-07, like Alex's League 38): at its first college season's
// start, before any game, each real prospect whose college is a school goes
// there (convertMadeUpClasses realOnly), in place of the weakest made-up
// player of his class there, who never played - as if the rosters had been
// made around him, so they stay their size. Nothing to do in a league that
// placed them when the schools arrived.
export const placeRealProspects = async () => {
	const season = g.get("season");
	if (g.get("collegeDraftFrom") !== season || !g.get("collegeLevel")) {
		return;
	}
	const schools = await idb.cache.schools.getAll();
	const { taken } = await convertMadeUpClasses(schools, { realOnly: true });
	const gone: number[] = [];
	for (const [year0, bySchool] of taken) {
		for (const [sid, n] of bySchool) {
			const madeUp = (
				await idb.cache.players.indexGetAll(
					"playersByTid",
					SCHOOL_TID_OFFSET + sid,
				)
			)
				.filter(
					(p) =>
						!p.real &&
						p.school &&
						p.school.exit === undefined &&
						!p.stats.some((row) => (row.gp ?? 0) > 0),
				)
				.sort(
					(a, b) =>
						Number(b.school!.year0 === year0) -
							Number(a.school!.year0 === year0) || a.value - b.value,
				);
			gone.push(...madeUp.slice(0, n).map((p) => p.pid));
		}
	}
	await player.remove(gone);
	// Their classes' stars, with them in.
	if (taken.size > 0) {
		await giveArrivalStars();
	}
};

// A league file from before version 108: its committed high schoolers
// made college players (common/college.ts moveLegacyCommittedProspect).
export const moveCommittedProspects = async () => {
	const season = g.get("season");
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		if (moveLegacyCommittedProspect(p, season)) {
			await idb.cache.players.put(p);
		}
	}
};
