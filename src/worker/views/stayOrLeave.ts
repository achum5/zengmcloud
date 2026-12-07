import { schoolTid } from "../../common/college.ts";
import { getCollegeLine } from "../core/collegeLevel/read.ts";
import { PLAYER } from "../../common/constants.ts";
import { last } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import {
	isReturning,
	nilBudgetOf,
	nilCommitted,
	stayWhy,
	willingAt,
} from "../core/collegeLevel/stay.ts";
import { portalOpen } from "../core/collegeLevel/portal.ts";
import { chanceAtOffer, stockText } from "../core/collegeLevel/declare.ts";
import { adMove } from "../core/collegeLevel/athleticDirector.ts";
import { ROSTER_MAX } from "../core/collegeLevel/recruiting.ts";
import type { MoodTrait } from "../../common/types.ts";
import { collegeLevelPlayers } from "../core/collegeLevel/players.ts";

// The Stay or Leave page (the Retention route on a pro league's college
// level): the school you coach's returning players after the season, each
// with his NIL ask for next season and how likely he is to come back at it,
// as BBGM's re-sign screen shows a pro's mood and asking amount.

const CLASS_NEXT = ["", "Fr", "So", "Jr", "Sr"];

export const stayOrLeave = async () => {
	const season = g.get("season");
	const userSid = g.get("userSid");
	const open = g.get("collegeStayOpen") === season;
	const base = {
		college: false as const,
		collegeLevel: true as const,
		season,
		open,
		portalOpen: portalOpen(),
	};
	const school =
		userSid === undefined ? undefined : await idb.cache.schools.get(userSid);
	if (!school) {
		return { ...base, school: undefined, players: [] };
	}

	const players = open
		? (await collegeLevelPlayers()).filter(
				(p) => p.school?.sid === school.sid && isReturning(p, season) && p.stay,
			)
		: [];

	// Signed for next season already: returners who agreed, and high
	// school signees.
	let nextSeason = 0;
	for (const tid of [PLAYER.COLLEGE, PLAYER.UNDRAFTED]) {
		for (const p of await idb.cache.players.indexGetAll("playersByTid", tid)) {
			if (p.school?.sid !== school.sid || p.school.exit !== undefined) {
				continue;
			}
			if (
				(p.school.year0 === season + 1 && !p.recruit) ||
				(p.stay?.season === season && p.stay.answer === "yes")
			) {
				nextSeason += 1;
			}
		}
	}

	const schools = await idb.cache.schools.getAll();
	const nameOf = (sid: number) => {
		const s = schools.find((s2) => s2.sid === sid);
		return s ? `${s.region} ${s.name}` : "";
	};

	const rows = [];
	for (const p of players.sort((a, b) => b.value - a.value)) {
		const stay = p.stay!;
		const ratings = last(p.ratings);
		const statsRow = await getCollegeLine(p.pid, season);
		const stats = statsRow ? statsRow : undefined;
		const gp = stats?.gp ?? 0;
		const per = (x: number) => (gp > 0 ? x / gp : 0);
		const from = p.school!.from?.at(-1);
		// When and how he got here, as the pro page's Acquired column says
		// it: his own seasons here counted from then.
		const joined =
			from !== undefined
				? (p.school!.joined ?? p.school!.year0)
				: p.school!.year0;
		const acquired =
			from !== undefined
				? `Transferred from ${nameOf(from)} in ${joined}`
				: p.school!.recruited
					? `Signed out of high school in ${p.school!.year0}${p.school!.stars ? ` (${p.school!.stars}★)` : ""}`
					: `Joined in ${p.school!.year0}`;
		const why = stayWhy(stay);
		// A declared player's offer waits for the withdrawal deadline.
		const status =
			stay.answer ??
			(stay.walk
				? ("walk" as const)
				: stay.draft && stay.offer !== undefined
					? ("offered" as const)
					: undefined);
		// His odds of coming back: at his ask, or at the offer he's mulling.
		const atNow = willingAt(stay, status === "offered" ? stay.offer : stay.ask);
		rows.push({
			pid: p.pid,
			// A school's tid, so the mood reads as with you.
			tid: schoolTid(school.sid),
			name: `${p.firstName} ${p.lastName}`,
			firstName: p.firstName,
			lastName: p.lastName,
			age: season - p.born.year,
			face: p.face,
			imgURL: p.imgURL,
			watch: p.watch,
			injury: p.injury,
			ratings: {
				ovr: ratings.ovr,
				pot: ratings.pot,
				pos: ratings.pos,
				skills: ratings.skills,
			},
			stats: {
				yearsWithTeam: season - joined + 1,
				min: per(stats?.min ?? 0),
				pts: per(stats?.pts ?? 0),
				trb: per((stats?.orb ?? 0) + (stats?.drb ?? 0)),
				ast: per(stats?.ast ?? 0),
				per: stats?.per ?? 0,
			},
			acquired,
			acquiredSeason: joined,
			// His class next season.
			year: CLASS_NEXT[season - p.school!.year0 + 2] ?? "Sr",
			// BBGM's mood: each reason he'd leave, and his odds of coming back
			// at his ask.
			mood: {
				user: {
					components: {
						marketSize: 0,
						facilities: 0,
						teamPerformance: 0,
						hype: 0,
						loyalty: 0,
						trades: 0,
						playingTime: 0,
						rookieContract: 0,
						difficulty: 0,
						relatives: 0,
						custom: why.map(({ text, risk }) => ({
							text,
							amount:
								risk >= 0
									? -Math.max(1, Math.round(risk * 10))
									: Math.max(1, Math.round(-risk * 10)),
						})),
					},
					probWilling: atNow,
					traits: (p.moodTraits ?? []) as MoodTrait[],
					willing: status !== "no",
				},
			},
			nil: p.school!.nil,
			ask: stay.ask,
			// (A declared player's pitch can go higher: his NIL pull tops
			// out at three times his ask.)
			willingAt: (stay.draft ? [1, 1.5, 2, 3] : [1, 1.25, 1.5, 2]).map((x) => ({
				nil: Math.round((stay.ask * x) / 5) * 5,
				pct: Math.round(willingAt(stay, stay.ask * x) * 100),
			})),
			declared: !!stay.declared,
			// Declared: going pro or testing the waters, where he stands (teams'
			// word once he's been to the combine), and his chance of staying in
			// the draft at what he's been offered (declare.ts).
			draft: stay.draft
				? {
						plan: stay.draft.plan ?? ("in" as const),
						chance: chanceAtOffer(stay.draft, stay.ask, stay.offer),
						pick: Math.round(stay.draft.pick),
						stock: stockText(stay.draft.pick),
						combine: stay.draft.combine
							? {
									before: Math.round(stay.draft.combine.before),
									stockBefore: stockText(stay.draft.combine.before),
								}
							: undefined,
					}
				: undefined,
			status,
			offer: stay.offer,
		});
	}

	return {
		...base,
		school: {
			sid: school.sid,
			tid: schoolTid(school.sid),
			abbrev: school.abbrev,
			region: school.region,
			name: school.name,
			nilBudget: nilBudgetOf(school),
			adMove: Math.round(adMove(school) * 100),
			nilCommitted: await nilCommitted(school.sid),
			colors: school.colors,
			openSpots: ROSTER_MAX - nextSeason,
		},
		players: rows,
	};
};
