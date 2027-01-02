import { assert, describe, test } from "vitest";
import {
	type CoarseRatingsLevel,
	type CoarseRules,
	coarseAtLevel,
	coarsenPlayerForDisplay,
	coarsenRating,
	coarsenRatingChange,
	coarsenRatingDrop,
	coarsenRatingsRow,
	coarsenRatingValue,
	exemptFromCoarseRatings,
	comparisonEntryExact,
	onShownScale,
	peakShownRow,
	prospectRatingsSeason,
	proRatingsFrom,
	ratingsRowLevel,
	revealedSeason,
	revealedThrough,
	seasonShownCoarse,
	shownCoarseLevel,
	shownRatingOrder,
	userExactTids,
	userTeamsExact,
} from "./coarsenRating.ts";

const rules = (
	exceptProspects: boolean,
	level: CoarseRatingsLevel,
	exactTids: number[] = [],
): CoarseRules => ({ exceptProspects, level, exactTids });

// A format row as coarsenPlayerForDisplay gets it: with format's "coarseFacts"
// attr, built here from the row's own tid, draft year and revealedThrough.
const coarsenShown = <T extends Record<string, any>>(
	p: T,
	ratings: readonly string[],
	coarseRules: CoarseRules,
	season?: number,
) =>
	coarsenPlayerForDisplay(
		{
			...p,
			coarseFacts: {
				tid: p.tid,
				draftYear: p.draft?.year,
				proFrom: undefined,
				revealed: p.revealedThrough,
			},
		},
		ratings,
		coarseRules,
		season,
	);

describe("coarsenRating", () => {
	test("shows the tens digit", () => {
		assert.strictEqual(coarsenRating(56), 5);
		assert.strictEqual(coarsenRating(59), 5);
		assert.strictEqual(coarsenRating(60), 6);
		assert.strictEqual(coarsenRating(0), 0);
		assert.strictEqual(coarsenRating(100), 10);
	});
});

describe("coarsenRatingChange", () => {
	// The whole point of the mode: a rating that moved inside its own ten hasn't
	// visibly moved, so showing "(+2)" next to an unchanged 5 gives away the
	// digit the mode exists to hide.
	test("a move inside the same ten is no change at all", () => {
		assert.strictEqual(coarsenRatingChange(58, 2), 0);
		assert.strictEqual(coarsenRatingChange(51, -1), 0);
	});

	test("crossing a boundary is the change in the displayed digit", () => {
		assert.strictEqual(coarsenRatingChange(60, 2), 1); // 58 -> 60
		assert.strictEqual(coarsenRatingChange(49, -2), -1); // 51 -> 49
		assert.strictEqual(coarsenRatingChange(70, 25), 3); // 45 -> 70
	});

	test("no change stays no change", () => {
		assert.strictEqual(coarsenRatingChange(56, 0), 0);
	});
});

describe("coarsenRatingDrop", () => {
	test("a drop is how far the tens digit fell", () => {
		assert.strictEqual(coarsenRatingDrop(62, 58), 1);
		assert.strictEqual(coarsenRatingDrop(71, 49), 3);
	});

	test("a drop inside the same ten reads as a dash", () => {
		assert.strictEqual(coarsenRatingDrop(58, 51), "-");
	});

	test("no drop stays zero", () => {
		assert.strictEqual(coarsenRatingDrop(55, 55), 0);
	});
});

describe("coarsenRatingsRow", () => {
	const row = {
		season: 2012,
		age: 25,
		ovr: 56,
		pot: 68,
		dovr: 2,
		dpot: -9,
		stre: 41,
		pos: "PG",
		skills: ["3"],
	};

	test("rounds the ratings and leaves everything else alone", () => {
		const out = coarsenRatingsRow(row, [
			"season",
			"age",
			"ovr",
			"pot",
			"stre",
			"pos",
			"skills",
		]);
		assert.strictEqual(out.ovr, 5);
		assert.strictEqual(out.pot, 6);
		assert.strictEqual(out.stre, 4);
		assert.strictEqual(out.season, 2012);
		assert.strictEqual(out.age, 25);
		assert.strictEqual(out.pos, "PG");
		assert.deepStrictEqual(out.skills, ["3"]);
	});

	test("changes become changes in the displayed digit", () => {
		const out = coarsenRatingsRow(row, ["ovr", "pot", "dovr", "dpot"]);
		assert.strictEqual(out.dovr, 0); // 54 -> 56, still a 5
		assert.strictEqual(out.dpot, -1); // 77 -> 68
	});

	test("does not mutate the row it was given", () => {
		coarsenRatingsRow(row, ["ovr", "dovr"]);
		assert.strictEqual(row.ovr, 56);
		assert.strictEqual(row.dovr, 2);
	});
});

describe("coarsenPlayerForDisplay", () => {
	const ratings = ["ovr", "pot", "dovr", "pos"];

	test("handles one season's ratings", () => {
		const out = coarsenShown(
			{ pid: 1, ratings: { ovr: 74, pot: 81, dovr: 4, pos: "SF" } },
			ratings,
			rules(false, "both"),
		);
		assert.strictEqual(out.ratings.ovr, 7);
		assert.strictEqual(out.ratings.pot, 8);
		assert.strictEqual(out.ratings.dovr, 0);
		assert.strictEqual(out.pid, 1);
	});

	test("handles every season's ratings", () => {
		const out = coarsenShown(
			{ ratings: [{ ovr: 44 }, { ovr: 63 }] },
			["ovr"],
			rules(false, "both"),
		);
		assert.deepStrictEqual(out.ratings, [{ ovr: 4 }, { ovr: 6 }]);
	});

	test("rounds the draft-day ratings too, keeping the rest of the pick", () => {
		const out = coarsenShown(
			{
				ratings: { ovr: 50 },
				draft: { year: 2011, round: 1, pick: 3, ovr: 47, pot: 72 },
			},
			["ovr"],
			rules(false, "both"),
		);
		assert.strictEqual(out.draft.ovr, 4);
		assert.strictEqual(out.draft.pot, 7);
		assert.strictEqual(out.draft.round, 1);
		assert.strictEqual(out.draft.pick, 3);
	});

	test("does not mutate the player it was given", () => {
		const p = { ratings: { ovr: 74 }, draft: { ovr: 47 } };
		coarsenShown(p, ["ovr"], rules(false, "both"));
		assert.strictEqual(p.ratings.ovr, 74);
		assert.strictEqual(p.draft.ovr, 47);
	});
});

describe("exemptFromCoarseRatings", () => {
	// Scouting a draft class is the one place the tens digit really matters, so
	// prospects can be spared. That ends the moment they're drafted.
	test("an undrafted prospect is exempt", () => {
		assert.strictEqual(exemptFromCoarseRatings(-2, rules(true, "both")), true);
	});

	test("so are the legacy future draft classes", () => {
		assert.strictEqual(exemptFromCoarseRatings(-4, rules(true, "both")), true);
		assert.strictEqual(exemptFromCoarseRatings(-5, rules(true, "both")), true);
	});

	test("a player on a team is not, however good he was as a prospect", () => {
		for (const tid of [0, 1, 29]) {
			assert.strictEqual(
				exemptFromCoarseRatings(tid, rules(true, "both")),
				false,
			);
		}
	});

	test("a free agent is not a prospect", () => {
		assert.strictEqual(exemptFromCoarseRatings(-1, rules(true, "both")), false);
	});

	// A retiree is never a prospect, so the prospects option has nothing to say
	// about him either way. His career is closed - a record, nothing left to
	// hide - so it reads exact wherever he shows up: his own page, an old
	// team's roster, any list.
	test("a retired player is exact everywhere, whatever the option says", () => {
		assert.strictEqual(exemptFromCoarseRatings(-3, rules(true, "both")), true);
		assert.strictEqual(exemptFromCoarseRatings(-3, rules(false, "both")), true);
	});

	// Only the retired rule - it doesn't make an active player or a free agent
	// exact.
	test("the retired exemption does not spill onto anyone else", () => {
		assert.strictEqual(exemptFromCoarseRatings(7, rules(false, "both")), false);
		assert.strictEqual(
			exemptFromCoarseRatings(-1, rules(false, "both")),
			false,
		);
	});

	test("no prospect is exempt with the option off", () => {
		assert.strictEqual(
			exemptFromCoarseRatings(-2, rules(false, "both")),
			false,
		);
	});

	test("an unknown team is not exempt", () => {
		assert.strictEqual(
			exemptFromCoarseRatings(undefined, rules(true, "both")),
			false,
		);
	});
});

describe("coarsenPlayerForDisplay honours the exemption", () => {
	const prospect = { tid: -2, ratings: { ovr: 74, pot: 81 } };
	const drafted = { tid: 3, ratings: { ovr: 74, pot: 81 } };

	test("a prospect comes back untouched", () => {
		const out = coarsenShown(prospect, ["ovr", "pot"], rules(true, "both"));
		assert.strictEqual(out.ratings.ovr, 74);
		assert.strictEqual(out.ratings.pot, 81);
	});

	test("a drafted player is still rounded", () => {
		const out = coarsenShown(drafted, ["ovr", "pot"], rules(true, "both"));
		assert.strictEqual(out.ratings.ovr, 7);
	});

	test("without the option, a prospect is rounded like anyone else", () => {
		const out = coarsenShown(prospect, ["ovr", "pot"], rules(false, "both"));
		assert.strictEqual(out.ratings.ovr, 7);
	});

	// Alex, 12-21: an undrafted free agent's numbers are still his draft
	// class's scouting report, the same on a negotiation or a roster as on
	// his quick look - until his first season after it.
	test("an undrafted free agent's prospect season stays exact", () => {
		const udfa = {
			tid: -1,
			draft: { year: 2027, ovr: 33, pot: 56 },
			ratings: { season: 2027, ovr: 33, pot: 56 },
		};
		const out = coarsenShown(udfa, ["ovr", "pot"], rules(true, "both"));
		assert.strictEqual(out.ratings.ovr, 33);
		assert.strictEqual(out.ratings.pot, 56);
		assert.strictEqual(out.draft.pot, 56);
		const next = coarsenShown(
			{ ...udfa, ratings: { season: 2028, ovr: 38, pot: 55 } },
			["ovr", "pot"],
			rules(true, "both"),
		);
		assert.strictEqual(next.ratings.ovr, 3);
		const off = coarsenShown(udfa, ["ovr", "pot"], rules(false, "both"));
		assert.strictEqual(off.ratings.pot, 5);
	});

	const retired = () => ({
		tid: -3,
		ratings: [
			{ season: 2004, ovr: 74, pot: 81 },
			{ season: 2005, ovr: 68, pot: 68 },
		],
		draft: { year: 1998, ovr: 47, pot: 72 },
	});

	test("a retired player's whole career comes back untouched", () => {
		const out = coarsenShown(retired(), ["ovr", "pot"], rules(false, "both"));
		assert.strictEqual(out.ratings[0]!.ovr, 74);
		assert.strictEqual(out.ratings[1]!.ovr, 68);
		assert.strictEqual(out.draft.ovr, 47);
		assert.strictEqual(out.draft.pot, 72);
	});

	// The same in a list - an old team's roster, the Hall of Fame - as on his
	// own page.
	test("an active player beside him is still rounded", () => {
		const out = coarsenShown(
			{ ...retired(), tid: 4 },
			["ovr", "pot"],
			rules(false, "both"),
		);
		assert.strictEqual(out.ratings[0]!.ovr, 7);
		assert.strictEqual(out.ratings[1]!.ovr, 6);
		assert.strictEqual(out.draft.ovr, 4);
		assert.strictEqual(out.draft.pot, 7);
	});
});

// Found by auditing the mode end to end: ovrs/pots are per-position MAPS, not
// numbers, so a plain typeof check walked straight past them and they reached
// the Depth chart and the ratings CSV at full resolution.
describe("coarsenRatingValue", () => {
	test("rounds a plain rating", () => {
		assert.strictEqual(coarsenRatingValue(56), 5);
	});

	test("rounds every rating inside a per-position map", () => {
		assert.deepStrictEqual(coarsenRatingValue({ C: 55, PG: 41, SF: 68 }), {
			C: 5,
			PG: 4,
			SF: 6,
		});
	});

	test("leaves non-numbers in the map alone", () => {
		assert.deepStrictEqual(coarsenRatingValue({ pos: "PG", ovr: 74 }), {
			pos: "PG",
			ovr: 7,
		});
	});

	test("leaves strings, arrays and nullish values untouched", () => {
		assert.strictEqual(coarsenRatingValue("PG"), "PG");
		assert.deepStrictEqual(coarsenRatingValue(["3", "Dp"]), ["3", "Dp"]);
		assert.strictEqual(coarsenRatingValue(undefined), undefined);
		assert.strictEqual(coarsenRatingValue(null), null);
	});

	test("does not mutate the map it was given", () => {
		const ovrs = { C: 55 };
		coarsenRatingValue(ovrs);
		assert.strictEqual(ovrs.C, 55);
	});
});

// The exemption is about the scouting report you were shown while a player was
// in a draft class. That report doesn't stop having been true the day he's
// drafted, so opening his draft year still shows exact ratings while every
// season after it is coarsened.
// Dominic's hierarchy for Compare Players: the page carries ONE scale, and it
// is exact only when every column reads exact on its own. This predicate is
// the per-column half of that.
describe("comparisonEntryExact", () => {
	const RETIRED = -3;
	const UNDRAFTED = -2;
	const ACTIVE = 5;

	test("a retired player reads exact at any season, career included", () => {
		assert.strictEqual(
			comparisonEntryExact(RETIRED, 2002, 2002, rules(true, "both")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(RETIRED, 2002, 2010, rules(true, "both")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(RETIRED, 2002, "career", rules(true, "both")),
			true,
		);
		// And with the prospects option off - his career is a record either way.
		assert.strictEqual(
			comparisonEntryExact(RETIRED, 2002, 2010, rules(false, "both")),
			true,
		);
	});

	test("an undrafted prospect reads exact only with the option on", () => {
		assert.strictEqual(
			comparisonEntryExact(UNDRAFTED, 2015, 2015, rules(true, "both")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(UNDRAFTED, 2015, 2015, rules(false, "both")),
			false,
		);
	});

	test("a drafted player's own scouting row reads exact", () => {
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, 2015, rules(true, "both")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, 2014, rules(true, "both")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, 2015, rules(false, "both")),
			false,
		);
	});

	test("an active player's pro season or career never does", () => {
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, 2016, rules(true, "both")),
			false,
		);
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, 2020, rules(true, "both")),
			false,
		);
		assert.strictEqual(
			comparisonEntryExact(ACTIVE, 2015, "career", rules(true, "both")),
			false,
		);
	});
});

describe("prospectRatingsSeason", () => {
	test("the draft year itself is a prospect season", () => {
		assert.strictEqual(prospectRatingsSeason(2020, 2020, true), true);
	});

	// A multi-year draft class develops its players each preseason, and those
	// rows sit below the year they actually go in the draft.
	test("so are the seasons before it", () => {
		assert.strictEqual(prospectRatingsSeason(2020, 2019, true), true);
		assert.strictEqual(prospectRatingsSeason(2020, 2018, true), true);
	});

	test("his rookie season and everything after are not", () => {
		assert.strictEqual(prospectRatingsSeason(2020, 2021, true), false);
		assert.strictEqual(prospectRatingsSeason(2020, 2030, true), false);
	});

	test("nothing is spared with the option off", () => {
		assert.strictEqual(prospectRatingsSeason(2020, 2020, false), false);
		assert.strictEqual(prospectRatingsSeason(2020, 2019, false), false);
	});

	// Real-players leagues and imports can arrive without either number.
	test("a missing season or draft year claims nothing", () => {
		assert.strictEqual(prospectRatingsSeason(undefined, 2020, true), false);
		assert.strictEqual(prospectRatingsSeason(2020, undefined, true), false);
		assert.strictEqual(
			prospectRatingsSeason(undefined, undefined, true),
			false,
		);
	});
});

// A rookie's progs are everyone else's progs: what the tens digit did across
// the year flip. The trap is that with prospects exempt his draft-year row is
// shown exact (68) and his rookie row floored (7), so the two cannot be
// subtracted as they stand - which is why rookies showed no progs at all.
describe("onShownScale", () => {
	test("same scale on both sides passes the value straight through", () => {
		assert.strictEqual(onShownScale(68, false, false), 68);
		assert.strictEqual(onShownScale(6, true, true), 6);
	});

	test("an exact prospect row is floored to compare against a coarse one", () => {
		// 68 -> 6, so a rookie row showing 7 reports +1: exactly what the roster
		// shows for the same player.
		assert.strictEqual(onShownScale(68, false, true), 6);
		assert.strictEqual(7 - onShownScale(68, false, true)!, 1);
	});

	test("a move inside one decade reports no change, as everywhere else", () => {
		// 61 -> 68 is a real prog, but both floor to 6, so the tens digit did
		// nothing and neither does the indicator.
		assert.strictEqual(6 - onShownScale(61, false, true)!, 0);
	});

	test("exactness cannot be recovered from a floored value", () => {
		assert.strictEqual(onShownScale(6, true, false), undefined);
	});
});

// With the college level, coarse ratings can cover pro players only, college
// players only, or both.
describe("coarse ratings by level", () => {
	const SCHOOL = 100003;
	const RECRUIT = -9;
	const PRO = 5;

	test("a player is exempt at a level the league doesn't cover", () => {
		assert.strictEqual(
			exemptFromCoarseRatings(SCHOOL, rules(false, "pro")),
			true,
		);
		assert.strictEqual(
			exemptFromCoarseRatings(RECRUIT, rules(false, "pro")),
			true,
		);
		assert.strictEqual(
			exemptFromCoarseRatings(PRO, rules(false, "pro")),
			false,
		);
		assert.strictEqual(
			exemptFromCoarseRatings(PRO, rules(false, "college")),
			true,
		);
		assert.strictEqual(
			exemptFromCoarseRatings(SCHOOL, rules(false, "college")),
			false,
		);
		assert.strictEqual(
			exemptFromCoarseRatings(SCHOOL, rules(false, "both")),
			false,
		);
	});

	test("a pro's rows before his draft year are his school seasons", () => {
		assert.strictEqual(ratingsRowLevel(PRO, 2019, 2020), "college");
		assert.strictEqual(ratingsRowLevel(PRO, 2020, 2020), "pro");
		assert.strictEqual(ratingsRowLevel(PRO, 2019, undefined), "pro");
		assert.strictEqual(ratingsRowLevel(SCHOOL, 2030, 2020), "college");
		assert.strictEqual(
			proRatingsFrom({ school: {}, draft: { year: 2020 } }),
			2020,
		);
		assert.strictEqual(proRatingsFrom({ draft: { year: 2020 } }), undefined);
	});

	test("comparisons follow the level of the season shown", () => {
		// Pro only: his school season is exact, his pro season coarse.
		assert.strictEqual(
			comparisonEntryExact(PRO, 2020, 2019, rules(false, "pro"), 2020),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(PRO, 2020, 2021, rules(false, "pro"), 2020),
			false,
		);
		// A career with both levels is exact only if neither is covered.
		assert.strictEqual(
			comparisonEntryExact(PRO, 2020, "career", rules(false, "college"), 2020),
			false,
		);
		assert.strictEqual(
			comparisonEntryExact(PRO, 2020, "career", rules(false, "college")),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(SCHOOL, 2030, "career", rules(false, "pro")),
			true,
		);
	});

	test("without the college level everything is covered", () => {
		assert.strictEqual(shownCoarseLevel(false, "college"), "both");
		assert.strictEqual(shownCoarseLevel(true, "college"), "college");
		assert.strictEqual(coarseAtLevel("both", "college"), true);
		assert.strictEqual(coarseAtLevel("pro", "college"), false);
	});
});

// "Your team exempt": each device sees its own team exact - only its own (in
// a cloud league userTids holds every mate's team), and with "only while
// connected", only while the league is in its cloud room.
describe("userExactTids", () => {
	const base = {
		exceptUserTeam: true,
		cloudOnly: false,
		connected: false,
		userTeamToo: false,
		spectator: false,
		userTid: 4,
		userSid: undefined,
		allUserTeams: false,
		userTids: [4, 9],
		collegeUserSids: undefined,
	};

	test("all user teams: every team a person runs, while connected", () => {
		const all = { ...base, allUserTeams: true };
		// A copy or offline: its own team alone, as without it.
		assert.deepStrictEqual(userExactTids(all), [4]);
		assert.deepStrictEqual(userTeamsExact(all), []);
		const online = { ...all, connected: true };
		assert.deepStrictEqual(userExactTids(online), [4, 9]);
		assert.deepStrictEqual(userTeamsExact(online), [4, 9]);
		// Everybody sees the same ones, whoever has no team too.
		assert.deepStrictEqual(
			userExactTids({ ...online, spectator: true }),
			[4, 9],
		);
		// The schools people coach.
		assert.deepStrictEqual(
			userExactTids({ ...online, userSid: 7, collegeUserSids: [7, 8] }),
			[4, 100007, 9, 100008],
		);
		// For a screenshot: nobody, on this device alone.
		assert.deepStrictEqual(userExactTids({ ...online, userTeamToo: true }), []);
		// Under "Your team exempt": off with it.
		assert.deepStrictEqual(
			userExactTids({ ...online, exceptUserTeam: false }),
			[],
		);
	});

	test("off: nobody", () => {
		assert.deepStrictEqual(
			userExactTids({ ...base, exceptUserTeam: false }),
			[],
		);
	});

	test("on: this device's own team", () => {
		assert.deepStrictEqual(userExactTids(base), [4]);
	});

	test("and the school it coaches", () => {
		assert.deepStrictEqual(userExactTids({ ...base, userSid: 7 }), [4, 100007]);
	});

	test("only while connected: nobody in a clone or offline", () => {
		assert.deepStrictEqual(userExactTids({ ...base, cloudOnly: true }), []);
		assert.deepStrictEqual(
			userExactTids({ ...base, cloudOnly: true, connected: true }),
			[4],
		);
	});

	test("put back on the tens digit for a screenshot: nobody", () => {
		assert.deepStrictEqual(
			userExactTids({
				...base,
				cloudOnly: true,
				connected: true,
				userTeamToo: true,
			}),
			[],
		);
	});

	test("spectating: no pro team of its own", () => {
		assert.deepStrictEqual(userExactTids({ ...base, spectator: true }), []);
		assert.deepStrictEqual(
			userExactTids({ ...base, spectator: true, userSid: 7 }),
			[100007],
		);
	});
});

describe("this device's own team is exempt", () => {
	const own = rules(false, "both", [4]);

	test("his player, all of him", () => {
		assert.strictEqual(exemptFromCoarseRatings(4, own), true);
		const out = coarsenShown(
			{
				tid: 4,
				ratings: [
					{ season: 2004, ovr: 74 },
					{ season: 2005, ovr: 68 },
				],
				draft: { year: 1998, ovr: 47, pot: 72 },
			},
			["ovr"],
			own,
		);
		assert.strictEqual(out.ratings[0]!.ovr, 74);
		assert.strictEqual(out.ratings[1]!.ovr, 68);
		assert.strictEqual(out.draft.ovr, 47);
	});

	test("anybody else's is still rounded", () => {
		assert.strictEqual(exemptFromCoarseRatings(5, own), false);
		assert.strictEqual(exemptFromCoarseRatings(-1, own), false);
		const out = coarsenShown({ tid: 5, ratings: { ovr: 74 } }, ["ovr"], own);
		assert.strictEqual(out.ratings.ovr, 7);
	});

	test("a comparison is exact only if everyone in it is his", () => {
		assert.strictEqual(comparisonEntryExact(4, 2001, 2005, own), true);
		assert.strictEqual(comparisonEntryExact(4, 2001, "career", own), true);
		assert.strictEqual(comparisonEntryExact(5, 2001, 2005, own), false);
	});
});

// Once a rating is revealed, it stays revealed: what this device was shown of
// a player while he was on its own team stays exact after he's gone - his whole
// career up to the last season he spent there. What comes after goes back to
// the tens digit.
describe("revealedThrough", () => {
	const OWN = 4;
	const ELSEWHERE = 5;
	const own = rules(false, "both", [OWN]);
	const REGULAR_SEASON = 1;
	const DRAFT = 5;

	const ratings = (...seasons: number[]) =>
		seasons.map((season) => ({ season }));

	test("never on the team: nothing", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: ELSEWHERE },
						{ season: 2021, tid: ELSEWHERE },
					],
					ratings: ratings(2020, 2021),
				},
				own,
			),
			undefined,
		);
	});

	test("nothing either when the device's own team isn't shown exact", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [{ season: 2020, tid: OWN }],
					ratings: ratings(2020),
				},
				rules(false, "both"),
			),
			undefined,
		);
	});

	test("finished a season with you, gone in the offseason: through that season", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2018, tid: ELSEWHERE },
						{ season: 2019, tid: OWN },
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					transactions: [
						{ season: 2018, phase: DRAFT, tid: ELSEWHERE },
						{ season: 2018, phase: DRAFT + 3, tid: OWN, fromTid: ELSEWHERE },
						{ season: 2020, phase: DRAFT, tid: ELSEWHERE, fromTid: OWN },
					],
					ratings: ratings(2018, 2019, 2020, 2021),
				},
				own,
			),
			2020,
		);
	});

	test("his years elsewhere before he came are part of it", () => {
		const through = revealedThrough(
			{
				stats: [
					{ season: 2015, tid: ELSEWHERE },
					{ season: 2016, tid: ELSEWHERE },
					{ season: 2017, tid: OWN },
					{ season: 2018, tid: ELSEWHERE },
				],
				ratings: ratings(2015, 2016, 2017, 2018),
			},
			own,
		);
		assert.strictEqual(revealedSeason(2015, through), true);
		assert.strictEqual(revealedSeason(2017, through), true);
		assert.strictEqual(revealedSeason(2018, through), false);
	});

	test("traded away mid-season: that season too, if his row hasn't moved since", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					ratings: ratings(2020, 2021),
				},
				own,
			),
			2021,
		);
	});

	test("but under daily progs his row kept moving after he left: the season before", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					ratings: [
						{ season: 2020 },
						{ season: 2021, opening: { ovr: 50, pot: 60 } },
					],
				},
				own,
			),
			2020,
		);
	});

	test("and so did an injury's row", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					ratings: ratings(2020, 2021, 2021),
				},
				own,
			),
			2020,
		);
	});

	test("daily progs don't matter if he finished the season with you", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: ELSEWHERE },
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					ratings: [
						{ season: 2020, opening: { ovr: 50, pot: 60 } },
						{ season: 2021, opening: { ovr: 52, pot: 60 } },
					],
				},
				own,
			),
			2020,
		);
	});

	test("traded away before his first game of the season: his move says he was there", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2020, tid: OWN },
						{ season: 2021, tid: ELSEWHERE },
					],
					transactions: [
						{
							season: 2021,
							phase: REGULAR_SEASON - 1,
							tid: ELSEWHERE,
							fromTid: OWN,
						},
					],
					ratings: ratings(2020, 2021),
				},
				own,
			),
			2021,
		);
	});

	test("drafted by you and traded on draft night: his draft year", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [{ season: 2021, tid: ELSEWHERE }],
					transactions: [
						{ season: 2020, phase: DRAFT, tid: OWN },
						{ season: 2020, phase: DRAFT, tid: ELSEWHERE, fromTid: OWN },
					],
					ratings: ratings(2019, 2020, 2021),
				},
				own,
			),
			2020,
		);
	});

	test("back on the team later: up to the latest stay", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [
						{ season: 2015, tid: OWN },
						{ season: 2016, tid: ELSEWHERE },
						{ season: 2017, tid: ELSEWHERE },
						{ season: 2018, tid: OWN },
						{ season: 2019, tid: ELSEWHERE },
					],
					ratings: ratings(2015, 2016, 2017, 2018, 2019),
				},
				own,
			),
			2018,
		);
	});

	test("a team the device doesn't have now doesn't count", () => {
		assert.strictEqual(
			revealedThrough(
				{
					stats: [{ season: 2020, tid: ELSEWHERE }],
					ratings: ratings(2020),
				},
				rules(false, "both", [OWN]),
			),
			undefined,
		);
	});
});

describe("revealed seasons in what's shown", () => {
	const own = rules(false, "both", [4]);

	test("a list row keeps a revealed season exact, the rest rounded", () => {
		const out = coarsenShown(
			{
				tid: 5,
				revealedThrough: 2020,
				ratings: [
					{ season: 2020, ovr: 74 },
					{ season: 2021, ovr: 68 },
				],
				draft: { year: 2015, ovr: 47, pot: 72 },
			},
			["ovr"],
			own,
		);
		assert.strictEqual(out.ratings[0]!.ovr, 74);
		assert.strictEqual(out.ratings[1]!.ovr, 6);
		// (His draft-day report was on his page while he was yours.)
		assert.strictEqual(out.draft.ovr, 47);
	});

	test("one season's row goes by the season asked for", () => {
		const shown = (season: number) =>
			coarsenShown(
				{ tid: 5, revealedThrough: 2020, ratings: { ovr: 74 } },
				["ovr"],
				own,
				season,
			).ratings.ovr;
		assert.strictEqual(shown(2019), 74);
		assert.strictEqual(shown(2021), 7);
	});

	test("a comparison column of a revealed season is exact", () => {
		assert.strictEqual(
			comparisonEntryExact(5, 2015, 2020, own, undefined, 2020),
			true,
		);
		assert.strictEqual(
			comparisonEntryExact(5, 2015, 2021, own, undefined, 2020),
			false,
		);
	});
});

describe("seasonShownCoarse", () => {
	// Active, drafted in 2005, at a school until then (proFrom 2005), shown exact
	// through 2008.
	const facts = {
		tid: 3,
		draftYear: 2005,
		proFrom: 2005,
		revealed: 2008,
	};

	test("off: nothing is coarse", () => {
		assert.isFalse(seasonShownCoarse(false, facts, 2010, rules(false, "both")));
	});

	test("a season after the revealed ones is coarse", () => {
		assert.isTrue(seasonShownCoarse(true, facts, 2010, rules(false, "both")));
	});

	test("a revealed season is exact", () => {
		assert.isFalse(seasonShownCoarse(true, facts, 2008, rules(false, "both")));
		assert.isFalse(seasonShownCoarse(true, facts, 2006, rules(false, "both")));
	});

	test("a prospect season is exact where they're exempt, on every page", () => {
		const none = { ...facts, revealed: undefined };
		assert.isFalse(seasonShownCoarse(true, none, 2005, rules(true, "both")));
		// (His first season after it isn't one.)
		assert.isTrue(seasonShownCoarse(true, none, 2006, rules(true, "both")));
		assert.isTrue(seasonShownCoarse(true, none, 2005, rules(false, "both")));
	});

	test("the row's level decides, not where he is now", () => {
		const none = { ...facts, revealed: undefined };
		// (2004 is a school season.)
		assert.isFalse(seasonShownCoarse(true, none, 2004, rules(false, "pro")));
		assert.isTrue(seasonShownCoarse(true, none, 2010, rules(false, "pro")));
		assert.isTrue(seasonShownCoarse(true, none, 2004, rules(false, "college")));
	});

	test("a player spared as a whole is exact every season", () => {
		assert.isFalse(
			seasonShownCoarse(
				true,
				{ ...facts, tid: -3 },
				2010,
				rules(false, "both"),
			),
		);
		assert.isFalse(
			seasonShownCoarse(true, facts, 2010, rules(false, "both", [3])),
		);
	});
});

describe("peak of rows on two scales", () => {
	test("by decade first: a 6 beats a revealed 54", () => {
		const rows = [
			{ season: 2008, ovr: 54, coarse: false },
			{ season: 2009, ovr: 6, coarse: true },
		];
		assert.strictEqual(peakShownRow(rows)?.season, 2009);
	});

	test("a revealed 64 beats a 5", () => {
		const rows = [
			{ season: 2008, ovr: 64, coarse: false },
			{ season: 2009, ovr: 5, coarse: true },
		];
		assert.strictEqual(peakShownRow(rows)?.season, 2008);
	});

	test("in one decade the tens digit is above the exact number", () => {
		const rows = [
			{ season: 2008, ovr: 68, coarse: false },
			{ season: 2009, ovr: 6, coarse: true },
		];
		assert.strictEqual(peakShownRow(rows)?.season, 2009);
		assert.isAbove(shownRatingOrder(6, true), shownRatingOrder(69, false));
		assert.isBelow(shownRatingOrder(6, true), shownRatingOrder(70, false));
	});

	test("on one scale, a plain max (the first of equals)", () => {
		const coarse = [
			{ season: 2008, ovr: 6, coarse: true },
			{ season: 2009, ovr: 7, coarse: true },
			{ season: 2010, ovr: 7, coarse: true },
		];
		assert.strictEqual(peakShownRow(coarse)?.season, 2009);
		const exact = [
			{ season: 2008, ovr: 61 },
			{ season: 2009, ovr: 72 },
			{ season: 2010, ovr: 72 },
		];
		assert.strictEqual(peakShownRow(exact)?.season, 2009);
		assert.isUndefined(peakShownRow([]));
	});
});
