import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { moveLegacyCommittedProspect } from "../../../common/college.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { range } from "../../../common/utils.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import processPlayerNewLeague from "./processPlayerNewLeague.ts";

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", 2026);
});

const processed = async (tid: number) => {
	const p = player.generate(tid, 20, 2026, false, DEFAULT_LEVEL);
	return processPlayerNewLeague({
		p,
		activeTids: range(30),
		hasRookieContracts: true,
		noStartingInjuries: false,
		realPlayerPhotos: undefined,
		scoutingLevel: DEFAULT_LEVEL,
		version: undefined,
	});
};

// A league file with college (Alex's League 38, 2026-12-07): a school's
// players stay at their school, not free agents like those of a team the
// league doesn't have.
test("a school's players stay at their school when a league file is loaded", async () => {
	assert.strictEqual((await processed(100003)).tid, 100003);
	assert.strictEqual((await processed(45)).tid, PLAYER.FREE_AGENT);
	assert.strictEqual((await processed(7)).tid, 7);
});

// A high schooler committed to a school (college arrived with his class in
// the draft) keeps his ratings' season when a league file is loaded: his
// draft year is the last he's eligible for (Alex's League 37, 2026-12-08:
// Trip Lee's 2028 ratings came back dated 2032).
test("a committed high schooler's ratings keep their season when a league file is loaded", async () => {
	const load = async (school: {
		sid: number;
		year0: number;
		exit?: string;
	}) => {
		const p: any = player.generate(
			PLAYER.UNDRAFTED,
			17,
			2028,
			false,
			DEFAULT_LEVEL,
		);
		p.school = school;
		p.draft.year = 2032;
		const p2 = await processPlayerNewLeague({
			p,
			activeTids: range(30),
			hasRookieContracts: true,
			noStartingInjuries: false,
			realPlayerPhotos: undefined,
			scoutingLevel: DEFAULT_LEVEL,
			version: 106,
		});
		return p2.ratings.at(-1)!.season;
	};
	assert.strictEqual(await load({ sid: 66, year0: 2028 }), 2028);
	// (A prospect's ratings are his draft's, as BBGM has them.)
	assert.strictEqual(await load({ sid: 66, year0: 2028, exit: "draft" }), 2032);
});

// Before version 107 such a high schooler waited as a draft prospect: a
// college player now (league/createStream.ts, db/connectLeague.ts).
test("a committed high schooler from before version 107 becomes a college player", () => {
	const p = {
		tid: PLAYER.UNDRAFTED,
		school: { sid: 66, year0: 2028, stars: 5 } as {
			sid: number;
			year0: number;
			exit?: string;
		},
		college: "Aggies",
	};
	assert.isTrue(moveLegacyCommittedProspect(p, 2026));
	assert.strictEqual(p.tid, PLAYER.COLLEGE);
	assert.strictEqual(p.college, "");
	// (Not one who left school for the draft.)
	const declared = {
		tid: PLAYER.UNDRAFTED,
		school: { sid: 66, year0: 2023, exit: "draft" },
		college: "",
	};
	assert.isFalse(moveLegacyCommittedProspect(declared, 2026));
	assert.strictEqual(declared.tid, PLAYER.UNDRAFTED);
});
