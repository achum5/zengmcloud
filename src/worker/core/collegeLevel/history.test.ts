import { assert, test } from "vitest";
import { firstCollegeSeasonOf } from "../../../common/college.ts";
import {
	historyClosedClass,
	inCollegeHistory,
	setCollegeHistorySeason,
} from "../../util/collegeHistoryMode.ts";
import { _collegeHistoryInternals } from "./history.ts";

// College History (history.ts): the careers it writes for the pros drafted
// in its seasons, the classes it leaves to the league's own players, and
// where the college side's season lists start.

const { proCareer } = _collegeHistoryInternals;

const pro = (born: number, draftYear: number) =>
	({
		pid: 7,
		born: { year: born, loc: "" },
		draft: { year: draftYear },
		ratings: [{ season: draftYear }, { season: draftYear + 1 }],
	}) as any;

test("a one-and-done: his freshman season, ending on his draft day", () => {
	assert.deepStrictEqual(proCareer(pro(1984, 2003), 3, 2025), {
		pid: 7,
		sid: 3,
		year0: 2003,
		last: 2003,
		target: 2003,
		until: 2003,
	});
});

test("a senior: from the season he was 19 to his draft", () => {
	const c = proCareer(pro(1978, 2001), 3, 2025)!;
	assert.strictEqual(c.year0, 1997);
	assert.strictEqual(c.last, 2001);
	assert.strictEqual(c.until, 2001);
});

test("drafted at 24: a fifth-year senior, five seasons at most", () => {
	const c = proCareer(pro(1976, 2001), 3, 2025)!;
	assert.strictEqual(c.year0, 1997);
	assert.strictEqual(c.last, 2001);
});

test("drafted older: five seasons from 19, gone before his draft", () => {
	const c = proCareer(pro(1970, 2001), 3, 2025)!;
	assert.strictEqual(c.year0, 1989);
	assert.strictEqual(c.last, 1993);
	assert.strictEqual(c.until, undefined);
});

test("too young for college, or a career past the history: none", () => {
	assert.strictEqual(proCareer(pro(1986, 2004), 3, 2025), undefined);
	assert.strictEqual(proCareer(pro(2006, 2026), 3, 2025), undefined);
});

test("closed classes: those at school when the schools arrived", () => {
	assert.strictEqual(historyClosedClass(2025), false);
	setCollegeHistorySeason({ season: 2021, to: 2025 });
	assert.ok(inCollegeHistory());
	assert.strictEqual(historyClosedClass(2021), false);
	assert.strictEqual(historyClosedClass(2022), true);
	assert.strictEqual(historyClosedClass(2026), true);
	setCollegeHistorySeason(undefined);
	assert.strictEqual(historyClosedClass(2022), false);
});

test("college season lists start at the history's first season", () => {
	assert.strictEqual(
		firstCollegeSeasonOf({ startingSeason: 2000, collegeDraftFrom: 2026 }),
		2026,
	);
	assert.strictEqual(
		firstCollegeSeasonOf({
			startingSeason: 2000,
			collegeDraftFrom: 2026,
			collegeFirstSeason: 2004,
		}),
		2004,
	);
	assert.strictEqual(firstCollegeSeasonOf({ startingSeason: 2000 }), 2000);
});
