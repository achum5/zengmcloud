import { assert, describe, test } from "vitest";
import {
	displaySectionHeaderWithoutSeason,
	dropProspectReports,
	hasReachedPros,
	hasSeasonNote,
	seasonNoteSectionsFor,
	splitPlayerNote,
	parseSeasonNote,
	removeSeasonNote,
	upsertSeasonNote,
	withoutProspectReports,
} from "./seasonNote.ts";
import { schoolTid } from "./college.ts";
import { PLAYER } from "./constants.ts";

const season = (
	note: string | undefined,
	yr: number,
	headline: string,
	body: string,
) => upsertSeasonNote(note, { season: yr, headline, body });

describe("upsertSeasonNote", () => {
	test("writes a headed section into an empty note", () => {
		assert.strictEqual(
			season(undefined, 2005, "The rookie who could", "A rookie year."),
			"[2005] The rookie who could\nA rookie year.",
		);
	});

	test("a headline is optional", () => {
		assert.strictEqual(
			season(undefined, 2005, "", "A rookie year."),
			"[2005]\nA rookie year.",
		);
	});

	test("newest season goes on top", () => {
		const note = season(
			season(undefined, 2005, "Rookie", "First."),
			2006,
			"Leap",
			"Second.",
		);
		assert.strictEqual(note, "[2006] Leap\nSecond.\n\n[2005] Rookie\nFirst.");
	});

	test("an older season backfills into place, not on top", () => {
		const note = season(
			season(undefined, 2006, "Leap", "Second."),
			2005,
			"Rookie",
			"First.",
		);
		assert.strictEqual(note, "[2006] Leap\nSecond.\n\n[2005] Rookie\nFirst.");
	});

	test("re-running a season replaces it and leaves the others", () => {
		let note = season(undefined, 2005, "A", "First.");
		note = season(note, 2006, "B", "Second.");
		note = season(note, 2007, "C", "Third.");
		note = season(note, 2006, "B2", "Second, rewritten.");
		assert.strictEqual(
			note,
			"[2007] C\nThird.\n\n[2006] B2\nSecond, rewritten.\n\n[2005] A\nFirst.",
		);
	});

	test("re-running never duplicates a year", () => {
		let note = season(undefined, 2005, "A", "One.");
		note = season(note, 2005, "B", "Two.");
		note = season(note, 2005, "C", "Three.");
		assert.strictEqual(note, "[2005] C\nThree.");
	});

	test("a retirement writeup sits above that same year's season recap", () => {
		// A player normally retires in a year he also played, so these must be
		// separate sections rather than one overwriting the other.
		let note = season(undefined, 2012, "Farewell tour", "His last year.");
		note = upsertSeasonNote(note, {
			season: 2012,
			kind: "retirement",
			headline: "The quiet exit",
			body: "After fourteen seasons...",
		});
		assert.strictEqual(
			note,
			"[2012] Retirement — The quiet exit\nAfter fourteen seasons...\n\n[2012] Farewell tour\nHis last year.",
		);
	});

	test("a retirement writeup can itself be re-run", () => {
		let note = upsertSeasonNote(undefined, {
			season: 2012,
			kind: "retirement",
			headline: "First take",
			body: "One.",
		});
		note = upsertSeasonNote(note, {
			season: 2012,
			kind: "retirement",
			headline: "Second take",
			body: "Two.",
		});
		assert.strictEqual(note, "[2012] Retirement — Second take\nTwo.");
	});

	// Above the headed sections, not below. Below is unreadable: nothing marks
	// where a section ends, so the next parse folds trailing prose into the
	// oldest writeup and it stops being the player's own note at all.
	test("hand-written text is preserved, above the headed sections", () => {
		const before = "My favorite player. Traded for him in a heist.";
		const after = season(before, 2005, "Rookie", "A rookie year.");
		assert.strictEqual(
			after,
			"My favorite player. Traded for him in a heist.\n\n[2005] Rookie\nA rookie year.",
		);
		const after2 = season(after, 2006, "Leap", "Sophomore.");
		assert.ok(after2.includes("Traded for him in a heist."));
		assert.ok(after2.indexOf("[2006]") < after2.indexOf("[2005]"));
	});

	test("multi-paragraph bodies keep their paragraphs", () => {
		const body = "First paragraph.\n\nSecond paragraph.";
		const note = season(undefined, 2005, "Big year", body);
		const sections = parseSeasonNote(season(note, 2006, "Next", "Next."));
		assert.deepStrictEqual(
			sections.map((x) => x.season),
			[2006, 2005],
		);
		assert.strictEqual(sections[1]!.body, body);
		assert.strictEqual(sections[1]!.headline, "Big year");
	});

	test("a bracketed year inside prose is not treated as a header", () => {
		const note = season(
			undefined,
			2006,
			"Fading",
			"He never matched his [2005] peak.",
		);
		assert.deepStrictEqual(
			parseSeasonNote(note).map((x) => x.season),
			[2006],
		);
	});
});

describe("a retirement writeup with no headline", () => {
	// This round-tripped as a SEASON section literally named "Retirement",
	// because the marker was only recognized with a dash after it. Re-running
	// then couldn't find its own section and appended a second block, so the
	// player's note ended up with the same year twice.
	const write = (note: string | undefined, headline: string) =>
		upsertSeasonNote(note, {
			season: 2012,
			kind: "retirement",
			headline,
			body: "After fourteen seasons...",
		});

	test("is parsed back as a retirement, not as a season named Retirement", () => {
		const sections = parseSeasonNote(write(undefined, ""));
		assert.strictEqual(sections.length, 1);
		assert.strictEqual(sections[0]!.kind, "retirement");
		assert.strictEqual(sections[0]!.headline, "");
	});

	test("re-running it replaces rather than duplicating the year", () => {
		let note = write(undefined, "");
		note = write(note, "");
		note = write(note, "");
		assert.strictEqual(note.split("[2012]").length - 1, 1);
	});

	test("adding a headline later still replaces the same section", () => {
		const note = write(write(undefined, ""), "The quiet exit");
		assert.strictEqual(note.split("[2012]").length - 1, 1);
		assert.ok(note.includes("[2012] Retirement — The quiet exit"));
	});

	test("it still doesn't collide with that year's season recap", () => {
		let note = season(undefined, 2012, "", "His last year.");
		note = write(note, "");
		const sections = parseSeasonNote(note);
		assert.deepStrictEqual(
			sections.map((x) => x.kind),
			["retirement", "season"],
		);
	});

	test("hasSeasonNote still tells the two apart", () => {
		const note = write(undefined, "");
		assert.strictEqual(hasSeasonNote(note, 2012, "retirement"), true);
		assert.strictEqual(hasSeasonNote(note, 2012), false);
	});

	test("a season headline that merely starts with Retirement is left alone", () => {
		// "Retirement" only marks the section when it stands alone or is followed
		// by a dash, so this stays an ordinary season recap.
		const note = season(undefined, 2012, "Retirement day", "He went out.");
		const sections = parseSeasonNote(note);
		assert.strictEqual(sections[0]!.kind, "season");
		assert.strictEqual(sections[0]!.headline, "Retirement day");
	});
});

describe("removeSeasonNote", () => {
	test("clears a misfiled retirement writeup and leaves the rest", () => {
		// A season-recap reply pasted into the retirement button filed a whole
		// batch of players as having retired. Re-running the season replaces only
		// the SEASON section, so the bogus one has to be removed explicitly.
		let note = season(undefined, 2000, "A good year", "He played well.");
		note = upsertSeasonNote(note, {
			season: 2000,
			kind: "retirement",
			headline: "Wrongly retired",
			body: "This should not be here.",
		});
		note = season(note, 1999, "The year before", "Earlier.");

		const cleaned = removeSeasonNote(note, 2000, "retirement");
		assert.ok(!cleaned.includes("Retirement"));
		assert.ok(cleaned.includes("[2000] A good year"));
		assert.ok(cleaned.includes("[1999] The year before"));
	});

	test("removing something that isn't there changes nothing", () => {
		const note = season(undefined, 2000, "A good year", "He played well.");
		assert.strictEqual(removeSeasonNote(note, 2000, "retirement"), note);
		assert.strictEqual(removeSeasonNote(undefined, 2000, "retirement"), "");
	});

	test("hand-written text survives the removal", () => {
		// Freeform text sits at the bottom, below the OLDEST season, so removing a
		// retirement writeup (which sorts to the top) never reaches it.
		let note = season(
			"My guy. Drafted him myself.",
			1999,
			"The year before",
			"Earlier.",
		);
		note = upsertSeasonNote(note, {
			season: 2000,
			kind: "retirement",
			headline: "Wrongly retired",
			body: "Bogus.",
		});
		note = removeSeasonNote(note, 2000, "retirement");
		assert.ok(note.includes("My guy. Drafted him myself."));
		assert.ok(note.includes("[1999] The year before"));
		assert.ok(!note.includes("Bogus."));
	});
});

describe("hasSeasonNote", () => {
	test("finds a season that has been written", () => {
		const note = season(
			season(undefined, 2005, "A", "First."),
			2006,
			"B",
			"Second.",
		);
		assert.strictEqual(hasSeasonNote(note, 2006), true);
		assert.strictEqual(hasSeasonNote(note, 2005), true);
		assert.strictEqual(hasSeasonNote(note, 2004), false);
	});

	test("a retirement writeup doesn't count as that year's season recap", () => {
		const note = upsertSeasonNote(undefined, {
			season: 2012,
			kind: "retirement",
			headline: "Exit",
			body: "Done.",
		});
		assert.strictEqual(hasSeasonNote(note, 2012), false);
		assert.strictEqual(hasSeasonNote(note, 2012, "retirement"), true);
	});

	test("an empty note has nothing", () => {
		assert.strictEqual(hasSeasonNote(undefined, 2005), false);
		assert.strictEqual(hasSeasonNote("", 2005), false);
	});
});

// Every piece of a career note has somewhere on the page it belongs, and the
// note block at the top is left holding only what a person typed. Gilbert
// Arenas is the worked example: drafted 2001, scouted under [2000] (the old
// prospects pass ran a season early), first played in 2002.
describe("deciding where each part of a player's note goes", () => {
	const NOTE = [
		"[2003] Third year",
		"The leap.",
		"",
		"[2002] Rookie year",
		"He played.",
		"",
		"[2001] Taken fourth overall",
		"Did not play this season.",
		"",
		"[2000] A 6'4\" lead guard out of Arizona",
		"Built to score and create in equal measure.",
	].join("\n");

	const split = (
		note: string,
		overrides?: Partial<Parameters<typeof splitPlayerNote>[1]>,
	) =>
		splitPlayerNote(note, {
			draftYear: 2001,
			undrafted: false,
			seasonsWithStats: new Set([2002, 2003]),
			seasonsWithRatings: new Set([2001, 2002, 2003]),
			...overrides,
		});

	test("the draft-year section is the draft recap", () => {
		const { draftRecap } = split(NOTE);
		assert.strictEqual(draftRecap.length, 1);
		assert.strictEqual(draftRecap[0]!.season, 2001);
		assert.strictEqual(draftRecap[0]!.headline, "Taken fourth overall");
	});

	// The old draft prospect reports are gone from every page (Alex 12-09).
	test("a pre-draft scouting report shows nowhere", () => {
		const { draftRecap, bySeason, byRatingsSeason, leftover } = split(NOTE);
		const shown = [
			...draftRecap,
			...[...bySeason.values()].flat(),
			...[...byRatingsSeason.values()].flat(),
		];
		assert.ok(!shown.some((section) => section.season === 2000));
		assert.ok(!leftover.includes("[2000]"));
	});

	test("seasons he played hang off their stats row", () => {
		const { bySeason } = split(NOTE);
		assert.deepStrictEqual([...bySeason.keys()].sort(), [2002, 2003]);
	});

	test("nothing routed is left in the note block", () => {
		assert.strictEqual(split(NOTE).leftover, "");
	});

	test("hand-written text stays in the note block", () => {
		const { leftover, bySeason } = split(`Fun guy.\n\n${NOTE}`);
		assert.strictEqual(leftover, "Fun guy.");
		assert.strictEqual(bySeason.size, 2);
	});

	// A year on a roster but never played has a ratings row and no stats row.
	// Without this it would be unreachable now that the note block is empty.
	test("a season missed entirely hangs off its ratings row", () => {
		const { byRatingsSeason, leftover } = split(
			"[2004] Lost year\nHe tore his achilles in October.",
			{
				seasonsWithRatings: new Set([2001, 2002, 2003, 2004]),
			},
		);
		assert.deepStrictEqual([...byRatingsSeason.keys()], [2004]);
		assert.strictEqual(leftover, "");
	});

	// There is no draft line to hang anything off and no career to speak of,
	// so nothing moves - and nothing filed under a year can be his yet.
	test("a prospect keeps what he has of his note at the top", () => {
		const { leftover, draftRecap } = split(`Fun guy.\n\n${NOTE}`, {
			undrafted: true,
		});
		assert.strictEqual(draftRecap.length, 0);
		assert.strictEqual(leftover, "Fun guy.");
	});

	// A retirement writeup is about a whole career. Filed under the year he
	// retired, it used to hang off that season's row - sitting right beside that
	// same year's season recap, so the last row of a career carried two writeups
	// and the bigger one was the harder to find.
	test("the retirement writeup is the player's note, not a season's", () => {
		const note = [
			"[2003] Retirement — The workhorse hangs it up",
			"Eighteen seasons, and he never missed more than four in a row.",
			"",
			"[2003] One last run",
			"He gave them 31 minutes a night at 39 years old.",
		].join("\n");

		const { leftover, bySeason } = split(note, {
			seasonsWithStats: new Set([2002, 2003]),
		});

		assert.ok(
			leftover.includes("The workhorse hangs it up"),
			"the career retrospective belongs in the note block",
		);
		assert.strictEqual(
			bySeason.get(2003)?.length,
			1,
			"only the season recap hangs off the season row",
		);
		assert.strictEqual(bySeason.get(2003)![0]!.headline, "One last run");
		assert.ok(
			!leftover.includes("One last run"),
			"the season recap must not be duplicated into the note block",
		);
	});
});

// The old AI draft prospect reports, removed from leagues that already had
// them (Alex 12-09). Mikel Brown Jr. (Louisville) is the worked example: his
// [2025] report for the 2026 draft, filed before college was turned on.
describe("old draft prospect reports", () => {
	const REPORT = [
		"[2025]",
		"**Mikel Brown Jr.** is a 6-foot-5, 190-pound guard who will be 20 on draft night.",
	].join("\n");

	const pro = { draftYear: 2001, reachedPros: true };

	test("one filed before the draft year is dropped from a pro's note", () => {
		const note = [
			"Fun guy.",
			"",
			"[2003] Retirement — The workhorse hangs it up",
			"Eighteen seasons.",
			"",
			"[2002] Rookie year",
			"He played.",
			"",
			"[2001] Taken fourth overall",
			"Did not play this season.",
			"",
			"[2000]",
			"A 6'4\" lead guard out of Arizona.",
		].join("\n");
		const cleaned = withoutProspectReports(note, pro)!;
		assert.ok(!cleaned.includes("[2000]"));
		assert.ok(!cleaned.includes("lead guard"));
		for (const kept of [
			"Fun guy.",
			"[2003] Retirement — The workhorse hangs it up",
			"[2002] Rookie year",
			"[2001] Taken fourth overall",
		]) {
			assert.ok(cleaned.includes(kept), kept);
		}
	});

	test("a note without one comes back exactly as it was", () => {
		const note = "[2002]\nHe played.\n\n\nFun guy below.";
		assert.strictEqual(withoutProspectReports(note, pro), note);
		assert.strictEqual(withoutProspectReports(undefined, pro), undefined);
	});

	test("a college player or prospect keeps only what was typed", () => {
		const note = `Watch him.\n\n${REPORT}`;
		for (const draftYear of [2026, 2025, 2028]) {
			assert.strictEqual(
				withoutProspectReports(note, { draftYear, reachedPros: false }),
				"Watch him.",
			);
		}
		assert.strictEqual(
			withoutProspectReports(REPORT, { draftYear: 2026, reachedPros: false }),
			"",
		);
	});

	test("who has reached the pros", () => {
		assert.strictEqual(hasReachedPros({ tid: 5 }), true);
		assert.strictEqual(hasReachedPros({ tid: PLAYER.FREE_AGENT }), true);
		assert.strictEqual(hasReachedPros({ tid: PLAYER.RETIRED }), true);
		assert.strictEqual(
			hasReachedPros({ tid: 5, school: { exit: "draft" } }),
			true,
		);
		assert.strictEqual(hasReachedPros({ tid: PLAYER.UNDRAFTED }), false);
		assert.strictEqual(hasReachedPros({ tid: PLAYER.COLLEGE }), false);
		assert.strictEqual(hasReachedPros({ tid: schoolTid(12) }), false);
		// Done at the college level without reaching the pros.
		assert.strictEqual(
			hasReachedPros({ tid: PLAYER.RETIRED, school: { exit: "graduated" } }),
			false,
		);
	});

	test("cleaned in place on the way into the pros", () => {
		const p: {
			tid: number;
			draft: { year: number };
			note?: string;
			noteBool?: 1;
		} = {
			tid: PLAYER.UNDRAFTED,
			draft: { year: 2026 },
			note: REPORT.replace("[2025]", "[2026]"),
			noteBool: 1,
		};
		assert.strictEqual(dropProspectReports(p), true);
		assert.strictEqual(p.note, undefined);
		assert.strictEqual(p.noteBool, undefined);
		assert.strictEqual(dropProspectReports(p), false);

		const typed = { ...p, note: "Watch him.", noteBool: 1 as const };
		assert.strictEqual(dropProspectReports(typed), false);
		assert.strictEqual(typed.note, "Watch him.");
	});
});

// A roster shows one team in one season, so a player's row there wants that
// season's piece and nothing else - no career retrospective, no other year.
describe("seasonNoteSectionsFor", () => {
	const NOTE = [
		"Hand-written.",
		"",
		"[2004] Retirement — A quiet exit",
		"He walked away in the summer.",
		"",
		"[2004] The last lap",
		"Forty games, and most of them off the bench.",
		"",
		"[2003] Still the anchor",
		"Twenty-two a night.",
	].join("\n");

	test("it returns only that season's recap", () => {
		const sections = seasonNoteSectionsFor(NOTE, 2003);
		assert.strictEqual(sections.length, 1);
		assert.strictEqual(sections[0]!.headline, "Still the anchor");
	});

	test("the retirement piece is not a season's writeup", () => {
		const sections = seasonNoteSectionsFor(NOTE, 2004);
		assert.strictEqual(sections.length, 1);
		assert.strictEqual(sections[0]!.headline, "The last lap");
	});

	test("a season with nothing written gives nothing", () => {
		assert.deepStrictEqual(seasonNoteSectionsFor(NOTE, 2001), []);
		assert.deepStrictEqual(seasonNoteSectionsFor(undefined, 2003), []);
	});
});

// The one thing in a note that cannot be regenerated, and the easiest to lose:
// a reader walking the note line by line cannot tell trailing prose from more
// of the section above it, so freeform stored at the bottom came back as part
// of the oldest writeup - and, once writeups moved onto their season's rows,
// was shown under that year instead of as the player's own note.
describe("hand-written text survives a writeup being added", () => {
	test("it is still its own section after a round trip", () => {
		const note = upsertSeasonNote("My own thoughts.", {
			season: 2005,
			body: "A season.",
		});
		const sections = parseSeasonNote(note);
		assert.strictEqual(sections.length, 2);
		const freeform = sections.find((s) => s.season === undefined);
		assert.strictEqual(freeform?.body, "My own thoughts.");
		assert.strictEqual(
			sections.find((s) => s.season === 2005)?.body,
			"A season.",
		);
	});

	test("it stays out of the writeups and in the note block", () => {
		let note = upsertSeasonNote("My own thoughts.", {
			season: 2005,
			body: "A season.",
		});
		note = upsertSeasonNote(note, { season: 2006, body: "Another season." });

		const { leftover, bySeason } = splitPlayerNote(note, {
			draftYear: 2004,
			undrafted: false,
			seasonsWithStats: new Set([2005, 2006]),
			seasonsWithRatings: new Set([2004, 2005, 2006]),
		});
		assert.strictEqual(leftover, "My own thoughts.");
		assert.strictEqual(bySeason.get(2005)![0]!.body, "A season.");
	});
});

// The player game log is one season of one player, and its own dropdown says
// which. The whole career stack used to print under it, "[2005]" and "[2004]"
// labels and all, on a page headed 2006.
describe("displaySectionHeaderWithoutSeason", () => {
	test("a bare season label renders as nothing", () => {
		assert.strictEqual(displaySectionHeaderWithoutSeason("[2006]"), "");
	});

	test("a headline survives, since it says something the page does not", () => {
		assert.strictEqual(
			displaySectionHeaderWithoutSeason("[2006] The leap"),
			"**The leap**\n",
		);
	});

	test("a retirement writeup keeps its headline and loses the year", () => {
		assert.strictEqual(
			displaySectionHeaderWithoutSeason("[2012] Retirement — The quiet exit"),
			"**The quiet exit**\n",
		);
	});

	test("an ordinary line is untouched", () => {
		assert.strictEqual(
			displaySectionHeaderWithoutSeason("He averaged 21 a night."),
			"He averaged 21 a night.",
		);
	});
});
