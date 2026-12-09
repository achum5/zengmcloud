import { isCollegeTid } from "./college.ts";
import { PLAYER } from "./constants.ts";

// A player has exactly ONE note, but writeups are produced every season and
// again when they retire. So the note is a stack of headed sections, newest
// first - the most recent thing that happened to them is what you see when the
// note is collapsed, and reading down is reading backwards through the career:
//
//   [2012] Retirement — The quiet exit
//   After fourteen seasons...
//
//   [2012] A farewell tour
//   His last year in Boston...
//
//   [2011] Still the anchor
//   ...
//
// Writing a section that already exists REPLACES it and leaves every other
// section alone, so a batch is safe to re-run after a bad reply. A retirement
// writeup and that same year's season recap are DIFFERENT sections, because a
// player usually retires in a year he also played.
//
// Anything the user typed themselves - text under no header - is preserved and
// kept at the TOP. It is the one thing here that cannot be regenerated, and the
// top is the only place it survives a round trip: a reader walking the note line
// by line has no way to tell trailing prose from more of the section above it,
// so freeform kept at the bottom was silently absorbed into the OLDEST writeup
// on the very next parse - and then shown as part of it, under that year.

export type SeasonNoteKind = "season" | "retirement";

// "[2007]" or "[2007] Some headline", optionally marked as the retirement
// writeup. An em dash or a plain hyphen both work, since an AI may emit either.
const HEADER = /^\s*\[(\d{4})]\s*(.*)$/;

// "Retirement — Some headline", or bare "Retirement" when there is no headline.
// The bare form has to match: without it a headline-less retirement section
// round-tripped as a SEASON section named "Retirement", so the next write
// couldn't find it and appended a second block for the same year. Requiring a
// dash OR end-of-string keeps a real headline like "Retirement day" from being
// mistaken for the marker.
const RETIREMENT_PREFIX = /^Retirement(?:\s*[—-]\s*|$)/;

export type SeasonNoteSection = {
	// undefined for text that came before any header (hand-written notes).
	season: number | undefined;
	kind: SeasonNoteKind | undefined;
	headline: string;
	body: string;
};

export const renderSectionHeader = (
	season: number,
	kind: SeasonNoteKind,
	headline: string,
): string => {
	const label =
		kind === "retirement"
			? `Retirement${headline ? ` — ${headline}` : ""}`
			: headline;
	return label ? `[${season}] ${label}` : `[${season}]`;
};

// One header line, split into its parts. Returns undefined for anything that
// isn't a header, so a reader can walk a note line by line.
export const parseSectionHeader = (
	line: string,
): { season: number; kind: SeasonNoteKind; headline: string } | undefined => {
	const match = HEADER.exec(line);
	if (!match) {
		return undefined;
	}
	const rest = (match[2] ?? "").trim();
	const isRetirement = RETIREMENT_PREFIX.test(rest);
	return {
		season: Number.parseInt(match[1]!),
		kind: isRetirement ? "retirement" : "season",
		headline: isRetirement ? rest.replace(RETIREMENT_PREFIX, "") : rest,
	};
};

// How a header should READ on the page, as markdown.
//
// A retirement writeup is an article about a whole career, not an entry in a
// season log, so it gets its headline on its own line and drops the year -
// which is noise anyway, since the writeup spans every season the player
// played. Stored form is unchanged ("[2003] Retirement — Headline"); this is
// purely how it's shown, so re-running a batch still finds and replaces the
// same section.
//
// Season sections keep their [year] label: there, the year is the whole point.
export const displaySectionHeader = (line: string): string => {
	const header = parseSectionHeader(line);
	if (!header || header.kind !== "retirement") {
		return line;
	}
	// The trailing newline becomes a blank line once the note is rejoined, so
	// markdown renders the headline as its own paragraph instead of running it
	// into the first sentence.
	return `**${header.headline || "Retirement"}**\n`;
};

// Same idea as displaySectionHeader, but for a view that is ALREADY scoped to
// one season - the player game log, whose own dropdown says the year at the top
// of the page. Repeating "[2006]" above the writeup is noise. A headline still
// shows: that is the part of the header carrying information rather than
// restating the page.
export const displaySectionHeaderWithoutSeason = (line: string): string => {
	const header = parseSectionHeader(line);
	if (!header) {
		return line;
	}
	return header.headline ? `**${header.headline}**\n` : "";
};

export const parseSeasonNote = (note: string): SeasonNoteSection[] => {
	const sections: SeasonNoteSection[] = [];
	let current: SeasonNoteSection | undefined;

	for (const line of note.split("\n")) {
		const match = HEADER.exec(line);
		if (match) {
			if (current) {
				sections.push(current);
			}
			const rest = (match[2] ?? "").trim();
			const isRetirement = RETIREMENT_PREFIX.test(rest);
			current = {
				season: Number.parseInt(match[1]!),
				kind: isRetirement ? "retirement" : "season",
				headline: isRetirement ? rest.replace(RETIREMENT_PREFIX, "") : rest,
				body: "",
			};
		} else if (current) {
			current.body += (current.body === "" ? "" : "\n") + line;
		} else if (sections.length === 0) {
			sections.push({
				season: undefined,
				kind: undefined,
				headline: "",
				body: line,
			});
		} else {
			sections[0]!.body += `\n${line}`;
		}
	}
	if (current) {
		sections.push(current);
	}

	return sections.map((section) => ({
		...section,
		body: section.body.trim(),
	}));
};

export const renderSeasonNote = (sections: SeasonNoteSection[]): string =>
	sections
		.filter((section) => section.body !== "" || section.headline !== "")
		.map((section) =>
			section.season === undefined || section.kind === undefined
				? section.body
				: [
						renderSectionHeader(section.season, section.kind, section.headline),
						section.body,
					]
						.filter(Boolean)
						.join("\n"),
		)
		.join("\n\n")
		.trim();

// Newest first. Within one year the retirement writeup sits above that year's
// season recap, because retiring is the last thing that happened.
const orderSections = (a: SeasonNoteSection, b: SeasonNoteSection) => {
	const seasonDiff = (b.season ?? 0) - (a.season ?? 0);
	if (seasonDiff !== 0) {
		return seasonDiff;
	}
	const rank = (s: SeasonNoteSection) => (s.kind === "retirement" ? 0 : 1);
	return rank(a) - rank(b);
};

// Add (or replace) one section of a player's note.
export const upsertSeasonNote = (
	existingNote: string | undefined,
	{
		season,
		kind = "season",
		headline = "",
		body,
	}: {
		season: number;
		kind?: SeasonNoteKind;
		headline?: string;
		body: string;
	},
): string => {
	const sections = parseSeasonNote(existingNote ?? "");
	const freeform = sections.filter((section) => section.season === undefined);
	const headed = sections.filter((section) => section.season !== undefined);

	const next: SeasonNoteSection = {
		season,
		kind,
		headline: headline.trim(),
		body: body.trim(),
	};

	const index = headed.findIndex(
		(section) => section.season === season && section.kind === kind,
	);
	if (index >= 0) {
		headed[index] = next;
	} else {
		headed.push(next);
	}

	headed.sort(orderSections);

	// Freeform first - see the note at the top of this file. Anywhere else and
	// the next parse folds it into whichever section precedes it.
	return renderSeasonNote([...freeform, ...headed]);
};

// Drop one section, leaving everything else alone. Used to clear a retirement
// writeup off a player who did not actually retire that year - the only way
// that can happen is a misfiled paste, and it would otherwise sit in the note
// forever, since re-running a season only ever replaces the SEASON section.
export const removeSeasonNote = (
	existingNote: string | undefined,
	season: number,
	kind: SeasonNoteKind,
): string => {
	const sections = parseSeasonNote(existingNote ?? "");
	const kept = sections.filter(
		(section) => !(section.season === season && section.kind === kind),
	);
	if (kept.length === sections.length) {
		return existingNote ?? "";
	}
	return renderSeasonNote(kept);
};

// DRAFT PROSPECT REPORTS. The AI "prospects" pass (scouting reports on next
// season's draft class) was taken out on 2026-12-08, and Alex asked for the
// reports it had already filed to go too. They sit in players' notes as plain
// [YYYY] season sections, filed under the season BEFORE the player's draft.
//
// Nothing else writes a season section a player can't have earned yet: a
// season recap needs him in the pro league that year, and a draft class
// writeup is filed under his draft year once the draft has been run. So a
// season section is one of those reports when
// - it is filed before his draft year, or
// - he hasn't reached the pros at all: a prospect, a college player, or one
//   done at the college level without reaching them. (Turn On College moved
//   some prospects' draft years EARLIER, onto the very year their report was
//   filed under.)
// Hand-written text and retirement pieces are never touched.
//
// The stored notes are left as they are and the reports are dropped wherever
// a player's note is READ (player.format's "note"), so every device shows the
// same thing with nothing to sync. A note saved from the editor is the cleaned
// one, and a prospect's note is cleaned for good on the way into the pros
// (dropProspectReports), when his draft year stops telling the two apart.
export const hasReachedPros = (p: {
	tid: number;
	school?: { exit?: string };
}) =>
	p.tid !== PLAYER.UNDRAFTED &&
	p.tid !== PLAYER.UNDRAFTED_2 &&
	p.tid !== PLAYER.UNDRAFTED_3 &&
	p.tid !== PLAYER.UNDRAFTED_FANTASY_TEMP &&
	!isCollegeTid(p.tid) &&
	(!p.school || p.school.exit === "draft");

export const isProspectReport = (
	section: SeasonNoteSection,
	{
		draftYear,
		reachedPros,
	}: { draftYear: number | undefined; reachedPros: boolean },
) =>
	section.season !== undefined &&
	section.kind === "season" &&
	(!reachedPros || (draftYear !== undefined && section.season < draftYear));

// The note without its prospect reports. The same string back when it has
// none, so an untouched note is never reformatted.
export const withoutProspectReports = (
	note: string | undefined,
	player: { draftYear: number | undefined; reachedPros: boolean },
): string | undefined => {
	if (note === undefined || note === "") {
		return note;
	}
	const sections = parseSeasonNote(note);
	const kept = sections.filter((section) => !isProspectReport(section, player));
	if (kept.length === sections.length) {
		return note;
	}
	return renderSeasonNote(kept);
};

// Clean a player's stored note in place, before a write that saves him anyway.
// Returns whether anything changed.
export const dropProspectReports = (p: {
	tid: number;
	school?: { exit?: string };
	draft: { year: number };
	note?: string;
	noteBool?: 1;
}) => {
	const note = withoutProspectReports(p.note, {
		draftYear: p.draft.year,
		reachedPros: hasReachedPros(p),
	});
	if (note === p.note) {
		return false;
	}
	if (note === undefined || note === "") {
		delete p.note;
		delete p.noteBool;
	} else {
		p.note = note;
	}
	return true;
};

// Does this note already have a section for the season? Used to report how much
// of a season is already written.
export const hasSeasonNote = (
	existingNote: string | undefined,
	season: number,
	kind: SeasonNoteKind = "season",
): boolean =>
	parseSeasonNote(existingNote ?? "").some(
		(section) =>
			section.season === season && section.kind === kind && section.body !== "",
	);

// The writeup for one season of a player's career, for the season-scoped tables
// a player turns up in away from his own page (a roster for a given year). The
// full routing in splitPlayerNote needs his whole stats and ratings history to
// decide where every piece belongs; a table showing one season of one team only
// ever wants that season's piece.
export const seasonNoteSectionsFor = (
	note: string | undefined,
	season: number,
): SeasonNoteSection[] =>
	parseSeasonNote(note ?? "").filter(
		(section) =>
			section.season === season &&
			section.kind === "season" &&
			(section.body !== "" || section.headline !== ""),
	);

export type PlayerNoteSplit = {
	// The draft-selection writeup, shown off the "Draft: 2001 - Round 1..." line
	// in the bio. That is the section for the player's DRAFT YEAR: the
	// draftPicks pass covers the class taken at the END of that season, so the
	// piece is about being picked, not about a season he played (he hadn't).
	draftRecap: SeasonNoteSection[];
	// Writeups that hang off a season's row in the stats table.
	bySeason: Map<number, SeasonNoteSection[]>;
	// Writeups for a season he was in the league but never played (a year lost
	// to injury). No stats row to hang off, but there is a ratings row.
	byRatingsSeason: Map<number, SeasonNoteSection[]>;
	// Hand-written text, plus anything with nowhere else to go. The only thing
	// that shows in the note block on the player page.
	leftover: string;
};

// Where each part of a player's note belongs on his page.
//
// A career note is one stack of [YYYY] sections, and reading it meant scrolling
// a box hunting for the year you wanted. Every piece now hangs off the thing it
// is about - the draft line, a ratings row, a stats row - so the note block is
// left holding only what a person typed themselves.
//
// A player who has NOT been drafted yet is the exception, and gets nothing
// routed: he has no draft line worth hanging a recap off and no career to
// speak of, so whatever is left of his note stays at the top.
//
// Draft prospect reports are never shown (see withoutProspectReports).
export const splitPlayerNote = (
	note: string | undefined,
	{
		draftYear,
		undrafted,
		seasonsWithStats,
		seasonsWithRatings,
	}: {
		// The player's draft year, or undefined if he has none.
		draftYear: number | undefined;
		// Still a prospect - the draft he belongs to hasn't happened yet.
		undrafted: boolean;
		seasonsWithStats: Set<number>;
		seasonsWithRatings: Set<number>;
	},
): PlayerNoteSplit => {
	const split: PlayerNoteSplit = {
		draftRecap: [],
		bySeason: new Map(),
		byRatingsSeason: new Map(),
		leftover: "",
	};

	const sections = parseSeasonNote(note ?? "").filter(
		(section) =>
			(section.body !== "" || section.headline !== "") &&
			!isProspectReport(section, { draftYear, reachedPros: !undrafted }),
	);

	if (undrafted) {
		split.leftover = renderSeasonNote(sections);
		return split;
	}

	const leftover: SeasonNoteSection[] = [];
	const push = (
		map: Map<number, SeasonNoteSection[]>,
		season: number,
		section: SeasonNoteSection,
	) => {
		const existing = map.get(season);
		if (existing) {
			existing.push(section);
		} else {
			map.set(season, [section]);
		}
	};

	for (const section of sections) {
		const { season } = section;
		if (season === undefined) {
			leftover.push(section);
			continue;
		}

		// A retirement writeup is about a whole career, not about the season it
		// happens to be filed under, so it does not belong on that season's row -
		// hung there it sits next to the season recap for the same year, saying
		// something much bigger than the row it is attached to. The note block is
		// the player's own space, and this is the one piece written about him
		// rather than about one of his years.
		if (section.kind === "retirement") {
			leftover.push(section);
			continue;
		}

		if (draftYear !== undefined && season === draftYear) {
			split.draftRecap.push(section);
		} else if (seasonsWithStats.has(season)) {
			push(split.bySeason, season, section);
		} else if (seasonsWithRatings.has(season)) {
			push(split.byRatingsSeason, season, section);
		} else {
			leftover.push(section);
		}
	}

	split.leftover = renderSeasonNote(leftover);
	return split;
};
