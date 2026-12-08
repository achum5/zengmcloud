import type { SaveOldBoxScores } from "../../../common/types.ts";

// The settings form's state for Save Old Box Scores (a box's picks and the
// text of their seasons) and Auto-Save Replays' seasons, to and from the
// game attributes (common/keepOldGames.ts says what they keep).

// "games" is every game (BBGM's past seasons), a kind by its key, a team by
// its tid (constants.ts KEEP_BOX_SCORES_YOUR_TEAM for the user's).
export type BoxScoresForm = {
	picks: Record<string, "all" | "your">;
	seasons: Record<string, string>;
	// Top prospects' games (picks.topProspects): how many.
	topProspects: string;
};

export const DEFAULT_TOP_PROSPECTS = 10;

export const parseTopProspects = (text: string) => {
	const value = Number(text.trim());
	if (!Number.isInteger(value) || value < 1) {
		throw new Error(`Top "${text}" prospects - should be a whole number`);
	}
	return value;
};

const KIND_KEYS = [
	"note",
	"playoffs",
	"finals",
	"playerFeat",
	"clutchPlays",
	"allStar",
	"confTourney",
	"ncaa",
	"nit",
	"event",
] as const;

const YOUR_TEAM = "-1";

export const parseSeasonsText = (text: string | undefined) => {
	const trimmed = (text ?? "").trim();
	if (trimmed === "" || trimmed.toLowerCase() === "all") {
		return undefined;
	}
	const value = Number(trimmed);
	if (!Number.isInteger(value) || value < 0) {
		throw new Error(
			`"${trimmed}" seasons - should be a whole number, or blank for all`,
		);
	}
	return value;
};

export const boxScoresFormOf = (value: SaveOldBoxScores): BoxScoresForm => {
	const picks: BoxScoresForm["picks"] = {};
	const seasons: BoxScoresForm["seasons"] = {};
	for (const [id, past] of Object.entries(value.seasons ?? {})) {
		seasons[id] = String(past);
	}
	const pastText = value.pastSeasons === "all" ? "" : String(value.pastSeasons);
	if (value.pastSeasonsType === "all") {
		picks.games = "all";
		seasons.games = pastText;
	} else if (value.pastSeasonsType === "your") {
		// BBGM's "Past N seasons: Your team" is the user's team's row.
		picks[YOUR_TEAM] = "all";
		seasons[YOUR_TEAM] = pastText;
	}
	for (const key of KIND_KEYS) {
		const who = value[key];
		if (who) {
			picks[key] = who;
		}
	}
	for (const tid of value.tids ?? []) {
		picks[String(tid)] = "all";
	}
	if (value.topProspects !== undefined) {
		picks.topProspects = "all";
	}
	return {
		picks,
		seasons,
		topProspects: String(value.topProspects ?? DEFAULT_TOP_PROSPECTS),
	};
};

export const saveOldBoxScoresOf = (form: BoxScoresForm): SaveOldBoxScores => {
	const out: SaveOldBoxScores = { pastSeasons: "all" };
	const seasons: Record<string, number> = {};
	const tids: number[] = [];
	for (const [id, who] of Object.entries(form.picks)) {
		const past = parseSeasonsText(form.seasons[id]);
		if (id === "games") {
			out.pastSeasonsType = "all";
			out.pastSeasons = past ?? "all";
			continue;
		}
		if (id === "topProspects") {
			out.topProspects = parseTopProspects(form.topProspects);
		} else if ((KIND_KEYS as readonly string[]).includes(id)) {
			// (allStar has no "your")
			(out as any)[id] = id === "allStar" ? "all" : who;
		} else {
			const tid = Number(id);
			if (!Number.isInteger(tid)) {
				continue;
			}
			tids.push(tid);
		}
		if (past !== undefined) {
			seasons[id] = past;
		}
	}
	if (tids.length > 0) {
		out.tids = tids.sort((a, b) => a - b);
	}
	if (Object.keys(seasons).length > 0) {
		out.seasons = seasons;
	}
	return out;
};

// Auto-Save Replays' seasons: a JSON string of the texts in the form.
export const replaySeasonsTextOf = (value: Record<string, number>) =>
	JSON.stringify(
		Object.fromEntries(
			Object.entries(value ?? {}).map(([id, past]) => [id, String(past)]),
		),
	);

export const replaySeasonsOf = (text: string): Record<string, number> => {
	let parsed: unknown;
	try {
		parsed = JSON.parse(text);
	} catch {
		return {};
	}
	const out: Record<string, number> = {};
	if (parsed && typeof parsed === "object") {
		for (const [id, raw] of Object.entries(parsed)) {
			const past = parseSeasonsText(String(raw));
			if (past !== undefined) {
				out[id] = past;
			}
		}
	}
	return out;
};

export const replaySeasonsTexts = (text: string): Record<string, string> => {
	try {
		const parsed = JSON.parse(text);
		return parsed && typeof parsed === "object" ? parsed : {};
	} catch {
		return {};
	}
};

// Auto-Save Replays' "Match box scores": the replay picks and seasons that
// copy a Save Old Box Scores box, once (no link after). Each box row maps to
// the replay rows that cover its games: "games" (All games) to every team
// (allIds), "-1" (your team) to the user's team(s) now, a kind by kindIds, a
// team to itself; a row with no replay match (Games with notes) to nothing.
// A replay row fed by several box rows keeps the longest of their seasons
// (blank, every season, the longest).
export const replaysMatchOf = (
	form: BoxScoresForm,
	{
		allIds,
		yourIds,
		kindIds,
		shownIds,
	}: {
		allIds: number[];
		yourIds: number[];
		kindIds: Record<string, number>;
		// The replay rows on the box (others are skipped).
		shownIds: ReadonlySet<number>;
	},
) => {
	// Past seasons by replay row (Infinity: every season).
	const longest = new Map<number, number>();
	for (const id of Object.keys(form.picks)) {
		let past = Infinity;
		try {
			past = parseSeasonsText(form.seasons[id]) ?? Infinity;
		} catch {}
		let ids: number[];
		if (id === "games") {
			ids = allIds;
		} else if (id === YOUR_TEAM) {
			ids = yourIds;
		} else if (Object.hasOwn(kindIds, id)) {
			ids = [kindIds[id]!];
		} else {
			const tid = Number(id);
			ids = Number.isInteger(tid) && tid >= 0 ? [tid] : [];
		}
		for (const replayId of ids) {
			if (shownIds.has(replayId)) {
				longest.set(replayId, Math.max(longest.get(replayId) ?? 0, past));
			}
		}
	}
	const tids = [...longest.keys()].sort((a, b) => a - b);
	const seasons: Record<string, string> = {};
	for (const [replayId, past] of longest) {
		if (past !== Infinity) {
			seasons[String(replayId)] = String(past);
		}
	}
	return { tids, seasons };
};
