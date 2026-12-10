import { isSchoolTid } from "../../../../common/college.ts";
import type {
	EventBBGM,
	Game,
	MpCatchUpBeat,
} from "../../../../common/types.ts";
import { formatEventText } from "../../../util/formatEventText.ts";
import { isTickerNews } from "../../../util/tickerNews.ts";
import { isTimelineAdvanceLabel } from "../actionLabels.ts";
import type { Changeset } from "../changeset.ts";

// WHAT A VERSION WAS, for the header's catching-up indicator to flash while
// a device that was away walks the room's versions: read from the version's
// own records, never made up. A sim day's games (the night they were played,
// how many, pro and college), a phase it moved into, and the biggest news it
// carries, worded as the News page words it. A version with none of those
// (a lineup move, a setting) has nothing to show.

// Most beats the indicator is handed at once: it shows one at a time, the
// rest are what it may have missed between two of its looks.
export const CATCH_UP_BEATS_KEPT = 8;

type Read = Omit<MpCatchUpBeat, "seq" | "news"> & { headline?: EventBBGM };

export const readVersion = (action: string, changeset: Changeset): Read => {
	const read: Read = {};
	// Games only from a sim: a note or a saved replay rewrites a game too.
	const played = isTimelineAdvanceLabel(action);
	let games = 0;
	let collegeGames = 0;
	for (const change of changeset.changes) {
		if (change.type !== "put" || change.value === undefined) {
			continue;
		}
		if (change.store === "games" && played) {
			const game = change.value as Partial<Game>;
			const tid = game.teams?.[0]?.tid ?? game.won?.tid;
			if (tid === undefined) {
				continue;
			}
			if (isSchoolTid(tid)) {
				collegeGames += 1;
			} else {
				games += 1;
			}
			if (game.season !== undefined) {
				read.season = Math.max(read.season ?? game.season, game.season);
			}
			// (The last night of the version's, if it played more than one.)
			if (game.date !== undefined && (read.date ?? "") < game.date) {
				read.date = game.date;
			}
			if (game.day !== undefined) {
				read.day = Math.max(read.day ?? game.day, game.day);
			}
			if (game.playoffs) {
				read.playoffs = true;
			}
		} else if (change.store === "gameAttributes") {
			const attr = change.value as { key?: string; value?: unknown };
			if (attr.key === "phase" && typeof attr.value === "number") {
				read.phase = attr.value;
			} else if (attr.key === "season" && typeof attr.value === "number") {
				read.season = attr.value;
			}
		} else if (change.store === "events") {
			const event = change.value as EventBBGM;
			if (
				isTickerNews(event) &&
				(read.headline === undefined || event.score! > read.headline.score!)
			) {
				read.headline = event;
			}
		}
	}
	if (games > 0) {
		read.games = games;
	}
	if (collegeGames > 0) {
		read.collegeGames = collegeGames;
	}
	return read;
};

// The News page's words, as plain text for a line in the header.
const plainNews = async (event: EventBBGM) => {
	const html = await formatEventText(event);
	return (
		html
			// (A trade's "(Details)" link goes nowhere from here.)
			.replace(/<a [^>]*>\(Details\)<\/a>/g, "")
			.replace(/<[^>]*>/g, "")
			.replace(/&nbsp;/g, " ")
			.replace(/&amp;/g, "&")
			.replace(/\s+/g, " ")
			.trim()
	);
};

export const versionBeat = async (
	seq: number,
	action: string,
	changeset: Changeset,
): Promise<MpCatchUpBeat | undefined> => {
	const { headline, ...read } = readVersion(action, changeset);
	let news: string | undefined;
	if (headline) {
		try {
			news = (await plainNews(headline)) || undefined;
		} catch {
			// Display only.
		}
	}
	if (
		read.games === undefined &&
		read.collegeGames === undefined &&
		read.phase === undefined &&
		news === undefined
	) {
		return undefined;
	}
	return { seq, ...read, news };
};
