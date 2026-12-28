// NEWS OF SEVERAL GAMES, a row to each (a day's scores, the playoff series):
// while one of them is still being watched live, the league's Discord gets the
// others' and that one's follows once it's over. Used by whoever posts there, a
// device in the room (lateNotices.ts) or the league's own server
// (server/news.ts).

import { channelPost } from "./discord.ts";
import type { ChannelPost, SyncNotification } from "./notifications.ts";

export type GameRow = {
	// The games it gives away.
	gids: number[];
	text: string;
	// Its best performances, of which the post has the few best of all.
	best?: { score: number; line: string }[];
};

const MOST_BEST = 3;

export const postOfRows = (
	title: string,
	rows: readonly GameRow[],
): ChannelPost & { text: string } => {
	const best = rows
		.flatMap(({ best = [] }) => best)
		.sort((a, b) => b.score - a.score)
		.slice(0, MOST_BEST)
		.map(({ line }) => line);
	return {
		title,
		text: rows.map(({ text }) => text).join("\n"),
		...(best.length > 0 ? { body: ["Best games:", ...best].join("\n") } : {}),
	};
};

// What of a notification's Discord post can go out now, and what waits, each as
// a notification for Discord alone.
export const splitPost = (
	notice: SyncNotification,
	waits: (gid: number) => boolean,
): { now?: SyncNotification; later: SyncNotification[] } => {
	const post = channelPost(notice);
	if (!post) {
		return { later: [] };
	}
	const { rows, onceId, ...rest } = notice;
	const some = (part: string, more: Partial<SyncNotification>) => ({
		...rest,
		targetTids: [],
		post,
		...(onceId === undefined ? {} : { onceId: `${onceId}-discord${part}` }),
		...more,
	});
	if (!notice.gids?.some(waits)) {
		return { now: some("", {}), later: [] };
	}
	const { live = [], over = [] } = Object.groupBy(rows ?? [], ({ gids }) =>
		gids.some(waits) ? "live" : "over",
	);
	if (over.length === 0) {
		return { later: [some("", rows ? { rows } : {})] };
	}
	const ofRows = (part: string, rows: GameRow[]) => {
		const own = postOfRows(post.title, rows);
		return some(part, {
			body: own.text,
			post: { ...post, body: undefined, ...own },
			gids: rows.flatMap(({ gids }) => gids),
			rows,
		});
	};
	return {
		now: ofRows("", over),
		later: live.map((row) => ofRows(`-${row.gids.join("-")}`, [row])),
	};
};
