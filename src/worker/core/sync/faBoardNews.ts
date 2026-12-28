import type { FaDayResults } from "../../../common/types.ts";
import { helpers } from "../../util/index.ts";
import type { SyncNotification } from "./notifications.ts";

// What came of a day's free agency boards (faBoard.ts), to the teams involved.
//
// Read off the results the day saved, so it goes out once the room has that
// day. Told as the boards settled, it went to phones for a day that then lost
// to another device's: played again, with other rolls.
export const faBoardNews = ({ items }: FaDayResults): SyncNotification[] => {
	const news: SyncNotification[] = [];
	for (const item of items) {
		if (item.type === "unopposed") {
			news.push({
				title: `You signed ${item.name}`,
				body: `${helpers.formatCurrency(item.amount / 1000, "M")}/year through ${item.exp}.`,
				targetTids: [item.tid],
				path: "roster",
				post: false,
			});
		}
		if (item.type !== "contest") {
			continue;
		}
		const winner = item.teams.find((t) => t.tid === item.winnerTid);
		for (const t of item.teams) {
			const mine = t.tid === item.winnerTid;
			news.push({
				title: mine ? `You won ${item.name}` : `You lost ${item.name}`,
				body: mine
					? `Rolled ${item.roll}, your range was ${t.lo}–${t.hi} (${t.oddsPct}%).`
					: `${winner?.abbrev ?? "Another team"} won: rolled ${item.roll}, your range was ${t.lo}–${t.hi} (${t.oddsPct}%).`,
				targetTids: [t.tid],
				path: "free_agents",
				post: mine && {
					title: `${t.abbrev} won ${item.name}`,
					body: `Rolled ${item.roll}. ${item.teams
						.map(
							({ abbrev, lo, hi, oddsPct }) =>
								`${abbrev} ${lo}–${hi} (${oddsPct}%)`,
						)
						.join(", ")}.`,
					color: t.tid,
					teams: item.teams.map(({ tid }) => tid),
					players: [{ pid: item.pid, name: item.name }],
				},
			});
		}
	}
	return news;
};
