// WHAT GOES WITH THE LIVE SCORES, out of the games' own rows on this device:
// each game's book, to say how it's going (common/liveFacts.ts), and what it
// went in with (records, network). A row is looked up once, when its game
// goes live - a league mate's or one on the league's clock - and let go of
// when it's over.

import { liveBook, type LiveBook } from "../../../common/liveFacts.ts";
import type { Game, LiveGameGoingIn } from "../../../common/types.ts";

type LiveRow = { book: LiveBook | undefined; goingIn: LiveGameGoingIn };

export const createLiveRows = ({
	getRow,
	getGoingIn,
	onLoaded,
}: {
	// Undefined: it isn't here (yet).
	getRow: (gid: number) => Promise<Game | undefined>;
	getGoingIn: (games: Game[]) => Promise<Map<number, LiveGameGoingIn>>;
	onLoaded: () => void;
}) => {
	const rows = new Map<number, LiveRow>();
	// (The same object till one comes or goes.)
	let goingIn: Record<number, LiveGameGoingIn> = {};
	const changed = () => {
		goingIn = Object.fromEntries(
			[...rows].map(([gid, row]) => [gid, row.goingIn]),
		);
	};
	let wanted: readonly number[] = [];
	let loading = false;

	const load = async () => {
		if (loading) {
			return;
		}
		loading = true;
		let any = false;
		try {
			const games: Game[] = [];
			for (const gid of wanted) {
				const row = rows.has(gid) ? undefined : await getRow(gid);
				if (row) {
					games.push(row);
				}
			}
			if (games.length > 0) {
				const wentIn = await getGoingIn(games);
				for (const game of games) {
					if (wanted.includes(game.gid)) {
						rows.set(game.gid, {
							book: liveBook(game),
							goingIn: wentIn.get(game.gid) ?? {},
						});
						any = true;
					}
				}
			}
		} catch (error) {
			// (Next time: the scores show without.)
			console.error("Live games' rows failed", error);
		} finally {
			loading = false;
		}
		if (any) {
			changed();
			onLoaded();
		}
	};

	return {
		// The games live now, each time they're shown.
		want: (gids: readonly number[]) => {
			wanted = gids;
			const over = [...rows.keys()].filter((gid) => !gids.includes(gid));
			if (over.length > 0) {
				for (const gid of over) {
					rows.delete(gid);
				}
				changed();
			}
			if (gids.some((gid) => !rows.has(gid))) {
				void load();
			}
		},
		book: (gid: number) => rows.get(gid)?.book,
		goingIn: () => goingIn,
		// (Another league's games can have the same gids.)
		clear: () => {
			rows.clear();
			changed();
			wanted = [];
		},
	};
};
